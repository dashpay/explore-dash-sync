package org.dash.mobile.explore.sync.process

import com.google.gson.Gson
import com.google.gson.GsonBuilder
import com.google.gson.JsonArray
import com.google.gson.JsonElement
import com.google.gson.JsonObject
import com.google.gson.annotations.SerializedName
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.flow
import okhttp3.OkHttpClient
import okhttp3.logging.HttpLoggingInterceptor
import org.dash.mobile.explore.sync.DataSourceReport
import org.dash.mobile.explore.sync.OperationMode
import org.dash.mobile.explore.sync.notice
import org.dash.mobile.explore.sync.process.data.MerchantData
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.slf4j.LoggerFactory
import retrofit2.HttpException
import retrofit2.Retrofit
import retrofit2.converter.gson.GsonConverterFactory
import retrofit2.http.*
import java.io.File
import java.io.IOException
import java.io.Writer
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeUnit
import kotlin.let

// CTX authenticates with these two custom headers rather than Authorization.
// Used for the request annotations, the credential lookup and the log redaction
// below, so the three cannot drift apart.
private const val HEADER_API_KEY = "X-Api-Key"
private const val HEADER_API_SECRET = "X-Api-Secret"

private const val BASE_URL = "https://spend.ctx.com/"
private const val STAGING_BASE_URL = "https://staging.spend.ctx.com/"

// Sized for a single /locations request. The largest, one merchant's ~23k locations,
// runs about 6s. The margin is wide because a stall should still end in a retry rather
// than a hang: three attempts at this limit stay well inside the function's own 3600s
// budget.
private const val READ_TIMEOUT_SECONDS = 120L
private const val CONNECT_TIMEOUT_SECONDS = 20L
private const val WRITE_TIMEOUT_SECONDS = 20L

// Transient-failure retry policy for CTX API calls.
private const val MAX_ATTEMPTS = 3
private const val INITIAL_RETRY_DELAY_MS = 5_000L
// The largest page /locations returns: CTX answers a larger perPage with 100,000. One
// merchant's locations always fit in one page of this size, so no request needs an
// offset (see fetchLocationsByMerchant).
private const val LOCATIONS_PAGE_SIZE = 100_000

private const val HTTP_TOO_MANY_REQUESTS = 429
private const val HTTP_SERVER_ERROR = 500

/**
 * Import data from CTXSpend API
 */
class CTXSpendDataSource(slackMessenger: SlackMessenger, private val operationMode: OperationMode, debugMode: Boolean) :
    DataSource<MerchantData>(slackMessenger, debugMode) {
    override val logger = LoggerFactory.getLogger(CTXSpendDataSource::class.java)!!
    val merchantList = hashSetOf<String>()
    var dataSourceReport: DataSourceReport? = null
    val baseUrl = if (operationMode == OperationMode.PRODUCTION) BASE_URL else STAGING_BASE_URL

    // Member fields for HTML generation
    private var allMerchants = linkedMapOf<String, JsonObject>()
    private var merchantLocations = linkedMapOf<String, MutableList<JsonObject>>() // merchantId -> locations

    interface Endpoint {
        data class Pagination(
            val page: Int,
            val pages: Int,
            val perPage: Int,
            val total: Int
        )

        data class MerchantsResponse(
            @SerializedName("pagination") val pagination: Pagination,
            @SerializedName("result") val result: JsonArray,
        )

        @GET("merchants")
        suspend fun getAllMerchants(
            @Header(HEADER_API_KEY) apiKey: String,
            @Header(HEADER_API_SECRET) appKey: String,
            @Query("perPage") perPage: Int = 20,
            @Query("page") page: Int = 1
        ): MerchantsResponse

        data class LocationsResponse(
            @SerializedName("pagination") val pagination: Pagination,
            @SerializedName("result") val result: JsonArray,
        )

        /**
         * CTX's standard paginated locations endpoint, and our only source of locations.
         * Its records are nested, so they go through [flattenLocation] before use.
         *
         * [merchant] narrows the result to merchants whose name matches, ignoring case.
         * It is a name match, not an id match, so a result can hold other merchants'
         * locations too.
         */
        @GET("locations")
        suspend fun getLocationsPage(
            @Header(HEADER_API_KEY) apiKey: String,
            @Header(HEADER_API_SECRET) appKey: String,
            @Query("perPage") perPage: Int = LOCATIONS_PAGE_SIZE,
            @Query("page") page: Int = 1,
            @Query("merchant") merchant: String? = null
        ): LocationsResponse
    }

    private val apiService: Endpoint

    init {
        val gson = GsonBuilder()
            .setDateFormat("yyyy-MM-dd'T'HH:mm:ssZ")
            .create()

        val okHttpClient = OkHttpClient.Builder()
            .connectTimeout(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .writeTimeout(WRITE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .readTimeout(READ_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .also { client ->
                val logging = HttpLoggingInterceptor { message -> println(message) }
                logging.level = loggingLevel
                logging.redactHeader("Authorization")
                // Without these, HEADERS/BODY level writes the CTX credentials in
                // plaintext to Cloud Logging on every request.
                logging.redactHeader(HEADER_API_KEY)
                logging.redactHeader(HEADER_API_SECRET)
                client.addInterceptor(logging)
            }
            .build()

        val retrofit: Retrofit = Retrofit.Builder()
            .baseUrl(baseUrl)
            .addConverterFactory(GsonConverterFactory.create(gson))
            .client(okHttpClient)
            .build()

        apiService = retrofit.create(Endpoint::class.java)
    }

    var inactive = 0
    var invalid = 0

    /**
     * Fetches the locations of every merchant in [merchants], one /locations request per
     * merchant, and flattens each record.
     *
     * /locations pages by offset over an order that is not stable. On 1 Dec 2026 its
     * 5000-record pages 7 to 19 returned largely the same records, so walking every page
     * kept 72,734 distinct locations of 113,711 while still counting 113,711 records.
     * Filtering by merchant keeps each request inside a single page, so there is no
     * offset for the order to shift under.
     *
     * The filter matches names, so a response can hold other merchants' locations:
     * only records whose merchantId is the requested merchant's are kept, and each
     * location id once. [merchants] should hold every merchant, live or not, so the
     * result can be checked against the unfiltered /locations total.
     *
     * Failures are retried by [withRetry]; if a request still fails the exception
     * propagates, because a short read here would silently drop locations from the
     * published database.
     */
    private suspend fun fetchLocationsByMerchant(
        apiKey: String,
        apiSecret: String,
        merchants: Map<String, JsonObject>
    ): JsonArray {
        val total = withRetry("CTXSpend /locations total") {
            apiService.getLocationsPage(apiKey, apiSecret, 1, 1)
        }.pagination.total

        val locations = JsonArray()
        val seenIds = hashSetOf<String>()
        merchants.forEach { (merchantId, merchant) ->
            val name = merchant.optString("name")
            if (name.isBlank()) {
                logger.warn("CTXSpend merchant $merchantId has no name, so its locations cannot be fetched")
                return@forEach
            }
            val response = withRetry("CTXSpend /locations for $name") {
                apiService.getLocationsPage(apiKey, apiSecret, LOCATIONS_PAGE_SIZE, 1, name)
            }
            // A second page would bring back the unstable offset this method avoids.
            check(response.pagination.pages <= 1) {
                "CTXSpend /locations for $name has ${response.pagination.total} records," +
                    " more than one page of $LOCATIONS_PAGE_SIZE"
            }
            val kept = keepMerchantLocations(merchantId, response.result, seenIds)
            kept.forEach { locations.add(flattenLocation(it)) }
            if (kept.isNotEmpty()) {
                logger.info("CTXSpend /locations $name: ${kept.size}")
            }
        }

        if (locations.size() == total) {
            logger.info("CTXSpend /locations: ${locations.size()} locations across ${merchants.size} merchants")
        } else {
            // Locations of a merchant missing from /merchants, or one renamed since its
            // locations were stored, are not found by name.
            logger.warn(
                "CTXSpend /locations: ${locations.size()} locations across ${merchants.size} merchants," +
                    " but /locations reports $total"
            )
        }
        return locations
    }

    /**
     * The records in one merchant's /locations response that belong to [merchantId] and
     * whose id is not in [seenIds] yet. Adds the kept ids to [seenIds].
     *
     * A record with no id is skipped and logged. It cannot be deduped (every one of them
     * would share the "" slot, so the first would be kept and the rest silently dropped
     * across all merchants) and it would reach the database with an empty sourceId.
     */
    internal fun keepMerchantLocations(
        merchantId: String,
        records: JsonArray,
        seenIds: MutableSet<String>
    ): List<JsonObject> = records
        .filter { it.isJsonObject }
        .map { it.asJsonObject }
        .filter { it.optString("merchantId") == merchantId }
        .filter { record ->
            val id = record.optString("id")
            if (id.isBlank()) {
                logger.warn("CTXSpend /locations record for merchant {} has no id, skipping it", merchantId)
                false
            } else {
                seenIds.add(id)
            }
        }

    /**
     * Maps a nested /locations record onto the flat shape the rest of this class works
     * in, so convert(), isValidLocation() and getType() need no knowledge of the wire
     * format.
     *
     * Note /locations carries no online-redemption marker, so no record produced here
     * ever has address1 == "online". Every online entry is synthesized by
     * [emitSyntheticOnlineLocations].
     */
    private fun flattenLocation(source: JsonObject): JsonObject {
        val address = source.optObject("address")
        val latLong = source.optObject("latLong")
        return JsonObject().apply {
            addProperty("id", source.optString("id"))
            addProperty("merchantId", source.optString("merchantId"))
            // externalStoreId is CTX's upstream reference and is absent on ~16% of
            // records, so the location's own id is what we key on.
            addProperty("sourceId", source.optString("id"))
            addProperty("name", source.optString("cachedMerchantName"))
            addProperty("address1", address.optString("line1"))
            addProperty("address2", address.optString("line2"))
            addProperty("city", address.optString("city"))
            addProperty("territory", address.optString("state"))
            addProperty("postalCode", address.optString("code"))
            addProperty("phone", source.optString("phone"))
            // CTX sends coordinates as strings; convertJsonData needs real numbers.
            addProperty("latitude", latLong.optDouble("latitude"))
            addProperty("longitude", latLong.optDouble("longitude"))
        }
    }

    private fun JsonObject.optObject(key: String): JsonObject =
        get(key)?.takeIf { it.isJsonObject }?.asJsonObject ?: JsonObject()

    private fun JsonObject.optString(key: String): String =
        optStringOrNull(key) ?: ""

    /**
     * The string at [key], or null when it is absent, JSON null or not a primitive.
     * Gson hands back a JsonNull instance for an explicit null, and JsonNull.getAsString()
     * throws, so a bare get(key)?.asString aborts the whole sync on one bad record.
     */
    private fun JsonObject.optStringOrNull(key: String): String? =
        get(key)?.takeIf { it.isJsonPrimitive }?.asString

    private fun JsonObject.optDouble(key: String): Double =
        get(key)?.takeIf { it.isJsonPrimitive }?.asString?.toDoubleOrNull() ?: 0.0

    /**
     * Runs [block], retrying transient failures with exponential backoff.
     *
     * Retried: [IOException] (socket timeouts, connection resets) and HTTP 429 or 5xx,
     * which is what CTX returns when it is overloaded. Not retried: 4xx, which means
     * the request itself is wrong and would fail again identically.
     *
     * If every attempt fails the final exception propagates, so the sync fails loudly
     * rather than publishing a partial database.
     */
    private suspend fun <T> withRetry(
        description: String,
        attempts: Int = MAX_ATTEMPTS,
        initialDelayMillis: Long = INITIAL_RETRY_DELAY_MS,
        block: suspend () -> T
    ): T {
        var delayMillis = initialDelayMillis
        repeat(attempts - 1) { attempt ->
            try {
                return block()
            } catch (ex: Exception) {
                // Also rethrows CancellationException, which must never be swallowed.
                if (!isRetryable(ex)) {
                    throw ex
                }
                logger.warn(
                    "$description failed (attempt ${attempt + 1} of $attempts): ${ex.message}" +
                        " - retrying in ${delayMillis}ms"
                )
                delay(delayMillis)
                delayMillis *= 2
            }
        }
        return block()
    }

    /** Network faults, rate limiting and server errors are worth another attempt; 4xx is not. */
    private fun isRetryable(ex: Exception) = when (ex) {
        is IOException -> true
        is HttpException -> ex.code() == HTTP_TOO_MANY_REQUESTS || ex.code() >= HTTP_SERVER_ERROR
        else -> false
    }

    override fun getRawData(): Flow<MerchantData> = flow {
        val properties = getProperties()
        val apiKey = properties.getProperty(HEADER_API_KEY)
        val apiSecret = properties.getProperty(HEADER_API_SECRET)
        require(apiKey.isNotEmpty())
        require(apiSecret.isNotEmpty())

        logger.notice("Importing data from CTX Spend ($baseUrl)")

        val pageSize = 100
        var currentPageIndex = 1
        var totalPages = currentPageIndex + 1

        val merchants = linkedMapOf<String, JsonObject>()
        val disabledMerchants = linkedMapOf<String, JsonObject>()

        while (currentPageIndex < totalPages) {
            try {
                // A failed page does not advance currentPageIndex, so the retries have
                // to be bounded here - otherwise the loop would reissue it forever.
                val response = withRetry("CTXSpend merchants page $currentPageIndex") {
                    apiService.getAllMerchants(
                        apiKey,
                        apiSecret,
                        pageSize,
                        currentPageIndex
                    )
                }

                if (!response.result.isJsonNull && !response.result.isEmpty) {
                    val responseData = response.result
                    val pagination = response.pagination
                    totalPages = pagination.pages + 1
                    currentPageIndex = pagination.page + 1
                    val currentRows = responseData.size()
                    logger.info("CTXSpend Merchants ${currentPageIndex - 1}/${totalPages - 1} ($currentRows)")
                    logger.info("CTXSpend Merchants / totalRows: ${pagination.total}")

                    responseData.forEach { merchant ->
                        val merchantData = merchant.asJsonObject
                        val id = merchantData.optString("id")
                        if (id.isBlank()) {
                            // Keying these on "" would make every id-less merchant
                            // overwrite the last, exactly as blank location ids once did.
                            logger.warn("CTXSpend merchant has no id, skipping it")
                            return@forEach
                        }
                        if (merchants.containsKey(id)) {
                            logger.warn("merchant already exists")
                        }
                        // Exclude merchants CTX does not have live for us. Their locations
                        // are still present in the locations response, so dropping them from
                        // this map is what keeps those locations out of the data (they fall
                        // through to logMissingMerchant below).
                        val disabled = !isLive(merchantData)
                        if (!disabled) {
                            merchants[id] = merchantData.deepCopy()
                            merchantList.add(merchantData.optString("name"))
                        } else {
                            disabledMerchants[id] = merchantData.deepCopy()
                        }
                    }
                } else {
                    logger.error("error: $response")
                    break
                }
            } catch (ex: HttpException) {
                logger.error(ex.message, ex)
                throw ex
            }
        }
        logger.info("CTXSpend Merchants: ${merchants.size}")
        logger.info("CTXSpend Disabled Merchants: (${
            disabledMerchants.map { it.value["name"] }.joinToString(", ") 
        })")
        allMerchants = merchants
        merchantLocations.clear()
        // load locations
        var counter = 0
        // Disabled merchants are asked for too, so the count can be checked against the
        // /locations total; their locations are dropped below as before.
        val locationResponse = fetchLocationsByMerchant(apiKey, apiSecret, merchants + disabledMerchants)
        val invalidLocations = linkedMapOf<String, JsonObject>()

        if (!locationResponse.isJsonNull && !locationResponse.isEmpty) {
            logger.info("CTXSpend Locations Records: ${locationResponse.size()}")
            locationResponse.forEach { location ->
                val locationData = location.asJsonObject

                // do we have the merchant information
                val merchantId = locationData["merchantId"]
                merchants[merchantId.asString]?.let { merchant ->
                    val type = getType(merchant, locationData)

                    if (isValidLocation(type, locationData)) {
                        counter++
                        merchantLocations.getOrPut(merchantId.asString) { mutableListOf() }.add(locationData)
                        val merchantData = convert(merchant, locationData)

                        if (merchantData.name.isNullOrEmpty() || merchantData.address1?.contains("Address 1") == true) {
                            invalid++
                            invalidLocations[locationData.optString("merchantId")] = locationData
                        } else {
                            emit(merchantData)
                        }
                    } else {
                        invalid++
                        val locationKey = locationData.optStringOrNull("id")
                            ?: locationData.optStringOrNull("merchantId")
                            ?: "unknown"
                        invalidLocations[locationKey] = locationData
                    }
                } ?: logMissingMerchant(merchantId, merchants, disabledMerchants)
            }
        }
        val synthesized = emitSyntheticOnlineLocations(merchants)
        counter += synthesized
        logger.info("CTXSpend $counter records ($synthesized synthetic online, inactive $inactive, invalid (${ 
            invalidLocations.map { 
                it.value["merchantId"]
            }.joinToString(", ") 
        }), locations missing ${missingMerchants})")
        dataSourceReport = DataSourceReport(
            "CTX",
            merchants.size,
            counter,
            disabledMerchants.map { it.value.optString("name") }
        )
    }

    private val missingMerchants = hashSetOf<String>()

    private fun logMissingMerchant(
        merchantId: JsonElement,
        merchants: Map<String, JsonObject>,
        disabledMerchants: Map<String, JsonObject>
    ) {
        // Disabled merchants' locations are fetched only so the count can be checked
        // against the /locations total, and are then dropped on purpose. They are not
        // missing, and counting them here would bury the unknown ids this warns about.
        if (merchantId.asString in disabledMerchants) {
            return
        }
        // Set.add returns true only the first time the id is seen, so each missing
        // merchant is warned about exactly once.
        if (missingMerchants.add(merchantId.asString)) {
            logger.warn("merchant id not found: {}: {}", merchantId.asString, merchants[merchantId.asString]?.get("name"))
        }
    }

    private fun convert(
        merchant: JsonObject,
        location: JsonObject,
    ): MerchantData {
        val merchantData = merchant.asJsonObject

        return MerchantData().apply {
            deeplink = convertJsonData("deeplink", merchantData)
            paymentMethod = "gift card"
            merchantId = convertJsonData("id", merchantData)
            active = true
            name = MerchantNameNormalizer.getNormalizedName(convertJsonData("name", merchantData))
            address1 = getAddress1(location)
            address2 = getAddress2(location)
            address3 = convertJsonData("postalCode", location)
            //            address4 = null
            latitude = getLatitude(location)
            longitude = getLongitude(location)
            website = convertJsonData("website", merchantData)
            phone = convertJsonData("phone", location)
            val inState = location["territory"]
            inState?.let {
                fixStateName(inState)?.apply {
                    territory = this
                }
            }
            city = convertJsonData("city", location)
            source = "CTX"
            sourceId = convertJsonData("sourceId", location)
            logoLocation = convertJsonData("logoUrl", merchantData)
            if (logoLocation == null) {
                logger.info("no logo for $name")
            }
            coverImage = convertJsonData("cardImageUrl", merchantData)
            type = getType(merchant, location)
            redeemType = convertJsonData("redeemType", merchantData)
            savingsPercentage = convertJsonData("savingsPercentage", merchantData)
            denominationsType = convertJsonData("denominationsType", merchantData)

            // TODO: Does CTX have these fields? no
            monOpen = convertJsonData("MondayOpen", location)
            monClose = convertJsonData("MondayClose", location)
            tueOpen = convertJsonData("TuesdayOpen", location)
            tueClose = convertJsonData("TuesdayClose", location)
            wedOpen = convertJsonData("WednesdayOpen", location)
            wedClose = convertJsonData("WednesdayClose", location)
            thuOpen = convertJsonData("ThursdayOpen", location)
            thuClose = convertJsonData("ThursdayClose", location)
            friOpen = convertJsonData("FridayOpen", location)
            friClose = convertJsonData<String?>("FridayClose", location)
            satOpen = convertJsonData("SaturdayOpen", location)
            satClose = convertJsonData("SaturdayClose", location)
            sunOpen = convertJsonData("SundayOpen", location)
            sunClose = convertJsonData("SundayClose", location)
        }
    }

    /**
     * CTX's "status" is the effective state: its own "enabled" flag AND the status of the
     * link to our account, so a merchant can be enabled yet not actually available to us.
     * Fall back to "enabled" if the field is ever absent or null.
     *
     * Both reads are guarded with isJsonPrimitive: Gson hands back a JsonNull instance,
     * not Kotlin null, for an explicit JSON null, and JsonNull.getAsString() throws.
     * CTX is not wrapped in a try/catch upstream, so that would abort the whole sync.
     */
    private fun isLive(merchant: JsonObject): Boolean {
        val status = merchant["status"]?.takeIf { it.isJsonPrimitive }?.asString
        return if (status != null) status == STATUS_ENABLED
        else merchant["enabled"]?.takeIf { it.isJsonPrimitive }?.asBoolean ?: false
    }

    /**
     * /locations carries no online-redemption records at all, so every one of them is
     * synthesized here. Both CTX merchant types need one:
     *
     *  - "online" merchants redeem only online and have no storefronts, so without a
     *    synthetic record they would not reach Explore at all.
     *  - "any" merchants redeem both in-store and online, but CTX sends only their
     *    storefronts, so they would reach Explore as physical pins only.
     *
     * The record mirrors the shape CTX used on its own online entries: the literal
     * address "online", no coordinates, sourceId equal to the merchant id.
     *
     * The hasOnlineLocation check below is a guard for the day CTX starts sending these
     * on /locations - theirs would then win and no duplicate would be added.
     *
     * [merchants] holds only the merchants that passed [isLive].
     */
    private suspend fun FlowCollector<MerchantData>.emitSyntheticOnlineLocations(
        merchants: Map<String, JsonObject>
    ): Int {
        var synthesized = 0
        for ((merchantId, merchant) in merchants) {
            val merchantType = merchant.optStringOrNull("type")
            if (merchantType != ANY_TYPE && merchantType != ONLINE_TYPE) {
                continue
            }
            // If CTX ever starts sending these, use theirs rather than adding a duplicate.
            val hasOnlineLocation = merchantLocations[merchantId]?.any {
                it.optStringOrNull("address1") == ONLINE_ADDRESS
            } ?: false
            if (hasOnlineLocation) {
                continue
            }

            val location = syntheticOnlineLocation(merchantId, merchant)
            val merchantData = convert(merchant, location)
            if (merchantData.name.isNullOrEmpty()) {
                logger.warn("no name for merchant $merchantId, skipping its synthetic online record")
                continue
            }
            merchantLocations.getOrPut(merchantId) { mutableListOf() }.add(location)
            emit(merchantData)
            synthesized++
        }
        logger.info("CTXSpend synthesized $synthesized online records")
        return synthesized
    }

    /**
     * Mirrors the shape of a CTX online location record so [convert] produces the same
     * MerchantData it would for one CTX sent itself.
     *
     * No latitude or longitude is set: an online record has no place on the map, and
     * [convertJsonData] maps the absent keys to null, which is what CardsRelay and
     * PiggyCards publish for theirs. Writing 0.0 instead put every one of these
     * merchants at Null Island, and collapsed them into a single bucket in
     * MerchantLocationMerger.coordinatePriorityMatching, which skips null coordinates
     * but not zeroes.
     */
    internal fun syntheticOnlineLocation(merchantId: String, merchant: JsonObject) = JsonObject().apply {
        addProperty("merchantId", merchantId)
        addProperty("sourceId", merchantId)
        addProperty("name", merchant.optString("name"))
        addProperty("address1", ONLINE_ADDRESS)
        addProperty("address2", "")
        addProperty("city", "")
        addProperty("phone", "")
    }

    private fun isValidLocation(type: String?, location: JsonObject): Boolean {
        if (type == null) {
            return false
        }

        if (type == "online") {
            return true
        }

        val isAddress1Empty = getAddress1(location).isNullOrEmpty()
        val isAddress2Empty = getAddress2(location).isNullOrEmpty()

        val isLatitudeEmpty = getLatitude(location) == 0.0
        val isLongitudeEmpty = getLongitude(location) == 0.0

        return !isAddress1Empty || !isAddress2Empty || !isLatitudeEmpty || !isLongitudeEmpty
    }

    private fun getType(merchant: JsonObject, location: JsonObject): String? {

        val merchantType = merchant.optStringOrNull("type")
        val isPhysical = merchantType == "physical" || merchantType == "any"
        // CTX uses "any" for merchants redeemable both online and in-store
        val isOnline = merchantType == "online" || merchantType == "any"
        val locationAddress1 = location.optStringOrNull("address1")
        return when {
            // CTX marks an online-redemption record with the literal address "online";
            // every other record is a storefront. This also classifies the online records
            // we synthesize for "any" merchants, which CTX does not send (see
            // emitSyntheticOnlineLocations).
            isOnline && locationAddress1 == ONLINE_ADDRESS -> "online"
            isPhysical || isOnline -> "physical"
            else -> {
                logger.error("Merchant has invalid type:\n$merchant")
                null
            }
        }
    }

    private fun getAddress1(location: JsonObject): String? {
        return convertJsonData("address1", location)
    }

    private fun getAddress2(location: JsonObject): String? {
        return convertJsonData("address2", location)
    }

    private fun getLatitude(location: JsonObject): Double? {
        return convertJsonData("latitude", location)
    }

    private fun getLongitude(location: JsonObject): Double? {
        return convertJsonData("longitude", location)
    }

    fun getReport(): DataSourceReport {
        return dataSourceReport ?: throw IllegalStateException("Report not yet generated. Call getRawData() first.")
    }

    override fun generateHtmlFile(): String? {
        if (allMerchants.isEmpty()) {
            logger.warn("No merchant data available for HTML generation")
            return null
        }

        val currentDate = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"))
        val filename = "ctx-${this.operationMode}-$currentDate.html"

        logger.info("Generating HTML file: $filename")

        return try {
            val file = File(filename)
            file.bufferedWriter().use { writer ->
                writeHtmlContent(writer, allMerchants, merchantLocations, currentDate)
            }
            logger.info("HTML file generated successfully: ${file.absolutePath}")
            filename
        } catch (ex: IOException) {
            logger.error("Failed to write HTML file: ${ex.message}", ex)
            null
        }
    }

    private fun writeMerchantEntry(writer: Writer, id: String, m: JsonObject, locationCount: Int) {
        val entry = JsonObject().apply {
            addProperty("id", id)
            addProperty("name", m.optString("name"))
            addProperty("enabled", m.optString("enabled"))
            addProperty("logoUrl", m.optString("logoUrl"))
            addProperty("website", m.optString("website"))
            addProperty("savingsPercentage", m["savingsPercentage"]?.let { if (!it.isJsonNull) it.asInt else null })
            addProperty("redeemType", m.optString("redeemType"))
            addProperty("denominationsType", m.optString("denominationsType"))
            addProperty("type", m.optString("type"))
            addProperty("locationCount", locationCount)
        }
        writer.write("        " + toJsScriptSafe(entry))
    }

    private fun writeHtmlContent(
        writer: Writer,
        merchants: Map<String, JsonObject>,
        locations: Map<String, List<JsonObject>>,
        currentDate: String
    ) {
        val totalLocations = locations.values.sumOf { it.size }

        writer.write("""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>CTX Spend ${this.operationMode} - $currentDate</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; background-color: #f5f5f5; height: 100vh; overflow: hidden; }
        .container { display: flex; height: 100vh; }
        .sidebar { width: 300px; background-color: #fff; border-right: 1px solid #e0e0e0; overflow-y: auto; box-shadow: 2px 0 10px rgba(0,0,0,0.1); }
        .sidebar-header { padding: 20px; background-color: #1565C0; color: white; text-align: center; }
        .sidebar-header h1 { font-size: 1.2em; margin-bottom: 5px; }
        .brand-item { padding: 15px 20px; border-bottom: 1px solid #f0f0f0; cursor: pointer; transition: background-color 0.2s; display: flex; align-items: center; }
        .brand-item:hover { background-color: #f8f9fa; }
        .brand-item.active { background-color: #e3f2fd; border-left: 4px solid #1565C0; }
        .brand-logo { width: 40px; height: 40px; margin-right: 12px; border-radius: 4px; object-fit: cover; background-color: #f0f0f0; }
        .brand-name { font-weight: 500; color: #333; font-size: 0.9em; }
        .main-content { flex: 1; background-color: #fff; overflow-y: auto; padding: 20px; }
        .content-header { margin-bottom: 20px; padding-bottom: 20px; border-bottom: 2px solid #f0f0f0; }
        .brand-title { font-size: 1.8em; color: #333; display: flex; align-items: center; }
        .brand-title img { width: 50px; height: 50px; margin-right: 12px; border-radius: 8px; object-fit: cover; }
        .info-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin: 20px 0; }
        .attribute { display: flex; flex-direction: column; padding: 12px; background-color: #f8f9fa; border-radius: 6px; border-left: 4px solid #1565C0; }
        .attribute-label { font-size: 0.8em; color: #666; text-transform: uppercase; margin-bottom: 4px; }
        .attribute-value { font-weight: 500; color: #333; }
        .section-title { font-size: 1.2em; color: #555; margin: 20px 0 12px; padding-bottom: 8px; border-bottom: 1px solid #e0e0e0; }
        .table-container { overflow-x: auto; border: 1px solid #e0e0e0; border-radius: 8px; }
        .locations-table { width: 100%; border-collapse: collapse; font-size: 0.88em; }
        .locations-table th { background-color: #f8f9fa; color: #555; font-weight: 600; padding: 10px 8px; text-align: left; border-bottom: 2px solid #e0e0e0; white-space: nowrap; }
        .locations-table td { padding: 9px 8px; border-bottom: 1px solid #f0f0f0; color: #333; }
        .locations-table tbody tr:hover { background-color: #f8f9fa; }
        .locations-table tbody tr:last-child td { border-bottom: none; }
        .badge { display: inline-block; padding: 2px 8px; border-radius: 12px; font-size: 0.8em; font-weight: 600; }
        .badge-online { background-color: #e3f2fd; color: #1565C0; }
        .badge-physical { background-color: #e8f5e9; color: #2e7d32; }
        .empty-state { text-align: center; padding: 100px 20px; color: #999; }
        .empty-state h2 { margin-bottom: 10px; }
        .status-bar { background-color: #1565C0; color: white; padding: 10px 20px; text-align: center; font-size: 0.9em; }
    </style>
</head>
<body>
    <div class="status-bar" id="statusBar">Data loaded from CTX Spend API</div>
    <div class="container">
        <div class="sidebar">
            <div class="sidebar-header">
                <h1>CTX Spend</h1>
                <div>${this.operationMode} - $currentDate</div>
            </div>
            <div id="brandList"></div>
        </div>
        <div class="main-content" id="mainContent">
            <div class="empty-state">
                <h2>Select a Merchant</h2>
                <p>Choose a merchant from the left sidebar to view its locations.</p>
            </div>
        </div>
    </div>
    <script>
        const merchants = [
""")

        var firstMerchant = true
        for ((id, m) in merchants) {
            if (!firstMerchant) writer.write(",\n")
            firstMerchant = false
            writeMerchantEntry(writer, id, m, locations[id]?.size ?: 0)
        }

        writer.write("""
        ];

        class CTXViewer {
            constructor() {
                this.selectedMerchant = null;
                this.statusBar = document.getElementById('statusBar');
                this.brandList = document.getElementById('brandList');
                this.mainContent = document.getElementById('mainContent');
                this.init();
            }

            init() {
                this.renderMerchantList();
                this.updateStatus(`Loaded ${'$'}{merchants.length} merchants with $totalLocations total locations`);
            }

            renderMerchantList() {
                this.brandList.innerHTML = '';
                merchants.forEach(m => {
                    const el = document.createElement('div');
                    el.className = 'brand-item';
                    el.onclick = () => this.selectMerchant(m, el);
                    el.innerHTML = `
                        <img class="brand-logo" src="${'$'}{m.logoUrl}" alt="${'$'}{m.name}" onerror="this.style.display='none'">
                        <div class="brand-name">${'$'}{m.name} (${'$'}{m.locationCount})</div>
                    `;
                    this.brandList.appendChild(el);
                });
            }

            selectMerchant(m, element) {
                document.querySelectorAll('.brand-item').forEach(el => el.classList.remove('active'));
                element.classList.add('active');
                this.selectedMerchant = m;
                this.renderMerchantDetails(m);
            }

            renderMerchantDetails(m) {
                this.mainContent.innerHTML = `
                    <div class="content-header">
                        <div class="brand-title">
                            <img src="${'$'}{m.logoUrl}" alt="${'$'}{m.name}" onerror="this.style.display='none'">
                            ${'$'}{m.name}
                        </div>
                    </div>
                    <div class="info-grid">
                        <div class="attribute"><div class="attribute-label">Merchant ID</div><div class="attribute-value">${'$'}{m.id}</div></div>
                        <div class="attribute"><div class="attribute-label">Enabled</div><div class="attribute-value">${'$'}{m.enabled}</div></div>
                        <div class="attribute"><div class="attribute-label">Type</div><div class="attribute-value">${'$'}{m.type}</div></div>
                        <div class="attribute"><div class="attribute-label">Savings</div><div class="attribute-value">${'$'}{m.savingsPercentage != null ? m.savingsPercentage + ' bps' : 'N/A'}</div></div>
                        <div class="attribute"><div class="attribute-label">Redeem Type</div><div class="attribute-value">${'$'}{m.redeemType || 'N/A'}</div></div>
                        <div class="attribute"><div class="attribute-label">Denominations</div><div class="attribute-value">${'$'}{m.denominationsType || 'N/A'}</div></div>
                        <div class="attribute"><div class="attribute-label">Website</div><div class="attribute-value">${'$'}{m.website ? '<a href="' + m.website + '" target="_blank">' + m.website + '</a>' : 'N/A'}</div></div>
                        <div class="attribute"><div class="attribute-label">Locations</div><div class="attribute-value">${'$'}{m.locationCount}</div></div>
                    </div>
                `;
            }

            updateStatus(message) { this.statusBar.textContent = message; }
        }

        document.addEventListener('DOMContentLoaded', () => { new CTXViewer(); });
    </script>
</body>
</html>""")
    }

    /**
     * Serializes a JSON value with Gson (correctly escaping control characters) and makes it
     * safe to inline inside an HTML <script> block by neutralizing closing-tag sequences such
     * as </script>.
     */
    private fun toJsScriptSafe(value: JsonElement): String {
        return jsonGson.toJson(value).replace("</", "<\\/")
    }

    companion object {
        private val jsonGson = Gson()

        /** The address CTX puts on a record that stands for online redemption. */
        private const val ONLINE_ADDRESS = "online"

        /** CTX's type for a merchant redeemable both in-store and online. */
        private const val ANY_TYPE = "any"

        /** CTX's type for a merchant redeemable only online; it has no storefronts. */
        private const val ONLINE_TYPE = "online"

        /** CTX's effective state: its own "enabled" flag AND the link to our account. */
        private const val STATUS_ENABLED = "enabled"
    }
}
