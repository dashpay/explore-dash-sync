package org.dash.mobile.explore.sync.process

import com.google.gson.annotations.SerializedName
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import okhttp3.OkHttpClient
import okhttp3.logging.HttpLoggingInterceptor
import org.dash.mobile.explore.sync.DataSourceReport
import org.dash.mobile.explore.sync.OperationMode
import org.dash.mobile.explore.sync.notice
import org.dash.mobile.explore.sync.process.data.MerchantData
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.slf4j.LoggerFactory
import retrofit2.Retrofit
import retrofit2.converter.gson.GsonConverterFactory
import retrofit2.http.GET
import retrofit2.http.Header
import retrofit2.http.Query
import java.io.File
import java.io.IOException
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.Locale
import java.util.concurrent.TimeUnit

// Production (Dash mainnet) and staging (Dash testnet), chosen by the sync's operation mode
// the same way CTXSpendDataSource picks its URL.
private const val PRODUCTION_BASE_URL = "https://api.cardsrelay.com/"
private const val TESTNET_BASE_URL = "https://api-staging1.cardsrelay.com/"

// Every CardsRelay request must name its client. The same ids are used on staging and
// production, and CardsRelay shows dcg_android and dcg_ios the same catalogue, so the
// one explore database serves both wallets.
private const val HEADER_CLIENT_ID = "X-Client-Id"
private const val CLIENT_ID = "dcg_android"

// The explore database lists US merchants priced in US dollars. Asking the catalogue for
// just those keeps the download small now that it carries more than one supplier;
// processCatalogue still checks every entry. country=US also returns GLOBAL entries.
private const val CATALOG_COUNTRY = "US"
private const val CATALOG_CURRENCY = "USD"

private const val CONNECT_TIMEOUT_SECONDS = 20L
private const val WRITE_TIMEOUT_SECONDS = 20L
private const val READ_TIMEOUT_SECONDS = 60L

/**
 * Import gift card merchants from the CardsRelay catalogue.
 *
 * CardsRelay has no locations endpoint, so every merchant becomes a single record with no
 * address or position. Its type says where the card can be used, from the catalogue's
 * `channel`: `online`, `physical` or `both`. A card whose channel CardsRelay does not know
 * is `online`, the shape CTX and PiggyCards use for online redemption.
 *
 * The catalogue lists one entry per card product, and a merchant can have several:
 * a fixed and a range listing of the same card, or many fixed products under one name.
 * The explore database holds one provider row per merchant, so [selectProduct] keeps
 * one product per merchant name.
 *
 * Merchants CardsRelay lists as disabled are published too, marked inactive
 * (`active = 0`), so the wallet can show them as unavailable rather than not at all.
 * The merger carries the mark into their gift_card_providers row.
 */
class CardsRelayDataSource(
    slackMessenger: SlackMessenger,
    private val operationMode: OperationMode,
    debugMode: Boolean
) : DataSource<MerchantData>(slackMessenger, debugMode) {
    override val logger = LoggerFactory.getLogger(CardsRelayDataSource::class.java)!!

    /** Names of the merchants this run published, for the new/removed merchant report. */
    val merchantList = hashSetOf<String>()

    /**
     * Ids of the published products CardsRelay says can only be used online, so they are not
     * offered at a merchant's stores. A product with no channel is not one of them.
     */
    val onlineOnlyProducts = hashSetOf<String>()
    private var dataSourceReport: DataSourceReport? = null

    internal val baseUrl: String = when (operationMode) {
        OperationMode.PRODUCTION -> PRODUCTION_BASE_URL
        OperationMode.TESTNET, OperationMode.DEVNET -> TESTNET_BASE_URL
    }

    // Kept for the HTML report: every catalogue entry and what this run did with it.
    private var catalogue = listOf<Endpoint.CatalogEntry>()
    private val outcomes = linkedMapOf<String, String>() // entry id -> outcome

    interface Endpoint {
        data class Delivery(
            val type: String?,
            val minutes: Int?
        )

        /** One card product. Every field is nullable: Gson does not honour Kotlin nullability. */
        data class CatalogEntry(
            val id: String?,
            val name: String?,
            val displayName: String?,
            val mode: String?,
            val preferred: Boolean?,
            @SerializedName("merchantId") val cardsRelayMerchantId: String?,
            val logoUrl: String?,
            val website: String?,
            val countries: List<String>?,
            val currency: String?,
            val channel: String?,
            val enabled: Boolean?,
            val redeemType: String?,
            val denominationsType: String?,
            val savingsPercentage: Int?,
            val delivery: Delivery?
        )

        @GET("catalog")
        suspend fun getCatalog(
            @Header(HEADER_CLIENT_ID) clientId: String,
            @Query("country") country: String,
            @Query("currency") currency: String
        ): List<CatalogEntry>
    }

    private val apiService: Endpoint = baseUrl.let { url ->
        val okHttpClient = OkHttpClient.Builder()
            .connectTimeout(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .writeTimeout(WRITE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .readTimeout(READ_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .also { client ->
                val logging = HttpLoggingInterceptor { message -> println(message) }
                // BODY would print the whole catalogue; headers are enough here.
                logging.level = HttpLoggingInterceptor.Level.HEADERS
                client.addInterceptor(logging)
            }
            .build()

        Retrofit.Builder()
            .baseUrl(url)
            .addConverterFactory(GsonConverterFactory.create())
            .client(okHttpClient)
            .build()
            .create(Endpoint::class.java)
    }

    override fun getRawData(): Flow<MerchantData> = flow {
        merchantList.clear()
        outcomes.clear()

        logger.notice("Importing data from CardsRelay ($baseUrl)")
        // 503 means the catalogue has not loaded yet; withRetry waits and asks again.
        val entries = withRetry("CardsRelay /catalog") {
            apiService.getCatalog(CLIENT_ID, CATALOG_COUNTRY, CATALOG_CURRENCY)
        }
        logger.info("CardsRelay catalogue entries: ${entries.size}")
        processCatalogue(entries).forEach { emit(it) }
    }

    /**
     * Turns catalogue entries into one merchant record per merchant name, and
     * records the report and per-entry outcomes. Separate from [getRawData] so it can be
     * tested without the network.
     */
    internal fun processCatalogue(entries: List<Endpoint.CatalogEntry>): List<MerchantData> {
        merchantList.clear()
        onlineOnlyProducts.clear()
        outcomes.clear()
        catalogue = entries

        // Disabled merchant names by match key, so a merchant with any enabled product
        // can be left out of the disabled list below.
        val disabled = sortedMapOf<String, String>()
        // Enabled and disabled entries, keyed the way the merger matches names (see
        // MerchantNameNormalizer.matchKey). Grouping on anything finer would let two
        // listings of one merchant through, and the merger would then keep the second.
        val listed = arrayListOf<Pair<String, Endpoint.CatalogEntry>>()
        catalogue.forEach { entry ->
            val id = entry.id.orEmpty()
            val rawName = entry.name
            if (id.isEmpty() || rawName.isNullOrBlank()) {
                outcomes[id] = "invalid"
                return@forEach
            }
            val key = MerchantNameNormalizer.matchKey(rawName)
            when {
                !entry.currency.equals(USD, ignoreCase = true) -> outcomes[id] = "not USD"
                !isAvailableInUS(entry) -> outcomes[id] = "not available in the US"
                // Never guessed: 0 would be published as a real offer, and a missing
                // denominations type breaks gift_card_providers, where it is NOT NULL.
                entry.savingsPercentage == null -> outcomes[id] = "$INCOMPLETE: no savings"
                entry.denominationsType.isNullOrBlank() -> outcomes[id] = "$INCOMPLETE: no denominations type"
                entry.enabled != true -> {
                    outcomes[id] = "disabled"
                    disabled.putIfAbsent(key, MerchantNameNormalizer.normalizeName(rawName))
                    listed.add(key to entry)
                }
                else -> listed.add(key to entry)
            }
        }

        val incomplete = outcomes.filterValues { it.startsWith(INCOMPLETE) }
        if (incomplete.isNotEmpty()) {
            logger.warn("CardsRelay: skipped ${incomplete.size} incomplete products: $incomplete")
        }
        // An empty catalogue, or one with nothing usable, means the API changed or is broken,
        // not that CardsRelay has nothing to sell (disabled merchants are listed too), so fail
        // and let the sync publish the last good data.
        check(listed.isNotEmpty()) { "none of the ${catalogue.size} CardsRelay catalogue entries can be published" }

        val unknownChannels = listed.mapNotNull { it.second.channel }.filter { channelOf(it) == null }.toSet()
        if (unknownChannels.isNotEmpty()) {
            logger.warn("CardsRelay: unknown channels $unknownChannels, treated as not given")
        }

        val negativeDiscounts = arrayListOf<String>()
        val channels = sortedMapOf<String, Int>()
        val merchants = arrayListOf<MerchantData>()
        listed.groupBy({ it.first }, { it.second })
            .forEach { (key, merchantProducts) ->
                // A disabled product is only published when its merchant has no enabled one.
                val enabled = merchantProducts.filter { it.enabled == true }
                val products = enabled.ifEmpty { merchantProducts }
                val chosen = selectProduct(products)
                // Grouped entries can differ in case or apostrophes; publish the chosen one's.
                val name = MerchantNameNormalizer.normalizeName(chosen.name.orEmpty())
                if (enabled.isNotEmpty()) {
                    disabled.remove(key)
                }
                products.forEach {
                    outcomes[it.id.orEmpty()] = when {
                        it !== chosen -> "collapsed into ${chosen.id}"
                        it.enabled == true -> "published"
                        else -> "published as inactive (disabled)"
                    }
                }
                if (products.size > 1) {
                    logger.info(
                        "CardsRelay $name: ${products.size} products, publishing ${chosen.id} (${chosen.mode})"
                    )
                }
                val merchantData = convert(name, chosen)
                if (merchantData.active == true && (merchantData.savingsPercentage ?: 0) < 0) {
                    negativeDiscounts.add(name)
                }
                val channel = channelOf(chosen.channel)
                channels.merge(channel ?: CHANNEL_NOT_GIVEN, 1, Int::plus)
                if (channel == CHANNEL_ONLINE) {
                    onlineOnlyProducts.add(chosen.id.orEmpty())
                }
                merchantList.add(name)
                merchants.add(merchantData)
            }

        logger.info(
            "CardsRelay: ${merchantList.size} merchants published, ${disabled.size} disabled," +
                " ${outcomes.values.count { it.startsWith("collapsed") }} products collapsed"
        )
        dataSourceReport = DataSourceReport(
            SOURCE,
            merchantList.size,
            merchantList.size,
            disabledMerchants = disabled.values.sorted(),
            negativeDiscounts = negativeDiscounts,
            channels = channels
        )
        return merchants
    }

    /** The catalogue's `channel` when it is one we know, or null when it is missing or new. */
    private fun channelOf(value: String?): String? =
        value?.trim()?.lowercase(Locale.US)?.takeIf { it in MERCHANT_TYPES }

    private fun isAvailableInUS(entry: Endpoint.CatalogEntry): Boolean {
        val countries = entry.countries ?: return false
        return countries.any { it.equals("US", ignoreCase = true) || it.equals("GLOBAL", ignoreCase = true) }
    }

    /**
     * Picks the one product of a merchant that the explore database will point at.
     *
     * A card sold both ways has a `{productId}-fixed` and a `{productId}-range` listing.
     * As agreed with CardsRelay (26 Nov 2026), the faster delivery wins, then range;
     * `preferred` is only a label and is not used. Among unrelated products of one
     * merchant, the best saving wins, so the discount the wallet advertises is one it
     * can actually sell. The id breaks ties so the choice is stable from one sync to
     * the next.
     */
    private fun selectProduct(products: List<Endpoint.CatalogEntry>): Endpoint.CatalogEntry {
        val oneListingPerCard = products.groupBy { productId(it) }.values.map { listings ->
            listings.sortedWith(
                compareBy<Endpoint.CatalogEntry> { deliveryMinutes(it) }
                    .thenBy { if (it.mode.equals(RANGE, ignoreCase = true)) 0 else 1 }
                    .thenBy { it.id }
            ).first()
        }
        return oneListingPerCard.sortedWith(
            compareByDescending<Endpoint.CatalogEntry> { it.savingsPercentage ?: Int.MIN_VALUE }
                .thenBy { it.id }
        ).first()
    }

    private fun productId(entry: Endpoint.CatalogEntry): String =
        entry.id.orEmpty().removeSuffix("-$FIXED").removeSuffix("-$RANGE")

    /** Minutes until the card is issued: instant is 0, and an unknown delay sorts last. */
    private fun deliveryMinutes(entry: Endpoint.CatalogEntry): Int {
        val delivery = entry.delivery ?: return Int.MAX_VALUE
        return when {
            delivery.type.equals(INSTANT, ignoreCase = true) -> 0
            else -> delivery.minutes ?: Int.MAX_VALUE
        }
    }

    private fun convert(name: String, entry: Endpoint.CatalogEntry): MerchantData {
        val merchantType = MERCHANT_TYPES[channelOf(entry.channel)] ?: ONLINE_TYPE
        return MerchantData().apply {
            deeplink = null
            paymentMethod = "gift card"
            // The merger copies this field into gift_card_providers.sourceId, which is
            // the id the wallet orders with, so it must be the product id, not
            // CardsRelay's merchant UUID.
            merchantId = entry.id
            active = entry.enabled == true
            this.name = name
            // Wallets show the address of any merchant that is not online, and there is none.
            address1 = if (merchantType == ONLINE_TYPE) ONLINE_ADDRESS else ""
            address2 = null
            address3 = null
            latitude = null
            longitude = null
            website = entry.website
            phone = null
            territory = ""
            city = null
            source = SOURCE
            sourceId = entry.id
            logoLocation = entry.logoUrl
            coverImage = null
            type = merchantType
            redeemType = entry.redeemType
            // Already signed basis points net of fees, the unit the database uses.
            savingsPercentage = entry.savingsPercentage
            denominationsType = when (entry.denominationsType) {
                RANGE -> MIN_MAX
                else -> entry.denominationsType
            }
        }
    }

    fun getReport(): DataSourceReport {
        return dataSourceReport ?: throw IllegalStateException("Report not yet generated. Call getRawData() first.")
    }

    override fun generateHtmlFile(): String? {
        if (catalogue.isEmpty()) {
            logger.warn("No CardsRelay catalogue available for HTML generation")
            return null
        }

        val currentDate = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"))
        val filename = "cardsrelay-$operationMode-$currentDate.html"
        logger.info("Generating HTML file: $filename")

        return try {
            File(filename).writeText(htmlContent(currentDate))
            filename
        } catch (ex: IOException) {
            logger.error("Failed to write HTML file: ${ex.message}", ex)
            null
        }
    }

    private fun htmlContent(currentDate: String): String {
        val rows = catalogue.sortedWith(compareBy({ it.name }, { it.id })).joinToString("\n") { entry ->
            val cells = listOf(
                entry.name,
                entry.displayName,
                entry.id,
                entry.mode,
                entry.preferred?.toString(),
                entry.enabled?.toString(),
                entry.redeemType,
                entry.channel,
                entry.savingsPercentage?.let { String.format(Locale.US, "%.2f%%", it / 100.0) },
                entry.countries?.joinToString(", "),
                outcomes[entry.id] ?: ""
            )
            "<tr>" + cells.joinToString("") { "<td>${escapeHtml(it ?: "")}</td>" } + "</tr>"
        }
        val published = outcomes.values.count { it == "published" }
        return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>CardsRelay $operationMode - $currentDate</title>
<style>
body { font-family: -apple-system, 'Segoe UI', sans-serif; margin: 16px; color: #222; }
table { border-collapse: collapse; font-size: 13px; width: 100%; }
th, td { border-bottom: 1px solid #ddd; padding: 6px 8px; text-align: left; vertical-align: top; }
th { background: #f4f4f4; position: sticky; top: 0; }
</style>
</head>
<body>
<h1>CardsRelay $operationMode - $currentDate</h1>
<p>${catalogue.size} catalogue entries, $published published.</p>
<table>
<thead><tr><th>Name</th><th>Display name</th><th>Id</th><th>Mode</th><th>Preferred</th><th>Enabled</th><th>Redeem type</th><th>Channel</th><th>Savings</th><th>Countries</th><th>Outcome</th></tr></thead>
<tbody>
$rows
</tbody>
</table>
</body>
</html>
"""
    }

    private fun escapeHtml(value: String) = value
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace("\"", "&quot;")

    companion object {
        /** The provider name written to the database; the wallet matches on it. */
        const val SOURCE = "CardsRelay"

        private const val USD = "USD"
        private const val ONLINE_ADDRESS = "online"
        private const val ONLINE_TYPE = "online"

        /** Report label for merchants whose card has no channel. */
        private const val CHANNEL_NOT_GIVEN = "not given"
        private const val CHANNEL_ONLINE = "online"

        /** The database's merchant type for each catalogue channel; both wallets know all three. */
        private val MERCHANT_TYPES = mapOf(
            CHANNEL_ONLINE to ONLINE_TYPE,
            "in_store" to "physical",
            "both" to "both"
        )
        private const val RANGE = "range"
        private const val FIXED = "fixed"
        private const val INSTANT = "instant"

        /** Outcome of a product left out because CardsRelay sent no value for a field the database needs. */
        private const val INCOMPLETE = "incomplete"

        /** The database's name for a range card, shared with CTX and PiggyCards. */
        private const val MIN_MAX = "min-max"
    }
}
