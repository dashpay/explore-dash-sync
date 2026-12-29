package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.process.MerchantNameNormalizer
import org.dash.mobile.explore.sync.process.data.MerchantData
import org.dash.mobile.explore.sync.process.data.GiftCardProvider
import org.dash.mobile.explore.sync.utils.CSVExporter.saveMerchantDataToCsv
import org.slf4j.LoggerFactory
import java.util.Locale
import kotlin.math.*

data class CombinedResult(
    val merchants: List<MerchantData>,
    val giftCardProviders: Collection<GiftCardProvider>,
    val matchInfo: List<MerchantLocationMerger.MatchInfo>,
    /** Merchants [MerchantLocationMerger.addProviderWithoutLocations] left out. */
    val notOfferedAtStores: List<String> = emptyList()
)

class MerchantLocationMerger(private val debug: Boolean) {
    private val logger = LoggerFactory.getLogger(MerchantLocationMerger::class.java)!!

    companion object {
        private const val ONLINE_TYPE = "online"
        private const val PHYSICAL_TYPE = "physical"
        private const val BOTH_TYPE = "both"
        private val TYPES_WITHOUT_LOCATION = setOf(ONLINE_TYPE, PHYSICAL_TYPE, BOTH_TYPE)
        private const val UNKNOWN_TERRITORY = "Unknown"
        private val NOT_ALPHANUMERIC = Regex("[^\\p{L}\\p{N}]+")

        // "4719", "9165-D", "58A" and Hawaii's "91-3575", but not "6th" of "6th Ave"
        private val STREET_NUMBER = Regex("^\\s*(\\d+(?:-\\d+)?)[A-Za-z]?\\b")
    }

    data class CoordinateMatch(
        val piggyIndex: Int,
        val ctxIndex: Int,
        val distanceMiles: Double,
        val matchType: String,
        val coordinatePrecision: Int
    )

    data class MatchInfo(
        val piggyIndex: Int,
        val ctxIndex: Int,
        val distanceMiles: Double,
        val nameSimilarity: Double,
        val addressSimilarity: Double,
        val confidence: Double,
        val reasons: String,
        val cityMatch: Boolean,
        val stateMatch: Boolean,
        val geographicWarning: String
    )

    data class MatchingParameters(
        val maxDistance: Double = 0.5,
        val minNameSimilarity: Double = 0.9,
        val minConfidence: Double = 0.7,
        val includeAddress: Boolean = true,
        val showAllMatches: Boolean = false,
        val coordinatePrecision: Int = 4,
        val ignoreState: Boolean = false,
        val ignoreCity: Boolean = false,
        val ignoreZip: Boolean = false,
        val ignoreName: Boolean = false
    )

    fun combineMerchants(
        lists: List<List<MerchantData>>,
        matchingParameters: MatchingParameters = MatchingParameters(
            maxDistance = 0.2,
            minNameSimilarity = 0.9,
            minConfidence = 0.80,
            includeAddress = true,
            showAllMatches = true,
            coordinatePrecision = 4,
            ignoreState = true,
            ignoreCity = true,
            ignoreZip = true,
            ignoreName = false
        )
    ): CombinedResult {
        if (lists.isEmpty()) return CombinedResult(emptyList(), emptyList(), emptyList())
        val merchantProviderMap = mutableMapOf<String, GiftCardProvider>() // Key: merchantId_provider
        
        if (lists.size == 1) {
            lists.first().forEach {
                addGiftcardProvider(it, it.merchantId!!, merchantProviderMap)
            }
            return CombinedResult(lists.first(), merchantProviderMap.values, emptyList())
        }

        val matched = findMatchesAdvanced(
            lists[1],
            lists[0],
            matchingParameters
        )

        val resultsNew = arrayListOf<MerchantData>()
        matched.forEach { match ->
            val ctxData = lists[0][match.ctxIndex]
            val piggyCardsData = lists[1][match.piggyIndex]
            val maxSavings = bestSavings(ctxData, piggyCardsData)
            val mergedData = ctxData.copy(
                merchantId = ctxData.merchantId,
                savingsPercentage = maxSavings,
                plusCode = "merged"
            )
            
            MerchantNameNormalizer.add(mergedData.name, mergedData.logoLocation, ctxData.merchantId)
            
            // Add GiftCardProvider entries for both CTX and PiggyCards
            addGiftcardProvider(ctxData, ctxData.merchantId!!, merchantProviderMap)
            addGiftcardProvider(
                piggyCardsData.copy(merchantId = ctxData.merchantId),
                piggyCardsData.merchantId!!,
                merchantProviderMap
            )

            resultsNew.add(mergedData)
        }
        
        logger.info("matched items: {}", matched.size)
        logger.info("Merchants with duplicates between CTX and PiggyCards")
        resultsNew.map { it.name }.toSet().forEach {
            logger.info("  $it")
        }
        logger.info("Merchants with duplicates between CTX and PiggyCards from matches")
        matched.map { lists[0][it.ctxIndex].name }.toSet().forEach {
            logger.info("  $it")
        }
        if (debug) {
            saveMerchantDataToCsv(resultsNew, "dashspend-matched.csv")
        }
        val matchedCtxIndices = matched.mapTo(HashSet()) { it.ctxIndex }
        val matchedPiggyIndices = matched.mapTo(HashSet()) { it.piggyIndex }
        lists[0].forEachIndexed { index, ctxItem ->
            if (index !in matchedCtxIndices) {
                MerchantNameNormalizer.add(ctxItem.name, ctxItem.logoLocation, ctxItem.merchantId)
                val newItem = ctxItem.copy(
                    merchantId = MerchantNameNormalizer.getUniqueId(ctxItem.name!!),
                    name = MerchantNameNormalizer.getNormalizedName(ctxItem.name),
                    logoLocation = MerchantNameNormalizer.getLogo(ctxItem.name)
                )
                resultsNew.add(newItem)
                addGiftcardProvider(newItem, ctxItem.merchantId!!, merchantProviderMap)
            }
        }

        lists[1].forEachIndexed { index, piggyCardsItem ->
            if (index !in matchedPiggyIndices) {
                MerchantNameNormalizer.add(piggyCardsItem.name, piggyCardsItem.logoLocation, null)
                val newItem: MerchantData = piggyCardsItem.copy(
                    name = MerchantNameNormalizer.getNormalizedName(piggyCardsItem.name),
                    merchantId = MerchantNameNormalizer.getUniqueId(piggyCardsItem.name!!),
                    logoLocation = MerchantNameNormalizer.getLogo(piggyCardsItem.name)
                )
                if (piggyCardsItem.type == "online") {
                    val existingOnlineItem = resultsNew.find {
                        it.name == MerchantNameNormalizer.getNormalizedName(piggyCardsItem.name) &&
                        it.type == "online"
                    }
                    if (existingOnlineItem != null) {
                        // Update existing online merchant with max savings
                        val maxSavings = bestSavings(existingOnlineItem, piggyCardsItem)
                        resultsNew.remove(existingOnlineItem)
                        resultsNew.add(existingOnlineItem.copy(
                            name = MerchantNameNormalizer.getNormalizedName(piggyCardsItem.name),
                            merchantId = MerchantNameNormalizer.getUniqueId(piggyCardsItem.name!!),
                            logoLocation = MerchantNameNormalizer.getLogo(piggyCardsItem.name),
                            savingsPercentage = maxSavings
                        ))
                        // Add PiggyCards provider entry with the same merchantId
                        addGiftcardProvider(
                            newItem.copy(merchantId = existingOnlineItem.merchantId),
                            piggyCardsItem.merchantId!!,
                            merchantProviderMap
                        )
                    } else {
                        resultsNew.add(newItem)
                        addGiftcardProvider(newItem, piggyCardsItem.merchantId!!, merchantProviderMap)
                    }
                } else {
                    resultsNew.add(newItem)
                    addGiftcardProvider(newItem, piggyCardsItem.merchantId!!, merchantProviderMap)
                }
            }
        }
        
        var count = 0
        lists.forEach { count += it.size }
        logger.info("combining {} -> {}", count,  resultsNew.size)
        if (debug) {
            saveMerchantDataToCsv(resultsNew, "dashspend.csv")
        }
        val deduped = collapseDuplicateLocations(resultsNew)
        logger.info("deduped count: {} vs original count: {}", deduped.size, resultsNew.size)
        return CombinedResult(deduped, merchantProviderMap.values, matched)
    }

    /**
     * Collapses repeats of one store: same merchant, same normalized name, same type,
     * the same coordinates to 4 decimal places (about 11 m) and no sign in the addresses
     * that they are different stores (see [isSameStore]). Online records carry no
     * coordinates, so a merchant keeps one.
     *
     * These come from the sources themselves (CTX /locations returns some location ids
     * more than once, and lists some storefronts under two ids; PiggyCards repeats some
     * storefronts) and from CTX and PiggyCards records for one storefront that the
     * matcher missed, usually because the CTX record has no street address.
     *
     * The first record of each store is kept, so a matched ("merged") record wins over
     * a repeat of its CTX record. See [absorbDuplicate] for what it takes from the rest.
     *
     * Gift card providers are untouched: they are keyed by merchantId and built from
     * every record, and since merchantId is part of the key, every merchantId still
     * has at least one record.
     */
    internal fun collapseDuplicateLocations(merchants: List<MerchantData>): List<MerchantData> {
        val kept = ArrayList<MerchantData>(merchants.size)
        // Positions in kept of the stores at each place; nearly always just one.
        val storesByPlace = hashMapOf<String, MutableList<Int>>()
        val droppedBySource = sortedMapOf<String, Int>()
        merchants.forEach { merchant ->
            val stores = storesByPlace.getOrPut(locationKey(merchant)) { ArrayList(1) }
            val index = stores.firstOrNull { isSameStore(kept[it], merchant) }
            if (index == null) {
                stores.add(kept.size)
                kept.add(merchant)
            } else {
                kept[index] = absorbDuplicate(kept[index], merchant)
                val source = merchant.source ?: "unknown"
                droppedBySource[source] = (droppedBySource[source] ?: 0) + 1
            }
        }
        if (droppedBySource.isNotEmpty()) {
            logger.info("collapsed duplicate locations, dropped by source: {}", droppedBySource)
        }
        val sharedPlaces = storesByPlace.values.filter { it.size > 1 }
        if (sharedPlaces.isNotEmpty()) {
            logger.info(
                "kept {} separate stores that share coordinates at {} places",
                sharedPlaces.sumOf { it.size }, sharedPlaces.size
            )
        }
        return kept
    }

    private fun locationKey(merchant: MerchantData): String {
        val name = MerchantNameNormalizer.getNormalizedName(merchant.name) ?: ""
        val lat = merchant.latitude?.let { "%.4f".format(Locale.US, it) } ?: "null"
        val lon = merchant.longitude?.let { "%.4f".format(Locale.US, it) } ?: "null"
        return "${merchant.merchantId}|$name|$lat|$lon|${merchant.type}"
    }

    /**
     * Whether two records with the same [locationKey] are one store. The coordinates are
     * not proof: sources give the stores of a mall, neighbouring stores of one brand, or
     * a whole city the same point, and 0,0 when they have none. Stores are kept apart
     * when in doubt, since an extra pin is better than a missing store:
     *
     *  - without a real position, only the same address and city is the same store;
     *  - two street numbers must be equal. The rest of the street is not compared, as it
     *    is spelled in many ways ("N Main St" and "North Main Street");
     *  - otherwise two different addresses from one source are two stores ("Terminal C,
     *    Space 86" and "Terminal C, Space B-50"), but from two sources they are one
     *    ("The Home Depot #6302" and "4555 Overseas Highway").
     */
    private fun isSameStore(kept: MerchantData, other: MerchantData): Boolean {
        if (kept.type == ONLINE_TYPE) return true

        val address = comparableText(kept.address1)
        val otherAddress = comparableText(other.address1)
        if (!hasPosition(kept) || !hasPosition(other)) {
            return address == otherAddress && comparableText(kept.city) == comparableText(other.city)
        }
        if (address.isEmpty() || otherAddress.isEmpty() || address == otherAddress) return true

        val number = streetNumber(kept.address1)
        val otherNumber = streetNumber(other.address1)
        return if (number != null && otherNumber != null) {
            number == otherNumber
        } else {
            kept.source != other.source
        }
    }

    private fun hasPosition(merchant: MerchantData): Boolean {
        val latitude = merchant.latitude ?: return false
        val longitude = merchant.longitude ?: return false
        return latitude != 0.0 || longitude != 0.0
    }

    private fun comparableText(text: String?): String =
        text.orEmpty().lowercase(Locale.US).replace(NOT_ALPHANUMERIC, " ").trim()

    private fun streetNumber(address: String?): String? =
        STREET_NUMBER.find(address.orEmpty())?.groupValues?.get(1)

    /**
     * [kept] with what a repeat of it, [duplicate], knows better: the best savings among
     * the active records, and a street address when [kept] has none. A store that either
     * record can sell stays active.
     */
    private fun absorbDuplicate(kept: MerchantData, duplicate: MerchantData): MerchantData {
        val result = kept.copy(
            active = if (duplicate.active == true) true else kept.active,
            savingsPercentage = bestSavings(kept, duplicate)
        )
        val takeAddress = streetNumber(kept.address1) == null && streetNumber(duplicate.address1) != null ||
            kept.address1.isNullOrBlank() && !duplicate.address1.isNullOrBlank()
        if (!takeAddress) return result

        // A record without a known state was not parsed properly, so its city is not
        // reliable either ("Ste B-1").
        val takeCity = !duplicate.territory.isNullOrBlank() && duplicate.territory != UNKNOWN_TERRITORY
        return result.copy(
            address1 = duplicate.address1,
            address2 = duplicate.address2,
            address3 = duplicate.address3,
            address4 = duplicate.address4,
            city = duplicate.city?.takeIf { takeCity && it.isNotBlank() } ?: kept.city,
            territory = if (takeCity) duplicate.territory else kept.territory,
            phone = kept.phone?.takeUnless { it.isBlank() } ?: duplicate.phone
        )
    }

    /**
     * Adds a provider that has no store locations, such as CardsRelay, to an
     * already-combined result. With no storefronts there is nothing to match by
     * location, so each record joins by name:
     *
     *  - If [base] has a listing without a location for the same normalized name, the
     *    provider is attached to that merchant and the listing keeps the better of the two
     *    savings. Its type stays as it is, because it describes the other providers' cards too.
     *  - If [base] has the merchant only as storefronts, the provider is attached to them.
     *    Unless the card is for stores only, the merchant also gets an online listing.
     *  - Otherwise the record is added as a new merchant, with its own type. Unless it is
     *    online, its position is NULL in the explore database: it has stores, but nobody
     *    says where.
     *
     * Ids come from [MerchantNameNormalizer], so every record of a merchant shares one and a
     * provider is offered at all of them. A record in [onlineOnlyProducts] cannot be used at
     * stores, so it is left out when the merchant has any, and named in
     * [CombinedResult.notOfferedAtStores].
     *
     * [base] is not modified: the sync publishes it unchanged in database versions
     * whose wallets do not know this provider.
     */
    fun addProviderWithoutLocations(
        base: CombinedResult,
        records: List<MerchantData>,
        onlineOnlyProducts: Set<String> = emptySet()
    ): CombinedResult {
        val merchants = ArrayList(base.merchants)
        val providers = linkedMapOf<String, GiftCardProvider>()
        base.giftCardProviders.forEach { providers["${it.merchantId}_${it.provider}"] = it }

        // Built once: base holds over 100k records.
        val listingIndex = hashMapOf<String, Int>() // name -> listing without a location
        val withStores = hashSetOf<String>() // ids of merchants with storefronts
        merchants.forEachIndexed { index, merchant ->
            val name = merchant.name
            if (merchant.type == PHYSICAL_TYPE) {
                merchant.merchantId?.let { withStores.add(it) }
            } else if (merchant.type == ONLINE_TYPE && name != null) {
                listingIndex.putIfAbsent(name, index)
            }
        }

        var attached = 0
        val notOfferedAtStores = arrayListOf<String>()
        records.forEach { item ->
            val sourceMerchantId = item.merchantId
            val itemName = item.name
            if (item.type !in TYPES_WITHOUT_LOCATION || itemName == null || sourceMerchantId == null) {
                logger.warn("skipping incomplete record: {} ({}) from {}", itemName, item.type, item.source)
                return@forEach
            }
            MerchantNameNormalizer.add(itemName, item.logoLocation, null)
            val normalizedName = MerchantNameNormalizer.getNormalizedName(itemName) ?: itemName

            val existingIndex = listingIndex[normalizedName]
            val merchantId = existingIndex?.let { merchants[it].merchantId }
                ?: MerchantNameNormalizer.getUniqueId(itemName)
            val hasStores = merchantId in withStores
            if (hasStores && sourceMerchantId in onlineOnlyProducts) {
                notOfferedAtStores.add(normalizedName)
                return@forEach
            }
            addGiftcardProvider(item.copy(merchantId = merchantId), sourceMerchantId, providers)

            if (existingIndex != null) {
                val existing = merchants[existingIndex]
                merchants[existingIndex] = existing.copy(savingsPercentage = bestSavings(existing, item))
                attached++
            } else if (hasStores && item.type == PHYSICAL_TYPE) {
                attached++
            } else {
                // Its stores are listed already, so this is only its online side.
                val type = if (hasStores) ONLINE_TYPE else item.type
                listingIndex[normalizedName] = merchants.size
                merchants.add(
                    item.copy(
                        merchantId = merchantId,
                        name = normalizedName,
                        logoLocation = MerchantNameNormalizer.getLogo(itemName),
                        type = type,
                        address1 = if (hasStores) ONLINE_TYPE else item.address1,
                        nullPosition = type != ONLINE_TYPE
                    )
                )
            }
        }
        if (notOfferedAtStores.isNotEmpty()) {
            logger.warn("left out, online-only card but the merchant has stores: $notOfferedAtStores")
        }
        logger.info(
            "provider without locations: {} records, {} joined existing merchants, {} added",
            records.size, attached, merchants.size - base.merchants.size
        )
        return CombinedResult(merchants, providers.values.toList(), base.matchInfo, notOfferedAtStores)
    }

    /**
     * Marks the online listing of a merchant that [provider] says is used in stores too as
     * "both", when no provider gives us any of its stores. Its position becomes NULL, as in
     * [addProviderWithoutLocations]. A merchant with stores keeps its online listing: the
     * stores already show that it can be used there.
     *
     * [productIds] are the provider's own ids. [base] is not modified. Call this last:
     * [addProviderWithoutLocations] only joins listings that are still online.
     */
    fun markUsedInStores(base: CombinedResult, provider: String, productIds: Set<String>): CombinedResult {
        val usedInStores = base.giftCardProviders
            .filter { it.provider == provider && it.sourceId in productIds }
            .mapNotNullTo(hashSetOf()) { it.merchantId }
        base.merchants.forEach { if (it.type == PHYSICAL_TYPE) usedInStores.remove(it.merchantId) }

        val marked = arrayListOf<String?>()
        val merchants = base.merchants.map { merchant ->
            if (merchant.type == ONLINE_TYPE && merchant.merchantId in usedInStores) {
                marked.add(merchant.name)
                merchant.copy(type = BOTH_TYPE, address1 = "", nullPosition = true)
            } else {
                merchant
            }
        }
        logger.info("$provider merchants also used in stores we have no locations of: ${marked.size} $marked")
        return base.copy(merchants = merchants)
    }

    /**
     * The highest discount among [records] that are active. A disabled provider cannot
     * sell, so its discount is never the merchant's. When none is active, the first
     * record keeps its own discount.
     */
    private fun bestSavings(vararg records: MerchantData): Int =
        records.filter { it.active != false }.maxOfOrNull { it.savingsPercentage ?: 0 }
            ?: records.first().savingsPercentage ?: 0

    private fun addGiftcardProvider(
        merchant: MerchantData,
        merchantId: String,
        merchantProviderMap: MutableMap<String, GiftCardProvider>
    ) {
        if (merchant.merchantId == null || merchant.source == null) return
        
        val providerKey = "${merchant.merchantId}_${merchant.source}"
        
        val merchantInfo = GiftCardProvider(
            merchantId = merchant.merchantId,
            active = merchant.active,
            provider = merchant.source,
            sourceId = merchantId,
            redeemType = merchant.redeemType,
            savingsPercentage = merchant.savingsPercentage,
            denominationsType = merchant.denominationsType
        )
        merchantProviderMap[providerKey] = merchantInfo
    }

    private fun createOnlineKey(merchant: MerchantData): String {
        return merchant.name ?: "no_name"
    }

    private fun createLocationKey(latitude: Double?, longitude: Double?): String {
        if (latitude == null || longitude == null) {
            return "null_coords_${System.identityHashCode(latitude)}_${System.identityHashCode(longitude)}"
        }
        
        val roundedLat = "%.4f".format(latitude)
        val roundedLng = "%.4f".format(longitude)
        
        return "${roundedLat}_${roundedLng}"
    }

    private fun calculateConfidenceScoreNew(
        distance: Double,
        nameSim: Double,
        streetAddrSim: Double,
        piggyRow: MerchantData,
        ctxRow: MerchantData,
        ignoreName: Boolean = false,
        ignoreCity: Boolean = false,
        ignoreState: Boolean = false,
        ignoreZip: Boolean = false
    ): Double {
        val coordinateScore = when {
            distance <= 0.01 -> 1.0    // ~50 feet
            distance <= 0.03 -> 0.95   // ~150 feet
            distance <= 0.05 -> 0.85   // ~250 feet
            distance <= 0.1 -> 0.7     // ~500 feet
            distance <= 0.2 -> 0.5     // ~1000 feet
            distance <= 0.5 -> 0.3     // ~2500 feet
            else -> 0.1
        }

        val nameScore = if (ignoreName) 1.0 else nameSim
        
        val streetScore = if ((ignoreCity || ignoreState || ignoreZip) && streetAddrSim > 0) {
            streetAddrSim
        } else {
            0.0
        }

        val cityMatch = if (ignoreCity) true else citiesMatch(piggyRow.city, ctxRow.city)
        val stateMatch = if (ignoreState) true else statesMatch(piggyRow.territory, ctxRow.territory)
        val zipMatch = if (ignoreZip) true else zipCodesMatch(piggyRow.address1, ctxRow.address1)

        val confidence = if (ignoreName) {
            if (ignoreCity || ignoreState || ignoreZip) {
                coordinateScore * 0.7 + streetScore * 0.3
            } else {
                coordinateScore
            }
        } else {
            if (ignoreCity || ignoreState || ignoreZip) {
                coordinateScore * 0.5 + nameScore * 0.3 + streetScore * 0.2
            } else {
                coordinateScore * 0.6 + nameScore * 0.4
            }
        }

        var geoBonus = 0.0
        if (!ignoreCity && cityMatch) geoBonus += 0.05
        if (!ignoreState && stateMatch) geoBonus += 0.05
        if (!ignoreZip && zipMatch) geoBonus += 0.02

        var finalConfidence = minOf(confidence + geoBonus, 1.0)

        if (coordinateScore < 0.5) {
            finalConfidence = minOf(finalConfidence, 0.4)
        } else if (coordinateScore < 0.7) {
            finalConfidence = minOf(finalConfidence, 0.6)
        }

        return finalConfidence
    }

    private fun coordinatePriorityMatching(
        piggyData: List<MerchantData>,
        ctxData: List<MerchantData>,
        coordinatePrecision: Int,
        maxDistanceMiles: Double = 0.5,
        ignoreName: Boolean,
        nameSimularity: Double
    ): List<CoordinateMatch> {
        val coordinateMatches = mutableListOf<CoordinateMatch>()

        val ctxCoordLookup = mutableMapOf<Pair<Double, Double>, MutableList<Int>>()
        
        ctxData.forEachIndexed { index, row ->
            val truncatedLat = truncateCoordinate(row.latitude, coordinatePrecision)
            val truncatedLon = truncateCoordinate(row.longitude, coordinatePrecision)
            
            if (truncatedLat != null && truncatedLon != null) {
                val coordKey = Pair(truncatedLat, truncatedLon)
                ctxCoordLookup.getOrPut(coordKey) { mutableListOf() }.add(index)
            }
        }

        piggyData.forEachIndexed { piggyIndex, piggyRow ->
            val truncatedLat = truncateCoordinate(piggyRow.latitude, coordinatePrecision)
            val truncatedLon = truncateCoordinate(piggyRow.longitude, coordinatePrecision)
            
            if (truncatedLat != null && truncatedLon != null) {
                val coordKey = Pair(truncatedLat, truncatedLon)
                ctxCoordLookup[coordKey]?.forEach { ctxIndex ->
                    val ctxRow = ctxData[ctxIndex]
                    
                    val distance = haversineDistance(
                        piggyRow.latitude ?: 0.0,
                        piggyRow.longitude ?: 0.0,
                        ctxRow.latitude ?: 0.0,
                        ctxRow.longitude ?: 0.0
                    )

                    val thisNameSimilarity = advancedNameSimilarity(ctxRow.name, piggyRow.name)
                    val meetsNameRequirements = if (!ignoreName) thisNameSimilarity >= nameSimularity else true

                    if (distance <= maxDistanceMiles && meetsNameRequirements) {
                        coordinateMatches.add(
                            CoordinateMatch(
                                piggyIndex = piggyIndex,
                                ctxIndex = ctxIndex,
                                distanceMiles = distance,
                                matchType = "COORDINATE_EXACT",
                                coordinatePrecision = coordinatePrecision
                            )
                        )
                    }
                }
            }
        }

        return coordinateMatches
    }

    private fun streetAddressSimilarity(addr1: String?, addr2: String?): Double {
        if (addr1.isNullOrBlank() || addr2.isNullOrBlank()) return 0.0

        fun extractStreetAddress(address: String): String {
            var addr = address.trim()
            
            if (addr.contains(",")) {
                val parts = addr.split(",").toMutableList()
                
                val lastPart = parts.last().trim()
                if (lastPart.replace("-", "").all { it.isDigit() } && 
                    (lastPart.length == 5 || lastPart.length == 10)) {
                    parts.removeAt(parts.size - 1)
                }
                
                if (parts.isNotEmpty()) {
                    val secondLast = parts.last().trim()
                    if (secondLast.length == 2 && secondLast.all { it.isLetter() }) {
                        parts.removeAt(parts.size - 1)
                    }
                }
                
                addr = parts.joinToString(",")
            }
            
            return addr.split(",")[0].trim()
        }

        val street1 = extractStreetAddress(addr1)
        val street2 = extractStreetAddress(addr2)

        if (street1.isBlank() || street2.isBlank()) return 0.0

        val normalized1 = street1.lowercase().replace(Regex("[^\\w\\s]"), " ")
            .replace(Regex("\\s+"), " ").trim()
        val normalized2 = street2.lowercase().replace(Regex("[^\\w\\s]"), " ")
            .replace(Regex("\\s+"), " ").trim()

        return calculateSimilarity(normalized1, normalized2)
    }

    private fun truncateCoordinate(coord: Double?, precision: Int): Double? {
        if (coord == null) return null
        val factor = 10.0.pow(precision)
        return floor(coord * factor) / factor
    }

    private fun haversineDistance(lat1: Double, lon1: Double, lat2: Double, lon2: Double): Double {
        val earthRadius = 3959.0 // miles
        val dLat = Math.toRadians(lat2 - lat1)
        val dLon = Math.toRadians(lon2 - lon1)
        val a = sin(dLat / 2).pow(2) + cos(Math.toRadians(lat1)) * cos(Math.toRadians(lat2)) * sin(dLon / 2).pow(2)
        val c = 2 * asin(sqrt(a))
        return earthRadius * c
    }

    private fun citiesMatch(city1: String?, city2: String?): Boolean {
        if (city1.isNullOrBlank() || city2.isNullOrBlank()) return false
        return city1.trim().lowercase() == city2.trim().lowercase()
    }

    private fun statesMatch(state1: String?, state2: String?): Boolean {
        if (state1.isNullOrBlank() || state2.isNullOrBlank()) return false
        return state1.trim().lowercase() == state2.trim().lowercase()
    }

    private fun zipCodesMatch(zip1: String?, zip2: String?): Boolean {
        if (zip1.isNullOrBlank() || zip2.isNullOrBlank()) return false
        val normalized1 = zip1.trim().take(5)
        val normalized2 = zip2.trim().take(5)
        return normalized1 == normalized2
    }

    private fun calculateSimilarity(str1: String, str2: String): Double {
        val len1 = str1.length
        val len2 = str2.length
        
        if (len1 == 0 && len2 == 0) return 1.0
        if (len1 == 0 || len2 == 0) return 0.0
        
        val dp = Array(len1 + 1) { IntArray(len2 + 1) }
        
        for (i in 0..len1) dp[i][0] = i
        for (j in 0..len2) dp[0][j] = j
        
        for (i in 1..len1) {
            for (j in 1..len2) {
                val cost = if (str1[i - 1] == str2[j - 1]) 0 else 1
                dp[i][j] = minOf(
                    dp[i - 1][j] + 1,      // deletion
                    dp[i][j - 1] + 1,      // insertion
                    dp[i - 1][j - 1] + cost // substitution
                )
            }
        }
        
        val maxLen = maxOf(len1, len2)
        return 1.0 - (dp[len1][len2].toDouble() / maxLen)
    }

    private fun findMatchesAdvanced(
        piggyData: List<MerchantData>,
        ctxData: List<MerchantData>,
        parameters: MatchingParameters = MatchingParameters()
    ): List<MatchInfo> {
        logger.info("Starting coordinate-priority matching algorithm...")
        
        // STEP 1: PRIMARY COORDINATE MATCHING (always first)
        logger.info("Step 1: Finding truncated coordinate matches (precision: ${parameters.coordinatePrecision} decimal places)")
        val exactCoordinateMatches = coordinatePriorityMatching(
            piggyData, 
            ctxData, 
            parameters.coordinatePrecision, 
            parameters.maxDistance,
            parameters.ignoreName,
            parameters.minNameSimilarity
        )
        
        val allMatches = mutableListOf<MatchInfo>()
        val matchedPiggyIndices = mutableSetOf<Int>()
        val matchedCtxIndices = mutableSetOf<Int>()
        
        // Process exact coordinate matches
        exactCoordinateMatches.forEach { coordMatch ->
            val piggyIdx = coordMatch.piggyIndex
            val ctxIdx = coordMatch.ctxIndex
            val distance = coordMatch.distanceMiles
            
            val piggyRow = piggyData[piggyIdx]
            val ctxRow = ctxData[ctxIdx]
            
            // Calculate name similarity (if not ignored)
            val nameSim = if (parameters.ignoreName) 0.0 else {
                advancedNameSimilarity(piggyRow.name, ctxRow.name)
            }
            
            // Calculate street address similarity (only when ignoring geographic components)
            val streetAddrSim = if (parameters.includeAddress && 
                (parameters.ignoreCity || parameters.ignoreState || parameters.ignoreZip)) {
                streetAddressSimilarity(piggyRow.address1, ctxRow.address1)
            } else {
                0.0
            }
            
            // Calculate confidence using new algorithm
            val confidence = calculateConfidenceScoreNew(
                distance, nameSim, streetAddrSim, piggyRow, ctxRow,
                parameters.ignoreName, parameters.ignoreCity, 
                parameters.ignoreState, parameters.ignoreZip
            )
            
            // Apply minimum thresholds
            if (!parameters.ignoreName && nameSim < parameters.minNameSimilarity) {
                return@forEach
            }
            
            if (confidence < parameters.minConfidence) {
                return@forEach
            }
            
            // Create match record
            val matchInfo = MatchInfo(
                piggyIndex = piggyIdx,
                ctxIndex = ctxIdx,
                distanceMiles = distance,
                nameSimilarity = nameSim,
                addressSimilarity = streetAddrSim,
                confidence = confidence,
                reasons = "truncated_coordinates_${parameters.coordinatePrecision}dp, coordinate_priority_match",
                cityMatch = !parameters.ignoreCity,
                stateMatch = !parameters.ignoreState,
                geographicWarning = ""
            )
            
            allMatches.add(matchInfo)
            matchedPiggyIndices.add(piggyIdx)
            matchedCtxIndices.add(ctxIdx)
        }
        
        logger.info("Found ${exactCoordinateMatches.size} truncated coordinate matches")
        
        // STEP 2: PROXIMITY MATCHING for remaining locations (only if needed)
        val remainingPiggy = piggyData.size - matchedPiggyIndices.size
        val remainingCtx = ctxData.size - matchedCtxIndices.size
        
        if (remainingPiggy > 0 && remainingCtx > 0) {
            logger.info("Step 2: Processing $remainingPiggy remaining locations")
            
            val nearbyIndex = ProximityIndex(
                ctxData,
                ctxData.indices.filter { it !in matchedCtxIndices },
                parameters.maxDistance
            )
            // A match reports the first row equal to the matched one, as List.indexOf did:
            // the two differ only when a source lists the same location twice.
            val firstPiggyIndex = firstIndexOfEachRow(piggyData)
            val firstCtxIndex = firstIndexOfEachRow(ctxData)

            // Process remaining locations with strict coordinate priority
            piggyData.forEachIndexed { piggyIdx, piggyRow ->
                if (piggyIdx in matchedPiggyIndices) {
                    return@forEachIndexed
                }
                if (piggyRow.latitude == null || piggyRow.longitude == null) {
                    return@forEachIndexed
                }
                val piggyLat = piggyRow.latitude!!
                val piggyLon = piggyRow.longitude!!

                // Remaining CTX locations within maxDistance, in list order
                val nearbyCtx = nearbyIndex.candidates(piggyLat, piggyLon).filter { ctxIdx ->
                    val ctxRow = ctxData[ctxIdx]
                    ctxRow.latitude != null && ctxRow.longitude != null &&
                        haversineDistance(piggyLat, piggyLon, ctxRow.latitude!!, ctxRow.longitude!!) <=
                        parameters.maxDistance
                }
                
                if (nearbyCtx.isEmpty()) {
                    return@forEachIndexed
                }
                
                val locationMatches = mutableListOf<MatchInfo>()
                
                nearbyCtx.forEach { ctxIdx ->
                    val ctxRow = ctxData[ctxIdx]
                    val distance = haversineDistance(
                        piggyRow.latitude!!, piggyRow.longitude!!,
                        ctxRow.latitude ?: 0.0, ctxRow.longitude ?: 0.0
                    )
                    
                    if (distance > parameters.maxDistance) {
                        return@forEach
                    }
                    
                    // Name similarity (if not ignored)
                    val nameSim = if (parameters.ignoreName) 0.0 else {
                        advancedNameSimilarity(piggyRow.name, ctxRow.name)
                    }
                    
                    // Apply name similarity threshold (if not ignored)
                    if (!parameters.ignoreName && nameSim < parameters.minNameSimilarity) {
                        return@forEach
                    }
                    
                    // Street address similarity (only when ignoring geographic components)
                    val streetAddrSim = if (parameters.includeAddress && 
                        (parameters.ignoreCity || parameters.ignoreState || parameters.ignoreZip)) {
                        streetAddressSimilarity(piggyRow.address1, ctxRow.address1)
                    } else {
                        0.0
                    }
                    
                    // Calculate confidence with coordinate priority
                    val confidence = calculateConfidenceScoreNew(
                        distance, nameSim, streetAddrSim, piggyRow, ctxRow,
                        parameters.ignoreName, parameters.ignoreCity, 
                        parameters.ignoreState, parameters.ignoreZip
                    )
                    
                    if (confidence < parameters.minConfidence) {
                        return@forEach
                    }
                    
                    // Create match record
                    val matchInfo = MatchInfo(
                        piggyIndex = firstPiggyIndex.getValue(piggyRow),
                        ctxIndex = firstCtxIndex.getValue(ctxRow),
                        distanceMiles = distance,
                        nameSimilarity = nameSim,
                        addressSimilarity = streetAddrSim,
                        confidence = confidence,
                        reasons = "coordinate_priority_proximity, distance_${String.format(Locale.US, "%.3f", distance)}mi",
                        cityMatch = !parameters.ignoreCity,
                        stateMatch = !parameters.ignoreState,
                        geographicWarning = ""
                    )
                    
                    locationMatches.add(matchInfo)
                }
                
                // Sort by confidence and add matches
                if (locationMatches.isNotEmpty()) {
                    locationMatches.sortByDescending { it.confidence }
                    
                    if (parameters.showAllMatches) {
                        allMatches.addAll(locationMatches)
                    } else {
                        allMatches.add(locationMatches[0])
                    }
                }
            }
        }
        
        logger.info("Total matches found: ${allMatches.size}")
        return allMatches
    }

    /** Maps each distinct row to the index of its first occurrence in [data]. */
    private fun firstIndexOfEachRow(data: List<MerchantData>): Map<MerchantData, Int> {
        val firstIndex = HashMap<MerchantData, Int>(data.size * 2)
        data.forEachIndexed { index, row -> firstIndex.putIfAbsent(row, index) }
        return firstIndex
    }

    private fun advancedNameSimilarity(name1: String?, name2: String?): Double {
        if (name1.isNullOrBlank() || name2.isNullOrBlank()) return 0.0
        
        val normalized1 = MerchantNameNormalizer.normalizeName(name1).lowercase()
        val normalized2 = MerchantNameNormalizer.normalizeName(name2).lowercase()
        
        return calculateSimilarity(normalized1, normalized2)
    }
}