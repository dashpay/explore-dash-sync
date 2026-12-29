package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.MerchantLocationMerger.MatchingParameters
import org.dash.mobile.explore.sync.process.MerchantNameNormalizer
import org.dash.mobile.explore.sync.process.data.MerchantData
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import kotlin.math.asin
import kotlin.math.cos
import kotlin.math.pow
import kotlin.math.sin
import kotlin.math.sqrt
import kotlin.random.Random

/**
 * Checks that the spatial-index matching in [MerchantLocationMerger] produces exactly
 * what the original all-pairs matching ([LegacyMerchantLocationMerger]) did: the same
 * merged merchants, gift card providers and match records, in the same order.
 */
class MerchantMatchingEquivalenceTest {

    private val brands = listOf(
        "Zephyr Coffee", "Marigold Market", "Northwind Fuel", "Copperleaf Pharmacy",
        "Bluebird Burgers", "Saltmarsh Grocers", "Ironbark Hardware", "Juniper Books",
        "Kestrel Pizza", "Lumen Electronics", "Moss & Fern", "Oakhollow Pets"
    )

    /** Names PiggyCards might use for a brand: identical, suffixed, near-misses and unrelated. */
    private fun piggyName(random: Random, brand: String): String = when (random.nextInt(8)) {
        0, 1, 2 -> brand
        3 -> "$brand USA"
        4 -> "$brand®"
        5 -> brand.replace("&", "&amp;")
        6 -> brand.dropLast(1) + "z" // one edit away
        else -> brands[random.nextInt(brands.size)]
    }

    private val streets = listOf("Main St", "Main Street", "Oak Ave", "Elm St", "1st Ave", "Harbor Blvd")

    private fun address(random: Random) =
        "${100 + random.nextInt(5)} ${streets[random.nextInt(streets.size)]}, Springfield, ZZ 12345"

    /** Cluster centres, including the poles, the 180th meridian and the equator. */
    private val centres = listOf(
        40.7128 to -74.0060, 34.0522 to -118.2437, 41.8781 to -87.6298, 29.7604 to -95.3698,
        51.5074 to -0.1278, 0.0 to 0.0, 0.0005 to 179.9995, -0.0005 to -179.9995,
        89.9995 to 12.0, -89.9995 to -150.0, 64.1466 to -21.9426, -33.8688 to 151.2093
    )

    /** A point up to [maxMiles] from (lat, lon), roughly; 1 mile is ~0.0145 degrees of latitude. */
    private fun jitter(random: Random, lat: Double, lon: Double, maxMiles: Double): Pair<Double, Double> {
        val dLat = (random.nextDouble() * 2 - 1) * maxMiles * 0.0145
        val dLon = (random.nextDouble() * 2 - 1) * maxMiles * 0.0145
        var newLon = lon + dLon
        if (newLon > 180) newLon -= 360
        if (newLon < -180) newLon += 360
        return (lat + dLat).coerceIn(-90.0, 90.0) to newLon
    }

    private fun location(
        source: String,
        id: String,
        name: String,
        lat: Double?,
        lon: Double?,
        address: String,
        savings: Int
    ) = MerchantData(
        merchantId = "$source-$id",
        sourceId = "$source-$id",
        source = source,
        name = name,
        type = "physical",
        address1 = address,
        city = "Springfield",
        territory = "ZZ",
        latitude = lat,
        longitude = lon,
        savingsPercentage = savings,
        redeemType = "barcode",
        denominationsType = "min-max",
        logoLocation = "https://logo.example/${name.hashCode()}.png"
    )

    private fun online(source: String, id: String, name: String, savings: Int) = MerchantData(
        merchantId = "$source-$id",
        sourceId = "$source-$id",
        source = source,
        name = name,
        type = "online",
        address1 = "online",
        latitude = null,
        longitude = null,
        savingsPercentage = savings,
        redeemType = "barcode",
        denominationsType = "fixed"
    )

    private fun generate(seed: Int, ctxCount: Int, piggyCount: Int): Pair<List<MerchantData>, List<MerchantData>> {
        val random = Random(seed)
        val ctx = ArrayList<MerchantData>()
        repeat(ctxCount) { i ->
            val brand = brands[random.nextInt(brands.size)]
            val roll = random.nextInt(100)
            ctx += when {
                roll < 2 -> online("CTX", "o$i", brand, random.nextInt(500))
                roll < 3 -> location("CTX", "n$i", brand, null, null, address(random), random.nextInt(500))
                roll < 4 -> location("CTX", "x$i", brand, 95.0, 10.0, address(random), random.nextInt(500))
                roll < 5 && ctx.isNotEmpty() -> ctx[random.nextInt(ctx.size)].copy() // listed twice
                else -> {
                    val (cLat, cLon) = centres[random.nextInt(centres.size)]
                    val (lat, lon) = jitter(random, cLat, cLon, 0.6)
                    location("CTX", "p$i", brand, lat, lon, address(random), random.nextInt(500))
                }
            }
        }
        val piggy = ArrayList<MerchantData>()
        repeat(piggyCount) { i ->
            val roll = random.nextInt(100)
            val ctxRow = ctx[random.nextInt(ctx.size)]
            val brand = ctxRow.name!!
            piggy += when {
                roll < 3 -> online("PiggyCards", "o$i", piggyName(random, brand), random.nextInt(500))
                roll < 4 -> location("PiggyCards", "n$i", brand, null, null, address(random), random.nextInt(500))
                roll < 5 -> location("PiggyCards", "x$i", brand, Double.NaN, 10.0, address(random), random.nextInt(500))
                roll < 7 && piggy.isNotEmpty() -> piggy[random.nextInt(piggy.size)].copy() // listed twice
                roll < 30 && ctxRow.latitude != null -> location( // same storefront (step 1)
                    "PiggyCards", "s$i", piggyName(random, brand), ctxRow.latitude, ctxRow.longitude,
                    ctxRow.address1!!, random.nextInt(500)
                )
                ctxRow.latitude != null && ctxRow.latitude!! <= 90.0 -> { // nearby (step 2)
                    val (lat, lon) = jitter(random, ctxRow.latitude!!, ctxRow.longitude!!, 0.4)
                    val addr = if (random.nextBoolean()) ctxRow.address1!! else address(random)
                    location("PiggyCards", "p$i", piggyName(random, brand), lat, lon, addr, random.nextInt(500))
                }
                else -> {
                    val (cLat, cLon) = centres[random.nextInt(centres.size)]
                    val (lat, lon) = jitter(random, cLat, cLon, 0.6)
                    location("PiggyCards", "r$i", piggyName(random, brand), lat, lon, address(random), random.nextInt(500))
                }
            }
        }
        return ctx to piggy
    }

    private val parameterSets = listOf(
        null, // the defaults combineMerchants uses in the sync
        MatchingParameters(),
        MatchingParameters(maxDistance = 0.3, minConfidence = 0.5, ignoreName = true, ignoreCity = true),
        MatchingParameters(maxDistance = 0.05, minNameSimilarity = 0.8, minConfidence = 0.6, showAllMatches = true)
    )

    @Test
    fun spatialIndexMatchingEqualsAllPairsMatching() {
        for (seed in 1..3) {
            val (ctx, piggy) = generate(seed, ctxCount = 3000, piggyCount = 1500)
            for (parameters in parameterSets) {
                resetNameNormalizer()
                val legacy = LegacyMerchantLocationMerger(false).let {
                    if (parameters == null) it.combineMerchants(listOf(ctx, piggy))
                    else it.combineMerchants(listOf(ctx, piggy), parameters)
                }
                resetNameNormalizer()
                val current = MerchantLocationMerger(false).let {
                    if (parameters == null) it.combineMerchants(listOf(ctx, piggy))
                    else it.combineMerchants(listOf(ctx, piggy), parameters)
                }

                val label = "seed $seed, parameters $parameters"
                val proximityMatches = legacy.matchInfo.count { it.reasons.startsWith("coordinate_priority_proximity") }
                assertTrue(proximityMatches > 50, "$label: dataset should exercise proximity matching ($proximityMatches)")
                assertTrue(legacy.matchInfo.size > proximityMatches, "$label: dataset should exercise exact matching")

                assertEquals(legacy.matchInfo, current.matchInfo, "$label: match records differ")
                // The old code returned repeats of one store, so collapse them before comparing
                val legacyMerchants = MerchantLocationMerger(false).collapseDuplicateLocations(legacy.merchants)
                assertEquals(legacyMerchants, current.merchants, "$label: merged merchants differ")
                assertEquals(
                    legacy.giftCardProviders.toList(),
                    current.giftCardProviders.toList(),
                    "$label: gift card providers differ"
                )
            }
        }
    }

    @Test
    fun proximityIndexReturnsEveryRowInRange() {
        val random = Random(42)
        val rows = List(8_000) {
            val (cLat, cLon) = centres[random.nextInt(centres.size)]
            val (lat, lon) = jitter(random, cLat, cLon, 3.0)
            MerchantData(latitude = lat, longitude = lon)
        } + listOf(
            MerchantData(latitude = null, longitude = null),
            MerchantData(latitude = 90.0, longitude = 0.0),
            MerchantData(latitude = -90.0, longitude = 45.0),
            MerchantData(latitude = 0.0, longitude = 180.0),
            MerchantData(latitude = 0.0, longitude = -180.0),
            MerchantData(latitude = 0.0, longitude = 540.0)
        )
        for (maxDistance in listOf(0.0005, 0.05, 0.2, 0.5, 5.0)) {
            val index = ProximityIndex(rows, rows.indices.toList(), maxDistance)
            val queries = rows.shuffled(random).take(400) + listOf(
                MerchantData(latitude = 90.0, longitude = 170.0),
                MerchantData(latitude = 0.0, longitude = 180.0),
                MerchantData(latitude = 0.0, longitude = -540.0)
            )
            for (query in queries) {
                val lat = query.latitude ?: continue
                val lon = query.longitude!!
                val candidates = index.candidates(lat, lon)
                assertEquals(candidates.sorted(), candidates.toList(), "candidates must be in ascending order")
                val candidateSet = candidates.toHashSet()
                rows.forEachIndexed { i, row ->
                    if (row.latitude != null && haversine(lat, lon, row.latitude!!, row.longitude!!) <= maxDistance) {
                        assertTrue(i in candidateSet, "row $i ($row) is within $maxDistance of ($lat, $lon) but missing")
                    }
                }
            }
        }
    }

    /** The same formula as MerchantLocationMerger.haversineDistance. */
    private fun haversine(lat1: Double, lon1: Double, lat2: Double, lon2: Double): Double {
        val dLat = Math.toRadians(lat2 - lat1)
        val dLon = Math.toRadians(lon2 - lon1)
        val a = sin(dLat / 2).pow(2) + cos(Math.toRadians(lat1)) * cos(Math.toRadians(lat2)) * sin(dLon / 2).pow(2)
        return 3959.0 * 2 * asin(sqrt(a))
    }

    /** MerchantNameNormalizer is a process-wide singleton whose state affects merged names and ids. */
    private fun resetNameNormalizer() {
        listOf("names", "logos", "merchantIds").forEach { field ->
            val f = MerchantNameNormalizer::class.java.getDeclaredField(field)
            f.isAccessible = true
            (f.get(MerchantNameNormalizer) as MutableMap<*, *>).clear()
        }
    }
}
