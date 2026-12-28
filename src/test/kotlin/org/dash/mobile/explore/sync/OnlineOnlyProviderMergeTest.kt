package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.process.MerchantNameNormalizer
import org.dash.mobile.explore.sync.process.data.MerchantData
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.File
import java.sql.DriverManager

class OnlineOnlyProviderMergeTest {

    private val merger = MerchantLocationMerger(false)

    private fun online(source: String, id: String, name: String, savings: Int) = MerchantData(
        merchantId = id,
        sourceId = id,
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

    private fun physical(source: String, id: String, name: String, lat: Double, lon: Double) = MerchantData(
        merchantId = id,
        sourceId = "$id-store",
        source = source,
        name = name,
        type = "physical",
        address1 = "1 Main St",
        latitude = lat,
        longitude = lon,
        savingsPercentage = 100,
        redeemType = "barcode",
        denominationsType = "min-max"
    )

    // Names are unique to this test: MerchantNameNormalizer is a process-wide singleton.
    private val ctx = listOf(
        online("CTX", "ctx-orchard", "Orchard Outfitters", 200),
        physical("CTX", "ctx-quarry", "Quarry Hardware", 40.0, -75.0)
    )
    private val piggyCards = listOf(
        online("PiggyCards", "pc-lantern", "Lantern Books", 300)
    )
    private val cardsRelay = listOf(
        online("CardsRelay", "cr-orchard-fixed", "Orchard Outfitters", 350),
        online("CardsRelay", "cr-quarry-fixed", "Quarry Hardware", 150),
        online("CardsRelay", "cr-mock-pin-fixed", "Mock Pin Thistle", 70)
    )

    @Test
    fun attachesToAnExistingOnlineMerchant() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(base, cardsRelay)

        val orchard = result.merchants.single { it.name == "Orchard Outfitters" && it.type == "online" }
        assertEquals(350, orchard.savingsPercentage)

        val providers = result.giftCardProviders.filter { it.merchantId == orchard.merchantId }
        assertEquals(setOf("CTX", "CardsRelay"), providers.map { it.provider }.toSet())
        assertEquals("cr-orchard-fixed", providers.single { it.provider == "CardsRelay" }.sourceId)
    }

    @Test
    fun sharesTheIdOfAMerchantKnownOnlyByItsStores() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(base, cardsRelay)

        val store = result.merchants.single { it.name == "Quarry Hardware" && it.type == "physical" }
        val online = result.merchants.single { it.name == "Quarry Hardware" && it.type == "online" }
        assertEquals(store.merchantId, online.merchantId)

        val provider = result.giftCardProviders.single { it.provider == "CardsRelay" && it.merchantId == store.merchantId }
        assertEquals("cr-quarry-fixed", provider.sourceId)
    }

    @Test
    fun addsMerchantsOnlyCardsRelaySells() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(base, cardsRelay)

        val mock = result.merchants.single { it.name == "Mock Pin Thistle" }
        assertEquals("online", mock.type)
        val provider = result.giftCardProviders.single { it.merchantId == mock.merchantId }
        assertEquals("CardsRelay", provider.provider)
        assertEquals("cr-mock-pin-fixed", provider.sourceId)
    }

    private fun withType(id: String, name: String, type: String, savings: Int = 350) =
        online("CardsRelay", id, name, savings).copy(type = type, address1 = "")

    @Test
    fun keepsTheTypeOfAMerchantOnlyCardsRelaySells() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(
            base,
            listOf(withType("cr-grocer", "Grebe Grocer", "physical"), withType("cr-bath", "Bittern Bath", "both"))
        )

        val grocer = result.merchants.single { it.name == "Grebe Grocer" }
        assertEquals("physical", grocer.type)
        assertEquals("", grocer.address1)
        assertEquals("both", result.merchants.single { it.name == "Bittern Bath" }.type)
        assertEquals("cr-grocer", result.giftCardProviders.single { it.merchantId == grocer.merchantId }.sourceId)
    }

    @Test
    fun writesNullOnlyForAStoreMerchantWithNoLocation() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(
            base,
            listOf(
                withType("cr-grocer", "Grebe Grocer", "physical"),
                withType("cr-bath", "Bittern Bath", "both"),
                withType("cr-quarry", "Quarry Hardware", "both"),
                online("CardsRelay", "cr-esim", "Egret eSIM", 100)
            )
        )

        val positions = writtenPositions(result.merchants)
        assertEquals(null to null, positions["Grebe Grocer" to "physical"])
        assertEquals(null to null, positions["Bittern Bath" to "both"])
        // Unchanged: online listings are at 0,0 and real stores where they are.
        assertEquals(0.0 to 0.0, positions["Egret eSIM" to "online"])
        assertEquals(0.0 to 0.0, positions["Quarry Hardware" to "online"])
        assertEquals(40.0 to -75.0, positions["Quarry Hardware" to "physical"])
        // v4 is written from base, where nothing is ever NULL.
        assertTrue(writtenPositions(base.merchants).values.none { it.first == null || it.second == null })
    }

    @Test
    fun marksAMerchantUsedInStoresWhenNobodyHasItsStores() {
        val ctx = listOf(
            online("CTX", "ctx-pancake", "Plover Pancakes", 200),
            online("CTX", "ctx-coat", "Curlew Coats", 200),
            online("CTX", "ctx-app", "Avocet App", 200),
            online("CTX", "ctx-ice", "Eider Ice", 200),
            online("CTX", "ctx-quarry", "Quarry Hardware", 200),
            physical("CTX", "ctx-quarry", "Quarry Hardware", 40.0, -75.0)
        )
        // PiggyCards sells Curlew Coats without stores, and has the only stores of Eider Ice.
        val piggyCards = listOf(
            online("PiggyCards", "pc-coat", "Curlew Coats", 300),
            physical("PiggyCards", "pc-ice", "Eider Ice", 41.0, -76.0)
        )
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val withCardsRelay = merger.addProviderWithoutLocations(
            base,
            listOf(online("CardsRelay", "cr-coat", "Curlew Coats", 350))
        )
        val usedBothWays = setOf("ctx-pancake", "ctx-coat", "ctx-ice", "ctx-quarry")
        val result = merger.markUsedInStores(withCardsRelay, "CTX", usedBothWays)

        assertEquals(
            mapOf(
                ("Plover Pancakes" to "both") to (null to null),
                ("Curlew Coats" to "both") to (null to null),
                ("Avocet App" to "online") to (0.0 to 0.0),
                ("Eider Ice" to "online") to (0.0 to 0.0),
                ("Eider Ice" to "physical") to (41.0 to -76.0),
                ("Quarry Hardware" to "online") to (0.0 to 0.0),
                ("Quarry Hardware" to "physical") to (40.0 to -75.0)
            ),
            writtenPositions(result.merchants)
        )
        val coats = result.merchants.single { it.name == "Curlew Coats" }
        assertEquals("", coats.address1)
        assertEquals(350, coats.savingsPercentage)
        assertEquals(withCardsRelay.giftCardProviders, result.giftCardProviders)
        // What v4 is written from stays as it was.
        assertTrue(base.merchants.none { it.type == "both" || it.nullPosition })
    }

    /** Position by name and type, as written to a copy of the empty explore database. */
    private fun writtenPositions(merchants: List<MerchantData>): Map<Pair<String, String>, Pair<Double?, Double?>> {
        val file = File.createTempFile("explore", ".db")
        try {
            javaClass.getResourceAsStream("/explore-empty.db")!!.use { input ->
                file.outputStream().use { input.copyTo(it) }
            }
            DriverManager.getConnection("jdbc:sqlite:${file.path}").use { connection ->
                connection.prepareStatement(MerchantData.INSERT_STATEMENT).use { statement ->
                    merchants.forEach { it.transferInto(statement).executeUpdate() }
                }
                connection.createStatement().executeQuery("SELECT name, type, latitude, longitude FROM merchant").use {
                    val positions = hashMapOf<Pair<String, String>, Pair<Double?, Double?>>()
                    while (it.next()) {
                        val latitude = it.getDouble(3).takeUnless { _ -> it.wasNull() }
                        val longitude = it.getDouble(4).takeUnless { _ -> it.wasNull() }
                        positions[it.getString(1) to it.getString(2)] = latitude to longitude
                    }
                    return positions
                }
            }
        } finally {
            file.delete()
        }
    }

    @Test
    fun leavesTheTypeOfAMerchantOthersSellAlone() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(
            base, listOf(withType("cr-orchard", "Orchard Outfitters", "physical"))
        )

        val orchard = result.merchants.single { it.name == "Orchard Outfitters" }
        assertEquals("online", orchard.type)
        assertEquals("online", orchard.address1)
        assertTrue(
            result.giftCardProviders.any { it.merchantId == orchard.merchantId && it.provider == "CardsRelay" }
        )
    }

    @Test
    fun addsAStoreCardToStoresWithoutAnOnlineListing() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(
            base, listOf(withType("cr-quarry", "Quarry Hardware", "physical"))
        )

        val store = result.merchants.single { it.name == "Quarry Hardware" }
        assertEquals("ctx-quarry-store", store.sourceId)
        assertTrue(
            result.giftCardProviders.any { it.merchantId == store.merchantId && it.provider == "CardsRelay" }
        )
    }

    @Test
    fun addsAnOnlineListingForACardUsedBothWaysWhenTheStoresAreKnown() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addProviderWithoutLocations(
            base, listOf(withType("cr-quarry", "Quarry Hardware", "both"))
        )

        // "both" here would show a second store with no position beside the real ones.
        val listing = result.merchants.single { it.name == "Quarry Hardware" && it.source == "CardsRelay" }
        assertEquals("online", listing.type)
        assertEquals("online", listing.address1)
    }

    @Test
    fun leavesOutAnOnlineOnlyCardWhenTheMerchantHasStores() {
        val withListing = ctx + online("CTX", "ctx-quarry", "Quarry Hardware", 100)
        listOf(ctx, withListing).forEach { ctxRecords ->
            val base = merger.combineMerchants(listOf(ctxRecords, piggyCards))
            val result = merger.addProviderWithoutLocations(base, cardsRelay, setOf("cr-quarry-fixed", "cr-orchard-fixed"))

            assertEquals(listOf("Quarry Hardware"), result.notOfferedAtStores)
            assertTrue(result.giftCardProviders.none { it.sourceId == "cr-quarry-fixed" })
            assertEquals(
                base.merchants.filter { it.name == "Quarry Hardware" },
                result.merchants.filter { it.name == "Quarry Hardware" }
            )
            // It has no stores, so its online-only card is still offered.
            assertTrue(result.giftCardProviders.any { it.sourceId == "cr-orchard-fixed" })
        }
    }

    @Test
    fun marksAnInactiveProviderWithoutAdvertisingItsDiscount() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val disabled = listOf(
            online("CardsRelay", "cr-lantern-fixed", "Lantern Books", 900).apply { active = false },
            online("CardsRelay", "cr-kestrel-fixed", "Kestrel Kites", 500).apply { active = false }
        )
        val result = merger.addProviderWithoutLocations(base, disabled)

        // Attached to an existing merchant: the provider is inactive and the merchant
        // keeps its own discount and stays active.
        val lantern = result.merchants.single { it.name == "Lantern Books" }
        assertEquals(300, lantern.savingsPercentage)
        assertEquals(true, lantern.active)
        val lanternProviders = result.giftCardProviders.filter { it.merchantId == lantern.merchantId }
        assertEquals(true, lanternProviders.single { it.provider == "PiggyCards" }.active)
        assertEquals(false, lanternProviders.single { it.provider == "CardsRelay" }.active)

        // Sold only by CardsRelay: the merchant and its provider are both inactive.
        val kestrel = result.merchants.single { it.name == "Kestrel Kites" }
        assertEquals(false, kestrel.active)
        assertEquals(false, result.giftCardProviders.single { it.merchantId == kestrel.merchantId }.active)
    }

    @Test
    fun leavesAnInactiveProvidersDiscountOutWhenMergingCtxAndPiggyCards() {
        val result = merger.combineMerchants(
            listOf(
                listOf(online("CTX", "ctx-wren", "Wren Outfitters", 200)),
                listOf(online("PiggyCards", "pc-wren", "Wren Outfitters", 900).apply { active = false })
            )
        )

        val wren = result.merchants.single { it.name == "Wren Outfitters" && it.type == "online" }
        assertEquals(200, wren.savingsPercentage)
    }

    @Test
    fun layersPiggyCardsBrandsSoldAboveFaceValueOntoACopy() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val aboveFaceValue = listOf(
            online("PiggyCards", "pc-orchard", "Orchard Outfitters", -150),
            online("PiggyCards", "pc-heron", "Heron Arcade", -300)
        )
        val result = merger.addProviderWithoutLocations(base, aboveFaceValue)

        // Joins CTX's merchant with its fee kept, without lowering CTX's discount.
        val orchard = result.merchants.single { it.name == "Orchard Outfitters" && it.type == "online" }
        assertEquals(200, orchard.savingsPercentage)
        val piggy = result.giftCardProviders.single { it.merchantId == orchard.merchantId && it.provider == "PiggyCards" }
        assertEquals(-150, piggy.savingsPercentage)
        assertEquals("pc-orchard", piggy.sourceId)

        // A brand nobody else sells becomes its own merchant, fee included.
        val heron = result.merchants.single { it.name == "Heron Arcade" }
        assertEquals(-300, heron.savingsPercentage)

        // The v4 result has neither.
        assertTrue(base.giftCardProviders.none { it.sourceId == "pc-orchard" || it.sourceId == "pc-heron" })
        assertTrue(base.merchants.none { it.name == "Heron Arcade" })
    }

    @Test
    fun anEarlierSyncsCardsRelayMerchantDoesNotChangeALaterV4() {
        fun branded(source: String, id: String, name: String) =
            online(source, id, name, 100).copy(logoLocation = "https://example.com/$id.png")

        // Only CardsRelay sells it in the first sync; CTX lists it by the next one.
        merger.addProviderWithoutLocations(
            merger.combineMerchants(listOf(ctx, piggyCards)),
            listOf(branded("CardsRelay", "cr-puffin", "Puffin Pantry"))
        )
        MerchantNameNormalizer.clear()
        val v4 = merger.combineMerchants(
            listOf(listOf(branded("CTX", "ctx-puffin", "PUFFIN PANTRY")), piggyCards)
        )

        val puffin = v4.merchants.single { it.source == "CTX" }
        assertEquals("PUFFIN PANTRY", puffin.name)
        assertEquals("ctx-puffin", puffin.merchantId)
        assertEquals("https://example.com/ctx-puffin.png", puffin.logoLocation)
    }

    @Test
    fun leavesTheBaseResultUnchanged() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val merchantsBefore = base.merchants.toList()
        val providersBefore = base.giftCardProviders.toList()

        val result = merger.addProviderWithoutLocations(base, cardsRelay)

        assertEquals(merchantsBefore, base.merchants)
        assertEquals(providersBefore, base.giftCardProviders.toList())
        assertTrue(base.giftCardProviders.none { it.provider == "CardsRelay" })
        assertNotNull(base.merchants.single { it.name == "Orchard Outfitters" }.savingsPercentage)
        assertEquals(200, base.merchants.single { it.name == "Orchard Outfitters" }.savingsPercentage)
        assertEquals(merchantsBefore.size + 2, result.merchants.size)
    }
}
