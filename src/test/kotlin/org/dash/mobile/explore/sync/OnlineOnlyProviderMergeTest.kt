package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.process.data.MerchantData
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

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
        val result = merger.addOnlineOnlyProvider(base, cardsRelay)

        val orchard = result.merchants.single { it.name == "Orchard Outfitters" && it.type == "online" }
        assertEquals(350, orchard.savingsPercentage)

        val providers = result.giftCardProviders.filter { it.merchantId == orchard.merchantId }
        assertEquals(setOf("CTX", "CardsRelay"), providers.map { it.provider }.toSet())
        assertEquals("cr-orchard-fixed", providers.single { it.provider == "CardsRelay" }.sourceId)
    }

    @Test
    fun sharesTheIdOfAMerchantKnownOnlyByItsStores() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addOnlineOnlyProvider(base, cardsRelay)

        val store = result.merchants.single { it.name == "Quarry Hardware" && it.type == "physical" }
        val online = result.merchants.single { it.name == "Quarry Hardware" && it.type == "online" }
        assertEquals(store.merchantId, online.merchantId)

        val provider = result.giftCardProviders.single { it.provider == "CardsRelay" && it.merchantId == store.merchantId }
        assertEquals("cr-quarry-fixed", provider.sourceId)
    }

    @Test
    fun addsMerchantsOnlyCardsRelaySells() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val result = merger.addOnlineOnlyProvider(base, cardsRelay)

        val mock = result.merchants.single { it.name == "Mock Pin Thistle" }
        assertEquals("online", mock.type)
        val provider = result.giftCardProviders.single { it.merchantId == mock.merchantId }
        assertEquals("CardsRelay", provider.provider)
        assertEquals("cr-mock-pin-fixed", provider.sourceId)
    }

    @Test
    fun leavesTheBaseResultUnchanged() {
        val base = merger.combineMerchants(listOf(ctx, piggyCards))
        val merchantsBefore = base.merchants.toList()
        val providersBefore = base.giftCardProviders.toList()

        val result = merger.addOnlineOnlyProvider(base, cardsRelay)

        assertEquals(merchantsBefore, base.merchants)
        assertEquals(providersBefore, base.giftCardProviders.toList())
        assertTrue(base.giftCardProviders.none { it.provider == "CardsRelay" })
        assertNotNull(base.merchants.single { it.name == "Orchard Outfitters" }.savingsPercentage)
        assertEquals(200, base.merchants.single { it.name == "Orchard Outfitters" }.savingsPercentage)
        assertEquals(merchantsBefore.size + 2, result.merchants.size)
    }
}
