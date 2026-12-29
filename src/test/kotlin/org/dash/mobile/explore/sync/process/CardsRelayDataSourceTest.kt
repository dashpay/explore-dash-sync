package org.dash.mobile.explore.sync.process

import org.dash.mobile.explore.sync.OperationMode
import org.dash.mobile.explore.sync.process.CardsRelayDataSource.Endpoint.CatalogEntry
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class CardsRelayDataSourceTest {

    private fun entry(
        id: String,
        name: String,
        mode: String = "fixed",
        preferred: Boolean = false,
        enabled: Boolean = true,
        savings: Int? = 70,
        denominations: String? = mode,
        countries: List<String> = listOf("US"),
        currency: String = "USD",
        redeemType: String? = "number",
        delivery: CardsRelayDataSource.Endpoint.Delivery? = CardsRelayDataSource.Endpoint.Delivery("instant", null),
        channel: String? = null
    ) = CatalogEntry(
        id = id,
        name = name,
        displayName = name,
        mode = mode,
        preferred = preferred,
        cardsRelayMerchantId = "merchant-$name",
        logoUrl = "https://example.com/$id.png",
        website = null,
        countries = countries,
        currency = currency,
        channel = channel,
        enabled = enabled,
        redeemType = redeemType,
        denominationsType = denominations,
        savingsPercentage = savings,
        delivery = delivery
    )

    // Shapes taken from the staging catalogue: a card sold both ways, a merchant with
    // several unrelated fixed products, and real merchants that are listed but disabled.
    private val catalogue = listOf(
        entry("dual-range", "Mock Dual", mode = "range"),
        entry("dual-fixed", "Mock Dual", preferred = true),
        entry("robux-a", "Roblox Robux", savings = 100, countries = listOf("GLOBAL")),
        entry("robux-b", "Roblox Robux", savings = 809, countries = listOf("GLOBAL")),
        entry("robux-c", "Roblox Robux", savings = -500, countries = listOf("GLOBAL")),
        entry("url-range", "Mock Url", mode = "range", redeemType = "url"),
        entry("premium", "Mock Premium", savings = -920),
        entry("amazon", "Amazon", enabled = false, savings = -300, redeemType = null),
        entry("canada", "Canada Only", countries = listOf("CA")),
        entry("euro", "Euro Card", currency = "EUR")
    )

    private val dataSource = CardsRelayDataSource(SlackMessenger(), OperationMode.TESTNET, false)

    @Test
    fun publishesOneOnlineRecordPerMerchant() {
        val merchants = dataSource.processCatalogue(catalogue).associateBy { it.name }

        assertEquals(setOf("Mock Dual", "Roblox Robux", "Mock Url", "Mock Premium", "Amazon"), merchants.keys)
        merchants.values.forEach { merchant ->
            assertEquals("online", merchant.type)
            assertEquals("online", merchant.address1)
            assertEquals(CardsRelayDataSource.SOURCE, merchant.source)
            assertNull(merchant.latitude)
            // The merger turns merchantId into gift_card_providers.sourceId, the id the wallet orders with.
            assertEquals(merchant.sourceId, merchant.merchantId)
        }
    }

    @Test
    fun setsTheMerchantTypeFromTheChannel() {
        val merchants = dataSource.processCatalogue(
            listOf(
                entry("online", "Mock Number", channel = "online"),
                entry("store", "Mock Pin", channel = "in_store"),
                entry("both", "Mock Barcode", channel = "Both"),
                entry("missing", "Real Merchant"),
                entry("new", "New Channel", channel = "phone")
            )
        ).associateBy { it.name }

        assertEquals("online", merchants["Mock Number"]?.type)
        assertEquals("physical", merchants["Mock Pin"]?.type)
        assertEquals("both", merchants["Mock Barcode"]?.type)
        // Not known, so published as before.
        assertEquals("online", merchants["Real Merchant"]?.type)
        assertEquals("online", merchants["New Channel"]?.type)

        // Wallets show the address of a merchant that is not online, and there is none.
        assertEquals("online", merchants["Mock Number"]?.address1)
        assertEquals("", merchants["Mock Pin"]?.address1)
        assertEquals("", merchants["Mock Barcode"]?.address1)

        // Only a card known to be online only is kept away from stores.
        assertEquals(setOf("online"), dataSource.onlineOnlyProducts)
        assertEquals(
            mapOf("both" to 1, "in_store" to 1, "not given" to 2, "online" to 1),
            dataSource.getReport().channels
        )
    }

    @Test
    fun usesTheChannelOfTheProductItPublishes() {
        val merchants = dataSource.processCatalogue(
            listOf(
                entry("worse", "Mock Mixed", savings = 100, channel = "online"),
                entry("better", "Mock Mixed", savings = 300, channel = "in_store")
            )
        )

        assertEquals("physical", merchants.single().type)
        assertTrue(dataSource.onlineOnlyProducts.isEmpty())
    }

    @Test
    fun keepsTheRangeListingOfACardSoldBothWaysWhenDeliveryIsEqual() {
        // CardsRelay marks the fixed listing preferred; the agreed rule ignores that.
        val dual = dataSource.processCatalogue(catalogue).single { it.name == "Mock Dual" }

        assertEquals("dual-range", dual.merchantId)
        assertEquals("min-max", dual.denominationsType)
    }

    @Test
    fun keepsTheFasterListingOfACardSoldBothWays() {
        val delayed = CardsRelayDataSource.Endpoint.Delivery("delayed", 1)
        val merchants = dataSource.processCatalogue(
            listOf(
                // Range is delayed, so the instant fixed listing wins despite a worse saving.
                entry("slow-range", "Mock Slow", mode = "range", delivery = delayed, savings = 500),
                entry("slow-fixed", "Mock Slow", savings = 100),
                // Both delayed: the shorter delay wins before range does.
                entry("late-range", "Mock Late", mode = "range", delivery = CardsRelayDataSource.Endpoint.Delivery("delayed", 30)),
                entry("late-fixed", "Mock Late", delivery = delayed),
                // No delivery information sorts last.
                entry("unknown-range", "Mock Unknown", mode = "range", delivery = null),
                entry("unknown-fixed", "Mock Unknown", delivery = delayed)
            )
        ).associate { it.name to it.merchantId }

        assertEquals("slow-fixed", merchants["Mock Slow"])
        assertEquals("late-fixed", merchants["Mock Late"])
        assertEquals("unknown-fixed", merchants["Mock Unknown"])
    }

    @Test
    fun keepsTheBestSavingAmongUnrelatedProducts() {
        val robux = dataSource.processCatalogue(catalogue).single { it.name == "Roblox Robux" }

        assertEquals("robux-b", robux.merchantId)
        assertEquals(809, robux.savingsPercentage)
    }

    @Test
    fun mapsRangeCardsAndRedeemTypes() {
        val url = dataSource.processCatalogue(catalogue).single { it.name == "Mock Url" }

        assertEquals("min-max", url.denominationsType)
        assertEquals("url", url.redeemType)
    }

    @Test
    fun reportsDisabledAndPremiumMerchants() {
        dataSource.processCatalogue(catalogue)
        val report = dataSource.getReport()

        assertEquals(5, report.merchants)
        assertEquals(listOf("Amazon"), report.disabledMerchants)
        // Amazon's discount is negative too, but it cannot be bought while disabled.
        assertEquals(listOf("Mock Premium"), report.negativeDiscounts)
        assertEquals(setOf("Mock Dual", "Roblox Robux", "Mock Url", "Mock Premium", "Amazon"), dataSource.merchantList)
    }

    @Test
    fun groupsNamesTheWayTheMergerMatchesThem() {
        // The merger treats these pairs as one merchant (case, apostrophes, manual alias),
        // so the data source must pick one product per pair, not publish both.
        val merchants = dataSource.processCatalogue(
            listOf(
                entry("albertsons-good", "Albertson's", savings = 300),
                entry("albertsons-bad", "ALBERTSONS", savings = -300),
                entry("dominos-pizza", "Domino's Pizza", savings = 100),
                entry("dominos", "Domino's", savings = 250),
                entry("disabled-dominos", "Dominos", enabled = false)
            )
        )

        assertEquals(listOf("albertsons-good", "dominos"), merchants.mapNotNull { it.merchantId }.sorted())
        assertEquals("Albertson's", merchants.single { it.merchantId == "albertsons-good" }.name)
        // A merchant with an orderable product is not reported as disabled.
        assertTrue(dataSource.getReport().disabledMerchants.isEmpty())
    }

    @Test
    fun publishesDisabledMerchantsAsInactiveInEveryMode() {
        OperationMode.values().forEach { mode ->
            val source = CardsRelayDataSource(SlackMessenger(), mode, false)
            val merchants = source.processCatalogue(catalogue)

            val amazon = merchants.single { it.name == "Amazon" }
            assertEquals("amazon", amazon.merchantId)
            assertEquals(false, amazon.active, "$mode")
            assertTrue(merchants.filter { it.name != "Amazon" }.all { it.active == true }, "$mode")
            assertEquals(listOf("Amazon"), source.getReport().disabledMerchants)
        }
    }

    @Test
    fun anEnabledProductWinsOverABetterDisabledOne() {
        val testnet = CardsRelayDataSource(SlackMessenger(), OperationMode.TESTNET, false)
        val merchants = testnet.processCatalogue(
            listOf(
                entry("dominos", "Domino's", savings = 100),
                entry("disabled-dominos", "Dominos", enabled = false, savings = 900)
            )
        )

        assertEquals(listOf("dominos"), merchants.mapNotNull { it.merchantId })
        assertEquals(true, merchants.single().active)
        assertTrue(testnet.getReport().disabledMerchants.isEmpty())
    }

    @Test
    fun skipsProductsMissingAFieldTheDatabaseNeeds() {
        val merchants = dataSource.processCatalogue(
            listOf(
                entry("no-savings", "No Savings", savings = null),
                entry("no-denominations", "No Denominations", denominations = null),
                entry("blank-denominations", "Blank Denominations", denominations = " "),
                entry("disabled-incomplete", "Disabled Incomplete", enabled = false, savings = null),
                // The merchant's complete product is published, though the other is a range card.
                entry("dual-range", "Mock Dual", mode = "range", savings = null),
                entry("dual-fixed", "Mock Dual", savings = -200)
            )
        )

        assertEquals(listOf("dual-fixed"), merchants.map { it.merchantId })
        assertEquals(-200, merchants.single().savingsPercentage)
        assertTrue(dataSource.getReport().disabledMerchants.isEmpty())
    }

    @Test
    fun failsWhenEveryProductIsIncomplete() {
        // So the sync falls back to the last good data instead of removing every merchant.
        assertThrows(IllegalStateException::class.java) {
            dataSource.processCatalogue(
                listOf(
                    entry("a", "A", savings = null),
                    entry("b", "B", denominations = null),
                    entry("canada", "Canada Only", countries = listOf("CA"))
                )
            )
        }
    }

    @Test
    fun failsWhenTheCatalogueHasNothingToPublish() {
        val unusable = listOf(
            emptyList(),
            listOf(entry("", "No Id"), entry("no-name", "")),
            listOf(entry("canada", "Canada Only", countries = listOf("CA")))
        )
        unusable.forEach { entries ->
            assertThrows(IllegalStateException::class.java) { dataSource.processCatalogue(entries) }
        }
    }

    @Test
    fun eachModeUsesItsOwnServer() {
        assertEquals(
            "https://api.cardsrelay.com/",
            CardsRelayDataSource(SlackMessenger(), OperationMode.PRODUCTION, false).baseUrl
        )
        assertEquals(
            "https://api-staging1.cardsrelay.com/",
            CardsRelayDataSource(SlackMessenger(), OperationMode.TESTNET, false).baseUrl
        )
        assertEquals(
            "https://api-staging1.cardsrelay.com/",
            CardsRelayDataSource(SlackMessenger(), OperationMode.DEVNET, false).baseUrl
        )
    }
}
