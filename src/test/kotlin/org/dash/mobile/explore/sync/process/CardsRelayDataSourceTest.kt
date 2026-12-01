package org.dash.mobile.explore.sync.process

import kotlinx.coroutines.runBlocking
import org.dash.mobile.explore.sync.OperationMode
import org.dash.mobile.explore.sync.process.CardsRelayDataSource.Endpoint.CatalogEntry
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class CardsRelayDataSourceTest {

    private fun entry(
        id: String,
        name: String,
        mode: String = "fixed",
        preferred: Boolean = false,
        enabled: Boolean = true,
        savings: Int = 70,
        countries: List<String> = listOf("US"),
        currency: String = "USD",
        redeemType: String? = "number"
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
        channel = null,
        enabled = enabled,
        redeemType = redeemType,
        denominationsType = mode,
        savingsPercentage = savings,
        delivery = null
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

        assertEquals(setOf("Mock Dual", "Roblox Robux", "Mock Url", "Mock Premium"), merchants.keys)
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
    fun keepsThePreferredListingOfACardSoldBothWays() {
        val dual = dataSource.processCatalogue(catalogue).single { it.name == "Mock Dual" }

        assertEquals("dual-fixed", dual.merchantId)
        assertEquals("fixed", dual.denominationsType)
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

        assertEquals(4, report.merchants)
        assertEquals(listOf("Amazon"), report.disabledMerchants)
        assertEquals(listOf("Mock Premium"), report.negativeDiscounts)
        assertEquals(setOf("Mock Dual", "Roblox Robux", "Mock Url", "Mock Premium"), dataSource.merchantList)
    }

    @Test
    fun productionHasNoCardsRelaySourceYet() = runBlocking {
        val production = CardsRelayDataSource(SlackMessenger(), OperationMode.PRODUCTION, false)

        assertTrue(production.getDataList().isEmpty())
        assertEquals(0, production.getReport().merchants)
    }
}
