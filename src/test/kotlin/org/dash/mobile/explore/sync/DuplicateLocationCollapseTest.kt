package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.process.data.MerchantData
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class DuplicateLocationCollapseTest {

    private val merger = MerchantLocationMerger(false)

    private fun store(
        source: String,
        merchantId: String,
        sourceId: String,
        name: String,
        lat: Double,
        lon: Double,
        address: String = "1 Main St",
        savings: Int = 100
    ) = MerchantData(
        merchantId = merchantId,
        sourceId = sourceId,
        source = source,
        name = name,
        type = "physical",
        address1 = address,
        city = "Springfield",
        latitude = lat,
        longitude = lon,
        savingsPercentage = savings,
        redeemType = "barcode",
        denominationsType = "min-max"
    )

    private fun online(source: String, merchantId: String, sourceId: String, name: String) = MerchantData(
        merchantId = merchantId,
        sourceId = sourceId,
        source = source,
        name = name,
        type = "online",
        address1 = "online",
        latitude = null,
        longitude = null,
        savingsPercentage = 200,
        redeemType = "barcode",
        denominationsType = "fixed"
    )

    // Names are unique to this test: MerchantNameNormalizer is a process-wide singleton.
    @Test
    fun repeatedSourceRecordsCollapseAndProvidersAreKept() {
        val ctx = listOf(
            // CTX /locations returning the same location id twice
            store("CTX", "ctx-wren", "loc-1", "Wren Pharmacy", 41.000001, -74.000001),
            store("CTX", "ctx-wren", "loc-2", "Wren Pharmacy", 41.5, -74.5),
            store("CTX", "ctx-wren", "loc-1", "Wren Pharmacy", 41.000001, -74.000001),
            // an online merchant listed under several location ids
            online("CTX", "ctx-mock", "mock-1", "Mock Heron Url"),
            online("CTX", "ctx-mock", "mock-2", "Mock Heron Url"),
            online("CTX", "ctx-mock", "mock-3", "Mock Heron Url")
        )
        val piggyCards = listOf(
            // PiggyCards repeating one storefront
            store("PiggyCards", "7", "7", "Basalt Outfitters", 35.25, -80.75, "9 Elm St"),
            store("PiggyCards", "7", "7", "Basalt Outfitters", 35.25, -80.75, "9 Elm St")
        )

        val result = merger.combineMerchants(listOf(ctx, piggyCards))

        val wren = result.merchants.filter { it.name == "Wren Pharmacy" }
        assertEquals(2, wren.size)
        assertEquals(setOf(41.000001, 41.5), wren.map { it.latitude }.toSet())
        assertEquals(1, result.merchants.count { it.name == "Mock Heron Url" })
        assertEquals(1, result.merchants.count { it.name == "Basalt Outfitters" })

        val merchantIds = result.merchants.map { it.merchantId }.toSet()
        val providers = result.giftCardProviders.filter {
            it.sourceId in setOf("ctx-wren", "ctx-mock", "7")
        }
        assertEquals(3, providers.size)
        assertEquals(setOf("CTX", "PiggyCards"), providers.map { it.provider }.toSet())
        assertTrue(providers.all { it.merchantId in merchantIds })
    }

    @Test
    fun unmatchedStorefrontFromBothSourcesKeepsTheBestDetails() {
        // CTX sends no street address for some stores, so the matcher can miss them;
        // both records then share a merchant id and a pin.
        val ctxRecord = store("CTX", "m-kestrel", "loc-9", "Kestrel Pizza", 27.84051, -82.79291, address = "", savings = 0)
        val piggyRecord = store("PiggyCards", "m-kestrel", "45", "Kestrel Pizza", 27.84049, -82.79288, "11125 Park Blvd", 350)

        val result = merger.collapseDuplicateLocations(listOf(ctxRecord, piggyRecord))

        val kept = result.single()
        assertEquals("CTX", kept.source)
        assertEquals("loc-9", kept.sourceId)
        assertEquals("11125 Park Blvd", kept.address1)
        assertEquals(350, kept.savingsPercentage)
    }

    @Test
    fun distinctMerchantsAndNearbyStoresAreNotCollapsed() {
        val records = listOf(
            store("CTX", "m-alder-a", "a1", "Alder Market", 30.4700, -97.8076),
            // same name and spot but another merchant id: its providers need this row
            store("PiggyCards", "m-alder-b", "b1", "Alder Market", 30.4700, -97.8076),
            // same merchant, a second store about 30 m away
            store("CTX", "m-alder-a", "a2", "Alder Market", 30.4703, -97.8076),
            // same merchant and spot, but the online record
            online("CTX", "m-alder-a", "m-alder-a", "Alder Market")
        )

        assertEquals(records, merger.collapseDuplicateLocations(records))
    }
}
