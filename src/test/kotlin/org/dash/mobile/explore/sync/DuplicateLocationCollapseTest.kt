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
        savings: Int = 100,
        city: String = "Springfield",
        territory: String = "Illinois",
        active: Boolean = true
    ) = MerchantData(
        merchantId = merchantId,
        sourceId = sourceId,
        source = source,
        name = name,
        type = "physical",
        address1 = address,
        city = city,
        territory = territory,
        active = active,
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

    // Addresses below are real CTX and PiggyCards ones.
    @Test
    fun neighbouringStoresWithOnePointAreKept() {
        val records = listOf(
            store("CTX", "m-tern", "t1", "Tern Stores", 34.1405, -117.9994, "735 E Huntington Dr"),
            store("CTX", "m-tern", "t2", "Tern Stores", 34.1405, -117.9994, "737 E Huntington Dr"),
            // Hawaii's numbers start with a district
            store("CTX", "m-tern", "t3", "Tern Stores", 21.3595, -158.0477, "91-3575 Kauluakoko St"),
            store("CTX", "m-tern", "t4", "Tern Stores", 21.3595, -158.0477, "91-1001 Kauluakoko St"),
            // no street number: one source would not describe one store in two ways
            store("PiggyCards", "m-tern", "5", "Tern Stores", 40.6961, -74.1770, "Terminal C, Space 86"),
            store("PiggyCards", "m-tern", "5", "Tern Stores", 40.6961, -74.1770, "Terminal C, Space B-50"),
            // "6th" is a street name, not a number that differs from 40
            store("PiggyCards", "m-tern", "5", "Tern Stores", 32.7197, -117.1595, "6th Ave & Main"),
            store("PiggyCards", "m-tern", "5", "Tern Stores", 32.7197, -117.1595, "40 Main St")
        )

        assertEquals(records, merger.collapseDuplicateLocations(records))
        // and a repeat of each still finds its own store
        assertEquals(records, merger.collapseDuplicateLocations(records + records.reversed()))
    }

    @Test
    fun spellingsOfOneAddressCollapse() {
        listOf(
            "6170 West Grand Ave" to "6170 W. Grand Avenue",
            "9165-D Roosevelt Highway" to "9165-D Roosevelt Hwy Ste D",
            "1350 6th Ave Ste 185" to "1350 Sixth Ave Ste 185 Ste 185",
            "607 REISTERSTOWN RD" to "607 Reisterstown Rd Ste A",
            "I-90 Service Area, 3E" to "I-90 SERVICE AREA 3E"
        ).forEach { (first, second) ->
            val records = listOf(
                store("CTX", "m-siskin", "s1", "Siskin Cafe", 42.3899, -87.9593, first),
                store("CTX", "m-siskin", "s2", "Siskin Cafe", 42.3899, -87.9593, second)
            )
            assertEquals(listOf(records[0]), merger.collapseDuplicateLocations(records), "$first / $second")
        }
    }

    @Test
    fun storesWithoutAPositionCollapseOnlyWhenTheAddressIsTheSame() {
        val omaha = store("PiggyCards", "m-plover", "9", "Plover Coffee", 0.0, 0.0, "12500 K Plaza", city = "Omaha")
        val papillion = omaha.copy(address1 = "11650 S 73rd St", city = "Papillion")
        val sameStreetElsewhere = omaha.copy(city = "Lincoln")
        val noAddress = omaha.copy(address1 = "")
        val records = listOf(omaha, papillion, sameStreetElsewhere, noAddress)

        assertEquals(records, merger.collapseDuplicateLocations(records + omaha.copy()))

        val unknown = records.map { it.copy(latitude = null, longitude = null) }
        assertEquals(unknown, merger.collapseDuplicateLocations(unknown + unknown[1].copy()))
    }

    @Test
    fun storeNameInPlaceOfAnAddressTakesTheStreetAddress() {
        val ctx = store(
            "CTX", "m-petrel", "p1", "Petrel Tools", 24.7133, -81.0832, "The Petrel Tools #6302",
            city = "Marathon", territory = "Florida"
        )
        val piggyCards = store(
            "PiggyCards", "m-petrel", "12", "Petrel Tools", 24.7133, -81.0832, "4555 Overseas Highway",
            city = "Marathon", territory = "Florida"
        )

        assertEquals(
            listOf(ctx.copy(address1 = "4555 Overseas Highway")),
            merger.collapseDuplicateLocations(listOf(ctx, piggyCards))
        )
        // a street address is never replaced by a store name
        assertEquals(
            listOf(piggyCards),
            merger.collapseDuplicateLocations(listOf(piggyCards, ctx))
        )
    }

    @Test
    fun badlyParsedCityDoesNotReplaceAKnownOne() {
        val ctx = store("CTX", "m-dunlin", "d1", "Dunlin Pizza", 39.5062, -119.8050, "", city = "Reno", territory = "Nevada")
        val piggyCards = store(
            "PiggyCards", "m-dunlin", "45", "Dunlin Pizza", 39.5062, -119.8050, "83 W Plumb Lane",
            city = "Lakeside Dr", territory = "Unknown"
        )

        assertEquals(
            listOf(ctx.copy(address1 = "83 W Plumb Lane")),
            merger.collapseDuplicateLocations(listOf(ctx, piggyCards))
        )
    }

    @Test
    fun inactiveRecordNeitherSetsTheDiscountNorHidesTheStore() {
        val active = store("CTX", "m-godwit", "g1", "Godwit Books", 41.25, -96.0, savings = 100)
        val inactive = store("PiggyCards", "m-godwit", "8", "Godwit Books", 41.25, -96.0, savings = 900, active = false)

        assertEquals(listOf(active), merger.collapseDuplicateLocations(listOf(active, inactive)))
        assertEquals(
            listOf(inactive.copy(active = true, savingsPercentage = 100)),
            merger.collapseDuplicateLocations(listOf(inactive, active))
        )
    }
}
