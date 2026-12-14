package org.dash.mobile.explore.sync.process

import com.google.gson.JsonArray
import com.google.gson.JsonNull
import com.google.gson.JsonObject
import org.dash.mobile.explore.sync.OperationMode
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test

class CTXSpendDataSourceTest {

    private val dataSource = CTXSpendDataSource(SlackMessenger(), OperationMode.TESTNET, false)

    private fun location(id: String, merchantId: String) = JsonObject().apply {
        addProperty("id", id)
        addProperty("merchantId", merchantId)
    }

    private fun records(vararg locations: JsonObject) = JsonArray().apply { locations.forEach { add(it) } }

    @Test
    fun keepsOnlyTheRequestedMerchantsLocations() {
        // The merchant filter matches names, so "Gap" can also bring back Baby Gap's stores.
        val response = records(location("a", "gap"), location("b", "baby-gap"), location("c", "gap"))

        val kept = dataSource.keepMerchantLocations("gap", response, hashSetOf())

        assertEquals(listOf("a", "c"), kept.map { it["id"].asString })
    }

    @Test
    fun keepsEachLocationOnce() {
        val seen = hashSetOf<String>()
        dataSource.keepMerchantLocations("gap", records(location("a", "gap")), seen)

        val kept = dataSource.keepMerchantLocations(
            "gap",
            records(location("a", "gap"), location("b", "gap"), location("b", "gap")),
            seen
        )

        assertEquals(listOf("b"), kept.map { it["id"].asString })
        assertEquals(setOf("a", "b"), seen)
    }

    @Test
    fun skipsRecordsWithNoId() {
        // Without this, every id-less record shares the "" dedupe slot: the first is kept
        // with an empty sourceId and the rest vanish silently across all merchants.
        val idless = JsonObject().apply { addProperty("merchantId", "gap") }
        val blankId = location("", "gap")
        val seen = hashSetOf<String>()

        val kept = dataSource.keepMerchantLocations(
            "gap",
            records(idless, location("a", "gap"), blankId),
            seen
        )

        assertEquals(listOf("a"), kept.map { it["id"].asString })
        assertEquals(setOf("a"), seen)
    }

    @Test
    fun synthesizedOnlineRecordsCarryNoCoordinates() {
        // 0.0 would publish every online merchant at Null Island, and bucket them all
        // under one key in coordinatePriorityMatching, which skips nulls but not zeroes.
        val merchant = JsonObject().apply { addProperty("name", "Target") }

        val location = dataSource.syntheticOnlineLocation("target", merchant)

        assertFalse(location.has("latitude"), "synthetic online record must not set a latitude")
        assertFalse(location.has("longitude"), "synthetic online record must not set a longitude")
    }

    @Test
    fun survivesAJsonNullName() {
        // Gson returns a JsonNull instance for "name": null, and JsonNull.getAsString()
        // throws, which aborted the whole sync rather than this one merchant.
        val merchant = JsonObject().apply { add("name", JsonNull.INSTANCE) }

        val location = dataSource.syntheticOnlineLocation("target", merchant)

        assertEquals("", location["name"].asString)
    }
}
