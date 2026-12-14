package org.dash.mobile.explore.sync.process

import com.google.gson.JsonArray
import com.google.gson.JsonObject
import org.dash.mobile.explore.sync.OperationMode
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.junit.jupiter.api.Assertions.assertEquals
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
}
