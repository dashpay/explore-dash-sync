package org.dash.mobile.explore.sync.process

import com.google.gson.JsonNull
import com.google.gson.JsonObject
import org.dash.mobile.explore.sync.OperationMode
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test

class CTXSpendDataSourceTest {

    private val dataSource = CTXSpendDataSource(SlackMessenger(), OperationMode.TESTNET, false)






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
