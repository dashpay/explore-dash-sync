package org.dash.mobile.explore.sync.process

import com.google.gson.JsonArray
import com.google.gson.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class CTXLocationSanityCheckTest {

    private fun location(id: String, latitude: Double, longitude: Double) = JsonObject().apply {
        addProperty("id", id)
        addProperty("latitude", latitude)
        addProperty("longitude", longitude)
    }

    /** [count] locations with distinct ids, each on its own point ~110 m apart. */
    private fun distinctLocations(count: Int, idOffset: Int = 0): List<JsonObject> =
        (0 until count).map { i ->
            location("loc-${i + idOffset}", 30.0 + (i / 1000) * 0.001, -90.0 + (i % 1000) * 0.001)
        }

    private fun pages(vararg pages: List<JsonObject>) = JsonArray().apply {
        pages.forEach { page -> page.forEach { add(it) } }
    }

    @Test
    fun cleanPageSetPasses() {
        val all = distinctLocations(10_000)
        val result = CTXLocationSanityCheck.check(pages(all.subList(0, 5000), all.subList(5000, 10_000)), 10_000)

        assertTrue(result.passed, result.summary())
        assertEquals(10_000, result.distinctIds)
        assertEquals(0, result.repeatedIdCount)
        assertEquals(10_000, result.distinctPoints)
    }

    @Test
    fun cleanPageSetWithSomeSharedPointsAndUnlocatedRecordsPasses() {
        // Malls: 20% of locations share a point with another store. Plus records with no
        // coordinates, which do not count as physical points.
        val all = distinctLocations(8000) +
            (0 until 2000).map { location("mall-$it", 30.0, -90.0 + (it % 1000) * 0.001) } +
            (0 until 50).map { location("nocoord-$it", 0.0, 0.0) }
        val result = CTXLocationSanityCheck.check(pages(all), all.size)

        assertTrue(result.passed, result.summary())
        assertEquals(10_000, result.locatedRecords)
        assertEquals(8000, result.distinctPoints)
    }

    @Test
    fun overlappingPagesFail() {
        // pagination.total says 10,000 but page 2 repeats most of page 1, so ~4,000
        // locations never arrive although the record count matches.
        val all = distinctLocations(10_000)
        val page1 = all.subList(0, 5000)
        val page2 = all.subList(1000, 5000) + all.subList(9000, 10_000)
        val result = CTXLocationSanityCheck.check(pages(page1, page2), 10_000)

        assertFalse(result.passed)
        assertEquals(10_000, result.received)
        assertEquals(6000, result.distinctIds)
        assertEquals(4000, result.repeatedIdCount)
        assertEquals(CTXLocationSanityCheck.REPEATED_ID_SAMPLE_SIZE, result.repeatedIdSample.size)
        assertTrue(result.repeatedIdSample.all { it.second == 2 })
        assertTrue(result.failures.single().contains("distinct location ids"), result.failures.toString())
    }

    @Test
    fun shortfallWithinToleranceStillPasses() {
        // A handful of repeats (e.g. a location inserted mid-walk shifting a page) is
        // within tolerance: max(10, 0.1% of 20,000 = 20) = 20.
        val all = distinctLocations(20_000)
        val withRepeats = all.subList(0, 19_985) + all.subList(0, 15)
        val result = CTXLocationSanityCheck.check(pages(withRepeats), 20_000)

        assertTrue(result.passed, result.summary())
        assertEquals(20, result.allowedMissingIds)
        assertEquals(15, result.repeatedIdCount)
    }

    @Test
    fun shortfallJustPastToleranceFails() {
        val all = distinctLocations(20_000)
        val withRepeats = all.subList(0, 19_979) + all.subList(0, 21)
        val result = CTXLocationSanityCheck.check(pages(withRepeats), 20_000)

        assertFalse(result.passed)
    }

    @Test
    fun copiedCoordinatesFail() {
        // 1,000 real locations, each copied under 11 merchants with fresh ids: ids all
        // check out, but there are only 1,000 distinct points for 11,000 records.
        val real = distinctLocations(1000)
        val copies = (0 until 11).flatMap { merchant ->
            real.map { r ->
                location(
                    "m$merchant-${r["id"].asString}",
                    // Jitter below the 4 dp rounding must not hide the copies.
                    r["latitude"].asDouble + merchant * 0.000001,
                    r["longitude"].asDouble
                )
            }
        }
        val result = CTXLocationSanityCheck.check(pages(copies), copies.size)

        assertFalse(result.passed)
        assertEquals(11_000, result.distinctIds)
        assertEquals(1000, result.distinctPoints)
        assertTrue(result.failures.single().contains("distinct coordinates"), result.failures.toString())
    }

    @Test
    fun bothFailuresAreReported() {
        val real = distinctLocations(1000)
        val copied = (0 until 5).flatMap { real }
        val result = CTXLocationSanityCheck.check(pages(copied), 5000)

        assertEquals(2, result.failures.size, result.failures.toString())
    }
}
