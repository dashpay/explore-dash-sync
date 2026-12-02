package org.dash.mobile.explore.sync.process

import com.google.gson.JsonArray
import kotlin.math.ceil
import kotlin.math.max
import kotlin.math.pow
import kotlin.math.roundToLong

/**
 * Sanity checks on the full set of records read from CTX's paged GET /locations, run
 * before any of it reaches the database. They exist because CTX regressions have
 * produced plausible-looking but wrong data that the sync would otherwise publish:
 *
 * - Overlapping pages (staging, 2026-12): 113,711 rows but only 72,735 distinct ids, so
 *   about 40k real locations were missing and others appeared several times.
 * - Copied locations (/dcg/locations, 2026-12): only 10,000 real locations, each copied
 *   under about 11 merchants, so ~110k rows sat on ~10k distinct points.
 *
 * Healthy production (2026-12-02) for reference: 114,348 locations, 114,348 distinct ids,
 * 111,864 distinct points (ratio ~0.978).
 */
object CTXLocationSanityCheck {
    /**
     * Distinct ids may fall short of pagination.total by at most this fraction (0.1%)
     * or [MIN_MISSING_ID_ALLOWANCE], whichever is larger. A healthy run has zero
     * shortfall; the slack only absorbs a location being added or removed mid-walk.
     */
    const val MAX_MISSING_ID_FRACTION = 0.001
    const val MIN_MISSING_ID_ALLOWANCE = 10

    /**
     * Distinct points (lat/lon rounded to [COORDINATE_DECIMALS] dp, about 11 m) must be
     * at least this fraction of the located records. Healthy data sits near 0.98 (malls
     * and shared storefronts account for the rest); the copied-location failure was
     * about 0.09. 0.5 is far from both.
     */
    const val MIN_DISTINCT_POINT_RATIO = 0.5
    const val COORDINATE_DECIMALS = 4

    /** How many repeated ids to list in logs and the failure message. */
    const val REPEATED_ID_SAMPLE_SIZE = 5

    private val COORDINATE_SCALE = 10.0.pow(COORDINATE_DECIMALS)

    data class Result(
        val received: Int,
        val expectedTotal: Int,
        val distinctIds: Int,
        /** Number of ids that appear on more than one record. */
        val repeatedIdCount: Int,
        /** Up to [REPEATED_ID_SAMPLE_SIZE] repeated ids, with how many times each was seen. */
        val repeatedIdSample: List<Pair<String, Int>>,
        val allowedMissingIds: Int,
        /** Records with a non-zero coordinate; records without one are not physical points. */
        val locatedRecords: Int,
        val distinctPoints: Int,
        val failures: List<String>,
    ) {
        val passed: Boolean get() = failures.isEmpty()

        val distinctPointRatio: Double
            get() = if (locatedRecords == 0) 1.0 else distinctPoints.toDouble() / locatedRecords

        fun summary(): String =
            "received $received records, pagination.total $expectedTotal, distinct ids $distinctIds" +
                " (allowed shortfall $allowedMissingIds), repeated ids $repeatedIdCount" +
                (if (repeatedIdSample.isEmpty()) "" else " e.g. ${formatSample()}") +
                ", located records $locatedRecords, distinct points $distinctPoints" +
                " (ratio ${"%.3f".format(distinctPointRatio)}, minimum $MIN_DISTINCT_POINT_RATIO)"

        internal fun formatSample() = repeatedIdSample.joinToString(", ") { (id, count) -> "$id x$count" }
    }

    /**
     * Checks [locations], the flattened records (see CTXSpendDataSource.flattenLocation:
     * string `id`, numeric `latitude`/`longitude`, 0.0 when absent), against the
     * [expectedTotal] that /locations reported in its pagination.
     */
    fun check(locations: JsonArray, expectedTotal: Int): Result {
        val idCounts = HashMap<String, Int>(locations.size() * 2)
        val points = HashSet<Pair<Long, Long>>(locations.size() * 2)
        var located = 0

        locations.forEach { element ->
            val record = element.asJsonObject
            val id = record.get("id")?.takeIf { it.isJsonPrimitive }?.asString.orEmpty()
            if (id.isNotEmpty()) {
                idCounts.merge(id, 1) { a, b -> a + b }
            }
            val latitude = record.get("latitude")?.takeIf { it.isJsonPrimitive }?.asDouble ?: 0.0
            val longitude = record.get("longitude")?.takeIf { it.isJsonPrimitive }?.asDouble ?: 0.0
            if (latitude != 0.0 || longitude != 0.0) {
                located++
                points.add(round(latitude) to round(longitude))
            }
        }

        val repeated = idCounts.filterValues { it > 1 }
        val repeatedSample = repeated.entries
            .sortedWith(compareByDescending<Map.Entry<String, Int>> { it.value }.thenBy { it.key })
            .take(REPEATED_ID_SAMPLE_SIZE)
            .map { it.key to it.value }
        val allowedMissing = max(MIN_MISSING_ID_ALLOWANCE, ceil(expectedTotal * MAX_MISSING_ID_FRACTION).toInt())

        val failures = mutableListOf<String>()
        val distinctIds = idCounts.size
        if (distinctIds < expectedTotal - allowedMissing) {
            failures.add(
                "only $distinctIds distinct location ids for pagination.total $expectedTotal" +
                    " (${locations.size()} records received, ${repeated.size} ids repeated);" +
                    " /locations pages likely overlap"
            )
        }
        if (located > 0 && points.size < located * MIN_DISTINCT_POINT_RATIO) {
            failures.add(
                "only ${points.size} distinct coordinates for $located located records" +
                    " (minimum ratio $MIN_DISTINCT_POINT_RATIO); locations are likely copied across merchants"
            )
        }

        return Result(
            received = locations.size(),
            expectedTotal = expectedTotal,
            distinctIds = distinctIds,
            repeatedIdCount = repeated.size,
            repeatedIdSample = repeatedSample,
            allowedMissingIds = allowedMissing,
            locatedRecords = located,
            distinctPoints = points.size,
            failures = failures,
        )
    }

    private fun round(coordinate: Double): Long = (coordinate * COORDINATE_SCALE).roundToLong()
}
