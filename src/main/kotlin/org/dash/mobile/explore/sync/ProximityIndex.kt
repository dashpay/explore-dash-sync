package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.process.data.MerchantData
import kotlin.math.cos
import kotlin.math.floor
import kotlin.math.max
import kotlin.math.sin

/**
 * Narrows the rows that can lie within [maxDistanceMiles] of a point, so a caller
 * measures the great-circle distance to a handful of rows instead of every row.
 *
 * Each row is placed on a sphere of the earth's radius and bucketed into cubes whose
 * side is at least [maxDistanceMiles]. The straight-line distance between two points
 * on a sphere never exceeds their great-circle distance, so every row within
 * [maxDistanceMiles] of a point is in that point's cube or one of the 26 around it.
 * Working in three dimensions avoids special cases at the poles and at the 180th
 * meridian, which a latitude/longitude grid would need.
 *
 * [candidates] returns a superset of the rows within range, in ascending index order;
 * the caller still applies its exact distance test.
 */
internal class ProximityIndex(
    private val data: List<MerchantData>,
    indices: List<Int>,
    maxDistanceMiles: Double
) {
    private data class Cell(val x: Long, val y: Long, val z: Long)

    private val indices = indices.toIntArray()

    /** False when the distance is not a usable cube size; every query then returns all rows. */
    private val enabled = maxDistanceMiles.isFinite() && maxDistanceMiles > 0.0

    // The margin keeps rounding in the coordinate conversion from moving a row that is
    // exactly maxDistance away more than one cube over; a larger cube only adds candidates.
    private val cellSize = max(maxDistanceMiles, MIN_CELL_SIZE_MILES) * (1.0 + CELL_MARGIN)

    private val cells = HashMap<Cell, IntArrayList>()

    /** Rows whose coordinates cannot be placed on the sphere; they are candidates for every point. */
    private val unplaced = IntArrayList()

    init {
        if (enabled) {
            for (index in this.indices) {
                val row = data[index]
                val cell = cellOf(row.latitude, row.longitude)
                if (cell == null) {
                    unplaced.add(index)
                } else {
                    cells.getOrPut(cell) { IntArrayList() }.add(index)
                }
            }
        }
    }

    /** Indices of the rows that may be within range of ([latitude], [longitude]), ascending. */
    fun candidates(latitude: Double, longitude: Double): IntArray {
        val center = if (enabled) cellOf(latitude, longitude) else null
        if (center == null) {
            return indices.copyOf()
        }
        val result = IntArrayList()
        result.addAll(unplaced)
        for (dx in -1L..1L) {
            for (dy in -1L..1L) {
                for (dz in -1L..1L) {
                    cells[Cell(center.x + dx, center.y + dy, center.z + dz)]?.let { result.addAll(it) }
                }
            }
        }
        return result.toSortedArray()
    }

    private fun cellOf(latitude: Double?, longitude: Double?): Cell? {
        if (latitude == null || longitude == null) return null
        // The haversine formula only gives a great-circle distance for real latitudes.
        if (!latitude.isFinite() || !longitude.isFinite() || latitude < -90.0 || latitude > 90.0) return null
        val lat = Math.toRadians(latitude)
        val lon = Math.toRadians(longitude)
        val x = EARTH_RADIUS_MILES * cos(lat) * cos(lon)
        val y = EARTH_RADIUS_MILES * cos(lat) * sin(lon)
        val z = EARTH_RADIUS_MILES * sin(lat)
        return Cell(floor(x / cellSize).toLong(), floor(y / cellSize).toLong(), floor(z / cellSize).toLong())
    }

    /** A growable list of ints, to avoid boxing 100k+ indices. */
    private class IntArrayList {
        private var values = IntArray(4)
        private var size = 0

        fun add(value: Int) {
            if (size == values.size) values = values.copyOf(size * 2)
            values[size++] = value
        }

        fun addAll(other: IntArrayList) {
            if (size + other.size > values.size) values = values.copyOf(max(size + other.size, size * 2))
            System.arraycopy(other.values, 0, values, size, other.size)
            size += other.size
        }

        fun toSortedArray(): IntArray = values.copyOf(size).also { it.sort() }
    }

    private companion object {
        /** Must match the radius MerchantLocationMerger uses for its haversine distance. */
        const val EARTH_RADIUS_MILES = 3959.0
        const val MIN_CELL_SIZE_MILES = 0.001
        const val CELL_MARGIN = 1e-4
    }
}
