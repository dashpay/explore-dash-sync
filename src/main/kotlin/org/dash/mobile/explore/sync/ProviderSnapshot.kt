package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.process.data.MerchantData
import java.io.File
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset

/**
 * A provider's records from an earlier run, read back from that run's locations database.
 *
 * Every run stores each provider's records in the locations database's `from_providers`
 * table, and the time each provider was last fetched in [STATUS_TABLE]. When a provider
 * cannot be reached, its last good records can be published again instead of dropping
 * the provider, as long as they are not older than the caller allows.
 */
internal object ProviderSnapshot {
    const val STATUS_TABLE = "source_status"

    /** One provider's records from an earlier run, and when they were fetched from the provider. */
    data class Snapshot(val records: List<MerchantData>, val fetchedAt: Instant) {
        fun age(now: Instant): Duration = Duration.between(fetchedAt, now)
    }

    @Throws(SQLException::class)
    fun createStatusTable(connection: Connection) {
        connection.createStatement().use {
            it.execute("CREATE TABLE \"$STATUS_TABLE\" (\"source\" TEXT PRIMARY KEY, \"fetchedAt\" TEXT NOT NULL)")
        }
    }

    /** Records when each source's records in this locations database were fetched from the provider. */
    @Throws(SQLException::class)
    fun writeFetchedAt(connection: Connection, fetchedAt: Map<String, Instant>) {
        connection.prepareStatement("INSERT INTO \"$STATUS_TABLE\" (source, fetchedAt) VALUES (?, ?)").use { statement ->
            fetchedAt.forEach { (source, time) ->
                statement.setString(1, source)
                statement.setString(2, time.toString())
                statement.addBatch()
            }
            statement.executeBatch()
        }
    }

    /**
     * The [source]'s records in the locations database at [file], or null when it has none.
     * Databases written before [STATUS_TABLE] existed are dated from their file name,
     * at the start of that day, so their age is never understated.
     */
    fun load(file: File, source: String): Snapshot? =
        DriverManager.getConnection("jdbc:sqlite:${file.path}").use { connection ->
            val records = loadRecords(connection, source)
            if (records.isEmpty()) return null
            val fetchedAt = readFetchedAt(connection, source) ?: dateFromFileName(file) ?: return null
            Snapshot(records, fetchedAt)
        }

    /**
     * Writes provider records to a locations table (`from_providers` or `final`), with the
     * columns [loadRecords] reads back.
     */
    @Throws(SQLException::class)
    fun writeRecords(connection: Connection, tableName: String, data: List<MerchantData>) {
        val insertSQL = """
            INSERT INTO $tableName (
                merchantId,
                active, name, address1, address2, address3, address4,
                latitude, longitude, website, phone, territory, city,
                source, sourceId,
                type, redeemType, savingsPercentage, denominationsType,
                logoLocation, paymentMethod
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """.trimIndent()

        connection.prepareStatement(insertSQL).use { prepStatement ->
            for (merchant in data) {
                prepStatement.setString(1, merchant.merchantId)
                prepStatement.setInt(2, if (merchant.active == true) 1 else 0)
                prepStatement.setString(3, merchant.name)
                prepStatement.setString(4, merchant.address1)
                prepStatement.setString(5, merchant.address2)
                prepStatement.setString(6, merchant.address3)
                prepStatement.setString(7, merchant.address4)
                merchant.latitude?.let { prepStatement.setDouble(8, it) } ?: prepStatement.setNull(
                    8,
                    java.sql.Types.REAL
                )
                merchant.longitude?.let { prepStatement.setDouble(9, it) } ?: prepStatement.setNull(
                    9,
                    java.sql.Types.REAL
                )
                prepStatement.setString(10, merchant.website)
                prepStatement.setString(11, merchant.phone)
                prepStatement.setString(12, merchant.territory)
                prepStatement.setString(13, merchant.city)
                prepStatement.setString(14, merchant.source)
                prepStatement.setString(15, merchant.sourceId)
                prepStatement.setString(16, merchant.type)
                prepStatement.setString(17, merchant.redeemType)
                merchant.savingsPercentage?.let { prepStatement.setInt(18, it) } ?: prepStatement.setNull(
                    18,
                    java.sql.Types.INTEGER
                )
                prepStatement.setString(19, merchant.denominationsType)
                // Kept so a provider's records can be published again from this database.
                prepStatement.setString(20, merchant.logoLocation)
                prepStatement.setString(21, merchant.paymentMethod)
                prepStatement.addBatch()
            }
            prepStatement.executeBatch()
        }
    }

    @Throws(SQLException::class)
    fun loadRecords(connection: Connection, source: String): List<MerchantData> {
        val records = arrayListOf<MerchantData>()
        connection.prepareStatement("SELECT * FROM from_providers WHERE source = ? ORDER BY id").use { statement ->
            statement.setString(1, source)
            statement.executeQuery().use { rows ->
                val columns = (1..rows.metaData.columnCount).map { rows.metaData.getColumnName(it) }.toSet()
                // Columns added after the first locations databases were written.
                fun optional(name: String): String? = if (name in columns) rows.getString(name) else null
                while (rows.next()) {
                    records.add(
                        MerchantData(
                            // Not stored. Null, as a fresh CardsRelay record has them, not
                            // the "" default, which would change the published checksum.
                            deeplink = null,
                            coverImage = null,
                            merchantId = rows.getString("merchantId"),
                            active = rows.getInt("active") == 1,
                            name = rows.getString("name"),
                            address1 = rows.getString("address1"),
                            address2 = rows.getString("address2"),
                            address3 = rows.getString("address3"),
                            address4 = rows.getString("address4"),
                            latitude = rows.nullableDouble("latitude"),
                            longitude = rows.nullableDouble("longitude"),
                            website = rows.getString("website"),
                            phone = rows.getString("phone"),
                            territory = rows.getString("territory"),
                            city = rows.getString("city"),
                            source = rows.getString("source"),
                            sourceId = rows.getString("sourceId"),
                            type = rows.getString("type"),
                            redeemType = rows.getString("redeemType"),
                            savingsPercentage = rows.getInt("savingsPercentage").takeUnless { rows.wasNull() },
                            denominationsType = rows.getString("denominationsType"),
                            logoLocation = optional("logoLocation"),
                            paymentMethod = optional("paymentMethod")
                        )
                    )
                }
            }
        }
        return records
    }

    /** When [source]'s records were fetched, or null if this database does not record it. */
    @Throws(SQLException::class)
    fun readFetchedAt(connection: Connection, source: String): Instant? {
        val hasTable = connection.prepareStatement(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?"
        ).use { statement ->
            statement.setString(1, STATUS_TABLE)
            statement.executeQuery().use { it.next() }
        }
        if (!hasTable) return null
        return connection.prepareStatement("SELECT fetchedAt FROM \"$STATUS_TABLE\" WHERE source = ?").use { statement ->
            statement.setString(1, source)
            statement.executeQuery().use { rows ->
                if (rows.next()) Instant.parse(rows.getString(1)) else null
            }
        }
    }

    /** The start (UTC) of the day in a locations database's name, such as locations-TESTNET-2026-12-10.db. */
    fun dateFromFileName(file: File): Instant? =
        Regex("(\\d{4}-\\d{2}-\\d{2})\\.db$").find(file.name)?.groupValues?.get(1)?.let {
            runCatching { LocalDate.parse(it).atStartOfDay(ZoneOffset.UTC).toInstant() }.getOrNull()
        }

    private fun ResultSet.nullableDouble(column: String): Double? = getDouble(column).takeUnless { wasNull() }
}
