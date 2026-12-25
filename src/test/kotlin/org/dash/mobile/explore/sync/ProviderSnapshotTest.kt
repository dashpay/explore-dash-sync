package org.dash.mobile.explore.sync

import org.dash.mobile.explore.sync.process.CardsRelayDataSource
import org.dash.mobile.explore.sync.process.data.MerchantData
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.io.IOException
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.time.Instant

class ProviderSnapshotTest {

    @TempDir
    lateinit var dir: File

    private val cardsRelayRecord = MerchantData(
        deeplink = null,
        coverImage = null,
        merchantId = "6f1c0a52-fixed",
        active = true,
        name = "Mock Premium",
        address1 = "online",
        address2 = null,
        address3 = null,
        address4 = null,
        latitude = null,
        longitude = null,
        website = null,
        phone = null,
        territory = "",
        city = null,
        source = "CardsRelay",
        sourceId = "6f1c0a52-fixed",
        type = "online",
        redeemType = "number",
        savingsPercentage = -150,
        denominationsType = "fixed",
        logoLocation = "https://example.com/logo.png",
        paymentMethod = "gift card"
    )

    private val ctxRecord = cardsRelayRecord.copy(
        merchantId = "ctx-1",
        name = "Target",
        source = "CTX",
        sourceId = "ctx-1",
        latitude = 34.05,
        longitude = -118.25,
        type = "physical",
        savingsPercentage = 300
    )

    private fun withConnection(file: File, block: (Connection) -> Unit) =
        DriverManager.getConnection("jdbc:sqlite:${file.path}").use(block)

    private fun createFromProviders(connection: Connection) {
        val sql = javaClass.classLoader.getResourceAsStream("create_from_providers_table.sql")!!
            .bufferedReader().use { it.readText() }
        connection.createStatement().use { it.execute(sql) }
    }

    @Test
    fun readsBackOneProvidersRecordsAsWritten() {
        val file = File(dir, "locations-TESTNET-2026-12-10.db")
        val fetchedAt = Instant.parse("2026-12-11T08:30:00Z")
        withConnection(file) { connection ->
            createFromProviders(connection)
            ProviderSnapshot.writeRecords(connection, "from_providers", listOf(ctxRecord, cardsRelayRecord))
            ProviderSnapshot.createStatusTable(connection)
            ProviderSnapshot.writeFetchedAt(connection, mapOf("CTX" to Instant.now(), "CardsRelay" to fetchedAt))
        }

        val snapshot = ProviderSnapshot.load(file, "CardsRelay")!!

        assertEquals(listOf(cardsRelayRecord), snapshot.records)
        assertEquals(fetchedAt, snapshot.fetchedAt)
    }

    @Test
    fun publishesTheSameRecordsAsAFreshCatalogue() {
        val fresh = CardsRelayDataSource(SlackMessenger(), OperationMode.TESTNET, false).processCatalogue(
            listOf(
                CardsRelayDataSource.Endpoint.CatalogEntry(
                    id = "6f1c0a52-range",
                    name = "Mock Premium",
                    displayName = null,
                    mode = "range",
                    preferred = null,
                    cardsRelayMerchantId = null,
                    logoUrl = "https://example.com/logo.png",
                    website = null,
                    countries = listOf("US"),
                    currency = "USD",
                    channel = null,
                    enabled = true,
                    redeemType = null,
                    denominationsType = "range",
                    savingsPercentage = -150,
                    delivery = null
                )
            )
        )

        val snapshot = ProviderSnapshot.load(
            locationsDb("fresh.db", Instant.now(), *fresh.toTypedArray()),
            "CardsRelay"
        )!!

        assertEquals(fresh, snapshot.records)
    }

    @Test
    fun datesAnOlderDatabaseFromItsFileName() {
        // Written before source_status, logoLocation and paymentMethod existed.
        val file = File(dir, "tmp-locations-TESTNET-2026-12-10.db")
        withConnection(file) { connection ->
            connection.createStatement().use {
                it.execute(
                    """
                    CREATE TABLE from_providers (merchantId TEXT, id INTEGER PRIMARY KEY AUTOINCREMENT,
                        active INTEGER DEFAULT 1, name TEXT, address1 TEXT, address2 TEXT, address3 TEXT,
                        address4 TEXT, latitude REAL, longitude REAL, website TEXT, phone TEXT,
                        territory TEXT, city TEXT, source TEXT, sourceId TEXT, type TEXT,
                        redeemType TEXT, savingsPercentage INTEGER, denominationsType TEXT)
                    """.trimIndent()
                )
                it.execute(
                    "INSERT INTO from_providers (merchantId, active, name, source, sourceId, type, savingsPercentage)" +
                        " VALUES ('a-range', 0, 'Mock Url', 'CardsRelay', 'a-range', 'online', 500)"
                )
            }
        }

        val snapshot = ProviderSnapshot.load(file, "CardsRelay")!!

        assertEquals(Instant.parse("2026-12-10T00:00:00Z"), snapshot.fetchedAt)
        val record = snapshot.records.single()
        assertEquals("Mock Url", record.name)
        assertEquals(false, record.active)
        assertEquals(500, record.savingsPercentage)
        assertNull(record.logoLocation)
    }

    @Test
    fun hasNothingForAProviderWithoutRecords() {
        val file = File(dir, "locations-TESTNET-2026-12-10.db")
        withConnection(file) { connection ->
            createFromProviders(connection)
            ProviderSnapshot.writeRecords(connection, "from_providers", listOf(ctxRecord))
        }

        assertNull(ProviderSnapshot.load(file, "CardsRelay"))
    }

    @Test
    fun publishesThePreviousRunsDataButNothingOlder() {
        // The sync runs every 14 days.
        val now = Instant.parse("2026-12-11T12:00:00Z")

        assertTrue(SyncProcessor.isRecentEnough(now.minus(Duration.ofDays(14)), now))
        assertTrue(SyncProcessor.isRecentEnough(now.minus(Duration.ofDays(15)), now))
        assertFalse(SyncProcessor.isRecentEnough(now.minus(Duration.ofDays(15)).minusSeconds(1), now))
        assertFalse(SyncProcessor.isRecentEnough(now.minus(Duration.ofDays(28)), now))
    }

    private fun locationsDb(name: String, fetchedAt: Instant, vararg records: MerchantData): File {
        val file = File(dir, name)
        withConnection(file) { connection ->
            createFromProviders(connection)
            ProviderSnapshot.writeRecords(connection, "from_providers", records.toList())
            ProviderSnapshot.createStatusTable(connection)
            ProviderSnapshot.writeFetchedAt(connection, mapOf("CardsRelay" to fetchedAt))
        }
        return file
    }

    @Test
    fun prefersAnEarlierRunTodayOverThePreviousDay() {
        val now = Instant.now()
        val today = locationsDb("today.db", now.minusSeconds(3600), cardsRelayRecord.copy(active = false))
        var previousDayRead = false

        val snapshot = SyncProcessor(OperationMode.TESTNET, offlineMode = true).newestLastGoodData(
            "CardsRelay",
            { today },
            {
                previousDayRead = true
                null
            }
        )!!

        assertEquals(now.minusSeconds(3600), snapshot.fetchedAt)
        assertEquals(false, snapshot.records.single().active)
        assertFalse(previousDayRead)
    }

    @Test
    fun usesThePreviousDayWhenTodayHasNoLastGoodData() {
        val now = Instant.now()
        val yesterday = now.minus(Duration.ofDays(1))
        val previous = locationsDb("previous.db", yesterday, cardsRelayRecord)
        val withoutCardsRelay = locationsDb("without.db", now, ctxRecord)
        val processor = SyncProcessor(OperationMode.TESTNET, offlineMode = true)

        val unusable = listOf<() -> File?>({ null }, { withoutCardsRelay }, { throw IOException("unreachable") })
        unusable.forEach { today ->
            assertEquals(yesterday, processor.newestLastGoodData("CardsRelay", today, { previous })?.fetchedAt)
        }

        val expired = locationsDb("expired.db", now.minus(Duration.ofDays(16)), cardsRelayRecord)
        assertNull(processor.newestLastGoodData("CardsRelay", { null }, { expired }))
    }
}
