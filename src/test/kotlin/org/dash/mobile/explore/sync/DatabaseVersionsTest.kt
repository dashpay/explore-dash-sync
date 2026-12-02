package org.dash.mobile.explore.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class DatabaseVersionsTest {

    @Test
    fun releasedWalletsNeverGetCardsRelay() {
        // v4 is what every released wallet downloads; it must stay free of CardsRelay.
        val v4 = SyncProcessor.DATABASE_VERSIONS.single { it.number == 4 }
        assertEquals(false, v4.includesCardsRelay)

        val versions = SyncProcessor.versionsToPublish(true, "without", "with")
        versions.filterKeys { !it.includesCardsRelay }.values.forEach { assertEquals("without", it) }
        versions.filterKeys { it.includesCardsRelay }.values.forEach { assertEquals("with", it) }
    }

    @Test
    fun publishesEveryVersionWhenCardsRelayIsAvailable() {
        val versions = SyncProcessor.versionsToPublish(true, "without", "with")

        assertEquals(SyncProcessor.DATABASE_VERSIONS.toSet(), versions.keys)
        assertEquals("with", versions.entries.single { it.key.number == 5 }.value)
    }

    @Test
    fun skipsCardsRelayVersionsWhenCardsRelayFails() {
        val versions = SyncProcessor.versionsToPublish(false, "without", "with")

        assertEquals(listOf(4), versions.keys.map { it.number })
        assertTrue(versions.keys.none { it.includesCardsRelay })
    }
}
