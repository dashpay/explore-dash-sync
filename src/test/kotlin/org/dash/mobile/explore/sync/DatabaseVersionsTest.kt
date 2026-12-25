package org.dash.mobile.explore.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class DatabaseVersionsTest {

    @Test
    fun releasedWalletsNeverGetCardsRelay() {
        // v4 is what every released wallet downloads; it must stay free of CardsRelay.
        val v4 = SyncProcessor.DATABASE_VERSIONS.single { it.number == 4 }
        assertEquals(false, v4.includesCardsRelay)

        val versions = SyncProcessor.dataByVersion("without", "with")
        versions.filterKeys { !it.includesCardsRelay }.values.forEach { assertEquals("without", it) }
        versions.filterKeys { it.includesCardsRelay }.values.forEach { assertEquals("with", it) }
    }

    @Test
    fun publishesEveryVersion() {
        // Also when CardsRelay has no data, so v5's CTX and PiggyCards data stays current.
        val versions = SyncProcessor.dataByVersion("without", "with")

        assertEquals(SyncProcessor.DATABASE_VERSIONS.toSet(), versions.keys)
        assertEquals("with", versions.entries.single { it.key.number == 5 }.value)
    }
}
