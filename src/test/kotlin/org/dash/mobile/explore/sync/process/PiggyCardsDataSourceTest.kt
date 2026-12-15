package org.dash.mobile.explore.sync.process

import org.dash.mobile.explore.sync.OperationMode
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class PiggyCardsDataSourceTest {

    @Test
    fun leavesTheTestCardOutOfProductionOnly() {
        // "Piggy Cards test card" is in PiggyCards' production catalogue, which every mode reads.
        assertTrue(PiggyCardsDataSource.isTestBrandSkipped(OperationMode.PRODUCTION, "177"))
        assertFalse(PiggyCardsDataSource.isTestBrandSkipped(OperationMode.TESTNET, "177"))
        assertFalse(PiggyCardsDataSource.isTestBrandSkipped(OperationMode.DEVNET, "177"))
        assertFalse(PiggyCardsDataSource.isTestBrandSkipped(OperationMode.PRODUCTION, "1"))
    }
}
