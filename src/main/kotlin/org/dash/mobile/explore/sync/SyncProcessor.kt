package org.dash.mobile.explore.sync

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.onCompletion
import kotlinx.coroutines.flow.transform
import kotlinx.coroutines.flow.asFlow
import net.lingala.zip4j.ZipFile
import net.lingala.zip4j.model.ZipParameters
import net.lingala.zip4j.model.enums.CompressionLevel
import net.lingala.zip4j.model.enums.EncryptionMethod
import org.dash.mobile.explore.sync.process.CoinAtmRadarDataSource
import org.dash.mobile.explore.sync.process.DCGDataSource
import org.dash.mobile.explore.sync.process.CTXSpendDataSource
import org.dash.mobile.explore.sync.process.CardsRelayDataSource
import org.dash.mobile.explore.sync.process.MerchantNameNormalizer
import org.dash.mobile.explore.sync.process.PiggyCardsDataSource
import org.dash.mobile.explore.sync.process.data.AtmLocation
import org.dash.mobile.explore.sync.process.data.Crc32c
import org.dash.mobile.explore.sync.process.data.Data
import org.dash.mobile.explore.sync.process.data.MerchantData
import org.dash.mobile.explore.sync.process.data.GiftCardProvider
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.dash.mobile.explore.sync.utils.CSVExporter.saveMerchantDataToCsv
import org.slf4j.LoggerFactory
import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.SQLException
import java.text.SimpleDateFormat
import java.time.Duration
import java.time.Instant
import java.util.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.zip.CheckedInputStream

/**
 * One published explore database. The wallet hard-codes the version it downloads
 * (explore/explore-v4.db), so a source that released wallets cannot handle goes only
 * into a newer version, and the older version keeps being published without it.
 */
data class DatabaseVersion(val number: Int, val includesCardsRelay: Boolean)

@FlowPreview
class SyncProcessor(private val mode: OperationMode, private val debug: Boolean = false, private val offlineMode: Boolean = false) {
    companion object {
        /**
         * Every sync writes all of these. Released wallets map any provider they do not
         * know to CTX, so CardsRelay merchants must stay out of v4 until those wallets
         * are retired.
         */
        val DATABASE_VERSIONS = listOf(
            DatabaseVersion(4, includesCardsRelay = false),
            DatabaseVersion(5, includesCardsRelay = true)
        )
        const val BUILD = 9

        /**
         * The merged data each version gets. Every version is published on every run: when
         * CardsRelay has no recent data, v5 goes out without it, so that its CTX and
         * PiggyCards data does not go stale too.
         */
        internal fun <T> dataByVersion(
            withoutCardsRelay: T,
            withCardsRelay: T
        ): Map<DatabaseVersion, T> = DATABASE_VERSIONS
            .associateWith { if (it.includesCardsRelay) withCardsRelay else withoutCardsRelay }

        // Prevents two concurrent invocations in the same JVM (Cloud Function container)
        // from racing on /tmp files (e.g. SQLITE_READONLY_DBMOVED when one deletes
        // /tmp/explore.db while the other holds an open JDBC connection).
        private val isRunning = AtomicBoolean(false)

        /**
         * How old a provider's last good data may be and still be published when the
         * provider cannot be reached. The sync runs every 14 days, so this allows the previous
         * run's data and a day's leeway, but not data from the run before that. If the
         * schedule gets longer, this has to as well, or the fallback never applies.
         */
        val MAX_LAST_GOOD_AGE: Duration = Duration.ofDays(15)

        internal fun isRecentEnough(fetchedAt: Instant, now: Instant): Boolean =
            Duration.between(fetchedAt, now) <= MAX_LAST_GOOD_AGE

    }

    private val logger = LoggerFactory.getLogger(SyncProcessor::class.java)!!

    private val slackMessenger = SlackMessenger()

    private val versionsLabel = DATABASE_VERSIONS.joinToString(", ") { "v${it.number}" }

    private val gcManager by lazy {
        GCManager(mode)
    }

    @FlowPreview
    suspend fun syncData(workingDir: File, forceUpload: Boolean, quietMode: Boolean) {
        slackMessenger.quietMode = quietMode

        if (!isRunning.compareAndSet(false, true)) {
            slackMessenger.postSlackMessage(
                "Sync skipped: another invocation is still running in this instance - $mode",
                logger
            )
            return
        }

        slackMessenger.postSlackMessage("### Sync started for $versionsLabel ($BUILD) ### - $mode", logger)

        if (offlineMode) {
            logger.notice("Offline mode: skipping all Google Cloud Storage operations")
        }

        try {
            if (!offlineMode) {
                val syncLock = gcManager.checkLock()
                val syncLockCreateTime = syncLock.first
                // lock expires after 120 minutes if it wasn't removed for any reason
                val lockValid = System.currentTimeMillis() < (syncLockCreateTime + TimeUnit.MINUTES.toMillis(2 * 60))
                if (lockValid) {
                    slackMessenger.postSlackMessage("Sync already in progress (${syncLock.second})", logger)
                    return
                }
                gcManager.createLockFile(mode.name)
            }

            val locationsDbFile = createLocationsDB(workingDir)
            val mergedData = importData(workingDir, locationsDbFile)

            // Each version is written, compared and uploaded on its own, so a change that
            // only affects CardsRelay updates v5 and leaves v4 alone. On Cloud Functions /tmp
            // is memory-backed, so each version's files are deleted before the next is written.
            mergedData.versions.forEach { (version, combined) ->
                val dbFile = createEmptyDB(File(workingDir, "v${version.number}"))
                logger.info("Writing v${version.number} database (CardsRelay included: ${version.includesCardsRelay})")
                writeExploreDatabase(dbFile, mergedData.dcgData, combined, mergedData.atmData)

                val dbZipFile = zipFileFor(version, workingDir)
                publishDatabase(version, dbFile, dbZipFile, forceUpload)
                if (!offlineMode) {
                    dbFile.delete()
                    dbZipFile.delete()
                }
            }

            if (!offlineMode) {
                // Uploaded even when no version changed: it holds the last good data, and when
                // that was fetched, for a later run in which CardsRelay cannot be reached.
                val locationsDbChecksum = calculateChecksum(locationsDbFile)
                gcManager.uploadObject(locationsDbFile, Calendar.getInstance().timeInMillis, locationsDbChecksum)
                gcManager.deleteLockFile()
            }

            slackMessenger.postSlackMessage("### Sync finished ###", logger)
        } catch (ex: InterruptedException) {
            slackMessenger.postSlackMessage("!!! Sync canceled !!!", logger)
            if (!offlineMode) gcManager.deleteLockFile()
        } catch (ex: Exception) {
            logger.error(ex.message, ex)
            slackMessenger.postSlackMessage("### Sync failed ### ${ex.message}")
            if (!offlineMode) gcManager.deleteLockFile()
        } finally {
            isRunning.set(false)
        }
    }

    /**
     * Zips [dbFile] as the published file for [version] and uploads it if it differs
     * from what is already published (or [forceUpload] is set). In offline mode the
     * zip is only written locally.
     */
    private suspend fun publishDatabase(
        version: DatabaseVersion,
        dbFile: File,
        dbZipFile: File,
        forceUpload: Boolean
    ) {
        val label = "v${version.number}"
        val dbFileChecksum = calculateChecksum(dbFile)
        logger.debug("$label DB file checksum $dbFileChecksum")

        if (offlineMode) {
            // Offline mode: still produce the zip locally, just skip remote checksum and uploads
            val timestamp = Calendar.getInstance().timeInMillis
            compress(dbFile, dbZipFile, dbFileChecksum.toCharArray(), timestamp, dbFileChecksum)
            logger.notice("Offline mode: created ${dbZipFile.absolutePath}")
            return
        }

        val remoteChecksum = gcManager.remoteChecksum(dbZipFile)
        val changesDetected = dbFileChecksum != remoteChecksum
        if (!changesDetected && !forceUpload) {
            logger.notice("$label: no changes were detected, updating canceled")
            slackMessenger.postSlackMessage("$label: no changes detected, updating canceled")
            return
        }

        if (changesDetected) {
            if (remoteChecksum != null) {
                slackMessenger.postSlackMessage(
                    "$label: changes detected ($dbFileChecksum vs $remoteChecksum) - updating",
                    logger
                )
            } else {
                logger.notice("$label: no remote data - uploading")
            }
        } else {
            logger.notice("$label: force upload active - updating")
        }

        throwIfCanceled()
        val timestamp = Calendar.getInstance().timeInMillis
        compress(dbFile, dbZipFile, dbFileChecksum.toCharArray(), timestamp, dbFileChecksum)

        throwIfCanceled()
        gcManager.uploadObject(dbZipFile, timestamp, dbFileChecksum)
    }

    /** The published zip for [version]; GCManager uploads it as the matching .db object. */
    private fun zipFileFor(version: DatabaseVersion, workingDir: File): File {
        val name = "explore-v${version.number}"
        return File(
            workingDir,
            when (mode) {
                OperationMode.PRODUCTION -> "$name.zip"
                OperationMode.TESTNET -> "$name-testnet.zip"
                OperationMode.DEVNET -> "$name-devnet.zip"
            }
        )
    }

    @Throws(InterruptedException::class)
    private fun throwIfCanceled() {
        if (!offlineMode && gcManager.cancelRequested()) {
            throw InterruptedException("Sync canceled")
        }
    }

    /** Everything the explore databases are written from, and which versions to publish. */
    private class MergedData(
        val dcgData: List<MerchantData>,
        val atmData: List<AtmLocation>,
        val versions: Map<DatabaseVersion, CombinedResult>
    )

    /**
     * Fetches every source once and merges them, writes the locations database, and
     * returns the merged data for each version to publish. A version is written in its
     * own subdirectory of the working directory so every zip still holds explore.db.
     */
    @Throws(SQLException::class)
    private suspend fun importData(workingDir: File, locationsDbFile: File): MergedData {
        MerchantNameNormalizer.clear()
        val ctxDataSource = CTXSpendDataSource(slackMessenger, mode, debug)
        val ctxData = ctxDataSource.getDataList()
        val ctxReport = ctxDataSource.getReport()
        val piggyCardsDataSource = PiggyCardsDataSource(slackMessenger, mode, debug)
        val piggyCardsData = piggyCardsDataSource.getDataList()
        val piggyCardsReport = piggyCardsDataSource.getReport()
        val fetchedAt = linkedMapOf<String, Instant>()
        Instant.now().let { now ->
            fetchedAt["CTX"] = now
            fetchedAt["PiggyCards"] = now
        }

        // The locations database from before today: the baseline for the new and removed
        // merchant report, and last good data for a provider that fails this run.
        val previousLocationsFile = if (!offlineMode) gcManager.downloadMostRecentLocationsDb(workingDir) else null
        var todaysLocationsFile: File? = null

        // CardsRelay feeds only v5, so a CardsRelay failure must not stop v4 being published.
        val cardsRelayDataSource = CardsRelayDataSource(slackMessenger, mode, debug)
        var cardsRelayError: Exception? = null
        val cardsRelayFresh = try {
            cardsRelayDataSource.getDataList()
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Exception) {
            logger.error("CardsRelay import failed: ${ex.message}", ex)
            cardsRelayError = ex
            null
        }
        // When CardsRelay fails, its records from an earlier run are published instead, so
        // v5 keeps its merchants. A run earlier today is newer
        // than the report's baseline, so it is tried first.
        val cardsRelayLastGood = if (cardsRelayFresh == null) {
            newestLastGoodData(
                CardsRelayDataSource.SOURCE,
                {
                    if (!offlineMode) todaysLocationsFile = gcManager.downloadTodaysLocationsDb(workingDir)
                    todaysLocationsFile
                },
                { previousLocationsFile }
            )
        } else {
            null
        }
        when {
            cardsRelayFresh != null -> fetchedAt[CardsRelayDataSource.SOURCE] = Instant.now()
            cardsRelayLastGood != null -> {
                fetchedAt[CardsRelayDataSource.SOURCE] = cardsRelayLastGood.fetchedAt
                slackMessenger.postSlackMessage(
                    "⚠️ CardsRelay unavailable (${cardsRelayError?.message}): publishing its" +
                        " ${cardsRelayLastGood.records.size} records fetched ${cardsRelayLastGood.fetchedAt} instead",
                    logger
                )
            }
            else -> slackMessenger.postSlackMessage(
                "⚠️ CardsRelay unavailable (${cardsRelayError?.message}) and no CardsRelay data from the last" +
                    " ${MAX_LAST_GOOD_AGE.toDays()} days: publishing v5 without its merchants." +
                    " Run the sync again once CardsRelay is back to restore them",
                logger
            )
        }
        val cardsRelayData = cardsRelayFresh ?: cardsRelayLastGood?.records.orEmpty()
        val cardsRelayReport = when {
            cardsRelayFresh != null -> cardsRelayDataSource.getReport()
            else -> DataSourceReport(
                CardsRelayDataSource.SOURCE,
                cardsRelayData.mapNotNull { it.name }.distinct().size,
                cardsRelayData.size
            )
        }

        // Generate HTML reports
        listOf(ctxDataSource, piggyCardsDataSource, cardsRelayDataSource).forEach { dataSource ->
            val htmlFileName = dataSource.generateHtmlFile()
            if (htmlFileName != null && !offlineMode) {
                val htmlFile = File(htmlFileName)
                if (htmlFile.exists()) {
                    logger.info("Uploading HTML file to Google Cloud: $htmlFileName")
                    gcManager.uploadObject(htmlFile, Calendar.getInstance().timeInMillis, "")
                }
            }
        }

        val report = SyncReport(listOf(ctxReport, piggyCardsReport, cardsRelayReport))
        if (debug) {
            saveMerchantDataToCsv(ctxData, "ctx.csv")
            saveMerchantDataToCsv(piggyCardsData, "piggycards.csv")
            saveMerchantDataToCsv(cardsRelayData, "cardsrelay.csv")
        }

        // CTX and PiggyCards are matched by location once. PiggyCards brands sold above
        // face value and CardsRelay, neither with store locations, are then layered on a copy
        // so v4 stays exactly as it was: released wallets cannot price a negative discount.
        val merger = MerchantLocationMerger(debug)
        val withoutCardsRelay = merger.combineMerchants(listOf(ctxData, piggyCardsData))
        val piggyCardsAboveFaceValue = piggyCardsDataSource.aboveFaceValueRecords.toList()
        logger.info("PiggyCards brands above face value, v5 only: ${piggyCardsAboveFaceValue.map { it.name }}")
        val withEveryProvider = merger.addProviderWithoutLocations(
            merger.addProviderWithoutLocations(withoutCardsRelay, piggyCardsAboveFaceValue),
            cardsRelayData,
            // Empty when this run has no catalogue: the last good data does not say.
            cardsRelayDataSource.onlineOnlyProducts
        )
        val withCardsRelay = merger.markUsedInStores(withEveryProvider, "CTX", ctxDataSource.usedBothWays)
        report.updateDataSourceReport(
            cardsRelayReport.copy(notOfferedAtStores = withCardsRelay.notOfferedAtStores)
        )
        logger.info("Duplicate locations: ${withoutCardsRelay.matchInfo.size}")

        // The report describes the newest version, which holds every source.
        val merchantSet = withCardsRelay.giftCardProviders.mapNotNull { it.merchantId }.toSet()
        logger.info("Total merchants: ${merchantSet.size}")
        logger.info("Total Locations: ${withCardsRelay.merchants.size}")
        report.mergedLocations = withoutCardsRelay.matchInfo.size
        report.totalMerchants = merchantSet.size
        report.totalLocations = withCardsRelay.merchants.size

        // DCG merchants and ATMs go into every version unchanged, so fetch them once.
        val dcgData = DCGDataSource(mode != OperationMode.PRODUCTION, slackMessenger, debug).getDataList()
        val atmData = CoinAtmRadarDataSource(slackMessenger, debug).getDataList()

        val versions = dataByVersion(withoutCardsRelay, withCardsRelay)

        // Compare to the previously created database
        previousLocationsFile?.let { locationFile ->
            logger.info("Loading previous locations data from ${locationFile.name}")
            val previousDbConnection = DriverManager.getConnection("jdbc:sqlite:${locationFile.path}")
            try {
                val currentMerchants = listOf(
                    MerchantNames("CTX", ctxDataSource.merchantList) { it },
                    MerchantNames("PiggyCards", piggyCardsDataSource.merchantList) {
                        MerchantNameNormalizer.normalizeName(it)
                    },
                    // Without a catalogue this run, every CardsRelay merchant would look removed.
                    MerchantNames(CardsRelayDataSource.SOURCE, cardsRelayDataSource.merchantList) { it }
                        .takeIf { cardsRelayFresh != null }
                ).filterNotNull()
                currentMerchants.forEach { current ->
                    val previous = loadPreviousMerchantNames(previousDbConnection, current.source)
                    val (newMerchants, removedMerchants) =
                        findListDifferences(previous, current.names.toList(), current.key)
                    logger.info("${current.source}: ${previous.size} previous merchant names")
                    logger.info("${current.source} New merchants: $newMerchants")
                    logger.info("${current.source} Removed merchants: $removedMerchants")
                    report[current.source]?.let {
                        report.updateDataSourceReport(
                            it.copy(newMerchants = newMerchants, removedMerchants = removedMerchants)
                        )
                    }
                }
            } catch (ex: SQLException) {
                logger.warn("Failed to load previous locations data: ${ex.message}")
            } finally {
                if (!previousDbConnection.isClosed) {
                    previousDbConnection.close()
                }
            }
        }

        // Both have been read, and on Cloud Functions the working directory is memory-backed.
        previousLocationsFile?.delete()
        todaysLocationsFile?.delete()

        // Process locations database
        val locationsDbConnection = DriverManager.getConnection("jdbc:sqlite:${locationsDbFile.path}")
        try {
            inTransaction(locationsDbConnection) {
                createLocationsTable(locationsDbConnection, "from_providers")
                populateLocationsTable(locationsDbConnection, "from_providers", ctxData + piggyCardsData + cardsRelayData)
                createDuplicatesTable(locationsDbConnection)
                populateDuplicatesTable(locationsDbConnection, withoutCardsRelay.matchInfo, ctxData, piggyCardsData)
                createLocationsTable(locationsDbConnection, "final")
                populateLocationsTable(locationsDbConnection, "final", withCardsRelay.merchants)
                ProviderSnapshot.createStatusTable(locationsDbConnection)
                ProviderSnapshot.writeFetchedAt(locationsDbConnection, fetchedAt)
            }
        } catch (ex: SQLException) {
            logger.error(ex.message, ex)
            throw ex
        } finally {
            if (!locationsDbConnection.isClosed) {
                locationsDbConnection.close()
            }
        }
        slackMessenger.postSlackMessage(report.toString(), logger)
        return MergedData(dcgData, atmData, versions)
    }

    /**
     * [source]'s last good data from the first of [locationsFiles], newest first, that has
     * any. A later file is only fetched when the ones before it had none. Never throws: a
     * missing fallback must not fail the run.
     */
    internal fun newestLastGoodData(
        source: String,
        vararg locationsFiles: () -> File?
    ): ProviderSnapshot.Snapshot? = locationsFiles.asSequence().mapNotNull { locationsFile ->
        val file = try {
            locationsFile()
        } catch (ex: Exception) {
            logger.warn("$source: could not download a locations database to fall back on: ${ex.message}")
            null
        }
        lastGoodData(file, source)
    }.firstOrNull()

    /**
     * [source]'s records from an earlier run's locations database, if it has any that
     * are no older than [MAX_LAST_GOOD_AGE]. Never throws, as above.
     */
    private fun lastGoodData(previousLocationsFile: File?, source: String): ProviderSnapshot.Snapshot? {
        if (previousLocationsFile == null) {
            logger.warn("$source: no previous locations database to fall back on")
            return null
        }
        val snapshot = try {
            ProviderSnapshot.load(previousLocationsFile, source)
        } catch (ex: Exception) {
            logger.warn("$source: could not read ${previousLocationsFile.name}: ${ex.message}")
            return null
        }
        if (snapshot == null) {
            logger.warn("$source: ${previousLocationsFile.name} has no records to fall back on")
            return null
        }
        if (!isRecentEnough(snapshot.fetchedAt, Instant.now())) {
            logger.warn("$source: last good data from ${snapshot.fetchedAt} is too old to publish")
            return null
        }
        return snapshot
    }

    /** A source's current merchant names, and how to compare them with the previous run's. */
    private class MerchantNames(
        val source: String,
        val names: Collection<String>,
        val key: (String) -> Any?
    )

    @Throws(SQLException::class)
    private fun loadPreviousMerchantNames(connection: Connection, source: String): List<String> {
        val names = mutableListOf<String>()
        connection.prepareStatement(
            "SELECT DISTINCT name FROM from_providers WHERE source = ? AND name IS NOT NULL"
        ).use { statement ->
            statement.setString(1, source)
            val resultSet = statement.executeQuery()
            while (resultSet.next()) {
                names.add(resultSet.getString("name"))
            }
        }
        return names
    }

    /** Writes the merchant, gift_card_providers and atm tables of one explore database. */
    @Throws(SQLException::class)
    private suspend fun writeExploreDatabase(
        dbFile: File,
        dcgData: List<MerchantData>,
        combined: CombinedResult,
        atmData: List<AtmLocation>
    ) {
        val dbConnection = DriverManager.getConnection("jdbc:sqlite:${dbFile.path}")
        try {
            inTransaction(dbConnection) {
                var prepStatement = dbConnection.prepareStatement(MerchantData.INSERT_STATEMENT)
                syncData(transferFlow(dcgData + combined.merchants, prepStatement), prepStatement)

                prepStatement = dbConnection.prepareStatement(GiftCardProvider.INSERT_STATEMENT)
                syncData(transferFlow(combined.giftCardProviders, prepStatement), prepStatement)

                prepStatement = dbConnection.prepareStatement(AtmLocation.INSERT_STATEMENT)
                syncData(transferFlow(atmData, prepStatement), prepStatement)
            }
        } catch (ex: SQLException) {
            logger.error(ex.message, ex)
            throw ex
        } finally {
            if (!dbConnection.isClosed) {
                dbConnection.close()
            }
        }
    }

    /**
     * Runs [block] as one transaction. Under autocommit SQLite commits, and syncs to
     * disk, after every inserted row, which made writing ~150k rows take minutes.
     * The connection is left in manual-commit mode; callers close it afterwards.
     */
    private inline fun <R> inTransaction(connection: Connection, block: () -> R): R {
        connection.autoCommit = false
        try {
            val result = block()
            connection.commit()
            return result
        } catch (ex: Throwable) {
            try {
                connection.rollback()
            } catch (rollbackEx: SQLException) {
                ex.addSuppressed(rollbackEx)
            }
            throw ex
        }
    }

    private fun <T : Data> transferFlow(items: Collection<T>, prepStatement: PreparedStatement): Flow<T> =
        items.asFlow().transform { data ->
            data.transferInto(prepStatement)
            emit(data)
        }


    @Throws(IOException::class)
    private fun createEmptyDB(directory: File): File {
        directory.mkdirs()
        val dbFile = File(directory, "explore.db")
        if (dbFile.exists()) {
            dbFile.delete()
        }
        dbFile.createNewFile()
        logger.debug("Creating empty DB ${dbFile.absolutePath}")

        val emptyDBStream = javaClass.classLoader.getResourceAsStream("explore-empty.db")
            ?: throw FileNotFoundException()

        emptyDBStream.use { input ->
            dbFile.outputStream().use { output ->
                input.copyTo(output)
            }
        }
        logger.debug("Empty DB created ${dbFile.absolutePath}")
        return dbFile
    }

    @Throws(IOException::class)
    private fun createLocationsDB(workingDir: File): File {
        val dateFormat = SimpleDateFormat("yyyy-MM-dd", Locale.US)
        val today = dateFormat.format(Date())
        val dbFile = File(workingDir, "locations-$mode-$today.db")
        if (dbFile.exists()) {
            dbFile.delete()
        }
        dbFile.createNewFile()
        logger.info("Creating locations DB ${dbFile.absolutePath}")
        return dbFile
    }

    private fun calculateChecksum(file: File): String {
        return CheckedInputStream(file.inputStream(), Crc32c()).use {
            val buffer = ByteArray(1024)
            while (it.read(buffer, 0, buffer.size) >= 0) {
                // just calculate the checksum
            }
            it.checksum.value.toString(16)
        }
    }

    private fun <T> findListDifferences(
        previous: List<T>,
        current: List<T>,
        keySelector: (T) -> Any?
    ): Pair<List<T>, List<T>> {
        val previousKeys = previous.associateBy(keySelector)
        val currentKeys = current.associateBy(keySelector)
        val newItems = current.filter { keySelector(it) !in previousKeys }
        val removedItems = previous.filter { keySelector(it) !in currentKeys }
        return Pair(newItems, removedItems)
    }

    private suspend fun <T> syncData(data: Flow<T>, prepStatement: PreparedStatement) where T : Data {
        var batchSize = 0
        var totalRecords = 0

        data.onCompletion {
            if (batchSize > 0) {
                prepStatement.executeBatch()
                batchSize = 0
            }

            if (totalRecords == 0) {
                throw IllegalStateException("No data received")
            }

            logger.info("Table sync complete ($totalRecords records)")
        }.collect {
            prepStatement.addBatch()
            batchSize++
            totalRecords++

            if (batchSize == 128) {
                prepStatement.executeBatch()
                batchSize = 0
            }

            if (totalRecords % 20000 == 0) {
                throwIfCanceled()
            }
        }
    }

    @Throws(SQLException::class)
    private fun createLocationsTable(connection: Connection, tableName: String) {
        val sqlStream = javaClass.classLoader.getResourceAsStream("create_${tableName}_table.sql")
            ?: throw FileNotFoundException("create_${tableName}_table.sql not found in resources")

        val createTableSQL = sqlStream.bufferedReader().use { it.readText() }
        connection.createStatement().use { statement ->
            statement.execute(createTableSQL)
        }
        logger.info("Created $tableName table")
    }

    @Throws(SQLException::class)
    private fun populateLocationsTable(connection: Connection, tableName: String, data: List<MerchantData>) {
        ProviderSnapshot.writeRecords(connection, tableName, data)
        logger.info("Populated locations table with ${data.size} records")
    }

    @Throws(IOException::class)
    private fun compress(inFile: File, outFile: File, password: CharArray, timestamp: Long, checksum: String) {
        logger.debug("Compressing $inFile to $outFile")
        val zipParameters = ZipParameters()
        zipParameters.isEncryptFiles = true
        zipParameters.encryptionMethod = EncryptionMethod.AES
        zipParameters.compressionLevel = CompressionLevel.HIGHER
        ZipFile(outFile, password).apply {
            addFile(inFile, zipParameters)
            comment = "$timestamp#$checksum"
        }
        logger.debug("Compressing done $outFile")
    }

    @Throws(SQLException::class)
    private fun createDuplicatesTable(connection: Connection) {
        val sqlStream = javaClass.classLoader.getResourceAsStream("create_duplicates_table.sql")
            ?: throw FileNotFoundException("create_duplicates_table.sql not found in resources")

        val createTableSQL = sqlStream.bufferedReader().use { it.readText() }
        connection.createStatement().use { statement ->
            statement.execute(createTableSQL)
        }
        logger.info("Created duplicates table")
    }

    @Throws(SQLException::class)
    private fun populateDuplicatesTable(
        connection: Connection,
        matchedInfo: List<MerchantLocationMerger.MatchInfo>?,
        ctxData: List<MerchantData>,
        piggyCardsData: List<MerchantData>
    ) {
        if (matchedInfo == null) {
            logger.info("No match info available, skipping duplicates table population")
            return
        }

        val insertSQL = """
            INSERT INTO duplicates (
                CTX_merchantId, CTX_name, CTX_address1, CTX_address2, CTX_address3, CTX_address4,
                CTX_latitude, CTX_longitude, CTX_website, CTX_phone, CTX_territory, CTX_city,
                CTX_source, CTX_sourceId,
                PiggyCards_merchantId, PiggyCards_name, PiggyCards_address1, PiggyCards_address2, PiggyCards_address3, PiggyCards_address4,
                PiggyCards_latitude, PiggyCards_longitude, PiggyCards_territory, PiggyCards_city,
                PiggyCards_source, PiggyCards_sourceId
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """.trimIndent()

        connection.prepareStatement(insertSQL).use { prepStatement ->
            for (match in matchedInfo) {
                val ctxMerchant = ctxData[match.ctxIndex]
                val piggyMerchant = piggyCardsData[match.piggyIndex]

                // CTX data
                prepStatement.setString(1, ctxMerchant.merchantId)
                prepStatement.setString(2, ctxMerchant.name)
                prepStatement.setString(3, ctxMerchant.address1)
                prepStatement.setString(4, ctxMerchant.address2)
                prepStatement.setString(5, ctxMerchant.address3)
                prepStatement.setString(6, ctxMerchant.address4)
                ctxMerchant.latitude?.let { prepStatement.setDouble(7, it) } ?: prepStatement.setNull(7, java.sql.Types.REAL)
                ctxMerchant.longitude?.let { prepStatement.setDouble(8, it) } ?: prepStatement.setNull(8, java.sql.Types.REAL)
                prepStatement.setString(9, ctxMerchant.website)
                prepStatement.setString(10, ctxMerchant.phone)
                prepStatement.setString(11, ctxMerchant.territory)
                prepStatement.setString(12, ctxMerchant.city)
                prepStatement.setString(13, ctxMerchant.source)
                prepStatement.setString(14, ctxMerchant.sourceId)

                // PiggyCards data
                prepStatement.setString(15, piggyMerchant.merchantId)
                prepStatement.setString(16, piggyMerchant.name)
                prepStatement.setString(17, piggyMerchant.address1)
                prepStatement.setString(18, piggyMerchant.address2)
                prepStatement.setString(19, piggyMerchant.address3)
                prepStatement.setString(20, piggyMerchant.address4)
                piggyMerchant.latitude?.let { prepStatement.setDouble(21, it) } ?: prepStatement.setNull(21, java.sql.Types.REAL)
                piggyMerchant.longitude?.let { prepStatement.setDouble(22, it) } ?: prepStatement.setNull(22, java.sql.Types.REAL)
                prepStatement.setString(23, piggyMerchant.territory)
                prepStatement.setString(24, piggyMerchant.city)
                prepStatement.setString(25, piggyMerchant.source)
                prepStatement.setString(26, piggyMerchant.sourceId)

                prepStatement.addBatch()
            }
            prepStatement.executeBatch()
        }
        logger.info("Populated duplicates table with ${matchedInfo.size} records")
    }
}