package org.sensorhub.impl.datastore.postgis;

import org.junit.Test;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ImmutableObservationStageManager;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig.StorageMode;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveExporter;
import org.sensorhub.impl.datastore.postgis.archive.UtcJdbcTime;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderDataStreamStore;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore;
import org.sensorhub.impl.datastore.postgis.database.OscarTieredObsSystemDatabase;
import org.sensorhub.impl.datastore.postgis.store.obs.OscarTieredObsStore;
import org.sensorhub.api.datastore.obs.IObsStore;

import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TestTieredArchiveConfiguration {
    @Test
    public void parquetPrimaryIsDefaultWithLiveOnlyDailyFile() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        assertTrue(config.enabled);
        assertEquals(StorageMode.PARQUET_PRIMARY, config.storageMode);
        assertTrue(config.isParquetPrimary());
        assertEquals(2, config.maximumGenerationsPerCycle);
        assertEquals(2, config.maximumVerificationsPerCycle);
        assertTrue(config.deleteHotAfterArchive);
        assertTrue(config.requireParityReceipt);
        assertTrue(config.maximumCycleMinutes > 0);
        assertEquals(30, config.immutableStageWindowMinutes);
        assertEquals(5, config.maximumFuturePhenomenonSkewMinutes);
        assertEquals(1, config.parquetPrimaryIntervalMinutes);
        assertTrue(config.maximumStagePartitionsPerCycle > 0);
        assertTrue(config.maximumUncompressedBytesPerGeneration > 0);
        assertTrue(config.effectiveMaximumUncompressedBytesPerGeneration() <=
                config.maximumUncompressedBytesPerGeneration);
        assertTrue(config.duckDbMemoryLimitMegabytes >= 16);
        assertTrue(config.duckDbThreads > 0);
        assertTrue(config.duckDbMaximumTemporaryMegabytes >= 16);
        assertTrue(config.duckDbMaximumConcurrentSessions > 0);
        assertTrue(config.duckDbSessionAcquireTimeoutSeconds > 0);
        assertFalse(config.duckDbTemporaryDirectory.isBlank());
        assertTrue(config.outputNames.contains("gammaCounts"));
        assertTrue(config.outputNames.contains("occupancy"));
        assertTrue(config.outputNames.contains("adjudication"));
        assertTrue(config.outputNames.contains("report"));
        assertTrue(config.outputNames.contains("connectionStatus"));
        assertTrue(config.outputNames.contains("occupancyStatus"));
        assertTrue(config.outputNames.contains("vehicleOcr"));
        assertTrue(config.outputNames.contains("location"));
        assertTrue(config.outputNames.contains("alarm"));
        assertTrue(config.outputNames.contains("KromekDetectorRadiometricsV1Report"));
        assertTrue(config.outputNames.contains("KromekSerialRadiometricStatusReport"));
        assertEquals(List.of(
                "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
                "speed", "backgroundReport", "foregroundReport", "status",
                "emlContextual", "emlScanContextual", "emlAnalysis",
                "connectionStatus", "occupancyStatus", "tamper",
                "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary",
                "vehicleOcr",
                "location", "alarm",
                "KromekDetectorRadiometricsV1Report", "KromekSerialRadiometricStatusReport"),
                config.outputNames);
        assertEquals(25, config.outputNames.size());
        assertFalse(config.outputNames.contains("dailyFile"));
        // Left null until validate() so Gson deserialization of a pre-4.0 26-output
        // config never injects liveOnlyOutputNames alongside legacy dailyFile on disk.
        org.junit.Assert.assertNull(config.liveOnlyOutputNames);
        config.validate();
        assertEquals(List.of("dailyFile"), config.liveOnlyOutputNames);
        assertTrue(config.hasLiveOnlyOutputs());
        assertTrue(config.isLiveOnlyOutput("dailyFile"));
        assertFalse(config.isLiveOnlyOutput("gammaCounts"));
        assertFalse(config.outputNames.contains("sensorLocation"));
        assertFalse(config.outputNames.contains("adjudicationCodes"));
        assertFalse(config.outputNames.contains("siteInfo"));
    }

    @Test
    public void persistedLegacyDefaultOutputListsUpgradeToTwentyFiveDefaultWithLiveOnlyDailyFile() {
        TieredArchiveConfig from21 = new TieredArchiveConfig();
        from21.outputNames = new ArrayList<>(List.of(
                "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
                "speed", "backgroundReport", "foregroundReport", "status",
                "emlContextual", "emlScanContextual", "emlAnalysis",
                "dailyFile", "connectionStatus", "occupancyStatus", "tamper",
                "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary"));
        from21.validate();
        assertEquals(25, from21.outputNames.size());
        assertFalse(from21.outputNames.contains("dailyFile"));
        assertEquals(List.of("dailyFile"), from21.liveOnlyOutputNames);
        assertTrue(from21.outputNames.contains("vehicleOcr"));
        assertTrue(from21.outputNames.contains("location"));
        assertTrue(from21.outputNames.contains("alarm"));
        assertTrue(from21.outputNames.contains("KromekDetectorRadiometricsV1Report"));
        assertTrue(from21.outputNames.contains("KromekSerialRadiometricStatusReport"));

        TieredArchiveConfig from22 = new TieredArchiveConfig();
        from22.outputNames = new ArrayList<>(List.of(
                "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
                "speed", "backgroundReport", "foregroundReport", "status",
                "emlContextual", "emlScanContextual", "emlAnalysis",
                "dailyFile", "connectionStatus", "occupancyStatus", "tamper",
                "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary",
                "vehicleOcr"));
        from22.validate();
        assertEquals(25, from22.outputNames.size());
        assertFalse(from22.outputNames.contains("dailyFile"));
        assertEquals(List.of(
                "location", "alarm",
                "KromekDetectorRadiometricsV1Report", "KromekSerialRadiometricStatusReport"),
                from22.outputNames.subList(21, 25));

        // Pre-4.0 26-item default config JSON (where liveOnlyOutputNames is absent/null) upgrades cleanly.
        TieredArchiveConfig from26 = new TieredArchiveConfig();
        from26.outputNames = new ArrayList<>(List.of(
                "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
                "speed", "backgroundReport", "foregroundReport", "status",
                "emlContextual", "emlScanContextual", "emlAnalysis",
                "dailyFile", "connectionStatus", "occupancyStatus", "tamper",
                "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary",
                "vehicleOcr",
                "location", "alarm",
                "KromekDetectorRadiometricsV1Report", "KromekSerialRadiometricStatusReport"));
        from26.liveOnlyOutputNames = null;
        from26.validate();
        assertEquals(25, from26.outputNames.size());
        assertFalse(from26.outputNames.contains("dailyFile"));
        assertEquals(List.of("dailyFile"), from26.liveOnlyOutputNames);

        // Custom operator-curated allowlists must never be overwritten on validate().
        TieredArchiveConfig custom = new TieredArchiveConfig();
        custom.outputNames = new ArrayList<>(List.of("gammaCounts", "occupancy"));
        custom.validate();
        assertEquals(List.of("gammaCounts", "occupancy"), custom.outputNames);
    }

    @Test
    public void stageManagerUpgradesPromotedStreamsAndRoutesToThirtyMinuteStagePartitions() throws Exception {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.storageMode = StorageMode.PARQUET_PRIMARY;
        config.deleteHotAfterArchive = true;
        config.maximumGenerationsPerCycle = 2;
        config.maximumVerificationsPerCycle = 2;
        config.outputNames = new ArrayList<>(List.of(
                "gammaCounts", "gammaThreshold", "neutronCounts", "setupGamma", "setupNeutron",
                "speed", "backgroundReport", "foregroundReport", "status",
                "emlContextual", "emlScanContextual", "emlAnalysis",
                "dailyFile", "connectionStatus", "occupancyStatus", "tamper",
                "occupancy", "adjudication", "report", "siteStatistics", "nationalSummary",
                "vehicleOcr"));
        config.validate();
        assertEquals(25, config.outputNames.size());

        List<String> executedSql = new ArrayList<>();
        AtomicReference<List<String>> upgradedAllowlist = new AtomicReference<>();
        List<Long> registeredImmutableStreamIds = new ArrayList<>();
        AtomicBoolean autoCommit = new AtomicBoolean(true);
        Instant now = Instant.parse("2026-11-25T12:10:00Z");

        Connection mockConnection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAutoCommit" -> autoCommit.get();
                    case "setAutoCommit" -> {
                        autoCommit.set((Boolean) args[0]);
                        yield null;
                    }
                    case "commit", "rollback", "close" -> null;
                    case "createArrayOf" -> {
                        Object[] elements = (Object[]) args[1];
                        yield (Array) Proxy.newProxyInstance(
                                Array.class.getClassLoader(),
                                new Class<?>[]{Array.class},
                                (arrProxy, arrMethod, arrArgs) -> switch (arrMethod.getName()) {
                                    case "getArray" -> elements;
                                    case "free" -> null;
                                    default -> null;
                                });
                    }
                    case "createStatement" -> (Statement) Proxy.newProxyInstance(
                            Statement.class.getClassLoader(),
                            new Class<?>[]{Statement.class},
                            (stmtProxy, stmtMethod, stmtArgs) -> {
                                if ("execute".equals(stmtMethod.getName())) {
                                    executedSql.add((String) stmtArgs[0]);
                                    return false;
                                }
                                if ("executeQuery".equals(stmtMethod.getName()) &&
                                        "SELECT transaction_timestamp()".equals(stmtArgs[0])) {
                                    AtomicBoolean rowAvailable = new AtomicBoolean(true);
                                    return (ResultSet) Proxy.newProxyInstance(
                                            ResultSet.class.getClassLoader(),
                                            new Class<?>[]{ResultSet.class},
                                            (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                case "next" -> rowAvailable.getAndSet(false);
                                                case "getTimestamp" -> Timestamp.from(now);
                                                case "close" -> null;
                                                default -> null;
                                            });
                                }
                                return null;
                            });
                    case "prepareStatement" -> {
                        String sql = (String) args[0];
                        executedSql.add(sql);
                        Object[] bound = new Object[8];
                        yield (PreparedStatement) Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (psProxy, psMethod, psArgs) -> {
                                    String name = psMethod.getName();
                                    if (name.startsWith("set") && psArgs != null && psArgs.length >= 2 &&
                                            psArgs[0] instanceof Integer idx && idx < bound.length) {
                                        bound[idx] = psArgs[1];
                                        return null;
                                    }
                                    if ("executeUpdate".equals(name)) {
                                        if (sql.startsWith("UPDATE oscar_obs_storage_route route SET immutable=true")) {
                                            Array arr = (Array) bound[3];
                                            Object[] raw = (Object[]) arr.getArray();
                                            upgradedAllowlist.set(Arrays.stream(raw).map(String::valueOf).toList());
                                            return 4;
                                        }
                                        if (sql.startsWith("INSERT INTO oscar_obs_storage_route")) {
                                            if (Boolean.TRUE.equals(bound[4]))
                                                registeredImmutableStreamIds.add((Long) bound[3]);
                                            return 1;
                                        }
                                        return 1;
                                    }
                                    if ("execute".equals(name))
                                        return false;
                                    if ("executeQuery".equals(name)) {
                                        AtomicBoolean singleRow = new AtomicBoolean(true);
                                        return (ResultSet) Proxy.newProxyInstance(
                                                ResultSet.class.getClassLoader(),
                                                new Class<?>[]{ResultSet.class},
                                                (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                    case "next" -> {
                                                        if (sql.startsWith("SELECT EXISTS (SELECT 1 FROM oscar_obs_storage_route") ||
                                                                sql.startsWith("SELECT to_regclass(?)::oid::bigint") ||
                                                                sql.startsWith("SELECT table_oid::bigint FROM oscar_mutable_stream_counts_state") ||
                                                                sql.startsWith("SELECT pg_try_advisory_xact_lock")) {
                                                            yield singleRow.getAndSet(false);
                                                        }
                                                        yield false;
                                                    }
                                                    case "getBoolean" -> true;
                                                    case "getLong" -> 42L;
                                                    case "getInt" -> 0;
                                                    case "getObject" -> 42L;
                                                    case "close" -> null;
                                                    default -> null;
                                                });
                                    }
                                    return null;
                                });
                    }
                    default -> null;
                });

        ArchiveCatalog catalog = new ArchiveCatalog(() -> mockConnection, "obs", 4, config);
        ImmutableObservationStageManager stageManager = new ImmutableObservationStageManager(
                () -> mockConnection, catalog, config, "obs", "obs_datastreams", 4);
        stageManager.initialize();

        assertEquals(25, upgradedAllowlist.get().size());
        assertFalse(upgradedAllowlist.get().contains("dailyFile"));
        assertTrue(upgradedAllowlist.get().containsAll(List.of(
                "location", "alarm",
                "KromekDetectorRadiometricsV1Report", "KromekSerialRadiometricStatusReport")));
        assertFalse("Existing PARQUET_PRIMARY upgrade must not run fresh-table rejection",
                executedSql.stream().anyMatch(sql -> sql.startsWith("SELECT 1 FROM ONLY obs observation")));

        autoCommit.set(false);
        stageManager.prepare(mockConnection, List.of(
                new ImmutableObservationStageManager.Route(101L, Instant.parse("2026-11-25T12:01:00Z"), true),
                new ImmutableObservationStageManager.Route(102L, Instant.parse("2026-11-25T12:02:00Z"), true),
                new ImmutableObservationStageManager.Route(103L, Instant.parse("2026-11-25T12:03:00Z"), true),
                new ImmutableObservationStageManager.Route(104L, Instant.parse("2026-11-25T12:04:00Z"), true)));
        assertEquals(List.of(101L, 102L, 103L, 104L), registeredImmutableStreamIds);
        assertTrue("Newly promoted streams must create a 30-minute osg_* staging child",
                executedSql.stream().anyMatch(sql ->
                        sql.startsWith("CREATE TABLE osg_") &&
                        sql.contains("TIMESTAMP '2026-11-25T12:00:00'") &&
                        sql.contains("TIMESTAMP '2026-11-25T12:30:00'")));
    }

    @Test
    public void hotRetentionIsRetiredAndParquetPrimaryRequiresVerifiedStageRetirement() {
        TieredArchiveConfig retired = new TieredArchiveConfig();
        retired.storageMode = StorageMode.HOT_RETENTION;
        IllegalArgumentException retiredEnabled = assertThrows(
                IllegalArgumentException.class, retired::validate);
        assertTrue(retiredEnabled.getMessage().contains(
                "HOT_RETENTION storageMode was retired in OSCAR 4.0; configure PARQUET_PRIMARY instead"));

        retired.enabled = false;
        IllegalArgumentException retiredDisabled = assertThrows(
                IllegalArgumentException.class, retired::validate);
        assertTrue(retiredDisabled.getMessage().contains(
                "HOT_RETENTION storageMode was retired in OSCAR 4.0; configure PARQUET_PRIMARY instead"));

        TieredArchiveConfig nullMode = new TieredArchiveConfig();
        nullMode.storageMode = null;
        assertThrows(IllegalArgumentException.class, nullMode::validate);

        TieredArchiveConfig config = new TieredArchiveConfig();
        config.deleteHotAfterArchive = false;
        IllegalArgumentException retained = assertThrows(
                IllegalArgumentException.class, config::validate);
        assertTrue(retained.getMessage().contains("deleteHotAfterArchive"));

        // Training Sandbox ephemeral mode: PARQUET_PRIMARY + enabled=false validates cleanly.
        config.enabled = false;
        config.validate();

        config.enabled = true;
        config.deleteHotAfterArchive = true;
        config.maximumGenerationsPerCycle = 4;
        IllegalArgumentException verificationBacklog = assertThrows(
                IllegalArgumentException.class, config::validate);
        assertTrue(verificationBacklog.getMessage().contains("maximumVerificationsPerCycle"));

        config.maximumGenerationsPerCycle = 2;
        config.validate();
        assertTrue(config.isParquetPrimary());
        assertEquals(config.maximumGenerationsPerCycle, config.maximumVerificationsPerCycle);

        config.outputNames = java.util.List.of("gammaCounts", "gammaCounts");
        IllegalArgumentException duplicate = assertThrows(
                IllegalArgumentException.class, config::validate);
        assertTrue(duplicate.getMessage().contains("unique"));
    }

    @Test
    public void liveOnlyOutputNamesValidationRejectsBlanksDuplicatesAndOverlap() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.validate();

        // Blank entry fails both when enabled=true and enabled=false.
        config.liveOnlyOutputNames = List.of("   ");
        assertThrows(IllegalArgumentException.class, config::validate);
        config.enabled = false;
        assertThrows(IllegalArgumentException.class, config::validate);

        // Null element fails.
        config.enabled = true;
        config.liveOnlyOutputNames = Arrays.asList("dailyFile", null);
        assertThrows(IllegalArgumentException.class, config::validate);

        // Duplicate entry fails.
        config.liveOnlyOutputNames = List.of("dailyFile", "dailyFile");
        IllegalArgumentException duplicate = assertThrows(IllegalArgumentException.class, config::validate);
        assertTrue(duplicate.getMessage().contains("unique"));

        // Overlap with persisted outputNames fails both when enabled=true and enabled=false.
        config.liveOnlyOutputNames = List.of("gammaCounts");
        IllegalArgumentException overlap = assertThrows(IllegalArgumentException.class, config::validate);
        assertTrue(overlap.getMessage().contains("cannot appear in both outputNames and liveOnlyOutputNames"));
        config.enabled = false;
        assertThrows(IllegalArgumentException.class, config::validate);

        // Explicit opt-in persistence for dailyFile succeeds when liveOnlyOutputNames is empty.
        config.enabled = true;
        config.outputNames = new ArrayList<>(List.of("gammaCounts", "dailyFile"));
        config.liveOnlyOutputNames = new ArrayList<>();
        config.validate();
        assertFalse(config.hasLiveOnlyOutputs());
        assertFalse(config.isLiveOnlyOutput("dailyFile"));
    }

    @Test
    public void parquetPrimaryArchivesOnlyCompletedUtcStageWindows() {
        TieredArchiveConfig retired = new TieredArchiveConfig();
        retired.storageMode = StorageMode.HOT_RETENTION;
        IllegalArgumentException retiredCutoff = assertThrows(IllegalArgumentException.class, () ->
                retired.archiveCutoff(Instant.parse("2026-01-03T13:47:00Z")));
        assertTrue(retiredCutoff.getMessage().contains("HOT_RETENTION storageMode was retired in OSCAR 4.0"));

        TieredArchiveConfig config = new TieredArchiveConfig();
        config.parquetPrimaryArchiveDelayMinutes = 5;
        config.immutableStageWindowMinutes = 30;

        assertEquals(Instant.parse("2026-01-01T13:00:00Z"),
                config.archiveCutoff(Instant.parse("2026-01-01T13:34:59.999999999Z")));
        assertEquals(Instant.parse("2026-01-01T13:30:00Z"),
                config.archiveCutoff(Instant.parse("2026-01-01T13:35:00Z")));
        assertEquals(Instant.parse("2026-01-01T23:30:00Z"),
                config.archiveCutoff(Instant.parse("2026-01-02T00:04:59Z")));
        assertEquals(Instant.parse("2026-01-02T00:00:00Z"),
                config.archiveCutoff(Instant.parse("2026-01-02T00:05:00Z")));
    }

    @Test
    public void archiveGenerationAndVerificationBudgetCannotBeDisabled() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.maximumGenerationsPerCycle = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.maximumGenerationsPerCycle = 1;
        config.maximumVerificationsPerCycle = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.maximumVerificationsPerCycle = 1;
        // Deprecated HOT_RETENTION row-deletion budget is inert in OSCAR 4.0.
        config.maximumDeletionsPerCycle = 0;
        config.validate();
    }

    @Test
    public void immutableStageWindowMustDivideUtcDayAndNotExceedOneHour() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.immutableStageWindowMinutes = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.immutableStageWindowMinutes = 50;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.immutableStageWindowMinutes = 61;
        assertThrows(IllegalArgumentException.class, config::validate);
        // 60-minute window plus positive delay and worker interval always exceeds 60-minute residence cap.
        config.immutableStageWindowMinutes = 60;
        assertThrows(IllegalArgumentException.class, config::validate);
        // 48-minute window divides 1440 evenly and fits 48 + 5 + 1 + 5 = 59 <= 60.
        config.immutableStageWindowMinutes = 48;
        config.validate();
        config.immutableStageWindowMinutes = 30;
        config.parquetPrimaryIntervalMinutes = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.parquetPrimaryIntervalMinutes = 1;
        config.maximumStagePartitionsPerCycle = 0;
        assertThrows(IllegalArgumentException.class, config::validate);

        config.maximumStagePartitionsPerCycle = 1;
        config.maximumFuturePhenomenonSkewMinutes = -1;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.maximumFuturePhenomenonSkewMinutes = 16;
        assertThrows(IllegalArgumentException.class, config::validate);
    }

    @Test
    public void parquetPrimaryNominalStageResidenceMustFitOneHour() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.storageMode = StorageMode.PARQUET_PRIMARY;
        config.deleteHotAfterArchive = true;
        config.immutableStageWindowMinutes = 30;
        config.parquetPrimaryArchiveDelayMinutes = 5;
        config.parquetPrimaryIntervalMinutes = 1;
        config.maximumFuturePhenomenonSkewMinutes = 5;
        config.maximumGenerationsPerCycle = 2;
        config.validate();

        config.parquetPrimaryArchiveDelayMinutes = 25;
        IllegalArgumentException overBudget = assertThrows(
                IllegalArgumentException.class, config::validate);
        assertTrue(overBudget.getMessage().contains("total no more than 60 minutes"));
    }

    @Test
    public void parquetPrimaryLifecycleBudgetsMustKeepPaceWithExports() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.storageMode = StorageMode.PARQUET_PRIMARY;
        config.deleteHotAfterArchive = true;
        config.maximumGenerationsPerCycle = 3;
        config.maximumVerificationsPerCycle = 2;
        IllegalArgumentException verificationBacklog = assertThrows(
                IllegalArgumentException.class, config::validate);
        assertTrue(verificationBacklog.getMessage().contains("maximumVerificationsPerCycle"));

        config.maximumVerificationsPerCycle = 3;
        config.maximumDeletionsPerCycle = 1;
        config.validate(); // row-deletion budget is HOT_RETENTION-only
    }

    @Test
    public void parquetPrimaryOmitsGenericPayloadIndexButRetainsEventIndexes() {
        QueryBuilderObsStore ordinary = new QueryBuilderObsStore("obs", true);
        String ordinaryInitialization = String.join("\n", ordinary.createInitializationQueries());
        assertTrue(ordinaryInitialization.contains("USING GIN(result)"));
        assertTrue(ordinary.createEventFilterIndexQueries().length > 0);

        QueryBuilderObsStore primary = new QueryBuilderObsStore("obs", false);
        String primaryInitialization = String.join("\n", primary.createInitializationQueries());
        assertFalse(primaryInitialization.contains("USING GIN"));
        String primaryEventIndexes = String.join("\n", primary.createEventFilterIndexQueries());
        assertTrue(primaryEventIndexes.contains("jsonb_path_ops"));
        assertTrue(primaryEventIndexes.contains("occupancy_count_idx"));
        assertTrue(primaryInitialization.contains("obs_unique_constraint_v2"));
        assertTrue(primaryEventIndexes.contains("obs_datastream_phenomenon_time_id_nulls_first_idx"));
        assertTrue(primaryInitialization.contains("DROP INDEX IF EXISTS obs_datastream_idx"));
        assertFalse(primaryInitialization.contains("CREATE INDEX IF NOT EXISTS obs_datastream_idx"));
    }

    @Test
    public void parityReceiptCannotBeDisabled() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.requireParityReceipt = false;
        assertThrows(IllegalArgumentException.class, config::validate);
    }

    @Test
    public void archivePayloadByteCapCannotBeDisabled() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.maximumUncompressedBytesPerGeneration = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
    }

    @Test
    public void archivePayloadBudgetIsBoundedByDuckDbMemory() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.duckDbMemoryLimitMegabytes = 256;
        config.maximumUncompressedBytesPerGeneration = Long.MAX_VALUE;
        assertEquals(32L * 1024 * 1024,
                config.effectiveMaximumUncompressedBytesPerGeneration());
        assertEquals(128L * 1024 * 1024,
                config.effectiveTelemetryExportUncompressedBytes());
        assertEquals(192L * 1024 * 1024,
                config.effectiveCompactionPartUncompressedBytes());
        assertEquals(TieredArchiveConfig.DEFAULT_COMPACTION_PART_MAX_ROWS,
                config.effectiveCompactionPartMaxRows());

        config.maximumUncompressedBytesPerGeneration = 8L * 1024 * 1024;
        config.maximumRowsPerGeneration = 250_000;
        assertEquals(8L * 1024 * 1024,
                config.effectiveMaximumUncompressedBytesPerGeneration());
        assertEquals(8L * 1024 * 1024,
                config.effectiveTelemetryExportUncompressedBytes());
        assertEquals(8L * 1024 * 1024,
                config.effectiveCompactionPartUncompressedBytes());
        assertEquals(250_000L, config.effectiveCompactionPartMaxRows());
    }

    @Test
    public void splitAtExportEventOutputSetAndV2ProfilePredicatesAreStrict() {
        assertEquals(java.util.Set.of(
                "occupancy", "alarm", "adjudication", "report", "vehicleOcr",
                "emlAnalysis", "tamper", "siteStatistics", "nationalSummary"),
                TieredArchiveConfig.EVENT_OUTPUT_NAMES);
        assertFalse(TieredArchiveConfig.isEventOutputName("dailyFile"));
        assertFalse(TieredArchiveConfig.isEventOutputName("connectionStatus"));
        assertFalse(TieredArchiveConfig.isEventOutputName("occupancyStatus"));
        assertFalse(TieredArchiveConfig.isEventOutputName("gammaCounts"));
        assertFalse(TieredArchiveConfig.isEventOutputName("gammaThreshold"));
        assertFalse(TieredArchiveConfig.isEventOutputName("neutronCounts"));
        assertFalse(TieredArchiveConfig.isEventOutputName("emlScanContextual"));

        assertTrue(TieredArchiveConfig.isProjectedEventProfile(TieredArchiveConfig.PROFILE_RAW_EVENTS));
        assertTrue(TieredArchiveConfig.isProjectedEventProfile(TieredArchiveConfig.PROFILE_DAILY_EVENTS));
        assertTrue(TieredArchiveConfig.isProjectedEventProfile(TieredArchiveConfig.PROFILE_MONTHLY_EVENTS));
        assertFalse(TieredArchiveConfig.isProjectedEventProfile(TieredArchiveConfig.PROFILE_RAW_TELEMETRY));
        assertFalse(TieredArchiveConfig.isProjectedEventProfile(TieredArchiveConfig.PROFILE_DAILY_TELEMETRY));
        assertFalse(TieredArchiveConfig.isProjectedEventProfile(TieredArchiveConfig.PROFILE_RAW_GATED));

        assertTrue(TieredArchiveConfig.isV2ArchiveProfile(TieredArchiveConfig.PROFILE_RAW_EVENTS));
        assertTrue(TieredArchiveConfig.isV2ArchiveProfile(TieredArchiveConfig.PROFILE_RAW_TELEMETRY));
        assertTrue(TieredArchiveConfig.isV2ArchiveProfile(TieredArchiveConfig.PROFILE_DAILY_EVENTS));
        assertTrue(TieredArchiveConfig.isV2ArchiveProfile(TieredArchiveConfig.PROFILE_DAILY_TELEMETRY));
        assertTrue(TieredArchiveConfig.isV2ArchiveProfile(TieredArchiveConfig.PROFILE_MONTHLY_EVENTS));
        assertFalse(TieredArchiveConfig.isV2ArchiveProfile(TieredArchiveConfig.PROFILE_RAW_GATED));
    }

    @Test
    public void duckDbResourceCapsCannotBeDisabled() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.duckDbMemoryLimitMegabytes = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.duckDbMemoryLimitMegabytes = 256;
        config.duckDbThreads = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.duckDbThreads = 2;
        config.duckDbMaximumTemporaryMegabytes = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.duckDbMaximumTemporaryMegabytes = 4096;
        config.duckDbMaximumConcurrentSessions = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.duckDbMaximumConcurrentSessions = 2;
        config.duckDbSessionAcquireTimeoutSeconds = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.duckDbSessionAcquireTimeoutSeconds = 30;
        config.duckDbTemporaryDirectory = "";
        assertThrows(IllegalArgumentException.class, config::validate);
    }

    @Test
    public void duckDbScratchInsidePersistedStateMustUseReservedExcludedPath() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.validate();

        config.duckDbTemporaryDirectory = "/var/lib/oscar/other-scratch";
        assertThrows(IllegalArgumentException.class, config::validate);
        config.duckDbTemporaryDirectory = "/var/lib/oscar/../oscar/duckdb-tmp/child";
        assertThrows(IllegalArgumentException.class, config::validate);

        config.duckDbTemporaryDirectory = "/srv/oscar-duckdb-tmp";
        config.validate();
    }

    @Test
    public void duckDbScratchAndArchiveRootsMustBeDisjoint() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = "/srv/oscar-archive";
        config.duckDbTemporaryDirectory = "/srv/oscar-archive/duckdb-tmp";
        assertThrows(IllegalArgumentException.class, config::validate);

        config.duckDbTemporaryDirectory = "/srv";
        assertThrows(IllegalArgumentException.class, config::validate);
    }

    @Test
    public void archiveWindowsAreAnchoredToUtcHours() {
        assertEquals(Instant.parse("2026-01-01T12:00:00Z"),
                OscarTieredObsSystemDatabase.utcHourWindowStart(
                        Instant.parse("2026-01-01T12:34:56.789Z")));
        assertEquals(Instant.parse("2026-01-01T12:30:00Z"),
                OscarTieredObsSystemDatabase.utcWindowStart(
                        Instant.parse("2026-01-01T12:34:56.789Z"), 30));
        assertEquals(Instant.parse("1969-12-31T23:30:00Z"),
                OscarTieredObsSystemDatabase.utcWindowStart(
                        Instant.parse("1969-12-31T23:59:59.999Z"), 30));
        assertThrows(IllegalArgumentException.class, () ->
                OscarTieredObsSystemDatabase.utcWindowStart(
                        Instant.parse("2026-01-01T12:34:56.789Z"), 50));
    }

    @Test
    public void archiveWindowBisectionHalvesAndClampsAtOneSecond() {
        Instant start = Instant.parse("2026-01-01T12:00:00Z");
        assertEquals(start.plusSeconds(30), OscarTieredObsStore.bisectArchiveWindowEnd(
                start, start.plusSeconds(60)));
        assertEquals(start.plusSeconds(1), OscarTieredObsStore.bisectArchiveWindowEnd(
                start, start.plusMillis(1_500)));
        assertThrows(IllegalArgumentException.class, () ->
                OscarTieredObsStore.bisectArchiveWindowEnd(start, start.plusSeconds(1)));
    }

    @Test
    public void archiveByteEstimateCountsUtf8RatherThanJavaCharacters() {
        String resultJson = "{\"label\":\"gamma-γ-🚀\"}";
        assertEquals(ArchiveExporter.ESTIMATED_FIXED_BYTES_PER_ROW +
                        resultJson.getBytes(StandardCharsets.UTF_8).length,
                ArchiveExporter.estimateUncompressedRowBytes(resultJson));
        assertEquals(ArchiveExporter.ESTIMATED_FIXED_BYTES_PER_ROW,
                ArchiveExporter.estimateUncompressedRowBytes(null));
    }

    @Test
    public void postgresTimestampPrecisionMatchesPgjdbcHalfUpMicroseconds() {
        assertEquals(Instant.parse("2026-01-01T00:00:00.123457Z"),
                UtcJdbcTime.toDatabasePrecision(Instant.parse("2026-01-01T00:00:00.123456500Z")));
        assertEquals(Instant.parse("2026-01-01T00:00:00.123456Z"),
                UtcJdbcTime.toDatabasePrecision(Instant.parse("2026-01-01T00:00:00.123455500Z")));
        assertEquals(Instant.parse("2026-01-01T00:00:01Z"),
                UtcJdbcTime.toDatabasePrecision(Instant.parse("2026-01-01T00:00:00.999999999Z")));
    }

    @Test
    public void datastreamRangeTriggerAggregatesTransitionTable() {
        QueryBuilderDataStreamStore dataStreams = new QueryBuilderDataStreamStore("obs_datastreams");
        IObsStore observations = (IObsStore) Proxy.newProxyInstance(
                IObsStore.class.getClassLoader(), new Class<?>[]{IObsStore.class},
                (proxy, method, args) -> "getDatastoreName".equals(method.getName()) ? "obs" : null);
        dataStreams.linkTo(observations);
        String sql = dataStreams.createMinMaxTimeTriggerQuery();
        assertTrue(sql.contains("REFERENCING NEW TABLE AS inserted_observations"));
        assertTrue(sql.contains("FOR EACH STATEMENT"));
        assertFalse(sql.contains("FOR EACH ROW"));
        assertTrue(sql.contains("GROUP BY dataStreamID"));
    }

    @Test
    public void archiveMarkerMigrationIsIdempotentAndIndexesOnlyUnarchivedRows() {
        QueryBuilderObsStore observations = new QueryBuilderObsStore("obs");
        assertTrue(observations.addArchiveGenerationColumnQuery()
                .contains("ADD COLUMN IF NOT EXISTS archivegenerationid uuid"));
        String index = observations.createUnarchivedTimeIndexQuery();
        assertTrue(index.contains("CREATE INDEX IF NOT EXISTS"));
        assertTrue(index.contains("(phenomenontime, id)"));
        assertTrue(index.contains("WHERE archivegenerationid IS NULL"));
        String generationIndex = observations.createArchiveGenerationIndexQuery();
        assertTrue(generationIndex.contains("(archivegenerationid, id)"));
        assertTrue(generationIndex.contains("WHERE archivegenerationid IS NOT NULL"));
    }

    @Test
    public void telemetryStoragePressureValidationEnforcesSafeBounds() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        assertTrue(config.telemetryPressureEnabled);
        assertEquals(85, config.telemetryPressureTriggerUsagePercent);
        assertEquals(80, config.telemetryPressureTargetUsagePercent);
        assertEquals(365, config.telemetryPressureMinimumRetentionDays);
        assertEquals(92, config.telemetryPressureCriticalUsagePercent);
        assertEquals(30, config.telemetryPressureCriticalMinimumRetentionDays);
        assertEquals(24, config.maximumTelemetryPressureRetirementsPerCycle);
        config.validate();

        config.telemetryPressureTargetUsagePercent = 85;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.telemetryPressureTargetUsagePercent = 80;

        config.telemetryPressureCriticalUsagePercent = 84;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.telemetryPressureCriticalUsagePercent = 92;

        config.telemetryPressureCriticalMinimumRetentionDays = 400;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.telemetryPressureCriticalMinimumRetentionDays = 30;

        config.maximumTelemetryPressureRetirementsPerCycle = 0;
        assertThrows(IllegalArgumentException.class, config::validate);
        config.maximumTelemetryPressureRetirementsPerCycle = 24;
        config.validate();
    }
}
