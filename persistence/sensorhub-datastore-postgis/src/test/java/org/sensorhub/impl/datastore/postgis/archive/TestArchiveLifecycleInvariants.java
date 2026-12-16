package org.sensorhub.impl.datastore.postgis.archive;

import org.junit.Test;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TestArchiveLifecycleInvariants {
    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void onlyFailedOrStaleExportingJobsAreRetried() {
        assertTrue(ArchiveCatalog.shouldRetryJob("FAILED", false));
        assertTrue(ArchiveCatalog.shouldRetryJob("EXPORTING", true));
        assertFalse(ArchiveCatalog.shouldRetryJob("EXPORTING", false));
        assertFalse(ArchiveCatalog.shouldRetryJob("ACTIVE", true));
        assertFalse(ArchiveCatalog.shouldRetryJob("SEALED", true));
    }

    @Test
    public void archiveJobRevisionsIncreaseMonotonically() {
        assertEquals(1, ArchiveCatalog.nextRevision(0));
        assertEquals(42, ArchiveCatalog.nextRevision(41));
        assertThrows(ArithmeticException.class, () -> ArchiveCatalog.nextRevision(Integer.MAX_VALUE));
    }

    @Test
    public void legacyBackupInventoryMigrationEnforcesCanonicalLauncherBounds() throws Exception {
        ArchiveCatalog.requireBackupGenerationInventoryBounds(0, 0);
        ArchiveCatalog.requireBackupGenerationInventoryBounds(1_000_000, 37_000_000);

        SQLException tooMany = assertThrows(SQLException.class,
                () -> ArchiveCatalog.requireBackupGenerationInventoryBounds(1_000_001, 37_000_037));
        assertTrue(tooMany.getMessage().contains("1,000,000-entry migration limit"));
        SQLException tooLarge = assertThrows(SQLException.class,
                () -> ArchiveCatalog.requireBackupGenerationInventoryBounds(1_000_000, 37_000_001));
        assertTrue(tooLarge.getMessage().contains("37,000,000-byte migration limit"));
        SQLException noncanonical = assertThrows(SQLException.class,
                () -> ArchiveCatalog.requireBackupGenerationInventoryBounds(1, 36));
        assertTrue(noncanonical.getMessage().contains("canonical UUID-line form"));
    }

    @Test
    public void sha256Uses9pSafeChunkBufferAndMatchesMultiChunkDigest() throws Exception {
        assertTrue("SHA-256 read buffer must stay below WSL2 9p msize=65536 and order-4 allocations",
                ArchiveExporter.SHA256_READ_BUFFER_BYTES > 0 &&
                        ArchiveExporter.SHA256_READ_BUFFER_BYTES <= 16 * 1024);
        assertTrue(ArchiveExporter.isTransientAllocationIoError(
                new java.io.IOException("Cannot allocate memory")));
        assertFalse(ArchiveExporter.isTransientAllocationIoError(
                new java.io.IOException("Permission denied")));
        assertFalse(ArchiveExporter.isTransientAllocationIoError(new java.io.IOException()));

        Path sample = temporary.newFile("multi-chunk.bin").toPath();
        byte[] payload = new byte[ArchiveExporter.SHA256_READ_BUFFER_BYTES * 5 + 317];
        for (int i = 0; i < payload.length; i++)
            payload[i] = (byte) ((i * 31 + 17) & 0xff);
        Files.write(sample, payload);
        String expected = java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("SHA-256").digest(payload));
        assertEquals(expected, ArchiveExporter.sha256(sample));
    }

    @Test
    public void mutationLocksUseOneOrderedSetBasedStatementForBoundedBatches() throws Exception {
        List<String> sql = new ArrayList<>();
        AtomicInteger executions = new AtomicInteger();
        AtomicReference<List<Long>> boundIds = new AtomicReference<>();
        AtomicBoolean arrayFreed = new AtomicBoolean();

        Array array = (Array) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Array.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("free")) {
                        arrayFreed.set(true);
                        return null;
                    }
                    return defaultValue(method.getReturnType());
                });
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "getAutoCommit" -> false;
                    case "createArrayOf" -> {
                        assertEquals("bigint", arguments[0]);
                        Object[] values = (Object[]) arguments[1];
                        boundIds.set(java.util.Arrays.stream(values).map(value -> (Long) value).toList());
                        yield array;
                    }
                    case "prepareStatement" -> {
                        String statementSql = (String) arguments[0];
                        sql.add(statementSql);
                        yield preparedStatement(executions, boundIds);
                    }
                    default -> defaultValue(method.getReturnType());
                });

        int batchSize = ArchiveCatalog.OBSERVATION_LOCK_ESCALATION_THRESHOLD;
        List<Long> requested = new ArrayList<>(batchSize + 1);
        for (long id = batchSize; id >= 1; id--)
            requested.add(id);
        requested.add(500L); // duplicates must not request the same xact lock twice

        ArchiveCatalog catalog = new ArchiveCatalog(
                () -> { throw new AssertionError("provider must not be used"); }, "lock_probe", 7);
        catalog.lockForMutation(connection, requested);

        assertEquals("store and all observation locks need only two executions", 2, executions.get());
        assertEquals(2, sql.size());
        assertTrue(sql.get(0).contains("pg_advisory_xact_lock_shared"));
        assertTrue(sql.get(1).contains("WITH ORDINALITY"));
        assertTrue(sql.get(1).contains("ORDER BY ordinal"));
        assertEquals(batchSize, boundIds.get().size());
        for (int index = 0; index < boundIds.get().size(); index++)
            assertEquals(index + 1L, boundIds.get().get(index).longValue());
        assertTrue(arrayFreed.get());
    }

    @Test
    public void mutationLocksEscalateLargeBatchesToSingleExclusiveStoreLock() throws Exception {
        List<String> sql = new ArrayList<>();
        AtomicInteger executions = new AtomicInteger();
        AtomicBoolean arrayCreated = new AtomicBoolean();

        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "getAutoCommit" -> false;
                    case "createArrayOf" -> {
                        arrayCreated.set(true);
                        throw new AssertionError("Escalated lock must not allocate per-ID bigint array");
                    }
                    case "prepareStatement" -> {
                        String statementSql = (String) arguments[0];
                        sql.add(statementSql);
                        yield preparedStatement(executions, new AtomicReference<>(List.of()));
                    }
                    default -> defaultValue(method.getReturnType());
                });

        List<Long> requested = new ArrayList<>(10_000);
        for (long id = 10_000; id >= 1; id--)
            requested.add(id);

        ArchiveCatalog catalog = new ArchiveCatalog(
                () -> { throw new AssertionError("provider must not be used"); }, "lock_escalation_probe", 7);
        catalog.lockForMutation(connection, requested);

        assertEquals("Escalated large batch must acquire exactly one exclusive store lock", 1, executions.get());
        assertEquals(1, sql.size());
        assertTrue(sql.get(0).contains("pg_advisory_xact_lock("));
        assertFalse(sql.get(0).contains("pg_advisory_xact_lock_shared"));
        assertFalse(arrayCreated.get());
    }

    @Test
    public void removalHoldSnapshotIsSetBasedScopedAndUsesCallerTransaction() throws Exception {
        List<String> sql = new ArrayList<>();
        AtomicReference<List<Long>> boundIds = new AtomicReference<>();
        AtomicBoolean arrayFreed = new AtomicBoolean();
        UUID generation = UUID.randomUUID();

        Array array = (Array) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Array.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("free")) {
                        arrayFreed.set(true);
                        return null;
                    }
                    return defaultValue(method.getReturnType());
                });
        Statement lock = (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Statement.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("execute")) {
                        sql.add((String) arguments[0]);
                        return true;
                    }
                    return defaultValue(method.getReturnType());
                });
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "getAutoCommit" -> false;
                    case "createStatement" -> lock;
                    case "createArrayOf" -> {
                        assertEquals("bigint", arguments[0]);
                        boundIds.set(java.util.Arrays.stream((Object[]) arguments[1])
                                .map(value -> (Long) value).toList());
                        yield array;
                    }
                    case "prepareStatement" -> {
                        sql.add((String) arguments[0]);
                        yield holdSnapshotStatement(generation);
                    }
                    default -> defaultValue(method.getReturnType());
                });

        ArchiveCatalog catalog = new ArchiveCatalog(
                () -> { throw new AssertionError("provider must not be used"); }, "hold_probe", 9);
        ArchiveCatalog.ActiveRemovalHolds holds = catalog.lockActiveRemovalHolds(
                connection, List.of(12L, 11L, 11L));

        assertEquals(List.of(11L, 12L), boundIds.get());
        assertTrue(sql.get(0).contains("LOCK TABLE oscar_retention_hold IN SHARE MODE"));
        assertTrue(sql.get(1).contains("WITH requested(id)"));
        assertTrue(sql.get(1).contains("oscar_archive_id_block"));
        assertTrue(sql.get(1).contains("requested.id BETWEEN block.min_id AND block.max_id"));
        assertEquals(Set.of(11L), holds.observationIds());
        assertEquals(Set.of(generation), holds.generationIds());
        assertTrue(holds.blocks(11L, null));
        assertTrue(holds.blocks(12L, generation));
        assertFalse(holds.blocks(12L, UUID.randomUUID()));
        assertTrue(arrayFreed.get());
    }

    @Test
    public void lifecycleRejectsSymbolicLinkArchiveObjects() throws Exception {
        Path root = temporary.newFolder("archive-root").toPath();
        Path outside = temporary.newFile("outside.parquet").toPath();
        Path link = root.resolve("linked.parquet");
        try {
            Files.createSymbolicLink(link, outside);
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException unsupported) {
            return;
        }

        assertThrows(IllegalStateException.class,
                () -> ArchiveLifecycleManager.resolveArchiveObject(root, Path.of("linked.parquet")));
    }

    @Test
    public void candidatesAndInitialClustersPushBoundedMinResultTimePredicateIntoSql() throws Exception {
        List<String> capturedSql = new ArrayList<>();
        List<List<Object>> capturedBinds = new ArrayList<>();
        AtomicInteger freedArrays = new AtomicInteger();

        Array array = (Array) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Array.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("free")) {
                        freedArrays.incrementAndGet();
                        return null;
                    }
                    return defaultValue(method.getReturnType());
                });
        ResultSet emptyResult = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{ResultSet.class}, (proxy, method, arguments) ->
                        method.getName().equals("next") ? false : defaultValue(method.getReturnType()));
        ResultSet schemaExistsResult = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{ResultSet.class}, (proxy, method, arguments) ->
                        method.getName().equals("next") ? true : defaultValue(method.getReturnType()));
        SqlConnectionProvider provider = () -> (Connection) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "createArrayOf" -> {
                        assertEquals("bigint", arguments[0]);
                        yield array;
                    }
                    case "prepareStatement" -> {
                        String sqlText = (String) arguments[0];
                        boolean isSchemaPrecheck = sqlText.startsWith(
                                "SELECT 1 FROM oscar_archive_stream_catalog ")
                                || sqlText.startsWith(
                                "SELECT 1 FROM oscar_archive_schema WHERE datastream_id=ANY");
                        List<Object> binds = new ArrayList<>();
                        if (!isSchemaPrecheck) {
                            capturedSql.add(sqlText);
                            capturedBinds.add(binds);
                        }
                        yield Proxy.newProxyInstance(getClass().getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (stmtProxy, stmtMethod, stmtArgs) -> switch (stmtMethod.getName()) {
                                    case "setString", "setInt", "setLong", "setTimestamp", "setArray", "setObject" -> {
                                        int index = (int) stmtArgs[0];
                                        while (binds.size() < index)
                                            binds.add(null);
                                        binds.set(index - 1, stmtArgs[1]);
                                        yield null;
                                    }
                                    case "executeQuery" -> isSchemaPrecheck ? schemaExistsResult : emptyResult;
                                    default -> defaultValue(stmtMethod.getReturnType());
                                });
                    }
                    default -> defaultValue(method.getReturnType());
                });

        ArchiveCatalog catalog = new ArchiveCatalog(provider, "result_probe", 5);
        java.time.Instant start = java.time.Instant.parse("2026-11-01T00:00:00Z");
        java.time.Instant end = java.time.Instant.parse("2026-11-05T00:00:00Z");
        java.time.Instant minResultTime = java.time.Instant.parse("2026-11-04T01:04:36.850Z");

        assertTrue(catalog.candidates(start, end, null, null, null, Set.of(42L), minResultTime).isEmpty());
        assertTrue(catalog.candidates(start, end, null, null, null, Set.of(42L)).isEmpty());
        assertTrue(catalog.candidatesInitialClusters(start, end, Set.of(42L), minResultTime, false, 8)
                .generations().isEmpty());
        assertTrue(catalog.candidatesInitialClusters(start, end, Set.of(42L), false, 8)
                .generations().isEmpty());

        assertEquals(4, capturedSql.size());
        assertTrue(capturedSql.get(0).contains("AND (g.max_result_time IS NULL OR g.max_result_time >= ?)"));
        assertFalse(capturedSql.get(1).contains("g.max_result_time >= ?"));
        assertTrue(capturedSql.get(2).contains("AND (g.max_result_time IS NULL OR g.max_result_time >= ?)"));
        assertTrue(capturedSql.get(2).endsWith("ORDER BY g.window_start ASC, g.window_end ASC, g.id ASC LIMIT ?"));
        assertFalse(capturedSql.get(3).contains("g.max_result_time >= ?"));

        assertEquals("result_probe", capturedBinds.get(0).get(0));
        assertEquals(5, capturedBinds.get(0).get(1));
        assertEquals(7, capturedBinds.get(0).size());
        assertEquals(6, capturedBinds.get(1).size());
        assertEquals(8, capturedBinds.get(2).size());
        assertEquals(9, capturedBinds.get(2).get(7));
        assertEquals(7, capturedBinds.get(3).size());
        assertEquals(4, freedArrays.get());
    }

    @Test
    public void parquetReaderPrunesGenerationsOlderThanMinResultTimeAndCachesLegacyMetadata() throws Exception {
        Path root = temporary.newFolder("parquet-result-prune").toPath().toAbsolutePath().normalize();
        Path spill = temporary.getRoot().toPath().resolve("parquet-result-spill").toAbsolutePath().normalize();
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toString();
        config.duckDbTemporaryDirectory = spill.toString();

        Path olderRelative = Path.of("older.parquet");
        Path newerRelative = Path.of("newer.parquet");
        java.time.Instant olderStart = java.time.Instant.parse("2026-11-04T00:00:00Z");
        java.time.Instant olderResult = java.time.Instant.parse("2026-11-04T00:15:00Z");
        java.time.Instant newerStart = java.time.Instant.parse("2026-11-04T01:00:00Z");
        java.time.Instant newerResult = java.time.Instant.parse("2026-11-04T01:04:40Z");

        writeSingleObservationParquet(config, root.resolve(olderRelative), 101L, 42L, olderStart, olderResult);
        writeSingleObservationParquet(config, root.resolve(newerRelative), 102L, 42L, newerStart, newerResult);

        ArchiveGeneration catalogPruned = new ArchiveGeneration(
                UUID.randomUUID(), "RAW_GATED",
                olderStart.minusSeconds(3600), olderStart,
                Path.of("never-opened.parquet"),
                "0".repeat(64),
                1L, 90L, 90L, "SEALED", true,
                olderStart.minusSeconds(60));
        ArchiveGeneration legacyOlder = new ArchiveGeneration(
                UUID.randomUUID(), "RAW_GATED",
                olderStart, newerStart,
                olderRelative, ArchiveExporter.sha256(root.resolve(olderRelative)),
                1L, 101L, 101L, "SEALED", true,
                null);
        ArchiveGeneration legacyNewer = new ArchiveGeneration(
                UUID.randomUUID(), "RAW_GATED",
                newerStart, newerStart.plusSeconds(3600),
                newerRelative, ArchiveExporter.sha256(root.resolve(newerRelative)),
                1L, 102L, 102L, "SEALED", true,
                null);

        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        List<ArchiveGeneration> retained = reader.generationsPotentiallyNewerThanResultTime(
                List.of(catalogPruned, legacyOlder, legacyNewer),
                java.time.Instant.parse("2026-11-04T01:04:36.850Z"));

        assertEquals(List.of(legacyNewer), retained);
        assertEquals(java.util.Optional.of(olderResult), reader.cachedMaxResultTime(legacyOlder));
        assertEquals(java.util.Optional.of(newerResult), reader.cachedMaxResultTime(legacyNewer));
    }

    @Test
    public void startupReclaimsInterruptedExportingJobsAndParquetPrimaryShortensStaleTimeout() throws Exception {
        List<String> capturedSql = new ArrayList<>();
        List<Integer> boundInts = new ArrayList<>();
        List<String> boundStrings = new ArrayList<>();

        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "setInt" -> {
                        boundInts.add((Integer) args[1]);
                        yield null;
                    }
                    case "setString" -> {
                        boundStrings.add((String) args[1]);
                        yield null;
                    }
                    case "executeUpdate" -> 1;
                    case "executeQuery" -> Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[]{ResultSet.class},
                            (rs, rsMethod, rsArgs) -> defaultValue(rsMethod.getReturnType()));
                    default -> defaultValue(method.getReturnType());
                });
        Connection connection = (Connection) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "prepareStatement" -> {
                        capturedSql.add((String) args[0]);
                        yield statement;
                    }
                    default -> defaultValue(method.getReturnType());
                });

        TieredArchiveConfig parquetPrimary = new TieredArchiveConfig();
        parquetPrimary.storageMode = TieredArchiveConfig.StorageMode.PARQUET_PRIMARY;
        parquetPrimary.maximumCycleMinutes = 15;
        parquetPrimary.duckDbTemporaryDirectory = temporary.newFolder("pp-duck-tmp").toPath().toString();
        ArchiveCatalog ppCatalog = new ArchiveCatalog(() -> connection, "obs_store", 3, parquetPrimary);

        assertEquals(1, ppCatalog.reclaimInterruptedExportingJobsOnStartup());
        assertTrue(capturedSql.get(0).contains("SET state='FAILED'"));
        assertTrue(capturedSql.get(0).contains("NOT EXISTS (SELECT 1 FROM oscar_archive_generation gen"));
        assertEquals(List.of("obs_store"), boundStrings);
        assertEquals(List.of(3), boundInts);

        boundInts.clear();
        assertTrue(ppCatalog.nextRetryableJobWindow("RAW_GATED", java.time.Instant.now()).isEmpty());
        assertEquals("PARQUET_PRIMARY stale timeout must be 30 minutes (2x 15m cycle)",
                List.of(3, 30), boundInts);

        TieredArchiveConfig shortCycle = new TieredArchiveConfig();
        shortCycle.maximumCycleMinutes = 5;
        shortCycle.duckDbTemporaryDirectory = temporary.newFolder("short-duck-tmp").toPath().toString();
        ArchiveCatalog shortCatalog = new ArchiveCatalog(() -> connection, "obs_store", 3, shortCycle);
        boundInts.clear();
        assertTrue(shortCatalog.nextRetryableJobWindow("RAW_GATED", java.time.Instant.now()).isEmpty());
        assertEquals("PARQUET_PRIMARY stale timeout must enforce 20-minute floor",
                List.of(3, 20), boundInts);
    }

    @Test
    public void parquetArchiveReaderStagesLocallyOn9pReadMemoryFailureAndCleansUpTempDir() throws Exception {
        Path root = temporary.newFolder("wsl9p-archive").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("wsl9p-duck-tmp");
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toString();
        config.duckDbTemporaryDirectory = duckTmp.toString();

        Path rel = Path.of("datasets/observations/date=2026-11-05/profile=RAW_GATED/g1.parquet");
        Path file = root.resolve(rel);
        Files.createDirectories(file.getParent());
        java.time.Instant t1 = java.time.Instant.parse("2026-11-05T10:00:00Z");
        java.time.Instant t2 = java.time.Instant.parse("2026-11-05T10:01:00Z");
        try (DuckDbResourcePolicy.Session session = DuckDbResourcePolicy.open(config, "test-export");
             Statement create = session.connection().createStatement()) {
            create.execute("CREATE TABLE archive_rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                    "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                    "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
            try (PreparedStatement insert = session.connection().prepareStatement(
                    "INSERT INTO archive_rows VALUES (1, ?, 1, 10, NULL, NULL, ?, ?, ?, 1, 'RAW_GATED')")) {
                insert.setLong(1, 501L);
                UtcJdbcTime.setDuckDbInstant(insert, 2, t1);
                UtcJdbcTime.setDuckDbInstant(insert, 3, t1);
                insert.setString(4, "{\"adjudicatedIds\":[\"eml-non-threat\"]}");
                insert.executeUpdate();

                insert.setLong(1, 502L);
                UtcJdbcTime.setDuckDbInstant(insert, 2, t2);
                UtcJdbcTime.setDuckDbInstant(insert, 3, t2);
                insert.setString(4, "{\"adjudicatedIds\":[\"operator-review\"]}");
                insert.executeUpdate();
            }
            create.execute("COPY archive_rows TO '" + file.toString().replace("'", "''") + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
        }

        ArchiveGeneration generation = new ArchiveGeneration(
                UUID.randomUUID(), "RAW_GATED",
                t1, t2.plusSeconds(60),
                rel, ArchiveExporter.sha256(file),
                2L, 501L, 502L, "SEALED", true, null);

        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        AtomicInteger injectedFaults = new AtomicInteger();
        reader.setDirectReadFaultInjectorForTesting(filenames -> {
            injectedFaults.incrementAndGet();
            throw new SQLException("java.sql.SQLException: IO Error: Could not read from file \"" +
                    filenames.iterator().next() + "\": Cannot allocate memory");
        });

        org.sensorhub.api.datastore.obs.ObsFilter notEmlFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIds!='eml-non-threat'")
                .build();
        org.sensorhub.api.datastore.obs.ObsFilter allFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .build();

        assertEquals(1L, reader.countCql(List.of(generation), notEmlFilter, null, null, Set.of()));
        assertEquals(2L, reader.count(List.of(generation), allFilter, null, null));
        List<ParquetArchiveReader.ArchivedRow> rows = reader.read(List.of(generation), notEmlFilter, null, null, 10);
        assertEquals(1, rows.size());
        assertEquals(502L, rows.get(0).observation().id());

        List<Long> metadataIds = new ArrayList<>();
        reader.forEachMetadata(List.of(generation), allFilter, null, null, Long.MAX_VALUE,
                row -> metadataIds.add(row.id()));
        assertEquals(List.of(501L, 502L), metadataIds);

        List<ArchiveGeneration> newer = reader.generationsPotentiallyNewerThanResultTime(
                List.of(generation), t2);
        assertEquals(List.of(generation), newer);
        assertEquals(5, injectedFaults.get());

        try (var remaining = Files.list(duckTmp)) {
            List<String> names = remaining.map(p -> p.getFileName().toString()).toList();
            assertEquals("Only the root lock file may remain after staged fallback sessions close",
                    List.of(DuckDbResourcePolicy.ROOT_LOCK_FILE_NAME), names);
        }
    }

    @Test
    public void proactiveParallel9pBatchStagingExecutesAllQueryModesAndCleansUpTempDir() throws Exception {
        assertTrue(ParquetArchiveReader.is9pFileSystemType("9p"));
        assertTrue(ParquetArchiveReader.is9pFileSystemType("v9fs"));
        assertTrue(ParquetArchiveReader.is9pFileSystemType("drvfs"));
        assertFalse(ParquetArchiveReader.is9pFileSystemType("ext4"));
        assertFalse(ParquetArchiveReader.is9pFileSystemType(null));

        Path root = temporary.newFolder("wsl9p-proactive-archive").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("wsl9p-proactive-duck-tmp");
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toString();
        config.duckDbTemporaryDirectory = duckTmp.toString();

        List<ArchiveGeneration> generations = new ArrayList<>();
        java.util.Map<UUID, Set<Long>> targetIdsByGen = new java.util.HashMap<>();
        java.time.Instant baseTime = java.time.Instant.parse("2026-11-06T00:00:00Z");
        for (int i = 0; i < 12; i++) {
            Path rel = Path.of("datasets/observations/date=2026-11-06/profile=RAW_GATED/g-" + i + ".parquet");
            Path file = root.resolve(rel);
            Files.createDirectories(file.getParent());
            java.time.Instant t = baseTime.plusSeconds(i * 600L);
            long obsId = 1000L + i;
            try (DuckDbResourcePolicy.Session session = DuckDbResourcePolicy.open(config, "test-export");
                 Statement create = session.connection().createStatement()) {
                create.execute("CREATE TABLE archive_rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                        "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                        "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
                try (PreparedStatement insert = session.connection().prepareStatement(
                        "INSERT INTO archive_rows VALUES (1, ?, 1, 10, NULL, NULL, ?, ?, ?, 1, 'RAW_GATED')")) {
                    insert.setLong(1, obsId);
                    UtcJdbcTime.setDuckDbInstant(insert, 2, t);
                    UtcJdbcTime.setDuckDbInstant(insert, 3, t);
                    insert.setString(4, i % 2 == 0
                            ? "{\"adjudicatedIdsCount\":1,\"adjudicatedIds\":[\"code:9\"]}"
                            : "{\"adjudicatedIdsCount\":0,\"adjudicatedIds\":[]}");
                    insert.executeUpdate();
                }
                create.execute("COPY archive_rows TO '" + file.toString().replace("'", "''") + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
            }
            ArchiveGeneration gen = new ArchiveGeneration(
                    UUID.randomUUID(), "RAW_GATED",
                    t, t.plusSeconds(300),
                    rel, ArchiveExporter.sha256(file),
                    1L, obsId, obsId, "SEALED", true, null);
            generations.add(gen);
            targetIdsByGen.put(gen.id(), Set.of(obsId));
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        reader.setForceProactiveLocalStagingForTesting(true);

        org.sensorhub.api.datastore.obs.ObsFilter code9Filter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount>0 AND adjudicatedIds='code:9'")
                .build();
        org.sensorhub.api.datastore.obs.ObsFilter allFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .build();

        assertEquals(6L, reader.countCql(generations, code9Filter, null, null, Set.of()));
        var byGen = reader.countMatchingIdsCqlByGeneration(generations, targetIdsByGen, code9Filter, null, null);
        assertEquals(6L, byGen.values().stream().mapToLong(Long::longValue).sum());
        assertEquals(12L, reader.count(generations, allFilter, null, null));

        try (var stream = reader.stream(generations, code9Filter, null, null, 3)) {
            List<ParquetArchiveReader.ArchivedRow> limited = stream.toList();
            assertEquals(3, limited.size());
        }
        assertEquals(0, reader.getOpenCursorCount());

        List<Long> metadataIds = new ArrayList<>();
        reader.forEachMetadata(generations, allFilter, null, null, Long.MAX_VALUE,
                row -> metadataIds.add(row.id()));
        assertEquals(12, metadataIds.size());

        List<ArchiveGeneration> newer = reader.generationsPotentiallyNewerThanResultTime(
                generations, baseTime.plusSeconds(11 * 600L));
        assertEquals(1, newer.size());

        try (var remaining = Files.list(duckTmp)) {
            List<String> names = remaining.map(p -> p.getFileName().toString()).toList();
            assertEquals("Only the root lock file may remain after proactive staged batch queries close",
                    List.of(DuckDbResourcePolicy.ROOT_LOCK_FILE_NAME), names);
        }
    }

    @Test
    public void cqlNotEqualsArrayFilterMatchesBothPostgresBuilderAndColdJsonEvaluator() {
        org.sensorhub.api.datastore.obs.ObsFilter filter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIds!='eml-non-threat'")
                .build();

        var query = new org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore("obs")
                .createParameterizedSelectEntriesQuery(filter, null);
        assertTrue("PostgreSQL CQL builder must negate JSONB array containment for !=",
                query.sql().contains("NOT (") && query.sql().contains("result @> ?::jsonb"));

        assertFalse(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.matches(
                filter.getCQLFilter(), "{\"adjudicatedIds\":[\"eml-non-threat\"]}"));
        assertFalse(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.matches(
                filter.getCQLFilter(), "{\"adjudicatedIds\":[\"eml-non-threat\",\"other\"]}"));
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.matches(
                filter.getCQLFilter(), "{\"adjudicatedIds\":[]}"));
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.matches(
                filter.getCQLFilter(), "{\"adjudicatedIds\":[\"operator-threat\"]}"));
    }

    @Test
    public void compiledJsonCqlMatcherSkipsLargeArraysAndMatchesFullDomSemantics() {
        List<String> cqlSamples = List.of(
                "gammaAlarm = true AND startTime >= '2026-11-10T01:00:00Z'",
                "adjudicatedIdsCount = 0 AND (gammaAlarm = true OR neutronAlarm = true)",
                "adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:9'",
                "adjudicatedIds != 'eml-non-threat' AND maxGamma >= 12.5",
                "nested.status LIKE '%Threat%'");
        String largeOccupancyJson = "{" +
                "\"gammaCount\":[[1,2,3,4],[5,6,7,8],[9,10,11,12]]," +
                "\"neutronCount\":[[0,0,0,0],[0,1,0,0]]," +
                "\"gammaAlarm\":true,\"neutronAlarm\":false," +
                "\"maxGamma\":42.75," +
                "\"startTime\":\"2026-11-10T01:30:00+00:00\"," +
                "\"adjudicatedIds\":[\"cmd-1\",\"code:9\"]," +
                "\"nested\":{\"status\":\"Operator Threat Confirmed\"}" +
                "}";
        String unadjudicatedImplicitZeroJson = "{" +
                "\"gammaCount\":[[1,1],[2,2]]," +
                "\"gammaAlarm\":true,\"neutronAlarm\":false," +
                "\"maxGamma\":8.0," +
                "\"startTime\":\"2026-11-10T00:15:00Z\"," +
                "\"adjudicatedIds\":[]" +
                "}";
        List<String> payloads = List.of(
                largeOccupancyJson,
                unadjudicatedImplicitZeroJson,
                "[]",
                "\"scalar\"");

        for (String cql : cqlSamples) {
            var filter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                    .withCQLFilter(cql)
                    .build()
                    .getCQLFilter();
            var compiled = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.compileMatcher(filter);
            for (String payload : payloads) {
                assertEquals("Mismatch for CQL: " + cql + " payload: " + payload,
                        org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.matches(filter, payload),
                        compiled.test(payload));
            }
            assertThrows(com.google.gson.JsonSyntaxException.class, () -> compiled.test("{truncated"));
        }
    }

    @Test
    public void timeContainedSummarySpecBoundsPositiveAndNegativeWindowsSafely() {
        var openLower = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("gammaAlarm = true AND startTime >= '2026-11-10T12:00:00Z'")
                .build();
        var spec1 = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .timeContainedSummarySpec(openLower.getCQLFilter())
                .orElseThrow();
        assertEquals("COALESCE(s.gamma_true_count, 0)", spec1.exactExpr());
        assertEquals(java.time.Instant.parse("2026-11-11T12:00:00Z"), spec1.minContainedWindowStart());
        org.junit.Assert.assertNull(spec1.maxContainedWindowEnd());
        assertEquals(Set.of("startTime"), spec1.requiredTimeFields());

        var bareExclusiveUpper = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("startTime < '2026-11-10T12:00:00Z'")
                .build();
        var specBare = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .timeContainedSummarySpec(bareExclusiveUpper.getCQLFilter())
                .orElseThrow();
        assertEquals("COALESCE(s.row_count, 0)", specBare.exactExpr());
        org.junit.Assert.assertNull(specBare.minContainedWindowStart());
        assertEquals(java.time.Instant.parse("2026-11-09T12:00:00Z"), specBare.maxContainedWindowEnd());
        assertEquals(Set.of("startTime"), specBare.requiredTimeFields());

        var closedWindow = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND startTime >= '2026-11-01T00:00:00Z' AND endTime <= '2026-11-10T00:00:00Z'")
                .build();
        var spec2 = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .timeContainedSummarySpec(closedWindow.getCQLFilter())
                .orElseThrow();
        assertEquals("COALESCE(s.adjudicated_alarm_count, 0)", spec2.exactExpr());
        assertEquals(java.time.Instant.parse("2026-11-02T00:00:00Z"), spec2.minContainedWindowStart());
        assertEquals(java.time.Instant.parse("2026-11-09T00:00:00Z"), spec2.maxContainedWindowEnd());
        assertEquals(Set.of("startTime", "endTime"), spec2.requiredTimeFields());

        var nonSummaryExtra = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:9' AND startTime >= '2026-11-01T00:00:00Z'")
                .build();
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .timeContainedSummarySpec(nonSummaryExtra.getCQLFilter())
                .isEmpty());
    }

    @Test
    public void local9pParquetCacheStagesSinglePassOnColdVerifyPinsHardLinksAndEnforcesLruCap() throws Exception {
        Path root = temporary.newFolder("archive-9p-cache-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("duckdb-9p-cache-tmp");
        Path localCacheDir = temporary.getRoot().toPath().resolve("local-ext4-stage-cache");
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toString();
        config.duckDbTemporaryDirectory = duckTmp.toString();

        java.time.Instant baseTime = java.time.Instant.parse("2026-11-06T00:00:00Z");
        List<ArchiveGeneration> generations = new ArrayList<>();
        long totalFileBytes = 0L;
        for (int i = 0; i < 6; i++) {
            Path rel = Path.of("datasets/observations/date=2026-11-06/profile=RAW_GATED/c-" + i + ".parquet");
            Path file = root.resolve(rel);
            Files.createDirectories(file.getParent());
            java.time.Instant t = baseTime.plusSeconds(i * 600L);
            long obsId = 2000L + i;
            try (DuckDbResourcePolicy.Session session = DuckDbResourcePolicy.open(config, "test-export");
                 Statement create = session.connection().createStatement()) {
                create.execute("CREATE TABLE archive_rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                        "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                        "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
                try (PreparedStatement insert = session.connection().prepareStatement(
                        "INSERT INTO archive_rows VALUES (1, ?, 1, 10, NULL, NULL, ?, ?, ?, 1, 'RAW_GATED')")) {
                    insert.setLong(1, obsId);
                    UtcJdbcTime.setDuckDbInstant(insert, 2, t);
                    UtcJdbcTime.setDuckDbInstant(insert, 3, t);
                    insert.setString(4, i % 2 == 0
                            ? "{\"adjudicatedIdsCount\":1,\"adjudicatedIds\":[\"code:9\",\"secondary-inspection\"]}"
                            : "{\"adjudicatedIdsCount\":1,\"adjudicatedIds\":[\"code:4\"]}");
                    insert.executeUpdate();
                }
                create.execute("COPY archive_rows TO '" + file.toString().replace("'", "''") + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
            }
            totalFileBytes += Files.size(file);
            generations.add(new ArchiveGeneration(
                    UUID.randomUUID(), "RAW_GATED",
                    t, t.plusSeconds(300),
                    rel, ArchiveExporter.sha256(file),
                    1L, obsId, obsId, "SEALED", true, null));
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        reader.setLocalStageCacheForTesting(localCacheDir, totalFileBytes * 4L);

        var code9Filter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:9'")
                .build();
        var secondaryFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'secondary-inspection'")
                .build();

        // First cold query: verifyOnceWithAttributes copies each file ONCE and stageAuthorizedObjectsLocally pins via hard link.
        assertEquals(3L, reader.countCql(generations, code9Filter, null, null, Set.of()));
        assertEquals("Cold verify+stage must copy each Parquet file exactly once",
                6L, reader.localStageCacheCopyCountForTesting());
        assertEquals("Stage step must hit the cache populated by cold verification",
                6L, reader.localStageCachePinHitCountForTesting());

        // Second query with a distinct CQL filter: 0 new copies, 6 warm pin hits.
        assertEquals(3L, reader.countCql(generations, secondaryFilter, null, null, Set.of()));
        assertEquals("Warm query must perform zero additional source copies",
                6L, reader.localStageCacheCopyCountForTesting());
        assertEquals(12L, reader.localStageCachePinHitCountForTesting());

        try (var pinEntries = Files.list(localCacheDir.resolve("pins"))) {
            assertEquals("All ephemeral pin directories must be unlinked after query completion",
                    0L, pinEntries.count());
        }
        try (var duckRemaining = Files.list(duckTmp)) {
            assertEquals(List.of(DuckDbResourcePolicy.ROOT_LOCK_FILE_NAME),
                    duckRemaining.map(p -> p.getFileName().toString()).toList());
        }

        // Tight LRU byte budget (~2 files): trackedBytes never exceeds cap and evicted files re-stage cleanly.
        long twoFileCap = Math.max(1L, (totalFileBytes / 6L) * 2L);
        ParquetArchiveReader cappedReader = new ParquetArchiveReader(root, config);
        cappedReader.setLocalStageCacheForTesting(localCacheDir, twoFileCap);
        assertEquals(3L, cappedReader.read(generations, code9Filter, null, null, 10L).size());
        assertTrue("Tracked cache bytes must stay within maxBytes budget",
                cappedReader.localStageCacheTrackedBytesForTesting() <= twoFileCap);

        // Tampered file must fail checksum verification and never be inserted into the cache.
        Path corruptRel = Path.of("datasets/observations/date=2026-11-06/profile=RAW_GATED/corrupt.parquet");
        Path corruptFile = root.resolve(corruptRel);
        Files.writeString(corruptFile, "corrupted-bytes");
        String fakeExpectedSha = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        ArchiveGeneration corruptGen = new ArchiveGeneration(
                UUID.randomUUID(), "RAW_GATED",
                baseTime.plusSeconds(9999), baseTime.plusSeconds(10299),
                corruptRel, fakeExpectedSha, 1L, 9999L, 9999L, "SEALED", true, null);
        assertThrows(IllegalStateException.class,
                () -> reader.read(List.of(corruptGen), code9Filter, null, null, 10L));
        assertFalse("Corrupted Parquet must never enter local cache objects/",
                Files.exists(localCacheDir.resolve("objects").resolve(fakeExpectedSha + ".parquet")));

        // Verify candidate cache directory resolution prefers duckDbTemporaryDirectory sibling .cache
        // ahead of /var/tmp so read-only container root filesystems keep 9p local staging active.
        List<Path> candidates = ParquetArchiveReader.candidateLocal9pCacheDirectories(config);
        assertEquals(
                duckTmp.toAbsolutePath().normalize().getParent().resolve(".cache").resolve("oscar-9p-parquet-cache"),
                candidates.get(0));

        // Verify persistent cache mode adopts verified objects across reader restarts while sweeping pins/tmp.
        Path persistCacheDir = temporary.getRoot().toPath().resolve("persistent-ext4-stage-cache");
        ParquetArchiveReader writerReader = new ParquetArchiveReader(root, config);
        writerReader.setPersistentLocalStageCacheForTesting(persistCacheDir, totalFileBytes * 4L);
        assertEquals(3, writerReader.read(generations, code9Filter, null, null, 10L).size());
        assertEquals(6L, writerReader.localStageCacheCopyCountForTesting());
        Files.createDirectories(persistCacheDir.resolve("pins").resolve("stale-pin"));
        Files.writeString(persistCacheDir.resolve("tmp").resolve("stale.tmp"), "leftover");

        ParquetArchiveReader restartedReader = new ParquetArchiveReader(root, config);
        restartedReader.setPersistentLocalStageCacheForTesting(persistCacheDir, totalFileBytes * 4L);
        assertTrue("Restarted persistent cache must adopt previously verified objects",
                restartedReader.localStageCacheTrackedBytesForTesting() >= totalFileBytes);
        assertEquals(3, restartedReader.read(generations, secondaryFilter, null, null, 10L).size());
        assertEquals("Restarted persistent cache must serve warm objects with zero new 9p copies",
                0L, restartedReader.localStageCacheCopyCountForTesting());
        assertEquals(6L, restartedReader.localStageCachePinHitCountForTesting());
        // Repeat CQL stream scan skips zero-match unmutated generations without opening DuckDB on them.
        var rareFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:99'")
                .build();
        assertEquals(0, restartedReader.read(generations, rareFilter, null, null, 10L).size());
        long pinsAfterFirstZeroScan = restartedReader.localStageCachePinHitCountForTesting();
        assertEquals(0, restartedReader.read(generations, rareFilter, null, null, 10L).size());
        assertEquals("Repeat zero-match CQL stream must skip verified zero-match generations",
                pinsAfterFirstZeroScan, restartedReader.localStageCachePinHitCountForTesting());
    }

    private static void writeSingleObservationParquet(
            TieredArchiveConfig config, Path target, long obsId, long streamId,
            java.time.Instant phenomenonTime, java.time.Instant resultTime) throws Exception {
        try (DuckDbResourcePolicy.Session session = DuckDbResourcePolicy.open(config, "test-export");
             Statement create = session.connection().createStatement()) {
            create.execute("CREATE TABLE archive_rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                    "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                    "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
            try (PreparedStatement insert = session.connection().prepareStatement(
                    "INSERT INTO archive_rows VALUES (1, ?, 1, ?, NULL, NULL, ?, ?, '{\"v\":1}', 1, 'RAW_GATED')")) {
                insert.setLong(1, obsId);
                insert.setLong(2, streamId);
                UtcJdbcTime.setDuckDbInstant(insert, 3, phenomenonTime);
                UtcJdbcTime.setDuckDbInstant(insert, 4, resultTime);
                insert.executeUpdate();
            }
            String escaped = target.toString().replace("'", "''");
            create.execute("COPY archive_rows TO '" + escaped + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
        }
    }

    private PreparedStatement preparedStatement(AtomicInteger executions,
                                                AtomicReference<List<Long>> boundIds) {
        return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "execute" -> {
                        executions.incrementAndGet();
                        yield true;
                    }
                    case "executeQuery" -> {
                        executions.incrementAndGet();
                        AtomicBoolean first = new AtomicBoolean(true);
                        yield Proxy.newProxyInstance(getClass().getClassLoader(),
                                new Class<?>[]{ResultSet.class}, (resultProxy, resultMethod, resultArguments) ->
                                        switch (resultMethod.getName()) {
                                            case "next" -> first.getAndSet(false);
                                            case "getLong" -> (long) boundIds.get().size();
                                            default -> defaultValue(resultMethod.getReturnType());
                                        });
                    }
                    default -> defaultValue(method.getReturnType());
                });
    }

    private PreparedStatement holdSnapshotStatement(UUID generation) {
        return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, arguments) -> {
                    if (!method.getName().equals("executeQuery"))
                        return defaultValue(method.getReturnType());
                    AtomicInteger row = new AtomicInteger(-1);
                    String[][] values = {{"OBSERVATION", "11"},
                            {"ARCHIVE_GENERATION", generation.toString()}};
                    return Proxy.newProxyInstance(getClass().getClassLoader(),
                            new Class<?>[]{ResultSet.class}, (resultProxy, resultMethod, resultArguments) ->
                                    switch (resultMethod.getName()) {
                                        case "next" -> row.incrementAndGet() < values.length;
                                        case "getString" -> values[row.get()][(int) resultArguments[0] - 1];
                                        default -> defaultValue(resultMethod.getReturnType());
                                    });
                });
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive() || type == void.class)
            return null;
        if (type == boolean.class)
            return false;
        if (type == byte.class)
            return (byte) 0;
        if (type == short.class)
            return (short) 0;
        if (type == int.class)
            return 0;
        if (type == long.class)
            return 0L;
        if (type == float.class)
            return 0F;
        if (type == double.class)
            return 0D;
        if (type == char.class)
            return '\0';
        throw new AssertionError("Unhandled primitive " + type);
    }

    @Test
    public void timeContainedSummaryMaskConjunctsShareCacheKeysAndAvoidPayloadDecoding() throws Exception {
        var direct = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("gammaAlarm = true AND neutronAlarm = true")
                .build().getCQLFilter();
        var windowA = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("startTime >= '2026-10-01T00:00:00Z' AND endTime <= '2026-11-24T12:00:00Z' AND gammaAlarm = true AND neutronAlarm = true")
                .build().getCQLFilter();
        var windowB = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("startTime >= '2026-10-02T05:13:47Z' AND endTime <= '2026-11-24T13:45:12Z' AND gammaAlarm = true AND neutronAlarm = true")
                .build().getCQLFilter();

        var directConjuncts = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.extractSummaryMaskConjuncts(direct, true);
        var windowAConjuncts = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.extractSummaryMaskConjuncts(windowA, true);
        var windowBConjuncts = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.extractSummaryMaskConjuncts(windowB, true);

        assertTrue(directConjuncts != null);
        assertEquals(directConjuncts, windowAConjuncts);
        assertEquals(windowAConjuncts, windowBConjuncts);
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.extractSummaryMaskConjuncts(windowA, false) == null);

        int gnMask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.computeSummaryMask("{\"gammaAlarm\":true,\"neutronAlarm\":true,\"adjudicatedIdsCount\":0}");
        int gOnlyMask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.computeSummaryMask("{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIdsCount\":0}");
        assertEquals(java.util.Optional.of(Boolean.TRUE), org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMaskConjuncts(windowAConjuncts, gnMask));
        assertEquals(java.util.Optional.of(Boolean.FALSE), org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMaskConjuncts(windowAConjuncts, gOnlyMask));
    }

    @Test
    public void statisticsAndReportCqlQueriesMapToExactSummaryCountersAndV2Masks() {
        String[] exactStatsAndReportCqls = {
                "gammaAlarm = true AND neutronAlarm = true",
                "gammaAlarm = true AND neutronAlarm = false",
                "gammaAlarm = false AND neutronAlarm = true",
                "gammaAlarm = true OR neutronAlarm = true",
                "alarmState = 'Fault - Neutron High' OR alarmState = 'Fault - Gamma Low' OR alarmState = 'Fault - Gamma High' OR alarmState = 'Fault - Extended Occupancy'",
                "alarmState = 'Fault - Gamma Low' OR alarmState = 'Fault - Gamma High'",
                "alarmState = 'Fault - Gamma High'",
                "alarmState = 'Fault - Gamma Low'",
                "alarmState = 'Fault - Neutron High'",
                "alarmState = 'Fault - Extended Occupancy'",
                "tamperStatus = true",
                "alarmCategoryCode = 'Gamma'",
                "alarmCategoryCode = 'Neutron'",
                "alarmCategoryCode = 'Gamma' OR alarmCategoryCode = 'Neutron'"
        };
        for (String cql : exactStatsAndReportCqls) {
            var filter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                    .withCQLFilter(cql).build().getCQLFilter();
            var specOpt = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.summaryCounterSpec(filter);
            assertTrue("Expected exact SummaryCounterSpec for Statistics/Report CQL: " + cql, specOpt.isPresent());
            var spec = specOpt.get();
            assertFalse("SummaryCounterSpec must be exact-ready for Statistics/Report CQL: " + cql,
                    "false".equals(spec.exactReadyExpr()));
            assertTrue("Expected summary-mask support for Statistics/Report CQL: " + cql,
                    org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.supportsSummaryMaskEvaluation(filter));
        }

        // Nullable v2 counters must NEVER use bare COALESCE(col, 0) as upperBoundExpr on legacy
        // pre-v2 rows (which would falsely prune pre-backfill generations as zero-match), while
        // compact summary_version >= 2 rows store zero counters as SQL NULL and evaluate exact 0.
        var nhFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("alarmState = 'Fault - Neutron High'").build().getCQLFilter();
        var nhSpec = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.summaryCounterSpec(nhFilter).orElseThrow();
        assertEquals("(CASE WHEN COALESCE(s.summary_version, 0) >= 2 THEN COALESCE(s.neutron_high_fault_count, 0) ELSE COALESCE(s.neutron_high_fault_count, COALESCE(s.row_count, 0)) END)", nhSpec.upperBoundExpr());
        assertEquals("COALESCE(s.neutron_high_fault_count, 0)", nhSpec.exactExpr());
        assertEquals("(s.summary_populated AND (COALESCE(s.summary_version, 0) >= 2 OR s.neutron_high_fault_count IS NOT NULL))", nhSpec.exactReadyExpr());

        var faultOrFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("alarmState = 'Fault - Neutron High' OR alarmState = 'Fault - Gamma Low' OR alarmState = 'Fault - Gamma High' OR alarmState = 'Fault - Extended Occupancy'")
                .build().getCQLFilter();
        var faultOrSpec = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.summaryCounterSpec(faultOrFilter).orElseThrow();
        assertTrue(faultOrSpec.upperBoundExpr().contains("ELSE COALESCE(s.neutron_high_fault_count, COALESCE(s.row_count, 0)) END"));
        assertEquals("(s.summary_populated AND (COALESCE(s.summary_version, 0) >= 2 OR s.neutron_high_fault_count IS NOT NULL))", faultOrSpec.exactReadyExpr());

        var rsGammaFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("alarmCategoryCode = 'Gamma'").build().getCQLFilter();
        var rsGammaSpec = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.summaryCounterSpec(rsGammaFilter).orElseThrow();
        assertEquals("(CASE WHEN COALESCE(s.summary_version, 0) >= 2 THEN COALESCE(s.alarm_category_gamma_count, 0) ELSE COALESCE(s.alarm_category_gamma_count, COALESCE(s.row_count, 0)) END)", rsGammaSpec.upperBoundExpr());
        assertEquals("(s.summary_populated AND (COALESCE(s.summary_version, 0) >= 2 OR s.alarm_category_gamma_count IS NOT NULL))", rsGammaSpec.exactReadyExpr());

        // V2 bitmask evaluation & legacy V1 bitmask backward safety
        int nhMask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.computeSummaryMask(
                "{\"alarmState\":\"Fault - Neutron High\"}");
        int rsGammaMask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.computeSummaryMask(
                "{\"alarmCategoryCode\":\"Gamma\"}");
        int rsNeutronMask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.computeSummaryMask(
                "{\"alarmCategoryCode\":\"Neutron\"}");
        int gammaHighMask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.computeSummaryMask(
                "{\"alarmState\":\"Fault - Gamma High\"}");

        assertTrue((nhMask & org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.BIT_MASK_V2) != 0);
        assertEquals(java.util.Optional.of(Boolean.TRUE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(nhFilter, nhMask));
        assertEquals(java.util.Optional.of(Boolean.TRUE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(faultOrFilter, nhMask));
        assertEquals(java.util.Optional.of(Boolean.FALSE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(nhFilter, gammaHighMask));
        assertEquals(java.util.Optional.of(Boolean.TRUE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(rsGammaFilter, rsGammaMask));
        assertEquals(java.util.Optional.of(Boolean.FALSE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(rsGammaFilter, rsNeutronMask));

        // Legacy V1 mask (no BIT_MASK_V2) must return Optional.empty() for V2 predicates so callers fall back safely,
        // while continuing to evaluate V1 predicates directly.
        int legacyV1Mask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.BIT_FAULT_GAMMA_HIGH;
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(nhFilter, legacyV1Mask).isEmpty());
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(rsGammaFilter, legacyV1Mask).isEmpty());
        var ghFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter("alarmState = 'Fault - Gamma High'").build().getCQLFilter();
        assertEquals(java.util.Optional.of(Boolean.TRUE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.tryEvaluateSummaryMask(ghFilter, legacyV1Mask));
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.requiresSummaryMaskV2(List.of(faultOrFilter)));
        assertFalse(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator.requiresSummaryMaskV2(List.of(ghFilter)));

        // Viewer StatusTable 24h/7d/15d fault+tamper OR filter MUST map to an exact per-datastream
        // SummaryCounterSpec guarded on disjointness (tamper_true_count = 0 OR faultSum = 0) AND V2 summary masks.
        String statusTableCql = "tamperStatus=true OR alarmState='Fault - Neutron High' OR " +
                "alarmState='Fault - Gamma High' OR alarmState='Fault - Gamma Low' OR " +
                "alarmState='Fault - Extended Occupancy'";
        var statusFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withCQLFilter(statusTableCql).build().getCQLFilter();
        var statusSpec = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .summaryCounterSpec(statusFilter).orElseThrow();
        assertTrue(statusSpec.upperBoundExpr().contains("COALESCE(s.tamper_true_count, 0)"));
        assertTrue(statusSpec.upperBoundExpr().contains("COALESCE(s.neutron_high_fault_count, COALESCE(s.row_count, 0))"));
        assertTrue(statusSpec.exactExpr().contains("COALESCE(s.tamper_true_count, 0)"));
        assertTrue(statusSpec.exactExpr().contains("COALESCE(s.neutron_high_fault_count, 0)"));
        assertTrue(statusSpec.exactReadyExpr().contains("s.neutron_high_fault_count IS NOT NULL"));
        assertTrue(statusSpec.exactReadyExpr().contains("COALESCE(s.tamper_true_count, 0) = 0 OR "));
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .supportsSummaryMaskEvaluation(statusFilter));
        assertTrue(org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .requiresSummaryMaskV2(List.of(statusFilter)));
        int tamperMask = org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                .computeSummaryMask("{\"tamperStatus\":true}");
        assertEquals(java.util.Optional.of(Boolean.TRUE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                        .tryEvaluateSummaryMask(statusFilter, tamperMask));
        assertEquals(java.util.Optional.of(Boolean.TRUE),
                org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator
                        .tryEvaluateSummaryMask(statusFilter, nhMask));
    }

    @Test
    public void tenYearScaleGuardsBloatGateReindexAndScopeEventProfiles() {
        long smallBytes = ArchiveCatalog.SCHEMA_REINDEX_SMALL_TABLE_BYTES - 1L;
        long largeBytes = ArchiveCatalog.SCHEMA_REINDEX_SMALL_TABLE_BYTES;
        assertTrue("Tables under 256 MiB always reindex",
                ArchiveCatalog.shouldReindexArchiveSchema(smallBytes, 0L, 100_000L));
        assertFalse("Large append-only tables with low dead tuples skip nightly REINDEX",
                ArchiveCatalog.shouldReindexArchiveSchema(largeBytes, 49_999L, 10_000_000L));
        assertTrue("Large tables with >= 50,000 dead tuples trigger REINDEX",
                ArchiveCatalog.shouldReindexArchiveSchema(largeBytes, 50_000L, 10_000_000L));
        assertTrue("Large tables with >= 10% dead tuple ratio trigger REINDEX",
                ArchiveCatalog.shouldReindexArchiveSchema(largeBytes, 10_000L, 100_000L));
        assertFalse("Large tables below both dead-tuple and 10% ratio thresholds skip REINDEX",
                ArchiveCatalog.shouldReindexArchiveSchema(largeBytes, 9_999L, 100_000L));

        assertEquals(
                Set.of("RAW_GATED", "RAW_EVENTS", "DAILY_EVENTS", "MONTHLY_EVENTS"),
                TieredArchiveConfig.EVENT_QUERY_PROFILES);
        assertFalse(TieredArchiveConfig.EVENT_QUERY_PROFILES.contains(TieredArchiveConfig.PROFILE_RAW_TELEMETRY));
        assertFalse(TieredArchiveConfig.EVENT_QUERY_PROFILES.contains(TieredArchiveConfig.PROFILE_DAILY_TELEMETRY));

        // Bloat-gated oscar_obs_overlay maintenance thresholds
        assertFalse("Clean small overlay table skips maintenance",
                ArchiveCatalog.shouldMaintainOverlayTable(2L * 1024L * 1024L, 10L, 400L));
        assertTrue("Overlay table with >= 250 dead tuples triggers maintenance",
                ArchiveCatalog.shouldMaintainOverlayTable(2L * 1024L * 1024L, 250L, 2_000L));
        assertTrue("Overlay table with >= 20% dead tuple ratio triggers maintenance",
                ArchiveCatalog.shouldMaintainOverlayTable(1024L * 1024L, 20L, 100L));
        assertTrue("Overlay table with heavy TOAST/index bloat (e.g. 46 MiB for 429 live rows) triggers maintenance even at 0 dead tuples",
                ArchiveCatalog.shouldMaintainOverlayTable(46L * 1024L * 1024L, 0L, 429L));
        assertFalse("Proportionally sized large overlay table with low dead tuples skips maintenance",
                ArchiveCatalog.shouldMaintainOverlayTable(12L * 1024L * 1024L, 0L, 2_000L));

        // Wide uncompacted RAW_TELEMETRY DuckDB scans (> 96 generations) must route to the
        // background-capped admission tier so interactive queries keep a guaranteed DuckDB permit.
        assertTrue(DuckDbResourcePolicy.isBackgroundOperation("cold-telemetry-wide-query"));
        var wideColdFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder().build();
        var pointIdFilter = new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                .withInternalIDs(org.sensorhub.api.common.BigId.fromLong(1, 42L))
                .build();
        List<ArchiveGeneration> ninetySixRaw = new ArrayList<>();
        java.time.Instant baseTime = java.time.Instant.parse("2026-11-01T00:00:00Z");
        for (int i = 0; i < ParquetArchiveReader.WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD; i++) {
            ninetySixRaw.add(new ArchiveGeneration(
                    UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_TELEMETRY,
                    baseTime.plusSeconds(i * 1800L), baseTime.plusSeconds((i + 1) * 1800L),
                    Path.of("raw-" + i + ".parquet"), "0".repeat(64),
                    10L, i * 10L + 1L, (i + 1) * 10L, "SEALED", true, null, null));
        }
        assertEquals("96 RAW_TELEMETRY generations stay on interactive cold-query tier",
                "cold-query", ParquetArchiveReader.queryOperationName(wideColdFilter, ninetySixRaw));
        List<ArchiveGeneration> ninetySevenRaw = new ArrayList<>(ninetySixRaw);
        ninetySevenRaw.add(new ArchiveGeneration(
                UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_TELEMETRY,
                baseTime.plusSeconds(96 * 1800L), baseTime.plusSeconds(97 * 1800L),
                Path.of("raw-96.parquet"), "0".repeat(64),
                10L, 961L, 970L, "SEALED", true, null, null));
        assertEquals("97 RAW_TELEMETRY generations route to background-capped cold-telemetry-wide-query tier",
                "cold-telemetry-wide-query", ParquetArchiveReader.queryOperationName(wideColdFilter, ninetySevenRaw));
        assertEquals("Point-ID queries remain high-priority point-query regardless of generation count",
                "point-query", ParquetArchiveReader.queryOperationName(pointIdFilter, ninetySevenRaw));
        List<ArchiveGeneration> hundredDailyEvents = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            hundredDailyEvents.add(new ArchiveGeneration(
                    UUID.randomUUID(), TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                    baseTime.plusSeconds(i * 86400L), baseTime.plusSeconds((i + 1) * 86400L),
                    Path.of("ev-" + i + ".parquet"), "0".repeat(64),
                    10L, i * 10L + 1L, (i + 1) * 10L, "SEALED", true, null, null));
        }
        assertEquals("Compacted event profiles stay on interactive cold-query tier",
                "cold-query", ParquetArchiveReader.queryOperationName(wideColdFilter, hundredDailyEvents));
    }

    @Test
    public void attachedStageChildTablesOverlappingPrunesDisjointPartitionsAndHandlesNullOrEmptyWindows() throws Exception {
        record FakePartition(String child, java.time.Instant start, java.time.Instant end) {}
        java.time.Instant t0930 = java.time.Instant.parse("2026-11-28T09:30:00Z");
        java.time.Instant t1000 = java.time.Instant.parse("2026-11-28T10:00:00Z");
        java.time.Instant t1015 = java.time.Instant.parse("2026-11-28T10:15:00Z");
        java.time.Instant t1030 = java.time.Instant.parse("2026-11-28T10:30:00Z");
        java.time.Instant t1045 = java.time.Instant.parse("2026-11-28T10:45:00Z");
        java.time.Instant t1100 = java.time.Instant.parse("2026-11-28T11:00:00Z");
        List<FakePartition> catalog = List.of(
                new FakePartition("osg_0930", t0930, t1000),
                new FakePartition("osg_1000", t1000, t1030),
                new FakePartition("osg_1030", t1030, t1100));

        List<String> capturedSql = new ArrayList<>();
        List<List<Object>> capturedBinds = new ArrayList<>();

        Connection connection = (Connection) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if (!"prepareStatement".equals(method.getName()))
                        return defaultValue(method.getReturnType());
                    String sql = (String) args[0];
                    capturedSql.add(sql);
                    List<Object> binds = new ArrayList<>();
                    capturedBinds.add(binds);
                    return Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[]{PreparedStatement.class},
                            (stmtProxy, stmtMethod, stmtArgs) -> switch (stmtMethod.getName()) {
                                case "setString", "setInt", "setTimestamp" -> {
                                    int idx = (int) stmtArgs[0];
                                    while (binds.size() < idx)
                                        binds.add(null);
                                    binds.set(idx - 1, stmtArgs[1]);
                                    yield null;
                                }
                                case "executeQuery" -> {
                                    boolean hasUpper = sql.contains("window_start < ?");
                                    boolean hasLower = sql.contains("window_end > ?");
                                    int nextBind = 2;
                                    java.time.Instant boundEnd = hasUpper
                                            ? ((java.sql.Timestamp) binds.get(nextBind++)).toInstant() : null;
                                    java.time.Instant boundStart = hasLower
                                            ? ((java.sql.Timestamp) binds.get(nextBind)).toInstant() : null;
                                    List<FakePartition> matching = catalog.stream()
                                            .filter(p -> boundEnd == null || p.start().isBefore(boundEnd))
                                            .filter(p -> boundStart == null || p.end().isAfter(boundStart))
                                            .toList();
                                    AtomicInteger cursor = new AtomicInteger(-1);
                                    yield Proxy.newProxyInstance(
                                            getClass().getClassLoader(),
                                            new Class<?>[]{ResultSet.class},
                                            (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                case "next" -> cursor.incrementAndGet() < matching.size();
                                                case "getString" -> matching.get(cursor.get()).child();
                                                case "getTimestamp" -> {
                                                    FakePartition row = matching.get(cursor.get());
                                                    int col = (int) rsArgs[0];
                                                    yield java.sql.Timestamp.from(col == 2 ? row.start() : row.end());
                                                }
                                                default -> defaultValue(rsMethod.getReturnType());
                                            });
                                }
                                default -> defaultValue(stmtMethod.getReturnType());
                            });
                });

        // 1. Exact single-partition window [10:00, 10:30) prunes disjoint neighbors and avoids UNION ALL.
        List<String> exact = ArchiveCatalog.attachedStageChildTablesOverlapping(
                connection, "observations", 2, t1000, t1030);
        assertEquals(List.of("osg_1000"), exact);
        assertEquals("ONLY osg_1000 o", ArchiveCatalog.stageChildrenFromClause(exact, "id"));
        assertTrue(capturedSql.get(0).contains("AND window_start < ? AND window_end > ?"));
        assertTrue(capturedSql.get(0).contains("state='ATTACHED'"));
        assertTrue(capturedSql.get(0).contains("to_regclass(child_table) IS NOT NULL"));
        assertEquals(t1030, ((java.sql.Timestamp) capturedBinds.get(0).get(2)).toInstant());
        assertEquals(t1000, ((java.sql.Timestamp) capturedBinds.get(0).get(3)).toInstant());

        // 2. Straddling window [10:15, 10:45) includes only the two overlapping partitions.
        assertEquals(List.of("osg_1000", "osg_1030"),
                ArchiveCatalog.attachedStageChildTablesOverlapping(connection, "observations", 2, t1015, t1045));

        // 3. Upper-bounded cutoff (null, 10:30) omits window_end > ? and prunes the active 10:30 partition.
        List<ArchiveCatalog.AttachedStagePartition> beforeCutoff =
                ArchiveCatalog.attachedStagePartitionsOverlapping(connection, "observations", 2, null, t1030);
        assertEquals(List.of("osg_0930", "osg_1000"),
                beforeCutoff.stream().map(ArchiveCatalog.AttachedStagePartition::childTable).toList());
        assertEquals(t0930, beforeCutoff.get(0).windowStart());
        assertEquals(t1000, beforeCutoff.get(0).windowEnd());
        assertTrue(capturedSql.get(2).contains("AND window_start < ?"));
        assertFalse(capturedSql.get(2).contains("window_end > ?"));

        // 4. Lower-bounded window (10:00, null) omits window_start < ? and prunes 09:30.
        assertEquals(List.of("osg_1000", "osg_1030"),
                ArchiveCatalog.attachedStageChildTablesOverlapping(connection, "observations", 2, t1000, null));
        assertFalse(capturedSql.get(3).contains("window_start < ?"));
        assertTrue(capturedSql.get(3).contains("AND window_end > ?"));

        // 5. Unbounded fallback (null, null) matches attachedStageChildTables and returns all partitions.
        assertEquals(List.of("osg_0930", "osg_1000", "osg_1030"),
                ArchiveCatalog.attachedStageChildTables(connection, "observations", 2));
        assertFalse(capturedSql.get(4).contains("window_start < ?"));
        assertFalse(capturedSql.get(4).contains("window_end > ?"));

        // 6. Empty or inverted windows short-circuit with zero SQL queries.
        int queriesBeforeEmpty = capturedSql.size();
        assertTrue(ArchiveCatalog.attachedStageChildTablesOverlapping(
                connection, "observations", 2, t1000, t1000).isEmpty());
        assertTrue(ArchiveCatalog.attachedStageChildTablesOverlapping(
                connection, "observations", 2, t1030, t1000).isEmpty());
        assertEquals(queriesBeforeEmpty, capturedSql.size());
    }

    @Test
    public void stageIfNeededSkipsCopyOnNativeFilesystemAndRejectsSymlinksAndEscapes() throws Exception {
        Path root = temporary.newFolder("stage-if-needed-src").toPath().toAbsolutePath().normalize();
        Path opDir = temporary.newFolder("stage-if-needed-op").toPath().toAbsolutePath().normalize();
        Path regular = root.resolve("gen-1.parquet");
        byte[] content = "PAR1-sample-payload-PAR1".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        Files.write(regular, content);

        // Non-9p native filesystem returns the source path directly without copying into opDir.
        Path staged = ArchiveExporter.stageIfNeeded(regular, opDir, "verify.parquet");
        if (!ParquetArchiveReader.isPathOn9pMount(regular)) {
            assertEquals(regular, staged);
            try (var entries = Files.list(opDir)) {
                assertEquals("Native local filesystem must not create a redundant copy in opDir",
                        0L, entries.count());
            }
        } else {
            assertEquals(opDir.resolve("verify.parquet"), staged);
        }

        // Filename traversal outside operationDirectory is always rejected.
        assertThrows(IllegalArgumentException.class,
                () -> ArchiveExporter.stageIfNeeded(regular, opDir, "../escape.parquet"));

        // Non-regular files (directories) are always rejected.
        assertThrows(IllegalStateException.class,
                () -> ArchiveExporter.stageIfNeeded(root, opDir, "dir.parquet"));

        // Symbolic links must be rejected even when skipping copy on non-9p mounts.
        Path link = root.resolve("symlink.parquet");
        try {
            Files.createSymbolicLink(link, regular);
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException unsupported) {
            link = null;
        }
        if (link != null) {
            Path symlinkPath = link;
            assertThrows(IllegalStateException.class,
                    () -> ArchiveExporter.stageIfNeeded(symlinkPath, opDir, "symlink.parquet"));
            try (var entries = Files.list(opDir)) {
                assertFalse("Rejected symlink must not be copied into opDir",
                        entries.anyMatch(p -> p.getFileName().toString().equals("symlink.parquet")));
            }
        }

        // Always-copy stageToLocalDirectory remains intact for explicit 9p staging.
        Path copied = ArchiveExporter.stageToLocalDirectory(regular, opDir, "copied.parquet");
        assertEquals(opDir.resolve("copied.parquet"), copied);
        assertTrue(java.util.Arrays.equals(content, Files.readAllBytes(copied)));
    }

    @Test
    public void archiveCatalogMigrateAtV5SkipsDestructiveIndexRebuildsAndLegacyBackfills() {
        List<String> executedSql = new ArrayList<>();
        java.util.concurrent.atomic.AtomicBoolean autoCommit = new java.util.concurrent.atomic.AtomicBoolean(true);

        Connection connection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAutoCommit" -> autoCommit.get();
                    case "setAutoCommit" -> {
                        autoCommit.set((Boolean) args[0]);
                        yield null;
                    }
                    case "commit", "rollback", "close" -> null;
                    case "createStatement" -> (java.sql.Statement) Proxy.newProxyInstance(
                            java.sql.Statement.class.getClassLoader(),
                            new Class<?>[]{java.sql.Statement.class},
                            (stProxy, stMethod, stArgs) -> {
                                String name = stMethod.getName();
                                if ("execute".equals(name)) {
                                    executedSql.add((String) stArgs[0]);
                                    return false;
                                }
                                if ("executeQuery".equals(name)) {
                                    String sql = (String) stArgs[0];
                                    executedSql.add(sql);
                                    java.util.concurrent.atomic.AtomicBoolean single =
                                            new java.util.concurrent.atomic.AtomicBoolean(true);
                                    return (ResultSet) Proxy.newProxyInstance(
                                            ResultSet.class.getClassLoader(),
                                            new Class<?>[]{ResultSet.class},
                                            (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                case "next" -> single.getAndSet(false);
                                                case "wasNull" -> false;
                                                case "getInt" -> sql.toLowerCase(java.util.Locale.ROOT).contains("max(version)") ? 5 : 0;
                                                case "getLong" -> 0L;
                                                case "getBoolean" -> sql.contains("oscar_obs_overlay_schema_present_chk");
                                                case "getString" -> sql.contains("reloptions")
                                                        ? "autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_scale_factor=0.05,autovacuum_vacuum_threshold=50"
                                                        : "";
                                                case "close" -> null;
                                                default -> null;
                                            });
                                }
                                return null;
                            });
                    case "prepareStatement" -> {
                        String sql = (String) args[0];
                        executedSql.add(sql);
                        java.util.concurrent.atomic.AtomicInteger boundInt =
                                new java.util.concurrent.atomic.AtomicInteger(5);
                        yield (PreparedStatement) Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (psProxy, psMethod, psArgs) -> switch (psMethod.getName()) {
                                    case "setInt" -> {
                                        boundInt.set((Integer) psArgs[1]);
                                        yield null;
                                    }
                                    case "executeQuery" -> {
                                        java.util.concurrent.atomic.AtomicBoolean single =
                                                new java.util.concurrent.atomic.AtomicBoolean(true);
                                        yield (ResultSet) Proxy.newProxyInstance(
                                                ResultSet.class.getClassLoader(),
                                                new Class<?>[]{ResultSet.class},
                                                (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                    case "next" -> {
                                                        if (sql.contains("SELECT checksum FROM oscar_storage_schema_version"))
                                                            yield boundInt.get() == ArchiveCatalog.SCHEMA_VERSION && single.getAndSet(false);
                                                        if (sql.contains("SELECT attnotnull FROM pg_attribute"))
                                                            yield single.getAndSet(false);
                                                        yield false;
                                                    }
                                                    case "getString" -> ArchiveCatalog.SCHEMA_CHECKSUM;
                                                    case "getBoolean" -> false;
                                                    case "close" -> null;
                                                    default -> null;
                                                });
                                    }
                                    case "execute", "close" -> false;
                                    case "executeUpdate" -> 0;
                                    default -> null;
                                });
                    }
                    default -> null;
                });

        ArchiveCatalog catalog = new ArchiveCatalog(() -> connection, "obs_v5_noop", 77);
        catalog.migrate();

        assertFalse("Already-v5 migrate() must not emit DROP INDEX",
                executedSql.stream().anyMatch(s -> s.toUpperCase(java.util.Locale.ROOT).contains("DROP INDEX")));
        assertFalse("Already-v5 migrate() must not emit DROP CONSTRAINT",
                executedSql.stream().anyMatch(s -> s.toUpperCase(java.util.Locale.ROOT).contains("DROP CONSTRAINT")));
        assertFalse("Already-v5 migrate() must not emit DROP DEFAULT",
                executedSql.stream().anyMatch(s -> s.toUpperCase(java.util.Locale.ROOT).contains("DROP DEFAULT")));
        assertFalse("Already-v5 migrate() must not scan for store_key='legacy'",
                executedSql.stream().anyMatch(s -> s.contains("store_key='legacy'")));
        assertTrue("migrate() must add oscar_obs_latest.schema_sha256",
                executedSql.stream().anyMatch(s -> s.contains("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS schema_sha256")));
    }

    @Test
    public void catalogCachesLatestWindowEndAndMutationBreakdownWithCrossInstanceInvalidation() {
        java.util.concurrent.atomic.AtomicInteger windowEndStreamQueries = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger windowEndGlobalQueries = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger mutationBreakdownQueries = new java.util.concurrent.atomic.AtomicInteger();
        Instant winEnd = Instant.parse("2026-11-28T12:30:00Z");

        Connection connection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "close" -> null;
                    case "createArrayOf" -> Proxy.newProxyInstance(
                            java.sql.Array.class.getClassLoader(),
                            new Class<?>[]{java.sql.Array.class},
                            (arrProxy, arrMethod, arrArgs) -> null);
                    case "prepareStatement" -> {
                        String sql = (String) args[0];
                        yield (PreparedStatement) Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (psProxy, psMethod, psArgs) -> switch (psMethod.getName()) {
                                    case "executeQuery" -> {
                                        if (sql.contains("JOIN oscar_archive_schema")) {
                                            windowEndStreamQueries.incrementAndGet();
                                        } else if (sql.contains("SELECT max(window_end)")) {
                                            windowEndGlobalQueries.incrementAndGet();
                                        } else if (sql.contains("FROM oscar_obs_overlay")) {
                                            mutationBreakdownQueries.incrementAndGet();
                                        }
                                        java.util.concurrent.atomic.AtomicBoolean single =
                                                new java.util.concurrent.atomic.AtomicBoolean(true);
                                        yield (ResultSet) Proxy.newProxyInstance(
                                                ResultSet.class.getClassLoader(),
                                                new Class<?>[]{ResultSet.class},
                                                (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                    case "next" -> single.getAndSet(false);
                                                    case "getTimestamp" -> java.sql.Timestamp.from(winEnd);
                                                    case "getLong" -> ((Integer) rsArgs[0]) == 1 ? 3L : 1L;
                                                    case "close" -> null;
                                                    default -> null;
                                                });
                                    }
                                    case "close" -> null;
                                    default -> null;
                                });
                    }
                    default -> null;
                });

        ArchiveCatalog catalogA = new ArchiveCatalog(() -> connection, "obs_cache_test", 91);
        ArchiveCatalog catalogB = new ArchiveCatalog(() -> connection, "obs_cache_test", 91);

        assertEquals(Optional.of(winEnd), catalogA.latestWindowEnd(42L));
        assertEquals(Optional.of(winEnd), catalogA.latestWindowEnd(42L));
        assertEquals("Per-stream latestWindowEnd must hit TTL cache", 1, windowEndStreamQueries.get());

        assertEquals(Optional.of(winEnd), catalogA.latestWindowEnd());
        assertEquals(Optional.of(winEnd), catalogA.latestWindowEnd());
        assertEquals("Global latestWindowEnd must hit TTL cache", 1, windowEndGlobalQueries.get());

        ArchiveCatalog.MutationCounts cachedCounts = catalogA.countObservationMutationBreakdownCached(Set.of(42L));
        assertEquals(3L, cachedCounts.overlayCount());
        assertEquals(1L, cachedCounts.tombstoneCount());
        assertEquals(cachedCounts, catalogA.countObservationMutationBreakdownCached(Set.of(42L)));
        assertEquals("Cached mutation breakdown must hit TTL cache", 1, mutationBreakdownQueries.get());

        // Direct uncached countObservationMutationBreakdown always queries PostgreSQL.
        catalogA.countObservationMutationBreakdown(Set.of(42L));
        assertEquals(2, mutationBreakdownQueries.get());

        // Cross-instance invalidation on catalogB immediately invalidates catalogA's caches.
        catalogB.invalidateGenerationCaches();
        catalogB.invalidateMutationBreakdownCache();
        assertEquals(Optional.of(winEnd), catalogA.latestWindowEnd(42L));
        assertEquals(Optional.of(winEnd), catalogA.latestWindowEnd());
        catalogA.countObservationMutationBreakdownCached(Set.of(42L));
        assertEquals(2, windowEndStreamQueries.get());
        assertEquals(2, windowEndGlobalQueries.get());
        assertEquals(3, mutationBreakdownQueries.get());
    }

    @Test
    public void immutableStageCachesConfirmedRoutesBuildsBatchRewritableChildUpsertAndLatchesLegacyDrain() throws Exception {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.storageMode = TieredArchiveConfig.StorageMode.PARQUET_PRIMARY;
        config.deleteHotAfterArchive = true;
        config.rootDirectory = temporary.newFolder("stage-opt-root").toPath().toString();
        config.duckDbTemporaryDirectory = temporary.newFolder("stage-opt-tmp").toPath().toString();

        List<String> executedSql = new ArrayList<>();
        List<Long> insertedRouteStreamIds = new ArrayList<>();
        java.util.concurrent.atomic.AtomicInteger connectionsOpened = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicBoolean autoCommit = new java.util.concurrent.atomic.AtomicBoolean(true);
        Instant now = Instant.parse("2026-11-28T16:10:00Z");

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
                    case "createArrayOf" -> Proxy.newProxyInstance(
                            java.sql.Array.class.getClassLoader(),
                            new Class<?>[]{java.sql.Array.class},
                            (arrProxy, arrMethod, arrArgs) -> null);
                    case "createStatement" -> (java.sql.Statement) Proxy.newProxyInstance(
                            java.sql.Statement.class.getClassLoader(),
                            new Class<?>[]{java.sql.Statement.class},
                            (stProxy, stMethod, stArgs) -> {
                                if ("execute".equals(stMethod.getName())) {
                                    executedSql.add((String) stArgs[0]);
                                    return false;
                                }
                                if ("executeQuery".equals(stMethod.getName())) {
                                    executedSql.add((String) stArgs[0]);
                                    java.util.concurrent.atomic.AtomicBoolean single =
                                            new java.util.concurrent.atomic.AtomicBoolean(true);
                                    return (ResultSet) Proxy.newProxyInstance(
                                            ResultSet.class.getClassLoader(),
                                            new Class<?>[]{ResultSet.class},
                                            (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                case "next" -> single.getAndSet(false);
                                                case "getTimestamp" -> java.sql.Timestamp.from(now);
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
                                        if (sql.startsWith("INSERT INTO oscar_obs_storage_route")) {
                                            insertedRouteStreamIds.add((Long) bound[3]);
                                        }
                                        return 1;
                                    }
                                    if ("execute".equals(name))
                                        return false;
                                    if ("executeQuery".equals(name)) {
                                        java.util.concurrent.atomic.AtomicBoolean single =
                                                new java.util.concurrent.atomic.AtomicBoolean(true);
                                        return (ResultSet) Proxy.newProxyInstance(
                                                ResultSet.class.getClassLoader(),
                                                new Class<?>[]{ResultSet.class},
                                                (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                    case "next" -> {
                                                        if (sql.startsWith("SELECT EXISTS (SELECT 1 FROM oscar_obs_storage_route") ||
                                                                sql.startsWith("SELECT datastream_id, immutable FROM oscar_obs_storage_route") ||
                                                                sql.startsWith("SELECT datastream_id FROM oscar_obs_storage_route") ||
                                                                sql.startsWith("SELECT to_regclass(?)::oid::bigint") ||
                                                                sql.startsWith("SELECT table_oid::bigint FROM oscar_mutable_stream_counts_state") ||
                                                                sql.startsWith("SELECT pg_try_advisory_xact_lock") ||
                                                                sql.startsWith("SELECT child_table FROM oscar_obs_stage_partition") ||
                                                                sql.startsWith("SELECT count(*)::integer FROM oscar_obs_stage_partition")) {
                                                            yield single.getAndSet(false);
                                                        }
                                                        yield false;
                                                    }
                                                    case "getBoolean" -> true;
                                                    case "getLong" -> sql.contains("oscar_obs_storage_route") ? 101L : 42L;
                                                    case "getInt" -> 1;
                                                    case "getObject" -> 42L;
                                                    case "getString" -> "osg_existing_1600";
                                                    case "getTimestamp" -> null;
                                                    case "close" -> null;
                                                    default -> null;
                                                });
                                    }
                                    return null;
                                });
                    }
                    default -> null;
                });

        SqlConnectionProvider provider = () -> {
            connectionsOpened.incrementAndGet();
            return mockConnection;
        };
        ArchiveCatalog catalog = new ArchiveCatalog(provider, "obs", 5, config);
        ImmutableObservationStageManager stage = new ImmutableObservationStageManager(
                provider, catalog, config, "obs", "obs_datastreams", 5);
        stage.initialize();

        // Stream 101 was pre-seeded during initialize(); stream 102 is new.
        autoCommit.set(false);
        ImmutableObservationStageManager.PreparedWriteBatch batch = stage.prepareWriteBatch(
                mockConnection,
                List.of(
                        new ImmutableObservationStageManager.Route(101L, now, true),
                        new ImmutableObservationStageManager.Route(102L, now, true)));
        assertEquals("Only newly seen stream 102 should insert into oscar_obs_storage_route",
                List.of(102L), insertedRouteStreamIds);
        assertEquals("osg_existing_1600", batch.childTableFor(now));

        // Before confirmCommitted(), stream 102 is not yet cached (rollback safety).
        insertedRouteStreamIds.clear();
        stage.prepareWriteBatch(mockConnection,
                List.of(new ImmutableObservationStageManager.Route(102L, now, true)));
        assertEquals(List.of(102L), insertedRouteStreamIds);

        // After confirmCommitted(), stream 102 is cached -> zero route INSERTs on subsequent flushes.
        batch.confirmCommitted();
        insertedRouteStreamIds.clear();
        stage.prepareWriteBatch(mockConnection,
                List.of(
                        new ImmutableObservationStageManager.Route(101L, now, true),
                        new ImmutableObservationStageManager.Route(102L, now, true)));
        assertTrue("Confirmed routes must skip INSERT INTO oscar_obs_storage_route",
                insertedRouteStreamIds.isEmpty());

        // Direct child upsert query must keep all 6 '?' strictly inside VALUES (...) for pgJDBC batch rewrite.
        String childSql = stage.directChildUpsertQuery("osg_existing_1600");
        assertTrue(childSql.startsWith("INSERT INTO osg_existing_1600 "));
        int valuesIdx = childSql.indexOf("VALUES (?::int8,?::int8,?::int8,?::timestamp,?::timestamp,?::jsonb)");
        assertTrue("Direct child upsert must contain 6-param VALUES clause", valuesIdx > 0);
        String tailAfterValues = childSql.substring(
                valuesIdx + "VALUES (?::int8,?::int8,?::int8,?::timestamp,?::timestamp,?::jsonb)".length());
        assertFalse("No '?' placeholder may appear after VALUES (...) so pgJDBC reWriteBatchedInserts activates",
                tailAfterValues.contains("?"));
        assertTrue(tailAfterValues.contains("oscar_obs_stage_owner"));
        assertTrue(tailAfterValues.contains("owner.store_key='obs' AND owner.id_scope=5"));

        // stageLegacyAllowlistedRowsBatch latches after confirming 0 remaining legacy rows.
        autoCommit.set(true);
        int connsBeforeFirstDrain = connectionsOpened.get();
        assertFalse(stage.stageLegacyAllowlistedRowsBatch());
        int connsAfterFirstDrain = connectionsOpened.get();
        assertTrue("First legacy drain check must inspect PostgreSQL", connsAfterFirstDrain > connsBeforeFirstDrain);
        assertFalse(stage.stageLegacyAllowlistedRowsBatch());
        assertEquals("Subsequent legacy drain checks must short-circuit with zero DB connections",
                connsAfterFirstDrain, connectionsOpened.get());
    }
}
