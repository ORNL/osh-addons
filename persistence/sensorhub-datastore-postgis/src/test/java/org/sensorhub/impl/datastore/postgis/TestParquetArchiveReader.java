package org.sensorhub.impl.datastore.postgis;

import com.google.common.collect.Range;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.ICancellableDataStore;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveExporter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.archive.UtcJdbcTime;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;

import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TestParquetArchiveReader {
    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void readsOnlyMatchingIdsFromVerifiedCatalogObject() throws Exception {
        Path root = temporary.newFolder("archive").toPath();
        Path object = root.resolve("datasets/observations/date=2026-01-01/profile=RAW_GATED/test.parquet");
        java.nio.file.Files.createDirectories(object.getParent());
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:"); Statement statement = duck.createStatement()) {
            statement.execute("CREATE TABLE rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                    "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                    "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
            try (PreparedStatement insert = duck.prepareStatement("INSERT INTO rows VALUES (?, ?, 4, 10, NULL, NULL, ?, ?, ?, 1, 'RAW_GATED')")) {
                for (long id = 100; id <= 102; id++) {
                    insert.setInt(1, 4);
                    insert.setLong(2, id);
                    insert.setTimestamp(3, java.sql.Timestamp.from(Instant.parse("2026-01-01T00:00:00Z").plusSeconds(id)));
                    insert.setTimestamp(4, java.sql.Timestamp.from(Instant.parse("2026-01-01T00:00:00Z").plusSeconds(id)));
                    insert.setString(5, "{\"value\":" + id + "}");
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            statement.execute("COPY rows TO '" + object.toString().replace("'", "''") + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
        }

        ArchiveGeneration generation = new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T01:00:00Z"),
                root.relativize(object), ArchiveExporter.sha256(object), 3, 100, 102, "ACTIVE", true);
        ObsFilter filter = new ObsFilter.Builder().withInternalIDs(BigId.fromLong(4, 101)).build();

        var rows = new ParquetArchiveReader(root).read(generation, filter, null, null);
        assertEquals(1, rows.size());
        assertEquals(101, rows.get(0).observation().id());
        assertEquals("{\"value\":101}", rows.get(0).observation().resultJson());
    }

    @Test
    public void coalescesConcurrentFirstUseVerificationAcrossParallelDatastreamReads() throws Exception {
        Path root = temporary.newFolder("concurrent-verify").toPath();
        TestRow[] seedRows = new TestRow[64];
        for (int i = 0; i < seedRows.length; i++) {
            seedRows[i] = new TestRow(1000L + i, 10L + (i % 6),
                    Instant.parse("2026-01-01T00:00:00Z").plusSeconds(i).toString());
        }
        ArchiveGeneration generation = writeGeneration(root, "shared.parquet", seedRows);
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        int threads = 8;
        java.util.concurrent.CyclicBarrier barrier = new java.util.concurrent.CyclicBarrier(threads);
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(threads);
        try {
            java.util.List<java.util.concurrent.Future<Integer>> futures = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final long streamId = 10L + (t % 6);
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    ObsFilter filter = new ObsFilter.Builder()
                            .withDataStreams(BigId.fromLong(4, streamId))
                            .build();
                    return reader.read(generation, filter, null, null).size();
                }));
            }
            for (var future : futures) {
                assertTrue(future.get(10, TimeUnit.SECONDS) >= 10);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void rejectsChecksumMismatchBeforeQuery() throws Exception {
        Path root = temporary.newFolder("bad-archive").toPath();
        Path object = root.resolve("bad.parquet");
        java.nio.file.Files.writeString(object, "not parquet");
        ArchiveGeneration generation = new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T01:00:00Z"),
                root.relativize(object), "wrong", 1, 1, 1, "ACTIVE", false);
        ObsFilter filter = new ObsFilter.Builder().build();

        assertThrows(IllegalStateException.class,
                () -> new ParquetArchiveReader(root).read(generation, filter, null, null));
    }

    @Test
    public void rechecksCachedObjectAfterItChanges() throws Exception {
        Path root = temporary.newFolder("mutated-archive").toPath();
        ArchiveGeneration generation = writeGeneration(root, "mutable.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z")
        });
        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter filter = new ObsFilter.Builder().build();

        assertEquals(1, reader.read(generation, filter, null, null).size());
        Files.writeString(root.resolve("mutable.parquet"), "replaced after successful verification");

        assertThrows(IllegalStateException.class,
                () -> reader.read(generation, filter, null, null));
    }

    @Test
    public void rejectsSymbolicLinkArchiveObjects() throws Exception {
        Path root = temporary.newFolder("linked-archive").toPath();
        Path outside = temporary.newFile("outside.parquet").toPath();
        Path link = root.resolve("linked.parquet");
        try {
            Files.createSymbolicLink(link, outside);
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException unsupported) {
            return;
        }
        ArchiveGeneration generation = new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T01:00:00Z"),
                root.relativize(link), ArchiveExporter.sha256(outside), 1, 1, 1, "ACTIVE", true);

        assertThrows(IllegalStateException.class,
                () -> new ParquetArchiveReader(root).read(
                        generation, new ObsFilter.Builder().build(), null, null));
    }

    @Test
    public void mergesGenerationsBeforeGlobalOrderAndLimit() throws Exception {
        Path root = temporary.newFolder("multi-generation").toPath();
        ArchiveGeneration first = writeGeneration(root, "first.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 20, "2026-01-01T00:04:00Z")
        });
        ArchiveGeneration second = writeGeneration(root, "second.parquet", new TestRow[]{
                new TestRow(3, 10, "2026-01-01T00:03:00Z"),
                new TestRow(4, 20, "2026-01-01T00:02:00Z")
        });
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        var all = reader.read(List.of(first, second), new ObsFilter.Builder().build(), null, null, Long.MAX_VALUE);
        assertEquals(List.of(1L, 4L, 3L, 2L),
                all.stream().map(row -> row.observation().id()).toList());

        var limited = reader.read(List.of(first, second), new ObsFilter.Builder().build(), null, null, 2);
        assertEquals(List.of(1L, 4L),
                limited.stream().map(row -> row.observation().id()).toList());
    }

    @Test
    public void latestIsChosenAcrossAllGenerationsPerDataStream() throws Exception {
        Path root = temporary.newFolder("latest-generation").toPath();
        ArchiveGeneration first = writeGeneration(root, "first.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 20, "2026-01-01T00:04:00Z")
        });
        ArchiveGeneration second = writeGeneration(root, "second.parquet", new TestRow[]{
                new TestRow(3, 10, "2026-01-01T00:03:00Z"),
                new TestRow(4, 20, "2026-01-01T00:02:00Z")
        });
        ObsFilter latest = new ObsFilter.Builder().withPhenomenonTime()
                .withLatestTime().done().build();

        var rows = new ParquetArchiveReader(root).read(
                List.of(first, second), latest, null, null, Long.MAX_VALUE);
        assertEquals(List.of(3L, 2L), rows.stream().map(row -> row.observation().id()).toList());
    }

    @Test
    public void descendingOrderIsGlobalAcrossGenerations() throws Exception {
        Path root = temporary.newFolder("descending-generation").toPath();
        ArchiveGeneration first = writeGeneration(root, "first.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 20, "2026-01-01T00:04:00Z")
        });
        ArchiveGeneration second = writeGeneration(root, "second.parquet", new TestRow[]{
                new TestRow(3, 10, "2026-01-01T00:03:00Z"),
                new TestRow(4, 20, "2026-01-01T00:02:00Z")
        });
        ObsFilter descending = new ObsFilter.Builder().withPhenomenonTime()
                .withAllTimes().descendingOrder(true).done().build();

        var rows = new ParquetArchiveReader(root).read(
                List.of(first, second), descending, null, null, Long.MAX_VALUE);
        assertEquals(List.of(2L, 3L, 4L, 1L),
                rows.stream().map(row -> row.observation().id()).toList());
    }

    @Test
    public void equalTimestampsHaveDeterministicIdOrderInBothDirections() throws Exception {
        Path root = temporary.newFolder("equal-time-generation").toPath();
        ArchiveGeneration first = writeGeneration(root, "first.parquet", new TestRow[]{
                new TestRow(8, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 10, "2026-01-01T00:01:00Z")
        });
        ArchiveGeneration second = writeGeneration(root, "second.parquet", new TestRow[]{
                new TestRow(5, 10, "2026-01-01T00:01:00Z")
        });
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        var ascending = reader.read(List.of(first, second),
                new ObsFilter.Builder().build(), null, null, Long.MAX_VALUE);
        assertEquals(List.of(2L, 5L, 8L),
                ascending.stream().map(row -> row.observation().id()).toList());

        ObsFilter descending = new ObsFilter.Builder().withPhenomenonTime()
                .withAllTimes().descendingOrder(true).done().build();
        var reversedTime = reader.read(List.of(first, second), descending,
                null, null, Long.MAX_VALUE);
        assertEquals(List.of(2L, 5L, 8L),
                reversedTime.stream().map(row -> row.observation().id()).toList());
    }

    @Test
    public void metadataCountUsesAllGenerationsWithoutPayloadDecoding() throws Exception {
        Path root = temporary.newFolder("count-generation").toPath();
        ArchiveGeneration first = writeGeneration(root, "first.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 20, "2026-01-01T00:04:00Z")
        });
        ArchiveGeneration second = writeGeneration(root, "second.parquet", new TestRow[]{
                new TestRow(3, 10, "2026-01-01T00:03:00Z"),
                new TestRow(4, 20, "2026-01-01T00:02:00Z")
        });

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        assertEquals(4, reader.count(
                List.of(first, second), new ObsFilter.Builder().build(), null, null));
        ObsFilter latest = new ObsFilter.Builder().withPhenomenonTime()
                .withLatestTime().done().build();
        assertEquals(2, reader.count(List.of(first, second), latest, null, null));
        ObsFilter limited = new ObsFilter.Builder().withLimit(3).build();
        assertEquals(3, reader.count(List.of(first, second), limited, null, null));
    }

    @Test
    public void aggregatePlansOmitOnlyPresentationOrdering() throws Exception {
        Path root = temporary.newFolder("aggregate-plan").toPath();
        ArchiveGeneration generation = writeGeneration(root, "aggregate.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z")
        });
        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter all = new ObsFilter.Builder().build();

        String aggregateSql = queryPlanSql(reader, List.of(generation), all, true, false);
        assertFalse("Order-independent metadata/count plans must not sort the complete archive",
                aggregateSql.contains(" ORDER BY phenomenon_time "));

        String streamSql = queryPlanSql(reader, List.of(generation), all, true, true);
        assertTrue("Row streams retain their deterministic presentation order",
                streamSql.contains(" ORDER BY phenomenon_time ASC NULLS FIRST, id_value"));

        ObsFilter latest = new ObsFilter.Builder().withPhenomenonTime()
                .withLatestTime().done().build();
        String latestAggregateSql = queryPlanSql(
                reader, List.of(generation), latest, true, false);
        assertTrue("Latest-per-stream reduction retains its semantic window ordering",
                latestAggregateSql.contains("row_number() OVER (PARTITION BY datastream_id " +
                        "ORDER BY phenomenon_time DESC NULLS LAST, id_value DESC)"));
        assertFalse("Latest aggregate plans still omit the outer presentation sort",
                latestAggregateSql.contains(") ranked WHERE archive_rank=1 ORDER BY"));
    }

    @Test
    public void finiteMetadataScanRetainsDeterministicSubsetOrder() throws Exception {
        Path root = temporary.newFolder("finite-metadata-order").toPath();
        ArchiveGeneration generation = writeGeneration(root, "metadata.parquet", new TestRow[]{
                new TestRow(3, 10, "2026-01-01T00:03:00Z"),
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 10, "2026-01-01T00:02:00Z")
        });
        List<Long> ids = new java.util.ArrayList<>();

        new ParquetArchiveReader(root).forEachMetadata(
                List.of(generation), new ObsFilter.Builder().build(), null, null, 1,
                row -> ids.add(row.id()));

        assertEquals(List.of(1L), ids);
    }

    @Test
    public void cancellationAfterMaterializationClosesCursorSessionAndScratchPromptly()
            throws Exception {
        Path root = temporary.newFolder("materialized-cancellation").toPath();
        ArchiveGeneration generation = writeGeneration(root, "materialized.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 10, "2026-01-01T00:02:00Z"),
                new TestRow(3, 10, "2026-01-01T00:03:00Z")
        });
        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        Path scratchRoot = root.resolveSibling(root.getFileName() + ".duckdb-test-tmp");
        AtomicReference<Throwable> cancellationFailure = new AtomicReference<>();

        try (ICancellableDataStore.CancellableOperation operation =
                     ConnectionManager.beginCancellableOperation();
             Stream<ParquetArchiveReader.ArchivedRow> rows = reader.stream(
                     List.of(generation), new ObsFilter.Builder().build(),
                     null, null, Long.MAX_VALUE)) {
            Iterator<ParquetArchiveReader.ArchivedRow> iterator = rows.iterator();
            assertTrue(iterator.hasNext());
            assertEquals(1L, iterator.next().observation().id());

            Thread canceller = new Thread(() -> {
                try {
                    operation.cancel();
                } catch (Throwable error) {
                    cancellationFailure.set(error);
                }
            }, "materialized-duckdb-canceller");
            canceller.setDaemon(true);
            canceller.start();
            canceller.join(3_000L);
            assertFalse("DuckDB cancellation did not finish promptly", canceller.isAlive());
            assertNull(cancellationFailure.get());

            long started = System.nanoTime();
            IllegalStateException cancelled = assertThrows(
                    IllegalStateException.class, iterator::hasNext);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertTrue("Materialized row iteration did not observe cancellation promptly: " +
                    elapsedMillis + " ms", elapsedMillis < 500L);
            assertTrue(cancelled.getCause() instanceof CancellationException);
            assertEquals(0, reader.getOpenCursorCount());
        }

        assertEquals(0, reader.getOpenCursorCount());
        assertTrue(Files.isDirectory(scratchRoot));
        Path rootLock = scratchRoot.resolve(".oscar-duckdb.lock");
        try (Stream<Path> children = Files.list(scratchRoot)) {
            assertEquals("Cancelled materialized query left DuckDB operation scratch",
                    List.of(rootLock), children.toList());
        }
        assertTrue(Files.isRegularFile(rootLock, LinkOption.NOFOLLOW_LINKS));
        assertFalse(Files.isSymbolicLink(rootLock));
        if (Files.getFileAttributeView(
                rootLock, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS) != null)
            assertEquals(PosixFilePermissions.fromString("rw-------"),
                    Files.getPosixFilePermissions(rootLock, LinkOption.NOFOLLOW_LINKS));
    }

    @Test
    public void openLowerBoundDoesNotConsumeBoundedColdLimit() throws Exception {
        Path root = temporary.newFolder("open-lower-limit").toPath();
        ArchiveGeneration generation = writeGeneration(root, "open-lower.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 10, "2026-01-01T00:02:00Z"),
                new TestRow(3, 10, "2026-01-01T00:03:00Z")
        });
        TemporalFilter time = new TemporalFilter.Builder()
                .withRange(Range.openClosed(
                        Instant.parse("2026-01-01T00:01:00Z"),
                        Instant.parse("2026-01-01T00:03:00Z")))
                .build();
        ObsFilter filter = new ObsFilter.Builder()
                .withPhenomenonTime(time)
                .withLimit(1)
                .build();

        var rows = new ParquetArchiveReader(root).read(
                List.of(generation), filter, null, null, 1);
        assertEquals(List.of(2L),
                rows.stream().map(row -> row.observation().id()).toList());
    }

    @Test
    public void metadataCountHonorsBothOpenColdEndpoints() throws Exception {
        Path root = temporary.newFolder("open-count").toPath();
        ArchiveGeneration generation = writeGeneration(root, "open-count.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 10, "2026-01-01T00:02:00Z"),
                new TestRow(3, 10, "2026-01-01T00:03:00Z")
        });
        ObsFilter filter = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(Range.open(
                                Instant.parse("2026-01-01T00:01:00Z"),
                                Instant.parse("2026-01-01T00:03:00Z")))
                        .build())
                .build();

        assertEquals(1, new ParquetArchiveReader(root).count(
                List.of(generation), filter, null, null));
    }

    @Test
    public void lazyCursorClosesOnEarlyStreamCloseAndOnExhaustion() throws Exception {
        Path root = temporary.newFolder("cursor-lifecycle").toPath();
        ArchiveGeneration generation = writeGeneration(root, "cursor.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z"),
                new TestRow(2, 10, "2026-01-01T00:02:00Z"),
                new TestRow(3, 10, "2026-01-01T00:03:00Z")
        });
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        try (var rows = reader.stream(List.of(generation), new ObsFilter.Builder().build(),
                null, null, Long.MAX_VALUE)) {
            assertEquals(1, reader.getOpenCursorCount());
            assertEquals(1L, rows.findFirst().orElseThrow().observation().id());
            assertEquals(1, reader.getOpenCursorCount());
        }
        assertEquals(0, reader.getOpenCursorCount());

        try (var rows = reader.stream(List.of(generation), new ObsFilter.Builder().build(),
                null, null, Long.MAX_VALUE)) {
            assertEquals(3, rows.count());
            assertEquals(0, reader.getOpenCursorCount());
        }
        assertEquals(0, reader.getOpenCursorCount());

        // CQL runs in Java. Reaching this post-filter limit must still close
        // the underlying JDBC cursor even when the caller does not explicitly
        // close the returned stream.
        ObsFilter cqlLimited = new ObsFilter.Builder()
                .withCQLFilter("value >= 0").withLimit(1).build();
        var limitedRows = reader.stream(List.of(generation), cqlLimited,
                null, null, 1);
        assertEquals(1, limitedRows.count());
        assertEquals(0, reader.getOpenCursorCount());
        limitedRows.close();
    }

    @Test
    public void cqlOrdersIsoInstantsAcrossOffsetsAndRejectsMalformedStrings() throws Exception {
        Path root = temporary.newFolder("cql-instant-ordering").toPath();
        ArchiveGeneration generation = writeGeneration(root, "instant-ordering.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z",
                        "{\"occurredAt\":\"2026-01-01T11:59:59.581Z\",\"value\":9}"),
                new TestRow(2, 10, "2026-01-01T00:02:00Z",
                        "{\"occurredAt\":\"2026-01-01T12:00:00.581Z\",\"value\":10}"),
                new TestRow(3, 10, "2026-01-01T00:03:00Z",
                        "{\"occurredAt\":\"2026-01-01T08:00:01.581-04:00\",\"value\":11}"),
                new TestRow(4, 10, "2026-01-01T00:04:00Z",
                        "{\"occurredAt\":\"not-a-time\",\"value\":12}"),
                new TestRow(5, 10, "2026-01-01T00:05:00Z",
                        "{\"occurredAt\":\"zebra\",\"value\":13}"),
                new TestRow(6, 10, "2026-01-01T00:06:00Z",
                        "{\"occurredAt\":20260101,\"value\":14}"),
                new TestRow(7, 10, "2026-01-01T00:07:00Z",
                        "{\"occurredAt\":\"today\",\"value\":15}"),
                new TestRow(8, 10, "2026-01-01T00:08:00Z",
                        "{\"occurredAt\":\"infinity\",\"value\":16}"),
                new TestRow(9, 10, "2026-01-01T00:09:00Z",
                        "{\"occurredAt\":\"2026-01-01\",\"value\":17}")
        });
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        assertEquals(List.of(1L), matchingIds(reader, generation,
                "occurredAt < '2026-01-01T12:00:00.581Z'"));
        assertEquals(List.of(1L, 2L), matchingIds(reader, generation,
                "occurredAt <= '2026-01-01T12:00:00.581Z'"));
        assertEquals(List.of(3L), matchingIds(reader, generation,
                "occurredAt > '2026-01-02T06:00:00.581+18:00'"));
        assertEquals(List.of(2L, 3L), matchingIds(reader, generation,
                "occurredAt >= '2026-01-01T07:00:00.581-05:00'"));

        assertTrue(matchingIds(reader, generation, "occurredAt > 'not-a-time'").isEmpty());
        assertTrue(matchingIds(reader, generation, "occurredAt > 'aardvark'").isEmpty());
        assertEquals(List.of(2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L),
                matchingIds(reader, generation, "value >= 10"));
        assertEquals(List.of(2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L),
                matchingIds(reader, generation, "value >= '10'"));
    }

    @Test
    public void cursorCloseReportsSpillCleanupFailure() throws Exception {
        Path root = temporary.newFolder("cleanup-failure-archive").toPath();
        Path spillRoot = temporary.newFolder("cleanup-failure-spill").toPath();
        if (Files.getFileAttributeView(
                spillRoot, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS) == null)
            return;
        Files.setPosixFilePermissions(spillRoot, PosixFilePermissions.fromString("rwx------"));
        ArchiveGeneration generation = writeGeneration(root, "cleanup-failure.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z")
        });
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toString();
        config.duckDbTemporaryDirectory = spillRoot.toString();
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        var rows = reader.stream(List.of(generation), new ObsFilter.Builder().build(),
                null, null, Long.MAX_VALUE);

        assertEquals(1, reader.getOpenCursorCount());
        Files.setPosixFilePermissions(spillRoot, PosixFilePermissions.fromString("r-x------"));
        try {
            IllegalStateException failure = assertThrows(IllegalStateException.class, rows::close);
            assertTrue(failure.getMessage().contains("Cannot close archive query resources"));
            assertEquals(0, reader.getOpenCursorCount());
        } finally {
            Files.setPosixFilePermissions(spillRoot, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    public void decodingFailureKeepsCleanupFailureSuppressed() throws Exception {
        Path root = temporary.newFolder("decode-cleanup-archive").toPath();
        Path spillRoot = temporary.newFolder("decode-cleanup-spill").toPath();
        if (Files.getFileAttributeView(
                spillRoot, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS) == null)
            return;
        Files.setPosixFilePermissions(spillRoot, PosixFilePermissions.fromString("rwx------"));
        Path object = root.resolve("malformed.parquet");
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:");
             Statement statement = duck.createStatement()) {
            statement.execute("CREATE TABLE rows (id_scope VARCHAR, id_value BIGINT, " +
                    "datastream_scope INTEGER, datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, " +
                    "phenomenon_time TIMESTAMP, result_time TIMESTAMP, result_json VARCHAR, " +
                    "archive_version INTEGER, profile VARCHAR)");
            statement.execute("INSERT INTO rows VALUES ('not-an-integer', 1, 4, 10, NULL, NULL, " +
                    "TIMESTAMP '2026-01-01 00:01:00', TIMESTAMP '2026-01-01 00:01:00', " +
                    "'{\"value\":1}', 1, 'RAW_GATED')");
            statement.execute("COPY rows TO '" + object.toString().replace("'", "''") +
                    "' (FORMAT PARQUET, COMPRESSION ZSTD)");
        }
        ArchiveGeneration generation = new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T01:00:00Z"),
                root.relativize(object), ArchiveExporter.sha256(object), 1, 1, 1, "ACTIVE", true);
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toString();
        config.duckDbTemporaryDirectory = spillRoot.toString();
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        var rows = reader.stream(List.of(generation), new ObsFilter.Builder().build(),
                null, null, Long.MAX_VALUE);

        Files.setPosixFilePermissions(spillRoot, PosixFilePermissions.fromString("r-x------"));
        try {
            IllegalStateException failure = assertThrows(IllegalStateException.class, rows::findFirst);
            assertTrue(failure.getMessage().contains("Cannot decode archived observation"));
            assertTrue(java.util.Arrays.stream(failure.getCause().getSuppressed())
                    .anyMatch(cleanup -> cleanup.getMessage().contains("Cannot close archive query resources")));
            assertEquals(0, reader.getOpenCursorCount());
        } finally {
            Files.setPosixFilePermissions(spillRoot, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    public void boundedQueryDoesNotAuthorizeDisjointLaterWindows() throws Exception {
        Path root = temporary.newFolder("bounded-window-authorization").toPath();
        ArchiveGeneration first = writeGeneration(root, "first.parquet", new TestRow[]{
                new TestRow(1, 10, "2026-01-01T00:01:00Z")
        });
        ArchiveGeneration missingLater = new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T01:00:00Z"), Instant.parse("2026-01-01T02:00:00Z"),
                Path.of("missing-later.parquet"), "not-read", 1, 2, 2, "ACTIVE", true);
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        var rows = reader.read(List.of(first, missingLater),
                new ObsFilter.Builder().withLimit(1).build(), null, null, 1);
        assertEquals(List.of(1L), rows.stream().map(row -> row.observation().id()).toList());
        assertEquals(0, reader.getOpenCursorCount());

        ArchiveGeneration missingRevision = new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                first.start(), first.end(), Path.of("missing-revision.parquet"),
                "not-read", 1, 2, 2, "ACTIVE", true);
        assertThrows(IllegalStateException.class, () -> reader.read(
                List.of(first, missingRevision), new ObsFilter.Builder().withLimit(1).build(),
                null, null, 1));
    }

    @Test
    public void latestPhenomenonAcrossWindowClustersDoesNotAuthorizeDisjointOlderWindows() throws Exception {
        Path root = temporary.newFolder("latest-phenomenon-window-authorization").toPath();
        ArchiveGeneration missingEarlier = new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T01:00:00Z"),
                Path.of("missing-earlier.parquet"), "not-read", 1, 1, 1, "ACTIVE", true);
        ArchiveGeneration newer = writeGeneration(root, "newer.parquet", new TestRow[]{
                new TestRow(2, 10, "2026-01-01T01:05:00Z")
        });
        ArchiveGeneration newerWindow = new ArchiveGeneration(
                newer.id(), newer.profile(),
                Instant.parse("2026-01-01T01:00:00Z"), Instant.parse("2026-01-01T02:00:00Z"),
                newer.objectPath(), newer.sha256(), newer.rowCount(),
                newer.minimumId(), newer.maximumId(), newer.state(), newer.parityVerified());
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        ObsFilter latestPhenomenon = new ObsFilter.Builder()
                .withPhenomenonTime().withLatestTime().done()
                .build();
        var rows = reader.read(List.of(missingEarlier, newerWindow),
                latestPhenomenon, Set.of(10L), null, Long.MAX_VALUE);
        assertEquals(List.of(2L), rows.stream().map(row -> row.observation().id()).toList());
        assertEquals(0, reader.getOpenCursorCount());
        assertTrue(reader.generationsPotentiallyNewerThanResultTime(
                List.of(newerWindow), Instant.parse("2026-01-01T01:06:00Z")).isEmpty());
        assertEquals(List.of(newerWindow), reader.generationsPotentiallyNewerThanResultTime(
                List.of(newerWindow), Instant.parse("2026-01-01T01:05:00Z")));
    }

    private ArchiveGeneration writeGeneration(Path root, String filename, TestRow[] rows) throws Exception {
        Path object = root.resolve(filename);
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:"); Statement statement = duck.createStatement()) {
            statement.execute("CREATE TABLE rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                    "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                    "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
            try (PreparedStatement insert = duck.prepareStatement(
                    "INSERT INTO rows VALUES (4, ?, 4, ?, NULL, NULL, ?, ?, ?, 1, 'RAW_GATED')")) {
                for (TestRow row : rows) {
                    Instant time = Instant.parse(row.time());
                    insert.setLong(1, row.id());
                    insert.setLong(2, row.dataStreamId());
                    UtcJdbcTime.setDuckDbInstant(insert, 3, time);
                    UtcJdbcTime.setDuckDbInstant(insert, 4, time);
                    insert.setString(5, row.resultJson());
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            statement.execute("COPY rows TO '" + object.toString().replace("'", "''") +
                    "' (FORMAT PARQUET, COMPRESSION ZSTD)");
        }
        long minimum = java.util.Arrays.stream(rows).mapToLong(TestRow::id).min().orElseThrow();
        long maximum = java.util.Arrays.stream(rows).mapToLong(TestRow::id).max().orElseThrow();
        return new ArchiveGeneration(UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T01:00:00Z"),
                root.relativize(object), ArchiveExporter.sha256(object), rows.length,
                minimum, maximum, "ACTIVE", true);
    }

    private List<Long> matchingIds(ParquetArchiveReader reader,
                                   ArchiveGeneration generation,
                                   String cql) {
        ObsFilter filter = new ObsFilter.Builder().withCQLFilter(cql).build();
        return reader.read(generation, filter, null, null).stream()
                .map(row -> row.observation().id())
                .toList();
    }

    private String queryPlanSql(ParquetArchiveReader reader,
                                List<ArchiveGeneration> generations,
                                ObsFilter filter,
                                boolean applyLatest,
                                boolean ordered) throws Exception {
        var authorize = ParquetArchiveReader.class.getDeclaredMethod("authorize", List.class);
        authorize.setAccessible(true);
        Object authorized = authorize.invoke(reader, generations);
        var queryPlan = ParquetArchiveReader.class.getDeclaredMethod(
                "queryPlan", authorize.getReturnType(), ObsFilter.class,
                Set.class, Set.class, boolean.class, boolean.class, long.class, boolean.class);
        queryPlan.setAccessible(true);
        Object plan = queryPlan.invoke(reader, authorized, filter,
                null, null, false, applyLatest, Long.MAX_VALUE, ordered);
        var sql = plan.getClass().getDeclaredMethod("sql");
        sql.setAccessible(true);
        return (String) sql.invoke(plan);
    }

    @Test
    public void testCatalogMaxResultTimeSkipsParquetInspection() throws Exception {
        Path root = temporary.newFolder("catalog-max-result").toPath();
        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ArchiveGeneration older = new ArchiveGeneration(
                UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T00:00:00Z"),
                Instant.parse("2026-01-01T01:00:00Z"),
                Path.of("RAW_GATED/2026/01/01/nonexistent-older.parquet"),
                "0".repeat(64), 10L, 1L, 10L, "SEALED", true,
                Instant.parse("2026-01-01T00:59:59Z"));
        ArchiveGeneration newer = new ArchiveGeneration(
                UUID.randomUUID(), "RAW_GATED",
                Instant.parse("2026-01-01T01:00:00Z"),
                Instant.parse("2026-01-01T02:00:00Z"),
                Path.of("RAW_GATED/2026/01/01/nonexistent-newer.parquet"),
                "1".repeat(64), 10L, 11L, 20L, "SEALED", true,
                Instant.parse("2026-01-01T01:59:59Z"));

        List<ArchiveGeneration> filtered = reader.generationsPotentiallyNewerThanResultTime(
                List.of(older, newer),
                Instant.parse("2026-01-01T01:30:00Z"));
        assertEquals(List.of(newer), filtered);
        assertEquals(java.util.Optional.of(Instant.parse("2026-01-01T00:59:59Z")),
                reader.cachedMaxResultTime(older));
        assertEquals(java.util.Optional.of(Instant.parse("2026-01-01T01:59:59Z")),
                reader.cachedMaxResultTime(newer));
    }

    @Test
    public void cqlDuckDbPrefilterPreservesEscapedJsonAndBatchesDisjointWindows() throws Exception {
        Path root = temporary.newFolder("cql-prefilter-batches").toPath();
        ArchiveGeneration first = new ArchiveGeneration(
                UUID.randomUUID(), "PARQUET_PRIMARY",
                Instant.parse("2026-01-01T00:00:00Z"),
                Instant.parse("2026-01-01T00:30:00Z"),
                writeGeneration(root, "w1.parquet", new TestRow[]{
                        new TestRow(1, 10, "2026-01-01T00:01:00Z",
                                "{\"alarmState\":\"Background\",\"note\":\"Fault - Gamma Low\"}"),
                        new TestRow(2, 10, "2026-01-01T00:02:00Z",
                                "{\"alarmState\":\"\\u0046ault - Gamma Low\"}"),
                        new TestRow(3, 10, "2026-01-01T00:03:00Z",
                                "{\"gammaAlarm\":true,\"neutronAlarm\":false}")
                }).objectPath(),
                ArchiveExporter.sha256(root.resolve("w1.parquet")), 3, 1, 3, "SEALED", true);
        ArchiveGeneration second = new ArchiveGeneration(
                UUID.randomUUID(), "PARQUET_PRIMARY",
                Instant.parse("2026-01-01T00:30:00Z"),
                Instant.parse("2026-01-01T01:00:00Z"),
                writeGeneration(root, "w2.parquet", new TestRow[]{
                        new TestRow(4, 10, "2026-01-01T00:31:00Z",
                                "{\"alarmState\":\"Fault - Gamma High\"}"),
                        new TestRow(5, 10, "2026-01-01T00:32:00Z",
                                "{\"alarmState\":\"Background\"}")
                }).objectPath(),
                ArchiveExporter.sha256(root.resolve("w2.parquet")), 2, 4, 5, "SEALED", true);
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        ObsFilter faultFilter = new ObsFilter.Builder()
                .withCQLFilter("alarmState = 'Fault - Gamma Low' OR alarmState = 'Fault - Gamma High'")
                .build();
        assertTrue(JsonCqlEvaluator.hasSelectiveDuckDbPrefilter(faultFilter.getCQLFilter()));
        StringBuilder prefilterSql = new StringBuilder();
        List<Object> prefilterParams = new java.util.ArrayList<>();
        assertTrue(JsonCqlEvaluator.appendDuckDbPrefilter(
                faultFilter.getCQLFilter(), "result_json", prefilterSql, prefilterParams));
        assertTrue("Multi-branch string OR prefilter should factor common prefix and single unicode-escape check: " + prefilterSql,
                prefilterSql.toString().startsWith(" AND ((strpos(result_json, ?) > 0 AND strpos(result_json, ?) > 0 AND (")
                        && prefilterSql.toString().endsWith(")) OR strpos(result_json, '\\u') > 0)"));
        assertEquals("Fault - Gamma ", prefilterParams.get(0));
        assertEquals("alarmState", prefilterParams.get(1));
        assertEquals(List.of(2L, 4L),
                reader.read(List.of(first, second), faultFilter, null, null, Long.MAX_VALUE)
                        .stream().map(row -> row.observation().id()).toList());

        ObsFilter faultDesc = new ObsFilter.Builder().withPhenomenonTime()
                .withAllTimes().descendingOrder(true).done()
                .withCQLFilter("alarmState = 'Fault - Gamma Low' OR alarmState = 'Fault - Gamma High'")
                .build();
        assertEquals(List.of(4L, 2L),
                reader.read(List.of(first, second), faultDesc, null, null, Long.MAX_VALUE)
                        .stream().map(row -> row.observation().id()).toList());

        ObsFilter boolFilter = new ObsFilter.Builder()
                .withCQLFilter("gammaAlarm = true AND neutronAlarm = false")
                .build();
        assertEquals(List.of(3L),
                reader.read(List.of(first, second), boolFilter, null, null, Long.MAX_VALUE)
                        .stream().map(row -> row.observation().id()).toList());
    }

    @Test
    public void countMatchingIdsAndCountCqlRespectExclusionsChunkingAndEmptyInputs() throws Exception {
        Path root = temporary.newFolder("count-cql-and-ids").toPath();
        ArchiveGeneration first = new ArchiveGeneration(
                UUID.randomUUID(), "PARQUET_PRIMARY",
                Instant.parse("2026-01-01T00:00:00Z"),
                Instant.parse("2026-01-01T00:30:00Z"),
                writeGeneration(root, "c1.parquet", new TestRow[]{
                        new TestRow(1, 10, "2026-01-01T00:01:00Z",
                                "{\"gammaAlarm\":false,\"neutronAlarm\":false,\"maxGamma\":12.5}"),
                        new TestRow(2, 10, "2026-01-01T00:02:00Z",
                                "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"maxGamma\":99.0}"),
                        new TestRow(3, 20, "2026-01-01T00:03:00Z",
                                "{\"gammaAlarm\":false,\"neutronAlarm\":false,\"maxGamma\":8.0}")
                }).objectPath(),
                ArchiveExporter.sha256(root.resolve("c1.parquet")), 3, 1, 3, "SEALED", true);
        ArchiveGeneration second = new ArchiveGeneration(
                UUID.randomUUID(), "PARQUET_PRIMARY",
                Instant.parse("2026-01-01T00:30:00Z"),
                Instant.parse("2026-01-01T01:00:00Z"),
                writeGeneration(root, "c2.parquet", new TestRow[]{
                        new TestRow(2005, 10, "2026-01-01T00:31:00Z",
                                "{\"gammaAlarm\":false,\"neutronAlarm\":false,\"maxGamma\":42.0}"),
                        new TestRow(2006, 10, "2026-01-01T00:32:00Z",
                                "{\"alarmState\":\"\\u0046ault - Gamma Low\",\"gammaAlarm\":false,\"neutronAlarm\":false}")
                }).objectPath(),
                ArchiveExporter.sha256(root.resolve("c2.parquet")), 2, 2005, 2006, "SEALED", true);

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter all = new ObsFilter.Builder().build();
        assertEquals(0L, reader.count(List.of(), all, null, null));
        assertEquals(0L, reader.count(List.of(first), all, Set.of(), null));
        assertEquals(0L, reader.count(List.of(first), all, null, Set.of()));

        java.util.Set<Long> largeIdSet = new java.util.HashSet<>();
        for (long id = 10_000; id < 12_150; id++)
            largeIdSet.add(id);
        largeIdSet.add(1L);
        largeIdSet.add(3L);
        largeIdSet.add(2005L);

        assertEquals(2L, reader.countMatchingIds(
                List.of(first, second), 4, largeIdSet, all, Set.of(10L), null));

        ObsFilter noneFilter = new ObsFilter.Builder()
                .withCQLFilter("gammaAlarm = false AND neutronAlarm = false")
                .build();
        assertEquals(4L, reader.countCql(
                List.of(first, second), noneFilter, null, null, Set.of()));
        assertEquals(2L, reader.countCql(
                List.of(first, second), noneFilter, Set.of(10L), null, Set.of(2005L)));

        ObsFilter escapedFilter = new ObsFilter.Builder()
                .withCQLFilter("alarmState = 'Fault - Gamma Low'")
                .build();
        assertEquals(1L, reader.countCql(
                List.of(first, second), escapedFilter, null, null, Set.of()));
        assertEquals(0L, reader.countCql(
                List.of(first, second), escapedFilter, null, null, Set.of(2006L)));
    }

    @Test
    public void nestedDashboardAlarmCqlMapsToPerCategorySummarySpecsAndExtractsTimeBounds() throws Exception {
        ObsFilter q0 = new ObsFilter.Builder()
                .withCQLFilter("(gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0")
                .build();
        ObsFilter q1 = new ObsFilter.Builder()
                .withCQLFilter("(((gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0)) AND (gammaAlarm = false AND neutronAlarm = true)")
                .build();
        ObsFilter q2 = new ObsFilter.Builder()
                .withCQLFilter("(((gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0)) AND (gammaAlarm = true AND neutronAlarm = false)")
                .build();
        ObsFilter q3 = new ObsFilter.Builder()
                .withCQLFilter("(((gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0)) AND (gammaAlarm = true AND neutronAlarm = true)")
                .build();

        assertEquals("COALESCE(s.unadjudicated_alarm_count, 0)",
                JsonCqlEvaluator.summaryCounterSpec(q0.getCQLFilter()).orElseThrow().exactExpr());
        assertEquals("COALESCE(s.unadjudicated_neutron_alarm_count, 0)",
                JsonCqlEvaluator.summaryCounterSpec(q1.getCQLFilter()).orElseThrow().exactExpr());
        assertEquals("COALESCE(s.unadjudicated_gamma_alarm_count, 0)",
                JsonCqlEvaluator.summaryCounterSpec(q2.getCQLFilter()).orElseThrow().exactExpr());
        assertEquals("COALESCE(s.unadjudicated_gamma_neutron_alarm_count, 0)",
                JsonCqlEvaluator.summaryCounterSpec(q3.getCQLFilter()).orElseThrow().exactExpr());

        assertTrue(JsonCqlEvaluator.hasSelectiveDuckDbPrefilter(q1.getCQLFilter()));
        assertTrue(JsonCqlEvaluator.hasSelectiveDuckDbPrefilter(q2.getCQLFilter()));
        assertTrue(JsonCqlEvaluator.hasSelectiveDuckDbPrefilter(q3.getCQLFilter()));

        assertTrue(JsonCqlEvaluator.matches(q2.getCQLFilter(),
                "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIds\":[]}"));
        assertTrue(!JsonCqlEvaluator.matches(q2.getCQLFilter(),
                "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIds\":[\"eml:non-threat\",\"code:9\"]}"));

        ObsFilter resolveEvent = new ObsFilter.Builder()
                .withCQLFilter("startTime = '2026-11-10T01:00:00Z' AND endTime = '2026-11-10T01:00:05Z'")
                .build();
        JsonCqlEvaluator.CqlTimeBounds bounds =
                JsonCqlEvaluator.extractCqlPhenomenonTimeBounds(resolveEvent.getCQLFilter()).orElseThrow();
        assertEquals(Instant.parse("2026-11-10T00:00:00Z"), bounds.minPhenomenonTime());
        assertEquals(Instant.parse("2026-11-10T02:00:05Z"), bounds.maxPhenomenonTime());

        // Extra conjuncts in AND filters preserve upperBoundExpr for zero-match pruning while disabling exactReadyExpr.
        ObsFilter bareAdjFilter = new ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0")
                .build();
        assertEquals("COALESCE(s.adjudicated_alarm_count, 0)",
                JsonCqlEvaluator.summaryCounterSpec(bareAdjFilter.getCQLFilter()).orElseThrow().exactExpr());

        ObsFilter adjCodeFilter = new ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:4'")
                .build();
        JsonCqlEvaluator.SummaryCounterSpec adjCodeSpec =
                JsonCqlEvaluator.summaryCounterSpec(adjCodeFilter.getCQLFilter()).orElseThrow();
        assertEquals("COALESCE(s.adjudicated_alarm_count, 0)", adjCodeSpec.upperBoundExpr());
        assertEquals("0::bigint", adjCodeSpec.exactExpr());
        assertEquals("false", adjCodeSpec.exactReadyExpr());

        ObsFilter unadjWithTimeFilter = new ObsFilter.Builder()
                .withCQLFilter("(((gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0)) AND startTime >= '2026-11-10T01:00:00Z'")
                .build();
        JsonCqlEvaluator.SummaryCounterSpec unadjTimeSpec =
                JsonCqlEvaluator.summaryCounterSpec(unadjWithTimeFilter.getCQLFilter()).orElseThrow();
        assertEquals("COALESCE(s.unadjudicated_alarm_count, 0)", unadjTimeSpec.upperBoundExpr());
        assertEquals("0::bigint", unadjTimeSpec.exactExpr());
        assertEquals("false", unadjTimeSpec.exactReadyExpr());

        // Cold alarm initial adjudication + re-adjudication CQL matching transitions.
        ObsFilter unadjFilter = new ObsFilter.Builder()
                .withCQLFilter("(gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0")
                .build();
        ObsFilter adjFilter = new ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0")
                .build();
        ObsFilter code6Filter = new ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:6'")
                .build();
        ObsFilter code4Filter = new ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:4'")
                .build();

        String coldUnadjudicatedJson = "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIdsCount\":0,\"adjudicatedIds\":[]}";
        String coldFirstAdjudicatedJson = "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIdsCount\":2,\"adjudicatedIds\":[\"cmd-1\",\"code:6\"]}";
        String coldReAdjudicatedJson = "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIdsCount\":3,\"adjudicatedIds\":[\"cmd-1\",\"cmd-2\",\"code:4\"]}";

        assertTrue(JsonCqlEvaluator.matches(unadjFilter.getCQLFilter(), coldUnadjudicatedJson));
        assertFalse(JsonCqlEvaluator.matches(adjFilter.getCQLFilter(), coldUnadjudicatedJson));

        assertFalse(JsonCqlEvaluator.matches(unadjFilter.getCQLFilter(), coldFirstAdjudicatedJson));
        assertTrue(JsonCqlEvaluator.matches(adjFilter.getCQLFilter(), coldFirstAdjudicatedJson));
        assertTrue(JsonCqlEvaluator.matches(code6Filter.getCQLFilter(), coldFirstAdjudicatedJson));
        assertFalse(JsonCqlEvaluator.matches(code4Filter.getCQLFilter(), coldFirstAdjudicatedJson));

        assertFalse(JsonCqlEvaluator.matches(unadjFilter.getCQLFilter(), coldReAdjudicatedJson));
        assertTrue(JsonCqlEvaluator.matches(adjFilter.getCQLFilter(), coldReAdjudicatedJson));
        assertFalse("Prior code marker must no longer match after re-adjudication",
                JsonCqlEvaluator.matches(code6Filter.getCQLFilter(), coldReAdjudicatedJson));
        assertTrue("Updated code marker must match after re-adjudication",
                JsonCqlEvaluator.matches(code4Filter.getCQLFilter(), coldReAdjudicatedJson));
    }

    @Test
    public void parallelAuthorizeAndCachedCqlCountsPreserveTamperSymlinkAndBoundarySemantics() throws Exception {
        Path root = temporary.newFolder("parallel-authorize-cql-cache").toPath();
        Files.createDirectories(root.resolve("datasets/observations/date=2026-01-01/profile=RAW_GATED"));
        List<ArchiveGeneration> generations = new java.util.ArrayList<>();
        for (int i = 0; i < 12; i++) {
            Instant winStart = Instant.parse("2026-01-01T00:00:00Z").plusSeconds(i * 1800L);
            Instant winEnd = winStart.plusSeconds(1800L);
            Instant rowTime = winStart.plusSeconds(60L);
            String rel = "datasets/observations/date=2026-01-01/profile=RAW_GATED/gen-" + i + ".parquet";
            long id1 = i * 10L + 1L;
            long id2 = i * 10L + 2L;
            ArchiveGeneration raw = writeGeneration(root, rel, new TestRow[]{
                    new TestRow(id1, 10L, rowTime.toString(),
                            "{\"alarmState\":\"Fault - Neutron High\",\"gammaAlarm\":false,\"neutronAlarm\":false}"),
                    new TestRow(id2, 20L, rowTime.plusSeconds(30L).toString(),
                            "{\"alarmState\":\"Background\",\"gammaAlarm\":false,\"neutronAlarm\":false}")
            });
            generations.add(new ArchiveGeneration(
                    raw.id(), "RAW_GATED", winStart, winEnd, raw.objectPath(),
                    raw.sha256(), raw.rowCount(), id1, id2, "SEALED", true));
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter fullRangeFault = new ObsFilter.Builder()
                .withPhenomenonTime()
                .withRange(Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T12:00:00Z"))
                .done()
                .withCQLFilter("alarmState = 'Fault - Neutron High'")
                .build();

        // Populates per-generation immutable CQL counts across 12 generations (> 8-way threshold).
        assertEquals(12L, reader.countCql(generations, fullRangeFault, null, null, Set.of()));
        // Repeated full-window count hits unmutatedCqlCounts and still returns 12.
        assertEquals(12L, reader.countCql(generations, fullRangeFault, null, null, Set.of()));
        // Sub-window fully containing generations 6..11 reuses cached counts for those 6 generations.
        ObsFilter subRangeFault = new ObsFilter.Builder()
                .withPhenomenonTime()
                .withRange(Instant.parse("2026-01-01T03:00:00Z"), Instant.parse("2026-01-01T12:00:00Z"))
                .done()
                .withCQLFilter("alarmState = 'Fault - Neutron High'")
                .build();
        assertEquals(6L, reader.countCql(generations.subList(6, 12), subRangeFault, null, null, Set.of()));

        // Partial boundary window cutting inside generation 0 before rowTime (winStart+60s) must NOT serve cached 1L.
        ObsFilter partialBoundary = new ObsFilter.Builder()
                .withPhenomenonTime()
                .withRange(Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T00:00:30Z"))
                .done()
                .withCQLFilter("alarmState = 'Fault - Neutron High'")
                .build();
        assertEquals(0L, reader.countCql(List.of(generations.get(0)), partialBoundary, null, null, Set.of()));

        // Exclusions inside one generation's [minId, maxId] bypass cached count for that generation.
        assertEquals(10L, reader.countCql(generations, fullRangeFault, null, null, Set.of(1L, 51L)));
        // Different allowedDataStreams do not collide with wildcard stream cache key.
        assertEquals(0L, reader.countCql(generations, fullRangeFault, Set.of(20L), null, Set.of()));
        assertEquals(12L, reader.countCql(generations, fullRangeFault, Set.of(10L), null, Set.of()));

        // Symlinked intermediate directory in a multi-generation batch must be rejected.
        Path outsideDir = temporary.newFolder("outside-dir").toPath();
        Path linkedSubdir = root.resolve("datasets/observations/linked-day");
        boolean symlinkSupported = true;
        try {
            Files.createSymbolicLink(linkedSubdir, outsideDir);
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException unsupported) {
            symlinkSupported = false;
        }
        if (symlinkSupported) {
            Path outsideParquet = outsideDir.resolve("escaped.parquet");
            Files.copy(root.resolve(generations.get(0).objectPath()), outsideParquet);
            ArchiveGeneration escapedGen = new ArchiveGeneration(
                    UUID.randomUUID(), "RAW_GATED",
                    Instant.parse("2026-01-01T06:00:00Z"), Instant.parse("2026-01-01T06:30:00Z"),
                    Path.of("datasets/observations/linked-day/escaped.parquet"),
                    generations.get(0).sha256(), 2, 200L, 201L, "SEALED", true);
            List<ArchiveGeneration> withSymlinkDir = new java.util.ArrayList<>(generations);
            withSymlinkDir.add(escapedGen);
            assertThrows(IllegalStateException.class,
                    () -> reader.countCql(withSymlinkDir, fullRangeFault, null, null, Set.of()));
        }

        // Tampering with a cached generation file on disk must still be rejected on cached countCql.
        Files.writeString(root.resolve(generations.get(11).objectPath()), "corrupted after cql count cache warm");
        assertThrows(IllegalStateException.class,
                () -> reader.countCql(generations, fullRangeFault, null, null, Set.of()));
    }

    @Test
    public void latestStreamExcludesMutatedRowsBeforePerStreamRankingAndAdvancesToOlderCluster() throws Exception {
        Path root = temporary.newFolder("latest-mutated-pushdown").toPath();
        Files.createDirectories(root.resolve("datasets/observations/date=2026-01-01/profile=RAW_GATED"));

        Instant olderStart = Instant.parse("2026-01-01T00:00:00Z");
        Instant olderEnd = Instant.parse("2026-01-01T01:00:00Z");
        ArchiveGeneration rawOlder = writeGeneration(root,
                "datasets/observations/date=2026-01-01/profile=RAW_GATED/older.parquet",
                new TestRow[]{
                        new TestRow(10L, 100L, "2026-01-01T00:10:00Z"),
                        new TestRow(20L, 200L, "2026-01-01T00:20:00Z")
                });
        ArchiveGeneration older = new ArchiveGeneration(
                rawOlder.id(), "RAW_GATED", olderStart, olderEnd, rawOlder.objectPath(),
                rawOlder.sha256(), rawOlder.rowCount(), 10L, 20L, "SEALED", true);

        Instant newerStart = Instant.parse("2026-01-01T01:00:00Z");
        Instant newerEnd = Instant.parse("2026-01-01T02:00:00Z");
        ArchiveGeneration rawNewer = writeGeneration(root,
                "datasets/observations/date=2026-01-01/profile=RAW_GATED/newer.parquet",
                new TestRow[]{
                        new TestRow(11L, 100L, "2026-01-01T01:10:00Z"),
                        new TestRow(12L, 100L, "2026-01-01T01:20:00Z"),
                        new TestRow(21L, 200L, "2026-01-01T01:15:00Z")
                });
        ArchiveGeneration newer = new ArchiveGeneration(
                rawNewer.id(), "RAW_GATED", newerStart, newerEnd, rawNewer.objectPath(),
                rawNewer.sha256(), rawNewer.rowCount(), 11L, 21L, "SEALED", true);

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter latestResult = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 100L), BigId.fromLong(4, 200L))
                .withLatestResult()
                .build();

        // Stream 100's newest row (12) and stream 200's only row in newer cluster (21) are mutated:
        // stream 100 must promote row 11 in newer cluster; stream 200 must advance to older cluster row 20.
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                List.of(older, newer), latestResult, Set.of(100L, 200L), null, Long.MAX_VALUE,
                clusterIds -> clusterIds.contains(newer.id()) ? Set.of(12L, 21L) : Set.of())) {
            var rows = s.toList();
            assertEquals(2, rows.size());
            assertEquals(Set.of(11L, 20L),
                    rows.stream().map(r -> r.observation().id()).collect(java.util.stream.Collectors.toSet()));
        }

        // Also exercise the > 4096 mutated IDs Java-side exclusion path.
        Set<Long> hugeMutated = new java.util.HashSet<>();
        for (long synthetic = 10_000L; synthetic < 14_105L; synthetic++) {
            hugeMutated.add(synthetic);
        }
        hugeMutated.add(12L);
        hugeMutated.add(21L);
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                List.of(older, newer), latestResult, Set.of(100L, 200L), null, Long.MAX_VALUE,
                clusterIds -> clusterIds.contains(newer.id()) ? hugeMutated : Set.of())) {
            var rows = s.toList();
            assertEquals(2, rows.size());
            assertEquals(Set.of(11L, 20L),
                    rows.stream().map(r -> r.observation().id()).collect(java.util.stream.Collectors.toSet()));
        }
    }

    @Test
    public void likeAndIlikePushDownLiteralRunsIntoDuckDbForArchivedVehicleOcrRows() throws Exception {
        Path root = temporary.newFolder("vehicle-ocr-like").toPath();
        ArchiveGeneration generation = writeGeneration(root, "ocr.parquet", new TestRow[]{
                new TestRow(501L, 77L, "2026-01-01T00:01:00Z",
                        "{\"occupancyObsId\":\"obs-a\",\"value\":\"MSCU 123456 5\",\"normalizedValue\":\"MSCU1234565\",\"confidence\":0.98}"),
                new TestRow(502L, 77L, "2026-01-01T00:05:00Z",
                        "{\"occupancyObsId\":\"obs-b\",\"value\":\"TGHU 999888 1\",\"normalizedValue\":\"TGHU9998881\",\"confidence\":0.94}"),
                new TestRow(503L, 77L, "2026-01-01T00:09:00Z",
                        "{\"occupancyObsId\":\"obs-c\",\"value\":\"MSCU 123456 5\",\"normalizedValue\":\"MSCU1234565\",\"confidence\":0.96}")
        });

        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        ObsFilter prefixFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 77L))
                .withCQLFilter("normalizedValue LIKE 'MSCU1234%'")
                .build();
        assertTrue(JsonCqlEvaluator.hasSelectiveDuckDbPrefilter(prefixFilter.getCQLFilter()));
        var prefixMatches = reader.read(generation, prefixFilter, Set.of(77L), null);
        assertEquals(List.of(501L, 503L), prefixMatches.stream().map(r -> r.observation().id()).toList());

        var ff = org.geotools.factory.CommonFactoryFinder.getFilterFactory();
        ObsFilter caseInsensitiveContains = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 77L))
                .withCQLFilter(ff.like(ff.property("value"), "%tghu 999888%", "%", "_", "\\", false))
                .build();
        assertTrue(JsonCqlEvaluator.hasSelectiveDuckDbPrefilter(caseInsensitiveContains.getCQLFilter()));
        var containsMatches = reader.read(generation, caseInsensitiveContains, Set.of(77L), null);
        assertEquals(List.of(502L), containsMatches.stream().map(r -> r.observation().id()).toList());
    }

    @Test
    public void local9pCacheSizingScalesWithDiskHeadroomAndHonorsExplicitOverride() {
        long giB = 1024L * 1024L * 1024L;
        long miB = 1024L * 1024L;
        assertEquals(8L * giB, ParquetArchiveReader.computeLocal9pCacheMaxBytes(500L * giB, null));
        assertEquals(4L * giB, ParquetArchiveReader.computeLocal9pCacheMaxBytes(64L * giB, ""));
        assertEquals(2L * giB, ParquetArchiveReader.computeLocal9pCacheMaxBytes(24L * giB, null));
        assertEquals(1024L * miB, ParquetArchiveReader.computeLocal9pCacheMaxBytes(8L * giB, null));
        assertEquals(256L * miB, ParquetArchiveReader.computeLocal9pCacheMaxBytes(512L * miB, null));
        assertEquals(6L * giB, ParquetArchiveReader.computeLocal9pCacheMaxBytes(500L * giB, String.valueOf(6L * giB)));
        assertEquals(2L * giB, ParquetArchiveReader.computeLocal9pCacheMaxBytes(Long.MAX_VALUE, "not-a-number"));
    }

    @Test
    public void nonAlarmAdjudicatedAndMultiStatusSummarySpecsPreventColdBucketFallback() throws Exception {
        // Priority Bucket 4 under Adjudicated (adjudicatedIdsCount > 0 AND gamma=false AND neutron=false) -> 0::bigint
        ObsFilter adjBucket4 = new ObsFilter.Builder()
                .withCQLFilter("(adjudicatedIdsCount > 0) AND (gammaAlarm = false AND neutronAlarm = false)")
                .build();
        JsonCqlEvaluator.SummaryCounterSpec adjBucket4Spec =
                JsonCqlEvaluator.summaryCounterSpec(adjBucket4.getCQLFilter()).orElseThrow();
        assertEquals("0::bigint", adjBucket4Spec.upperBoundExpr());
        assertEquals("0::bigint", adjBucket4Spec.exactExpr());
        assertEquals("true", adjBucket4Spec.exactReadyExpr());

        // Priority Bucket 4 under Unadjudicated (adjudicatedIdsCount = 0 AND gamma=false AND neutron=false) -> non_alarm_occupancy_count
        ObsFilter unadjBucket4 = new ObsFilter.Builder()
                .withCQLFilter("(adjudicatedIdsCount = 0) AND (gammaAlarm = false AND neutronAlarm = false)")
                .build();
        JsonCqlEvaluator.SummaryCounterSpec unadjBucket4Spec =
                JsonCqlEvaluator.summaryCounterSpec(unadjBucket4.getCQLFilter()).orElseThrow();
        assertEquals("COALESCE(s.non_alarm_occupancy_count, 0)", unadjBucket4Spec.exactExpr());
        assertEquals("s.summary_populated", unadjBucket4Spec.exactReadyExpr());

        // Top-level unadjudicated filter (Newest first mode)
        ObsFilter bareUnadj = new ObsFilter.Builder()
                .withCQLFilter("adjudicatedIdsCount = 0")
                .build();
        JsonCqlEvaluator.SummaryCounterSpec bareUnadjSpec =
                JsonCqlEvaluator.summaryCounterSpec(bareUnadj.getCQLFilter()).orElseThrow();
        assertEquals("(COALESCE(s.unadjudicated_alarm_count, 0) + COALESCE(s.non_alarm_occupancy_count, 0))",
                bareUnadjSpec.exactExpr());
        assertTrue(bareUnadjSpec.exactReadyExpr().contains("s.non_alarm_occupancy_count"));

        // Multi-Status isAnyOf [Gamma, Neutron] in Newest first mode and Priority mode buckets
        String gammaOrNeutronOnly = "(gammaAlarm = true AND neutronAlarm = false) OR (gammaAlarm = false AND neutronAlarm = true)";
        ObsFilter multiStatusNewest = new ObsFilter.Builder()
                .withCQLFilter(gammaOrNeutronOnly)
                .build();
        JsonCqlEvaluator.SummaryCounterSpec multiSpec =
                JsonCqlEvaluator.summaryCounterSpec(multiStatusNewest.getCQLFilter()).orElseThrow();
        assertEquals("(COALESCE(s.gamma_alarm_count, 0) + COALESCE(s.neutron_alarm_count, 0))",
                multiSpec.exactExpr());
        assertEquals("s.summary_populated", multiSpec.exactReadyExpr());

        // Intersected with disjoint Priority Bucket 1 (Gamma & Neutron) and Bucket 4 (None) -> 0::bigint
        ObsFilter multiBucket1 = new ObsFilter.Builder()
                .withCQLFilter("(" + gammaOrNeutronOnly + ") AND (gammaAlarm = true AND neutronAlarm = true)")
                .build();
        assertEquals("0::bigint",
                JsonCqlEvaluator.summaryCounterSpec(multiBucket1.getCQLFilter()).orElseThrow().upperBoundExpr());
        ObsFilter multiBucket4 = new ObsFilter.Builder()
                .withCQLFilter("(" + gammaOrNeutronOnly + ") AND (gammaAlarm = false AND neutronAlarm = false)")
                .build();
        assertEquals("0::bigint",
                JsonCqlEvaluator.summaryCounterSpec(multiBucket4.getCQLFilter()).orElseThrow().upperBoundExpr());

        // Intersected with Priority Bucket 2 (Gamma) + Adjudicated + extra numeric predicate maxGamma >= 50
        ObsFilter multiAdjNumeric = new ObsFilter.Builder()
                .withCQLFilter("(" + gammaOrNeutronOnly + ") AND adjudicatedIdsCount > 0 AND (gammaAlarm = true AND neutronAlarm = false) AND maxGamma >= 50")
                .build();
        JsonCqlEvaluator.SummaryCounterSpec multiAdjNumericSpec =
                JsonCqlEvaluator.summaryCounterSpec(multiAdjNumeric.getCQLFilter()).orElseThrow();
        assertTrue(multiAdjNumericSpec.upperBoundExpr().contains("s.adjudicated_gamma_alarm_count"));
        assertEquals("0::bigint", multiAdjNumericSpec.exactExpr());
        assertEquals("false", multiAdjNumericSpec.exactReadyExpr());

        // Time-contained multi-status summary spec
        ObsFilter multiTimeContained = new ObsFilter.Builder()
                .withCQLFilter("(" + gammaOrNeutronOnly + ") AND startTime >= '2026-11-01T00:00:00Z' AND endTime <= '2026-11-10T00:00:00Z'")
                .build();
        JsonCqlEvaluator.TimeContainedSummarySpec tcMulti =
                JsonCqlEvaluator.timeContainedSummarySpec(multiTimeContained.getCQLFilter()).orElseThrow();
        assertEquals("(COALESCE(s.gamma_alarm_count, 0) + COALESCE(s.neutron_alarm_count, 0))",
                tcMulti.exactExpr());
    }

    @Test
    public void multiBatchCountCqlHonorsThreadInterruptionWithoutCorruptingCache() throws Exception {
        Path root = temporary.newFolder("cql-interrupt-batches").toPath();
        java.util.List<ArchiveGeneration> generations = new java.util.ArrayList<>();
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        // 70 distinct non-overlapping windows -> 2 batches (64 + 6)
        for (int i = 0; i < 70; i++) {
            Instant start = base.plusSeconds(i * 3600L);
            Path object = root.resolve("gen-" + i + ".parquet");
            try (Connection duck = DriverManager.getConnection("jdbc:duckdb:");
                 Statement stmt = duck.createStatement()) {
                stmt.execute("CREATE TABLE rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                        "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                        "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
                long obsId = 10_000L + i;
                try (PreparedStatement ins = duck.prepareStatement(
                        "INSERT INTO rows VALUES (4, ?, 4, 10, NULL, NULL, ?, ?, ?, 1, 'RAW_GATED')")) {
                    ins.setLong(1, obsId);
                    ins.setTimestamp(2, java.sql.Timestamp.from(start.plusSeconds(5)));
                    ins.setTimestamp(3, java.sql.Timestamp.from(start.plusSeconds(5)));
                    ins.setString(4, "{\"maxGamma\":99.5}");
                    ins.executeUpdate();
                }
                stmt.execute("COPY rows TO '" + object.toString().replace("'", "''") + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
            }
            generations.add(new ArchiveGeneration(
                    UUID.randomUUID(), "RAW_GATED", start, start.plusSeconds(600),
                    root.relativize(object), ArchiveExporter.sha256(object),
                    1L, 10_000L + i, 10_000L + i, "ACTIVE", true));
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter numericFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 10L))
                .withCQLFilter("maxGamma >= 50")
                .build();

        // Pre-interrupt current thread and verify countCql aborts before scanning batches.
        Thread.currentThread().interrupt();
        try {
            assertThrows(CancellationException.class,
                    () -> reader.countCql(generations, numericFilter, Set.of(10L), null, Set.of()));
        } finally {
            Thread.interrupted(); // clear interrupt flag
        }

        // Subsequent un-interrupted call must return full exact count across all 70 generations.
        assertEquals(70L, reader.countCql(generations, numericFilter, Set.of(10L), null, Set.of()));
    }

    @Test
    public void monthlyEventsOverlappingFortyDailyTelemetryPartsSlicesSubWindowsWithinBatchCap() throws Exception {
        Path root = temporary.newFolder("monthly-vs-daily-telemetry-slicing").toPath();
        List<ArchiveGeneration> allGenerations = new java.util.ArrayList<>();
        List<TestRow> allRows = new java.util.ArrayList<>();

        Instant monthStart = Instant.parse("2026-10-01T00:00:00Z");
        Instant monthEnd = Instant.parse("2026-11-01T00:00:00Z");

        // 1 MONTHLY_EVENTS V2 generation spanning the entire month [2026-10-01, 2026-11-01)
        List<TestRow> monthlyEventRows = new java.util.ArrayList<>();
        long nextId = 1_000L;
        for (int day = 0; day < 31; day++) {
            Instant dayBase = monthStart.plusSeconds(day * 86_400L);
            TestRow r1 = new TestRow(nextId++, 10L, dayBase.plusSeconds(600L).toString(),
                    "{\"eventId\":\"evt-" + day + "-a\",\"gammaAlarm\":true,\"neutronAlarm\":false,\"maxGammaCount\":85.0}");
            TestRow r2 = new TestRow(nextId++, 10L, dayBase.plusSeconds(50_000L).toString(),
                    "{\"normalizedValue\":\"MSCU1000" + String.format("%02d", day) + "5\",\"occupancyObsId\":\"occ-" + day + "\"}");
            monthlyEventRows.add(r1);
            monthlyEventRows.add(r2);
            allRows.add(r1);
            allRows.add(r2);
        }
        ArchiveGeneration monthlyGen = writeV2Generation(
                root,
                "datasets/observations/date=2026-10-01/profile=MONTHLY_EVENTS/monthly.parquet",
                TieredArchiveConfig.PROFILE_MONTHLY_EVENTS,
                monthStart,
                monthEnd,
                true,
                16_384,
                monthlyEventRows.toArray(TestRow[]::new));
        allGenerations.add(monthlyGen);

        // 40 DAILY_TELEMETRY V2 generations across October (days 0..8 have 2 parts/day = 18; days 9..30 have 1 part/day = 22 -> 40 total)
        for (int day = 0; day < 31; day++) {
            Instant dayStart = monthStart.plusSeconds(day * 86_400L);
            Instant dayEnd = dayStart.plusSeconds(86_400L);
            if (day < 9) {
                Instant midDay = dayStart.plusSeconds(43_200L);
                TestRow morning1 = new TestRow(nextId++, 20L, dayStart.plusSeconds(300L).toString(),
                        "{\"gammaGrossCount\":101.0,\"neutronGrossCount\":2.0}");
                TestRow morning2 = new TestRow(nextId++, 20L, dayStart.plusSeconds(1_200L).toString(),
                        "{\"gammaGrossCount\":102.0,\"neutronGrossCount\":2.0}");
                allRows.add(morning1);
                allRows.add(morning2);
                allGenerations.add(writeV2Generation(
                        root,
                        "datasets/observations/date=2026-10-" + String.format("%02d", day + 1) +
                                "/profile=DAILY_TELEMETRY/part-a-" + day + ".parquet",
                        TieredArchiveConfig.PROFILE_DAILY_TELEMETRY,
                        dayStart,
                        midDay,
                        false,
                        65_536,
                        new TestRow[]{morning1, morning2}));

                TestRow afternoon1 = new TestRow(nextId++, 20L, midDay.plusSeconds(300L).toString(),
                        "{\"gammaGrossCount\":103.0,\"neutronGrossCount\":3.0}");
                TestRow afternoon2 = new TestRow(nextId++, 20L, midDay.plusSeconds(9_000L).toString(),
                        "{\"gammaGrossCount\":104.0,\"neutronGrossCount\":3.0}");
                allRows.add(afternoon1);
                allRows.add(afternoon2);
                allGenerations.add(writeV2Generation(
                        root,
                        "datasets/observations/date=2026-10-" + String.format("%02d", day + 1) +
                                "/profile=DAILY_TELEMETRY/part-b-" + day + ".parquet",
                        TieredArchiveConfig.PROFILE_DAILY_TELEMETRY,
                        midDay,
                        dayEnd,
                        false,
                        65_536,
                        new TestRow[]{afternoon1, afternoon2}));
            } else {
                TestRow t1 = new TestRow(nextId++, 20L, dayStart.plusSeconds(300L).toString(),
                        "{\"gammaGrossCount\":105.0,\"neutronGrossCount\":1.0}");
                TestRow t2 = new TestRow(nextId++, 20L, dayStart.plusSeconds(60_000L).toString(),
                        "{\"gammaGrossCount\":106.0,\"neutronGrossCount\":1.0}");
                allRows.add(t1);
                allRows.add(t2);
                allGenerations.add(writeV2Generation(
                        root,
                        "datasets/observations/date=2026-10-" + String.format("%02d", day + 1) +
                                "/profile=DAILY_TELEMETRY/part-" + day + ".parquet",
                        TieredArchiveConfig.PROFILE_DAILY_TELEMETRY,
                        dayStart,
                        dayEnd,
                        false,
                        65_536,
                        new TestRow[]{t1, t2}));
            }
        }
        assertEquals(41, allGenerations.size());

        List<Long> expectedAsc15 = allRows.stream()
                .sorted(java.util.Comparator
                        .comparing((TestRow r) -> Instant.parse(r.time()))
                        .thenComparingLong(TestRow::id))
                .limit(15)
                .map(TestRow::id)
                .toList();
        List<Long> expectedDesc15 = allRows.stream()
                .sorted(java.util.Comparator
                        .comparing((TestRow r) -> Instant.parse(r.time()), java.util.Comparator.reverseOrder())
                        .thenComparingLong(TestRow::id))
                .limit(15)
                .map(TestRow::id)
                .toList();

        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        reader.resetMaxBatchFileCountSeenForTesting();
        ObsFilter ascFilter = new ObsFilter.Builder()
                .withPhenomenonTime()
                .withAllTimes()
                .descendingOrder(false)
                .done()
                .withLimit(15)
                .build();
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                allGenerations, ascFilter, null, null, 15)) {
            List<Long> actualAsc = s.map(r -> r.observation().id()).toList();
            assertEquals(expectedAsc15, actualAsc);
        }
        assertTrue("Expected <= 16 files per DuckDB statement on ASC sliced cluster, saw " +
                        reader.maxBatchFileCountSeenForTesting(),
                reader.maxBatchFileCountSeenForTesting() > 0 && reader.maxBatchFileCountSeenForTesting() <= 16);

        reader.resetMaxBatchFileCountSeenForTesting();
        ObsFilter descFilter = new ObsFilter.Builder()
                .withPhenomenonTime()
                .withAllTimes()
                .descendingOrder(true)
                .done()
                .withLimit(15)
                .build();
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                allGenerations, descFilter, null, null, 15)) {
            List<Long> actualDesc = s.map(r -> r.observation().id()).toList();
            assertEquals(expectedDesc15, actualDesc);
        }
        assertTrue("Expected <= 16 files per DuckDB statement on DESC sliced cluster, saw " +
                        reader.maxBatchFileCountSeenForTesting(),
                reader.maxBatchFileCountSeenForTesting() > 0 && reader.maxBatchFileCountSeenForTesting() <= 16);
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void homogeneousWideMonthlyClusterWithBoundedLimitExecutesSingleTopNStep() throws Exception {
        Path root = temporary.newFolder("homogeneous-wide-monthly").toPath();
        Instant monthStart = Instant.parse("2026-10-01T00:00:00Z");
        Instant monthEnd = Instant.parse("2026-11-01T00:00:00Z");
        List<ArchiveGeneration> gens = new java.util.ArrayList<>();
        List<Long> expectedIds = new java.util.ArrayList<>();
        long id = 1_000L;
        for (int i = 0; i < 20; i++) {
            // Data starts on Oct 26 inside [Oct 1, Nov 1); artificial daily slicing would issue
            // 25 empty DuckDB queries over all 20 files before reaching Oct 26.
            String ts = Instant.parse("2026-10-26T00:00:00Z").plusSeconds(i * 60L).toString();
            expectedIds.add(id);
            gens.add(writeV2Generation(
                    root,
                    "datasets/observations/date=2026-10-01/profile=MONTHLY_EVENTS/part-" + i + ".parquet",
                    TieredArchiveConfig.PROFILE_MONTHLY_EVENTS,
                    monthStart,
                    monthEnd,
                    true,
                    16_384,
                    new TestRow[]{new TestRow(id++, 9L, ts, "{\"gammaAlarm\":false,\"neutronAlarm\":false}")}));
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        reader.resetAuthorizeColdStatCountForTesting();
        ObsFilter asc10 = new ObsFilter.Builder()
                .withLimit(10)
                .build();
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(gens, asc10, Set.of(9L), null, 10)) {
            List<Long> actual = s.map(r -> r.observation().id()).toList();
            assertEquals(expectedIds.subList(0, 10), actual);
        }
        assertEquals("Bounded LIMIT 10 over 20 identical-window monthly files must authorize 1 single pass (20 stats), not 26 daily passes",
                20L, reader.authorizeColdStatCountForTesting());
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void projectedV2EventColumnsAndMixedV1V2PushdownAvoidResultJsonScanAndMatchExactSemantics() throws Exception {
        Path root = temporary.newFolder("v2-projected-pushdown").toPath();

        ArchiveGeneration v2Monthly = writeV2Generation(
                root,
                "datasets/observations/date=2026-09-01/profile=MONTHLY_EVENTS/sep.parquet",
                TieredArchiveConfig.PROFILE_MONTHLY_EVENTS,
                Instant.parse("2026-09-01T00:00:00Z"),
                Instant.parse("2026-10-01T00:00:00Z"),
                true,
                16_384,
                new TestRow[]{
                        new TestRow(101L, 10L, "2026-09-15T10:00:00Z",
                                "{\"eventId\":\"evt-101\",\"gammaAlarm\":true,\"neutronAlarm\":false," +
                                        "\"adjudicatedIdsCount\":0,\"adjudicatedIds\":[],\"maxGammaCount\":145.5,\"maxNeutronCount\":1.0," +
                                        "\"startTime\":\"2026-09-15T10:00:00Z\",\"endTime\":\"2026-09-15T10:00:05Z\"}"),
                        new TestRow(102L, 11L, "2026-09-15T10:00:02Z",
                                "{\"occupancyObsId\":\"occ-101\",\"normalizedValue\":\"MSCU1234565\",\"samplingTime\":\"2026-09-15T10:00:02Z\"}")
                });

        ArchiveGeneration v2Daily = writeV2Generation(
                root,
                "datasets/observations/date=2026-10-05/profile=DAILY_EVENTS/oct05.parquet",
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                Instant.parse("2026-10-05T00:00:00Z"),
                Instant.parse("2026-10-06T00:00:00Z"),
                true,
                8_192,
                new TestRow[]{
                        new TestRow(201L, 10L, "2026-10-05T12:00:00Z",
                                "{\"eventId\":\"evt-201\",\"gammaAlarm\":false,\"neutronAlarm\":true," +
                                        "\"adjudicationCode\":4,\"adjudicatedIdsCount\":2,\"adjudicatedIds\":[\"cmd-1\",\"code:4\"]," +
                                        "\"maxGammaCount\":22.0,\"maxNeutronCount\":18.0," +
                                        "\"startTime\":\"2026-10-05T08:00:00-04:00\",\"endTime\":\"2026-10-05T12:00:06Z\"}"),
                        new TestRow(202L, 11L, "2026-10-05T12:01:00Z",
                                "{\"occupancyObsId\":\"occ-201\",\"normalizedValue\":\"TGHU9998881\",\"samplingTime\":\"2026-10-05T12:01:00Z\"}"),
                        new TestRow(203L, 10L, "2026-10-05T12:02:00Z",
                                "{\"eventId\":\"evt-203\",\"gammaAlarm\":true,\"neutronAlarm\":true," +
                                        "\"adjudicatedIdsCount\":0,\"adjudicatedIds\":[],\"maxGammaCount\":210.0,\"maxNeutronCount\":3.5," +
                                        "\"startTime\":\"not-a-timestamp\",\"endTime\":\"2026-10-05T12:02:04Z\"}")
                });

        Files.createDirectories(root.resolve("datasets/observations/date=2026-10-06/profile=RAW_GATED"));
        ArchiveGeneration v1Raw = new ArchiveGeneration(
                UUID.randomUUID(),
                TieredArchiveConfig.PROFILE_RAW_GATED,
                Instant.parse("2026-10-06T00:00:00Z"),
                Instant.parse("2026-10-06T01:00:00Z"),
                writeGeneration(root, "datasets/observations/date=2026-10-06/profile=RAW_GATED/raw.parquet", new TestRow[]{
                        new TestRow(301L, 11L, "2026-10-06T00:05:00Z",
                                "{\"occupancyObsId\":\"occ-301\",\"normalizedValue\":\"\\u004dSCU1234565\",\"samplingTime\":\"2026-10-06T00:05:00Z\"}"),
                        new TestRow(302L, 10L, "2026-10-06T00:10:00Z",
                                "{\"eventId\":\"evt-302\",\"gammaAlarm\":true,\"neutronAlarm\":false," +
                                        "\"adjudicationCode\":4,\"adjudicatedIds\":[\"cmd-9\",\"code:4\"]," +
                                        "\"maxGammaCount\":155.0,\"maxNeutronCount\":2.0," +
                                        "\"startTime\":\"2026-10-06T00:10:00Z\",\"endTime\":\"2026-10-06T00:10:05Z\"}")
                }).objectPath(),
                ArchiveExporter.sha256(root.resolve("datasets/observations/date=2026-10-06/profile=RAW_GATED/raw.parquet")),
                2L, 301L, 302L, "SEALED", true);

        // Verify Parquet V2 metadata and Split-Block Bloom filter offsets on projected string columns.
        TestRow[] bloomProbeRows = new TestRow[24];
        for (int i = 0; i < bloomProbeRows.length; i++) {
            String json = (i < 6)
                    ? "{\"occupancyObsId\":\"occ-shared-" + (i % 2) + "\",\"normalizedValue\":\"MSCU123456" + (i % 2) + "\"}"
                    : "{\"eventId\":\"evt-shared-" + (i % 3) + "\",\"gammaAlarm\":false,\"neutronAlarm\":false}";
            bloomProbeRows[i] = new TestRow(9_000L + i, 10L + (i % 2),
                    Instant.parse("2026-10-07T00:00:00Z").plusSeconds(i).toString(), json);
        }
        ArchiveGeneration bloomProbeGen = writeV2Generation(
                root,
                "datasets/observations/date=2026-10-07/profile=DAILY_EVENTS/bloom-probe.parquet",
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                Instant.parse("2026-10-07T00:00:00Z"),
                Instant.parse("2026-10-08T00:00:00Z"),
                true,
                8_192,
                bloomProbeRows);
        Path v2File = root.resolve(bloomProbeGen.objectPath());
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = duck.createStatement()) {
            try (var rs = st.executeQuery("SELECT format_version FROM parquet_file_metadata('" +
                    v2File.toString().replace("'", "''") + "')")) {
                assertTrue(rs.next());
                assertTrue("Expected Parquet V2 format_version, got " + rs.getString(1),
                        rs.getString(1).startsWith("2"));
            }
            Set<String> bloomCols = new java.util.HashSet<>();
            try (var rs = st.executeQuery("SELECT path_in_schema FROM parquet_metadata('" +
                    v2File.toString().replace("'", "''") + "') WHERE bloom_filter_offset IS NOT NULL")) {
                while (rs.next())
                    bloomCols.add(rs.getString(1));
            }
            assertTrue("Expected Split-Block Bloom filters on ocr_norm, event_id, occ_obs_id; got " + bloomCols,
                    bloomCols.containsAll(Set.of("ocr_norm", "event_id", "occ_obs_id")));
        }

        // Verify PURE_V2_EVENTS exact DuckDB SQL omits result_json entirely for projected columns.
        for (String pureProjectedCql : List.of(
                "normalizedValue = 'MSCU1234565'",
                "normalizedValue LIKE 'MSCU%'",
                "eventId = 'evt-201'",
                "occupancyObsId = 'occ-201'",
                "adjudicationCode = 4 AND adjudicatedIdsCount > 0",
                "(gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0",
                "maxGammaCount >= 120.5 AND maxNeutronCount < 5.0")) {
            ObsFilter f = new ObsFilter.Builder().withCQLFilter(pureProjectedCql).build();
            var exact = JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                    f.getCQLFilter(), "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS);
            assertTrue("Expected exact DuckDB predicate for: " + pureProjectedCql, exact.isPresent());
            assertFalse("PURE_V2_EVENTS predicate must not touch result_json for " + pureProjectedCql + ": " + exact.get().sql(),
                    exact.get().sql().contains("result_json"));
        }

        // Verify RFC-3339 startTime/endTime/samplingTime exact pushdown.
        ObsFilter isoRangeFilter = new ObsFilter.Builder()
                .withCQLFilter("startTime >= '2026-10-05T12:00:00Z' AND endTime <= '2026-10-05T12:01:00Z'")
                .build();
        assertTrue(JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                isoRangeFilter.getCQLFilter(), "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS).isPresent());

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        List<ArchiveGeneration> pureV2 = List.of(v2Monthly, v2Daily);
        List<ArchiveGeneration> mixedAll = List.of(v2Monthly, v2Daily, v1Raw);

        assertCqlReadAndCount(reader, pureV2, "normalizedValue = 'MSCU1234565'", List.of(102L));
        assertCqlReadAndCount(reader, mixedAll, "normalizedValue = 'MSCU1234565'", List.of(102L, 301L));
        assertCqlReadAndCount(reader, mixedAll, "normalizedValue LIKE 'TGHU%'", List.of(202L));
        assertCqlReadAndCount(reader, mixedAll, "normalizedValue LIKE '%123456%'", List.of(102L, 301L));
        assertCqlReadAndCount(reader, mixedAll, "eventId = 'evt-201' OR occupancyObsId = 'occ-101'", List.of(102L, 201L));
        assertCqlReadAndCount(reader, pureV2, "adjudicationCode = 4 AND adjudicatedIdsCount > 0", List.of(201L));
        assertCqlReadAndCount(reader, mixedAll, "adjudicationCode = 4 AND adjudicatedIdsCount > 0", List.of(201L, 302L));
        assertCqlReadAndCount(reader, mixedAll, "(gammaAlarm = true OR neutronAlarm = true) AND adjudicatedIdsCount = 0", List.of(101L, 203L));
        assertCqlReadAndCount(reader, mixedAll, "maxGammaCount >= 140 AND maxNeutronCount < 5", List.of(101L, 203L, 302L));
        assertCqlReadAndCount(reader, mixedAll,
                "startTime >= '2026-10-05T12:00:00Z' AND endTime <= '2026-10-05T12:01:00Z'", List.of(201L));
        assertCqlReadAndCount(reader, mixedAll,
                "samplingTime = '2026-10-05T12:01:00Z'", List.of(202L));
        assertCqlReadAndCount(reader, mixedAll,
                "samplingTime = '2026-10-05T08:01:00-04:00'", List.of());
        assertCqlReadAndCount(reader, mixedAll,
                "samplingTime >= '2026-10-05T08:01:00-04:00' AND samplingTime <= '2026-10-05T08:01:00-04:00'",
                List.of(202L));

        // Verify OcrBloomFilter + extractOcrGenerationMatcher false-negative freedom and pruning.
        org.sensorhub.impl.datastore.postgis.archive.OcrBloomFilter.Accumulator bloomAcc =
                new org.sensorhub.impl.datastore.postgis.archive.OcrBloomFilter.Accumulator();
        bloomAcc.addNormalizedValue("MSCU1234565");
        bloomAcc.addNormalizedValue("TGHU9998881");
        var snapshot = bloomAcc.finish();
        assertEquals(org.sensorhub.impl.datastore.postgis.archive.OcrBloomFilter.BLOOM_BYTES, snapshot.bloomBytes().length);
        assertEquals("MSCU1234565", snapshot.minNorm());
        assertEquals("TGHU9998881", snapshot.maxNorm());

        for (String matchingOql : List.of(
                "normalizedValue = 'MSCU1234565'",
                "normalizedValue LIKE 'MSCU%'",
                "normalizedValue LIKE '%123456%'",
                "normalizedValue LIKE '%99888%'")) {
            var matcher = JsonCqlEvaluator.extractOcrGenerationMatcher(
                    new ObsFilter.Builder().withCQLFilter(matchingOql).build().getCQLFilter()).orElseThrow();
            assertTrue("Bloom matcher must retain matching generation for " + matchingOql,
                    matcher.mightMatch(snapshot.bloomBytes(), snapshot.minNorm(), snapshot.maxNorm()));
        }
        var nonMatchingExact = JsonCqlEvaluator.extractOcrGenerationMatcher(
                new ObsFilter.Builder().withCQLFilter("normalizedValue = 'ABCD0000000'").build().getCQLFilter()).orElseThrow();
        assertFalse("Zone-map minNorm must prune ABCD0000000 < MSCU1234565",
                nonMatchingExact.mightMatch(snapshot.bloomBytes(), snapshot.minNorm(), snapshot.maxNorm()));

        var emptySnapshot = new org.sensorhub.impl.datastore.postgis.archive.OcrBloomFilter.Accumulator().finish();
        assertFalse("1-byte EMPTY_INDEXED_SENTINEL must prune streams with zero OCR values",
                nonMatchingExact.mightMatch(emptySnapshot.bloomBytes(), emptySnapshot.minNorm(), emptySnapshot.maxNorm()));
        assertTrue("Legacy null ocr_bloom must conservatively retain un-backfilled generation",
                nonMatchingExact.mightMatch(null, null, null));
    }

    @Test
    public void local9pParquetCacheAdoptsPrewarmedFileWithoutColdStatAndTracksReaderPins() throws Exception {
        Path root = temporary.newFolder("local-cache-zero-stat").toPath();
        Path cacheDir = temporary.newFolder("local-cache-dir").toPath();
        Files.createDirectories(root.resolve("datasets/observations/date=2026-01-01/profile=DAILY_EVENTS"));

        ArchiveGeneration g1 = writeV2Generation(
                root,
                "datasets/observations/date=2026-01-01/profile=DAILY_EVENTS/g1.parquet",
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                Instant.parse("2026-01-01T00:00:00Z"),
                Instant.parse("2026-01-01T12:00:00Z"),
                true,
                8_192,
                new TestRow[]{new TestRow(11L, 10L, "2026-01-01T01:00:00Z", "{\"eventId\":\"e1\"}")});
        ArchiveGeneration g2 = writeV2Generation(
                root,
                "datasets/observations/date=2026-01-01/profile=DAILY_EVENTS/g2.parquet",
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                Instant.parse("2026-01-01T12:00:00Z"),
                Instant.parse("2026-01-02T00:00:00Z"),
                true,
                8_192,
                new TestRow[]{new TestRow(12L, 10L, "2026-01-01T13:00:00Z", "{\"eventId\":\"e2\"}")});

        // Reader 1 populates the persistent local 9p Parquet cache on disk.
        ParquetArchiveReader warmer = new ParquetArchiveReader(root);
        warmer.setForceProactiveLocalStagingForTesting(true);
        warmer.setLocalStageCacheForTestingPublic(cacheDir, 64L * 1024 * 1024, true);
        assertEquals(2, warmer.read(List.of(g1, g2), new ObsFilter.Builder().build(), null, null, Long.MAX_VALUE).size());

        // Reader 2 simulates a fresh reader after restart with pre-existing local cache files:
        // parityVerified generations must be adopted from local disk with ZERO cold-root stat calls!
        ParquetArchiveReader warmReader = new ParquetArchiveReader(root);
        warmReader.setForceProactiveLocalStagingForTesting(true);
        warmReader.setLocalStageCacheForTestingPublic(cacheDir, 64L * 1024 * 1024, false);
        warmReader.resetAuthorizeColdStatCountForTesting();

        assertEquals(1, warmReader.read(g1, new ObsFilter.Builder().build(), null, null).size());
        assertEquals(2L, warmReader.count(List.of(g1, g2), new ObsFilter.Builder().build(), null, null));
        assertEquals("Pre-warmed parityVerified generations must incur zero cold-root stat calls",
                0L, warmReader.authorizeColdStatCountForTesting());

        // Reader pin lifecycle across lazy stream + explicit pinGenerations.
        assertEquals(0, warmReader.activePinCount(g1.id()));
        try (Stream<ParquetArchiveReader.ArchivedRow> lazy = warmReader.stream(
                List.of(g1, g2), new ObsFilter.Builder().build(), null, null, Long.MAX_VALUE)) {
            assertTrue(warmReader.hasActivePins(List.of(g1.id())));
            assertEquals(1, warmReader.activePinCount(g1.id()));
            try (var extraPin = warmReader.pinGenerations(List.of(g1.id()))) {
                assertEquals(2, warmReader.activePinCount(g1.id()));
            }
            assertEquals(1, warmReader.activePinCount(g1.id()));
            assertEquals(2L, lazy.count());
        }
        assertEquals(0, warmReader.activePinCount(g1.id()));
        assertFalse(warmReader.hasActivePins(List.of(g1.id(), g2.id())));

        // Invalidating retired generation evicts its local cache copy so re-read checks cold storage.
        warmReader.invalidateGenerations(List.of(g1.objectPath()), List.of(g1.sha256()));
        assertEquals(1, warmReader.read(g1, new ObsFilter.Builder().build(), null, null).size());
        assertTrue(warmReader.authorizeColdStatCountForTesting() > 0L);
    }

    private void assertCqlReadAndCount(
            ParquetArchiveReader reader,
            List<ArchiveGeneration> generations,
            String cql,
            List<Long> expectedIds) {
        ObsFilter filter = new ObsFilter.Builder().withCQLFilter(cql).build();
        List<Long> readIds = reader.read(generations, filter, null, null, Long.MAX_VALUE).stream()
                .map(r -> r.observation().id())
                .toList();
        assertEquals("Read mismatch for CQL: " + cql, expectedIds, readIds);
        assertEquals("Count mismatch for CQL: " + cql,
                expectedIds.size(), reader.countCql(generations, filter, null, null, Set.of()));
    }

    private ArchiveGeneration writeV2Generation(
            Path root,
            String relativeFilename,
            String profile,
            Instant windowStart,
            Instant windowEnd,
            boolean projectedEventColumns,
            int rowGroupSize,
            TestRow[] rows) throws Exception {
        Path object = root.resolve(relativeFilename);
        Files.createDirectories(object.getParent());
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:");
             Statement statement = duck.createStatement()) {
            statement.execute("CREATE TABLE rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                    "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                    "result_time TIMESTAMP, result_json VARCHAR)");
            try (PreparedStatement insert = duck.prepareStatement(
                    "INSERT INTO rows VALUES (4, ?, 4, ?, NULL, NULL, ?, ?, ?)")) {
                for (TestRow row : rows) {
                    Instant time = Instant.parse(row.time());
                    insert.setLong(1, row.id());
                    insert.setLong(2, row.dataStreamId());
                    UtcJdbcTime.setDuckDbInstant(insert, 3, time);
                    UtcJdbcTime.setDuckDbInstant(insert, 4, time);
                    insert.setString(5, row.resultJson());
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            String escOut = object.toString().replace("'", "''");
            String escProf = profile.replace("'", "''");
            if (projectedEventColumns) {
                statement.execute("COPY (" +
                        "SELECT id_scope, id_value, datastream_scope, datastream_id, foi_scope, foi_id, " +
                        "phenomenon_time, result_time, result_json, 2 AS archive_version, '" + escProf + "' AS profile, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.normalizedValue') = 'VARCHAR' " +
                        "     THEN json_extract_string(result_json, '$.normalizedValue') ELSE NULL END AS ocr_norm, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.occupancyObsId') = 'VARCHAR' " +
                        "     THEN json_extract_string(result_json, '$.occupancyObsId') ELSE NULL END AS occ_obs_id, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.eventId') = 'VARCHAR' " +
                        "     THEN json_extract_string(result_json, '$.eventId') ELSE NULL END AS event_id, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.adjudicationCode') IN ('UBIGINT', 'BIGINT', 'DOUBLE') " +
                        "     THEN TRY_CAST(json_extract(result_json, '$.adjudicationCode') AS INTEGER) ELSE NULL END AS adj_code, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.adjudicatedIdsCount') IN ('UBIGINT', 'BIGINT', 'DOUBLE') " +
                        "     THEN TRY_CAST(json_extract(result_json, '$.adjudicatedIdsCount') AS INTEGER) " +
                        "     WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.adjudicatedIds') = 'ARRAY' " +
                        "     THEN CAST(json_array_length(json_extract(result_json, '$.adjudicatedIds')) AS INTEGER) ELSE NULL END AS adj_count, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.gammaAlarm') = 'BOOLEAN' " +
                        "     THEN TRY_CAST(json_extract(result_json, '$.gammaAlarm') AS BOOLEAN) ELSE NULL END AS gamma_alarm, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.neutronAlarm') = 'BOOLEAN' " +
                        "     THEN TRY_CAST(json_extract(result_json, '$.neutronAlarm') AS BOOLEAN) ELSE NULL END AS neutron_alarm, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.maxGammaCount') IN ('UBIGINT', 'BIGINT', 'DOUBLE') " +
                        "     THEN TRY_CAST(json_extract(result_json, '$.maxGammaCount') AS DOUBLE) ELSE NULL END AS max_gamma, " +
                        "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.maxNeutronCount') IN ('UBIGINT', 'BIGINT', 'DOUBLE') " +
                        "     THEN TRY_CAST(json_extract(result_json, '$.maxNeutronCount') AS DOUBLE) ELSE NULL END AS max_neutron " +
                        "FROM rows ORDER BY datastream_id, phenomenon_time, result_time, id_value" +
                        ") TO '" + escOut + "' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, " +
                        "ROW_GROUP_SIZE " + rowGroupSize + ", BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01)");
            } else {
                statement.execute("COPY (" +
                        "SELECT id_scope, id_value, datastream_scope, datastream_id, foi_scope, foi_id, " +
                        "phenomenon_time, result_time, result_json, 2 AS archive_version, '" + escProf + "' AS profile " +
                        "FROM rows ORDER BY datastream_id, phenomenon_time, result_time, id_value" +
                        ") TO '" + escOut + "' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, " +
                        "ROW_GROUP_SIZE " + rowGroupSize + ")");
            }
        }
        long minimum = java.util.Arrays.stream(rows).mapToLong(TestRow::id).min().orElseThrow();
        long maximum = java.util.Arrays.stream(rows).mapToLong(TestRow::id).max().orElseThrow();
        return new ArchiveGeneration(
                UUID.randomUUID(), profile, windowStart, windowEnd,
                root.relativize(object), ArchiveExporter.sha256(object),
                rows.length, minimum, maximum, "SEALED", true);
    }

    @Test
    public void nonSelectiveNumericCqlAndSpatialQueriesBatchMultipleDisjointFiles() throws Exception {
        Path root = temporary.newFolder("batched-cql-spatial").toPath();
        Instant base = Instant.parse("2026-09-01T00:00:00Z");
        List<ArchiveGeneration> gens = new java.util.ArrayList<>();
        for (int i = 0; i < 12; i++) {
            Instant start = base.plusSeconds(i * 1800L);
            Instant end = start.plusSeconds(1800L);
            String ts = start.plusSeconds(60L).toString();
            // Put matching high gamma value only in the 10th generation so lead probe (2) passes into batched scan.
            int gamma = (i == 9) ? 950 : 50;
            String json = "{\"gammaRate\":" + gamma + ",\"latitude\":35.91,\"longitude\":-84.31}";
            gens.add(writeV2Generation(
                    root,
                    "datasets/observations/date=2026-09-01/profile=RAW_TELEMETRY/gen-" + i + ".parquet",
                    TieredArchiveConfig.PROFILE_RAW_TELEMETRY,
                    start, end, false, 8_192,
                    new TestRow[]{new TestRow(5_000L + i, 11L, ts, json)}));
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        // Non-selective numeric CQL over 12 disjoint clusters must batch (>1 and <=16 files per DuckDB query).
        reader.resetMaxBatchFileCountSeenForTesting();
        ObsFilter numericCql = new ObsFilter.Builder()
                .withCQLFilter("gammaRate > 500")
                .withLimit(20L)
                .build();
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(gens, numericCql, null, null, Long.MAX_VALUE)) {
            List<Long> matched = s.map(r -> r.observation().id()).toList();
            assertEquals(List.of(5_009L), matched);
        }
        assertTrue("Non-selective numeric CQL must batch disjoint generations (saw max batch "
                        + reader.maxBatchFileCountSeenForTesting() + ")",
                reader.maxBatchFileCountSeenForTesting() > 1 && reader.maxBatchFileCountSeenForTesting() <= 16);

        // Spatial filter over 12 disjoint clusters without stream filter must also batch (>1 and <=16 files).
        reader.resetMaxBatchFileCountSeenForTesting();
        org.vast.util.Bbox oakRidge = new org.vast.util.Bbox(-84.35, 35.85, -84.25, 35.95);
        ObsFilter spatialFilter = new ObsFilter.Builder()
                .withPhenomenonLocation(new org.sensorhub.api.datastore.SpatialFilter.Builder().withBbox(oakRidge).build())
                .withLimit(20L)
                .build();
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                gens, spatialFilter, null, null, Long.MAX_VALUE, null, 20L, null, null, false, null)) {
            assertEquals(12L, s.count());
        }
        assertTrue("Spatial filter query must batch disjoint generations (saw max batch "
                        + reader.maxBatchFileCountSeenForTesting() + ")",
                reader.maxBatchFileCountSeenForTesting() > 1 && reader.maxBatchFileCountSeenForTesting() <= 16);
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void readerCachesAreBoundedAndPreStageBeforeDuckDbOpenAcrossBatchPaths() throws Exception {
        Path root = temporary.newFolder("prestage-and-bounded-caches").toPath();
        Path localCacheDir = temporary.newFolder("prestage-local-cache").toPath();
        Instant start = Instant.parse("2026-09-02T00:00:00Z");
        Instant end = start.plusSeconds(1800L);
        ArchiveGeneration gen = writeV2Generation(
                root,
                "datasets/observations/date=2026-09-02/profile=RAW_TELEMETRY/gen-0.parquet",
                TieredArchiveConfig.PROFILE_RAW_TELEMETRY,
                start, end, false, 8_192,
                new TestRow[]{
                        new TestRow(9_001L, 11L, start.plusSeconds(10L).toString(), "{\"gammaRate\":950,\"neutronRate\":1}"),
                        new TestRow(9_002L, 11L, start.plusSeconds(20L).toString(), "{\"gammaRate\":50,\"neutronRate\":1}")
                });

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        reader.setLocalStageCacheForTestingPublic(localCacheDir, 64L * 1024L * 1024L, false);
        reader.setForceProactiveLocalStagingForTesting(true);

        // Exercise all four pre-staged batch methods against the local 9p cache:
        List<ArchiveGeneration> newer = reader.generationsPotentiallyNewerThanResultTime(List.of(gen), start);
        assertEquals(1, newer.size());

        List<Long> metaIds = new java.util.ArrayList<>();
        reader.forEachMetadata(List.of(gen), new ObsFilter.Builder().build(), null, null, 10L,
                row -> metaIds.add(row.id()));
        assertEquals(List.of(9_001L, 9_002L), metaIds);

        long totalCount = reader.count(List.of(gen), new ObsFilter.Builder().build(), null, null);
        assertEquals(2L, totalCount);

        ObsFilter alarmCql = new ObsFilter.Builder().withCQLFilter("gammaRate > 500").build();
        java.util.Map<java.util.UUID, Long> cqlCounts = reader.countMatchingIdsCqlByGeneration(
                List.of(gen), java.util.Map.of(gen.id(), java.util.Set.of(9_001L, 9_002L)), alarmCql, null, null);
        assertEquals(Long.valueOf(1L), cqlCounts.get(gen.id()));

        // Verify both verification and maxResultTime caches are backed by bounded Guava Caches.
        java.lang.reflect.Field verifiedCacheField = ParquetArchiveReader.class.getDeclaredField("verifiedObjectsCache");
        verifiedCacheField.setAccessible(true);
        assertTrue(verifiedCacheField.get(reader) instanceof com.google.common.cache.Cache);
        java.lang.reflect.Field maxResultCacheField = ParquetArchiveReader.class.getDeclaredField("maxResultTimeCache");
        maxResultCacheField.setAccessible(true);
        assertTrue(maxResultCacheField.get(reader) instanceof com.google.common.cache.Cache);
        assertEquals(0, reader.getOpenCursorCount());
    }

    private record TestRow(long id, long dataStreamId, String time, String resultJson) {
        private TestRow(long id, long dataStreamId, String time) {
            this(id, dataStreamId, time, "{\"value\":" + id + "}");
        }
    }
}
