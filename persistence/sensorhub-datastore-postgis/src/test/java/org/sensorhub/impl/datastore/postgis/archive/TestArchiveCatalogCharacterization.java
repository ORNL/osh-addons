package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.collect.Range;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Pre-decomposition characterization tests for {@link ArchiveCatalog}.
 * Locks down all 8 high-risk seams prior to splitting into package-private collaborators:
 * <ol>
 *   <li>Keyset candidate chunking &amp; bounded initial cluster selection</li>
 *   <li>Spatial &amp; antimeridian bounding-box pruning and latest spatial positions</li>
 *   <li>Summary pruning &amp; sparse RAW_TELEMETRY omitted-row safety</li>
 *   <li>Compaction defrag eligibility &amp; atomic swap lock/fold/vacuum invariants</li>
 *   <li>Conservative watermark &amp; cross-instance namespace epoch invalidation</li>
 *   <li>Schema blob dedup &amp; {@code .schemas.json.gz} sidecar checksum/cache resolution</li>
 *   <li>Overlay keyset cursor lifecycle, resource counters, and CQL prefilter pushdown</li>
 *   <li>O(N) backfill keyset cursor state machine across all three backfill flags</li>
 * </ol>
 */
public class TestArchiveCatalogCharacterization {
    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    // =========================================================================
    // Reusable JDBC Proxy Fixtures
    // =========================================================================

    private record RecordedCall(String sql, Map<Integer, Object> binds, List<Map<Integer, Object>> batches) {}

    private static final class MockScript {
        final List<RecordedCall> calls = new ArrayList<>();
        final List<String> statementSqls = new ArrayList<>();
        final AtomicInteger commits = new AtomicInteger();
        final AtomicInteger rollbacks = new AtomicInteger();
        final AtomicBoolean autoCommit = new AtomicBoolean(true);
        final AtomicBoolean readOnly = new AtomicBoolean(false);
        final AtomicInteger arraysCreated = new AtomicInteger();
        final AtomicInteger arraysFreed = new AtomicInteger();
        final List<Integer> fetchSizes = new ArrayList<>();
        private Function<RecordedCall, List<Object[]>> queryHandler = call -> List.of();
        private Function<RecordedCall, Integer> updateHandler = call -> 1;
        private Function<RecordedCall, int[]> batchHandler = call -> {
            int[] out = new int[call.batches().size()];
            java.util.Arrays.fill(out, 1);
            return out;
        };
        private Function<String, List<Object[]>> statementQueryHandler = sql -> List.of();

        MockScript onQuery(Function<RecordedCall, List<Object[]>> handler) {
            this.queryHandler = handler;
            return this;
        }

        MockScript onUpdate(Function<RecordedCall, Integer> handler) {
            this.updateHandler = handler;
            return this;
        }

        MockScript onBatch(Function<RecordedCall, int[]> handler) {
            this.batchHandler = handler;
            return this;
        }

        MockScript onStatementQuery(Function<String, List<Object[]>> handler) {
            this.statementQueryHandler = handler;
            return this;
        }

        SqlConnectionProvider provider() {
            return this::openConnection;
        }

        Connection openConnection() {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getAutoCommit" -> autoCommit.get();
                        case "setAutoCommit" -> {
                            autoCommit.set((Boolean) args[0]);
                            yield null;
                        }
                        case "isReadOnly" -> readOnly.get();
                        case "setReadOnly" -> {
                            readOnly.set((Boolean) args[0]);
                            yield null;
                        }
                        case "commit" -> {
                            commits.incrementAndGet();
                            yield null;
                        }
                        case "rollback" -> {
                            rollbacks.incrementAndGet();
                            yield null;
                        }
                        case "createArrayOf" -> {
                            arraysCreated.incrementAndGet();
                            Object[] elems = (Object[]) args[1];
                            yield (Array) Proxy.newProxyInstance(
                                    Array.class.getClassLoader(),
                                    new Class<?>[]{Array.class},
                                    (arrProxy, arrMethod, arrArgs) -> switch (arrMethod.getName()) {
                                        case "getArray" -> elems;
                                        case "free" -> {
                                            arraysFreed.incrementAndGet();
                                            yield null;
                                        }
                                        case "toString" -> java.util.Arrays.toString(elems);
                                        default -> null;
                                    });
                        }
                        case "createStatement" -> createStatementProxy();
                        case "prepareStatement" -> createPreparedStatementProxy((String) args[0]);
                        case "close" -> null;
                        default -> null;
                    });
        }

        private Statement createStatementProxy() {
            return (Statement) Proxy.newProxyInstance(
                    Statement.class.getClassLoader(),
                    new Class<?>[]{Statement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "execute" -> {
                            statementSqls.add((String) args[0]);
                            yield false;
                        }
                        case "executeUpdate" -> {
                            statementSqls.add((String) args[0]);
                            yield 0;
                        }
                        case "executeQuery" -> {
                            String sql = (String) args[0];
                            statementSqls.add(sql);
                            yield resultSetOf(statementQueryHandler.apply(sql));
                        }
                        case "close" -> null;
                        default -> null;
                    });
        }

        private PreparedStatement createPreparedStatementProxy(String sql) {
            Map<Integer, Object> binds = new LinkedHashMap<>();
            List<Map<Integer, Object>> batches = new ArrayList<>();
            RecordedCall call = new RecordedCall(sql, binds, batches);
            calls.add(call);
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[]{PreparedStatement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setString", "setInt", "setLong", "setShort", "setDouble",
                                "setBoolean", "setObject", "setTimestamp", "setArray", "setBytes" -> {
                            binds.put((Integer) args[0], args[1]);
                            yield null;
                        }
                        case "setNull" -> {
                            binds.put((Integer) args[0], null);
                            yield null;
                        }
                        case "setFetchSize" -> {
                            fetchSizes.add((Integer) args[0]);
                            yield null;
                        }
                        case "addBatch" -> {
                            batches.add(new LinkedHashMap<>(binds));
                            yield null;
                        }
                        case "executeQuery" -> resultSetOf(queryHandler.apply(call));
                        case "executeUpdate" -> updateHandler.apply(call);
                        case "executeBatch" -> batchHandler.apply(call);
                        case "execute" -> {
                            updateHandler.apply(call);
                            yield false;
                        }
                        case "close" -> null;
                        default -> null;
                    });
        }
    }

    private static ResultSet resultSetOf(List<Object[]> rows) {
        Iterator<Object[]> iter = rows.iterator();
        AtomicReference<Object[]> current = new AtomicReference<>();
        AtomicBoolean lastNull = new AtomicBoolean(false);
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> {
                        if (iter.hasNext()) {
                            current.set(iter.next());
                            yield true;
                        }
                        current.set(null);
                        yield false;
                    }
                    case "wasNull" -> lastNull.get();
                    case "getObject" -> {
                        Object val = current.get()[(Integer) args[0] - 1];
                        lastNull.set(val == null);
                        yield val;
                    }
                    case "getString" -> {
                        Object val = current.get()[(Integer) args[0] - 1];
                        lastNull.set(val == null);
                        yield val == null ? null : val.toString();
                    }
                    case "getLong" -> {
                        Object val = current.get()[(Integer) args[0] - 1];
                        lastNull.set(val == null);
                        yield val == null ? 0L : ((Number) val).longValue();
                    }
                    case "getInt" -> {
                        Object val = current.get()[(Integer) args[0] - 1];
                        lastNull.set(val == null);
                        yield val == null ? 0 : ((Number) val).intValue();
                    }
                    case "getDouble" -> {
                        Object val = current.get()[(Integer) args[0] - 1];
                        lastNull.set(val == null);
                        yield val == null ? 0.0d : ((Number) val).doubleValue();
                    }
                    case "getBoolean" -> {
                        Object val = current.get()[(Integer) args[0] - 1];
                        lastNull.set(val == null);
                        yield val != null && (Boolean) val;
                    }
                    case "getTimestamp" -> {
                        Object val = current.get()[(Integer) args[0] - 1];
                        lastNull.set(val == null);
                        if (val == null) yield null;
                        yield val instanceof Timestamp ts ? ts : Timestamp.from((Instant) val);
                    }
                    case "close" -> null;
                    default -> null;
                });
    }

    private static Object[] generationRow(ArchiveGeneration g) {
        return new Object[]{
                g.id(), g.profile(), g.start(), g.end(), g.objectPath().toString(), g.sha256(),
                g.rowCount(), g.minimumId(), g.maximumId(), g.state(), g.parityVerified(),
                g.maxResultTime(), g.minResultTime()
        };
    }

    private static ArchiveGeneration makeGen(
            UUID id, String profile, Instant start, Instant end, long rowCount, long minId, long maxId) {
        return new ArchiveGeneration(
                id, profile, start, end,
                Path.of("datasets/observations/date=2026-09-01/profile=" + profile + "/" + id + ".parquet"),
                "sha-" + id.toString().substring(0, 8),
                rowCount, minId, maxId, "SEALED", true, end, start);
    }

    private static TieredArchiveConfig configWithRoot(Path root) {
        TieredArchiveConfig cfg = new TieredArchiveConfig();
        cfg.rootDirectory = root.toString();
        cfg.duckDbTemporaryDirectory = root.resolve("ducktmp").toString();
        return cfg;
    }

    // =========================================================================
    // 1. Keyset candidate chunking & bounded initial cluster selection
    // =========================================================================

    @Test
    public void keysetCandidateChunkingHandlesAscDescLookaheadAndStreamProbeShortCircuit() {
        Instant t0 = Instant.parse("2026-09-01T00:00:00Z");
        Instant t1 = t0.plusSeconds(3600);
        Instant t2 = t1.plusSeconds(3600);
        Instant t3 = t2.plusSeconds(3600);
        Instant t4 = t3.plusSeconds(3600);

        ArchiveGeneration g1 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000001"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t0, t1, 10, 1, 10);
        ArchiveGeneration g2 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000002"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t1, t2, 10, 11, 20);
        ArchiveGeneration g3 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000003"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t2, t3, 10, 21, 30);

        MockScript script = new MockScript();
        Deque<List<Object[]>> responses = new ArrayDeque<>();
        // Call 1 (ASC initial): hasAnyArchivedStream -> true; chunk -> g1, g2, g3 (chunkSize=2 -> lookahead g3)
        responses.add(List.<Object[]>of(new Object[]{1}));
        responses.add(List.of(generationRow(g1), generationRow(g2), generationRow(g3)));
        // Call 2 (ASC continuation with cursor): no hasAnyArchivedStream probe; chunk -> g3 only
        responses.add(List.<Object[]>of(generationRow(g3)));
        // Call 3 (DESC initial): no stream filter -> no probe; chunk -> g3, g2, g1 (chunkSize=2 -> lookahead g1)
        responses.add(List.of(generationRow(g3), generationRow(g2), generationRow(g1)));
        // Call 4 (DESC continuation with cursor): chunk -> g1
        responses.add(List.<Object[]>of(generationRow(g1)));
        // Call 5 (ASC initial with unarchived stream): hasAnyArchivedStream -> empty -> short-circuit!
        responses.add(List.of());

        script.onQuery(call -> responses.removeFirst());
        ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_chunk", 4);

        // Validation and empty short-circuits
        assertThrows(IllegalArgumentException.class, () ->
                catalog.candidatesNextChunk(t0, t4, null, null, null, false, null, null, 0));
        ArchiveCatalog.CandidateChunk emptyStreams =
                catalog.candidatesNextChunk(t0, t4, Set.of(), null, null, false, null, null, 2);
        assertFalse(emptyStreams.hasMore());
        assertTrue(emptyStreams.generations().isEmpty());
        assertEquals(0, script.calls.size());

        // ASC chunk 1
        ArchiveCatalog.CandidateChunk asc1 = catalog.candidatesNextChunk(
                t0, t4, Set.of(10L), t0, t4, false, Set.of(TieredArchiveConfig.PROFILE_RAW_EVENTS), null, 2);
        assertTrue(asc1.hasMore());
        assertEquals(List.of(g1.id(), g2.id()), asc1.generations().stream().map(ArchiveGeneration::id).toList());
        assertEquals(new ArchiveCatalog.CandidateCursor(g2.start(), g2.end(), g2.id()), asc1.nextCursor());
        assertEquals(g3.start(), asc1.lookaheadBoundary());
        RecordedCall asc1Sql = script.calls.get(1);
        assertTrue(asc1Sql.sql().contains("ORDER BY g.window_start ASC, g.window_end ASC, g.id ASC LIMIT ?"));
        assertTrue(asc1Sql.sql().contains("AND g.profile=ANY (?::text[])"));
        assertTrue(asc1Sql.sql().contains("AND (g.max_result_time IS NULL OR g.max_result_time >= ?)"));
        assertTrue(asc1Sql.sql().contains("AND (g.min_result_time IS NULL OR g.min_result_time <= ?)"));
        assertEquals(3, asc1Sql.binds().get(asc1Sql.binds().size()));

        // ASC chunk 2 (continuation — skips hasAnyArchivedStream)
        ArchiveCatalog.CandidateChunk asc2 = catalog.candidatesNextChunk(
                t0, t4, Set.of(10L), t0, t4, false, Set.of(TieredArchiveConfig.PROFILE_RAW_EVENTS), asc1.nextCursor(), 2);
        assertFalse(asc2.hasMore());
        assertNull(asc2.nextCursor());
        assertNull(asc2.lookaheadBoundary());
        assertEquals(List.of(g3.id()), asc2.generations().stream().map(ArchiveGeneration::id).toList());
        RecordedCall asc2Sql = script.calls.get(2);
        assertTrue(asc2Sql.sql().contains(
                "AND g.window_start >= ? AND (g.window_start > ? OR g.window_end > ? OR (g.window_end = ? AND g.id > ?))"));

        // DESC chunk 1
        ArchiveCatalog.CandidateChunk desc1 = catalog.candidatesNextChunk(
                t0, t4, null, null, null, true, null, null, 2);
        assertTrue(desc1.hasMore());
        assertEquals(List.of(g3.id(), g2.id()), desc1.generations().stream().map(ArchiveGeneration::id).toList());
        assertEquals(new ArchiveCatalog.CandidateCursor(g2.start(), g2.end(), g2.id()), desc1.nextCursor());
        assertEquals(g1.end(), desc1.lookaheadBoundary());
        assertTrue(script.calls.get(3).sql().contains("ORDER BY g.window_end DESC, g.id ASC LIMIT ?"));

        // DESC chunk 2
        ArchiveCatalog.CandidateChunk desc2 = catalog.candidatesNextChunk(
                t0, t4, null, null, null, true, null, desc1.nextCursor(), 2);
        assertFalse(desc2.hasMore());
        assertEquals(List.of(g1.id()), desc2.generations().stream().map(ArchiveGeneration::id).toList());
        assertTrue(script.calls.get(4).sql().contains(
                "AND g.window_end <= ? AND (g.window_end < ? OR g.id > ?)"));

        // Stream probe short-circuit when stream has never been archived
        ArchiveCatalog.CandidateChunk shortCircuited = catalog.candidatesNextChunk(
                t0, t4, Set.of(999L), null, null, false, null, null, 2);
        assertFalse(shortCircuited.hasMore());
        assertTrue(shortCircuited.generations().isEmpty());
        assertEquals(6, script.calls.size());
        assertTrue(script.calls.get(5).sql().contains("oscar_archive_stream_catalog"));
        assertEquals("Every SQL array created must be freed", script.arraysCreated.get(), script.arraysFreed.get());
    }

    @Test
    public void initialClustersTrimBoundaryClusterForAscAndDescAndFallbackWhenSingleOverlapCluster() {
        Instant t0 = Instant.parse("2026-09-02T00:00:00Z");
        Instant t1 = t0.plusSeconds(1800);
        Instant t2 = t1.plusSeconds(1800);
        Instant t3 = t2.plusSeconds(1800);
        Instant t4 = t3.plusSeconds(1800);

        ArchiveGeneration c1 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000011"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t0, t1, 5, 1, 5);
        ArchiveGeneration c2 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000012"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t1, t2, 5, 6, 10);
        ArchiveGeneration c3 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000013"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t2, t3, 5, 11, 15);

        ArchiveGeneration ov1 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000021"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t0, t2, 5, 1, 5);
        ArchiveGeneration ov2 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000022"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t1, t3, 5, 6, 10);
        ArchiveGeneration ov3 = makeGen(UUID.fromString("00000000-0000-4000-8000-000000000023"),
                TieredArchiveConfig.PROFILE_RAW_EVENTS, t2, t4, 5, 11, 15);

        MockScript script = new MockScript();
        Deque<List<Object[]>> responses = new ArrayDeque<>();
        // ASC with 3 rows for batchLimit=2 -> clusters [c1], [c2] -> drops trailing c2 -> returns [c1], complete=false
        responses.add(List.of(generationRow(c1), generationRow(c2), generationRow(c3)));
        // DESC with 3 rows for batchLimit=2 -> sample [c3, c2] -> clusters [c2], [c3] -> drops leading c2 -> returns [c3], complete=false
        responses.add(List.of(generationRow(c3), generationRow(c2), generationRow(c1)));
        // Overlapping single cluster -> falls back to full candidates(...) -> complete=true
        responses.add(List.of(generationRow(ov1), generationRow(ov2), generationRow(ov3)));
        responses.add(List.of(generationRow(ov1), generationRow(ov2), generationRow(ov3)));

        script.onQuery(call -> responses.removeFirst());
        ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_clusters", 4);

        assertThrows(IllegalArgumentException.class, () ->
                catalog.candidatesInitialClusters(t0, t4, null, false, 1));

        ArchiveCatalog.InitialCandidateBatch asc = catalog.candidatesInitialClusters(t0, t4, null, false, 2);
        assertFalse(asc.complete());
        assertEquals(List.of(c1.id()), asc.generations().stream().map(ArchiveGeneration::id).toList());

        ArchiveCatalog.InitialCandidateBatch desc = catalog.candidatesInitialClusters(t0, t4, null, true, 2);
        assertFalse(desc.complete());
        assertEquals(List.of(c3.id()), desc.generations().stream().map(ArchiveGeneration::id).toList());

        ArchiveCatalog.InitialCandidateBatch fallback = catalog.candidatesInitialClusters(t0, t4, null, false, 2);
        assertTrue(fallback.complete());
        assertEquals(List.of(ov1.id(), ov2.id(), ov3.id()),
                fallback.generations().stream().map(ArchiveGeneration::id).toList());
    }

    // =========================================================================
    // 2. Spatial & antimeridian pruning and latest spatial positions
    // =========================================================================

    @Test
    public void spatialBboxAntimeridianPruningAndLatestPositionsPreserveExactPredicates() {
        Instant t0 = Instant.parse("2026-09-03T00:00:00Z");
        Instant t1 = t0.plusSeconds(3600);
        ArchiveGeneration gSpatial = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_EVENTS, t0, t1, 5, 1, 5);
        ArchiveGeneration gSparse = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_TELEMETRY, t0, t1, 5, 6, 10);
        ArchiveGeneration gDisjoint = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_EVENTS, t0, t1, 5, 11, 15);

        MockScript script = new MockScript();
        Deque<List<Object[]>> responses = new ArrayDeque<>();
        // 1. listGenerationsIntersectingBbox standard
        responses.add(List.<Object[]>of(generationRow(gSpatial)));
        // 2. listGenerationsIntersectingBbox antimeridian (minLon > maxLon)
        responses.add(List.<Object[]>of(generationRow(gSpatial)));
        // 3. pruneDisjointSpatialGenerations: main query keeps gSpatial, sparse query preserves gSparse
        responses.add(List.<Object[]>of(new Object[]{gSpatial.id()}));
        responses.add(List.<Object[]>of(new Object[]{gSparse.id()}));
        // 4. pruneDisjointSpatialGenerationsAndStreams (antimeridian wrap allowed)
        responses.add(List.<Object[]>of(new Object[]{gSpatial.id(), 42L}));
        // 5. selectLatestSpatialPositions (antimeridian bbox + nullable alt)
        responses.add(List.of(
                new Object[]{42L, gSpatial.id(), 100L, 7L, t0, t1, 35.9, 179.5, 250.0, "{\"lat\":35.9}"},
                new Object[]{43L, gSpatial.id(), 101L, null, t0, t1, 35.8, -179.4, null, "{\"lat\":35.8}"}
        ));

        script.onQuery(call -> responses.removeFirst());
        ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_spatial", 4);

        // Validation guards
        assertThrows(IllegalArgumentException.class, () ->
                catalog.listGenerationsIntersectingBbox(null, t0, t1, 50.0, 40.0, -10.0, 10.0));
        assertThrows(IllegalArgumentException.class, () ->
                catalog.listGenerationsIntersectingBbox(null, t0, t1, Double.NaN, 40.0, -10.0, 10.0));
        assertTrue(catalog.listGenerationsIntersectingBbox(Set.of(), t0, t1, 10.0, 20.0, 10.0, 20.0).isEmpty());
        assertTrue(catalog.listGenerationsIntersectingBbox(null, t1, t0, 10.0, 20.0, 10.0, 20.0).isEmpty());

        // Standard vs antimeridian bbox SQL
        List<ArchiveGeneration> std = catalog.listGenerationsIntersectingBbox(
                Set.of(42L), t0, t1, 35.0, 36.0, -85.0, -83.0);
        assertEquals(1, std.size());
        assertTrue(script.calls.get(0).sql().contains("(s.max_lon >= ? AND s.min_lon <= ?)"));
        assertTrue(script.calls.get(0).sql().contains("AND s.datastream_id = ANY (?::bigint[])"));

        List<ArchiveGeneration> anti = catalog.listGenerationsIntersectingBbox(
                null, t0, t1, 35.0, 36.0, 170.0, -170.0);
        assertEquals(1, anti.size());
        assertTrue(script.calls.get(1).sql().contains("(s.max_lon >= ? OR s.min_lon <= ?)"));

        // pruneDisjointSpatialGenerations preserves NULL bounds + sparse RAW_TELEMETRY omitted streams
        List<ArchiveGeneration> allCandidates = List.of(gSpatial, gSparse, gDisjoint);
        List<ArchiveGeneration> pruned = catalog.pruneDisjointSpatialGenerations(
                allCandidates, Set.of(42L, 43L), 35.0, 36.0, 170.0, -170.0);
        assertEquals(List.of(gSpatial.id(), gSparse.id()),
                pruned.stream().map(ArchiveGeneration::id).toList());
        assertTrue(script.calls.get(2).sql().contains("s.min_lat IS NULL OR s.max_lat IS NULL"));
        assertTrue(script.calls.get(2).sql().contains("(s.max_lon >= ? OR s.min_lon <= ?)"));
        assertTrue(script.calls.get(3).sql().contains("g.telemetry_summary_complete = true"));

        // Invalid bbox conservatively returns unmodified candidates without SQL
        assertEquals(allCandidates, catalog.pruneDisjointSpatialGenerations(
                allCandidates, null, 95.0, 96.0, 0.0, 10.0));

        // pruneDisjointSpatialGenerationsAndStreams: disallow wrap rejects minLon > maxLon with 0 SQL
        ArchiveCatalog.SpatialPruneResult rejectedWrap = catalog.pruneDisjointSpatialGenerationsAndStreams(
                allCandidates, Set.of(42L), 35.0, 36.0, 170.0, -170.0, false);
        assertTrue(rejectedWrap.generations().isEmpty());
        assertTrue(rejectedWrap.matchedDataStreams().isEmpty());

        // With wrap enabled: narrows both generations and streams, excludes V2 NULL bounds while preserving legacy < 2
        ArchiveCatalog.SpatialPruneResult narrowed = catalog.pruneDisjointSpatialGenerationsAndStreams(
                allCandidates, Set.of(42L, 43L), 35.0, 36.0, 170.0, -170.0, true);
        assertEquals(List.of(gSpatial.id()), narrowed.generations().stream().map(ArchiveGeneration::id).toList());
        assertEquals(Set.of(42L), narrowed.matchedDataStreams());
        assertTrue(script.calls.get(4).sql().contains("COALESCE(s.summary_version, 0) < 2"));
        assertTrue(script.calls.get(4).sql().contains("AND (s.max_lon >= ? OR s.min_lon <= ?)"));

        // selectLatestSpatialPositions: rejects partial bbox, supports antimeridian + nullable altitude
        assertThrows(IllegalArgumentException.class, () ->
                catalog.selectLatestSpatialPositions(null, 35.0, null, -85.0, -83.0));
        List<ArchiveCatalog.LatestSpatialPosition> positions =
                catalog.selectLatestSpatialPositions(Set.of(42L, 43L), 35.0, 36.0, 170.0, -170.0);
        assertEquals(2, positions.size());
        assertEquals(Double.valueOf(250.0), positions.get(0).alt());
        assertNull(positions.get(1).alt());
        assertTrue(script.calls.get(5).sql().contains("AND (latest.latest_lon >= ? OR latest.latest_lon <= ?)"));
        assertEquals(script.arraysCreated.get(), script.arraysFreed.get());
    }

    // =========================================================================
    // 3. Summary pruning & sparse RAW_TELEMETRY omitted-row safety
    // =========================================================================

    @Test
    public void summaryPruningAndColdSummaryPlanRespectSparseTelemetryOmittedRowSafetyAndOffsetSkip() {
        Instant t0 = Instant.parse("2026-09-04T00:00:00Z");
        Instant t1 = t0.plusSeconds(3600);
        Instant t2 = t1.plusSeconds(3600);
        Instant t3 = t2.plusSeconds(3600);

        ArchiveGeneration gSparseZero = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_TELEMETRY, t0, t1, 500, 1, 500);
        ArchiveGeneration gEventMatch = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_EVENTS, t1, t2, 20, 501, 520);
        ArchiveGeneration gEventZero = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_EVENTS, t2, t3, 30, 521, 550);

        // Part A: pruneZeroMatchSummaryCandidates with zeroOnOmitted=true vs false
        {
            MockScript script = new MockScript();
            Deque<List<Object[]>> q = new ArrayDeque<>();
            // Call 1 (zeroOnOmitted=true, gamma_alarm_count):
            //   loadSparseComplete -> [gSparseZero]
            //   prune query -> [gEventZero]
            //   present in schema for sparse -> empty (gSparseZero omitted -> has 0 alarms -> PRUNED!)
            q.add(List.<Object[]>of(new Object[]{gSparseZero.id()}));
            q.add(List.<Object[]>of(new Object[]{gEventZero.id()}));
            q.add(List.of());
            // Call 2 (zeroOnOmitted=false, row_count):
            //   loadSparseComplete -> [gSparseZero]
            //   prune query -> [gSparseZero, gEventZero] (suppose sparse had 0-row partial entry)
            //   gSparseZero MUST be removed from prune set because row_count is NOT zero on omitted rows!
            q.add(List.<Object[]>of(new Object[]{gSparseZero.id()}));
            q.add(List.of(new Object[]{gSparseZero.id()}, new Object[]{gEventZero.id()}));
            // Call 3 (exactEventId narrows via oscar_event_locator)
            q.add(List.<Object[]>of(new Object[]{gEventMatch.id()}));

            script.onQuery(call -> q.removeFirst());
            ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_sparse_prune", 4);

            // "0::bigint" short-circuits with 0 SQL
            assertTrue(catalog.pruneZeroMatchSummaryCandidates(
                    List.of(gSparseZero, gEventMatch), null, "0::bigint", null).isEmpty());
            assertEquals(0, script.calls.size());

            List<ArchiveGeneration> prunedAlarms = catalog.pruneZeroMatchSummaryCandidates(
                    List.of(gSparseZero, gEventMatch, gEventZero), Set.of(10L),
                    "COALESCE(s.gamma_alarm_count, 0)", null);
            assertEquals(List.of(gEventMatch.id()), prunedAlarms.stream().map(ArchiveGeneration::id).toList());

            List<ArchiveGeneration> prunedRows = catalog.pruneZeroMatchSummaryCandidates(
                    List.of(gSparseZero, gEventMatch, gEventZero), Set.of(10L),
                    "COALESCE(s.row_count, 0)", null);
            assertEquals("Sparse-complete telemetry generation must never be falsely pruned on non-zero-on-omitted expr",
                    List.of(gSparseZero.id(), gEventMatch.id()),
                    prunedRows.stream().map(ArchiveGeneration::id).toList());

            List<ArchiveGeneration> located = catalog.pruneZeroMatchSummaryCandidates(
                    List.of(gSparseZero, gEventMatch, gEventZero), null, null, "EVT-12345");
            assertEquals(List.of(gEventMatch.id()), located.stream().map(ArchiveGeneration::id).toList());
        }

        // Part B: summarizeColdCandidates across pureRowCountAllStreams vs filtered stream vs exactMutated
        {
            MockScript script = new MockScript();
            Deque<List<Object[]>> q = new ArrayDeque<>();
            // Call 1: dataStreams=null + COALESCE(s.row_count, 0) -> pureRowCountAllStreams uses gSparseZero.rowCount() = 500
            q.add(List.<Object[]>of(new Object[]{gSparseZero.id()}));
            q.add(List.<Object[]>of(new Object[]{gEventMatch.id(), true, 20L, true, 20L, false, 0L}));
            // Call 2: dataStreams={10L} + COALESCE(s.row_count, 0) -> sparse-complete MUST fall into remainingCandidates
            q.add(List.<Object[]>of(new Object[]{gSparseZero.id()}));
            q.add(List.of(
                    new Object[]{gSparseZero.id(), true, 5L, true, 5L, false, 0L},
                    new Object[]{gEventMatch.id(), true, 20L, true, 20L, false, 0L}));

            script.onQuery(call -> q.removeFirst());
            ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_sparse_summary", 4);
            TemporalFilter wideFilter = new TemporalFilter.Builder().withRange(t0, t3).build();
            JsonCqlEvaluator.SummaryCounterSpec rowCountSpec = new JsonCqlEvaluator.SummaryCounterSpec(
                    "COALESCE(s.row_count, 0)", "COALESCE(s.row_count, 0)", "s.summary_populated");

            ArchiveCatalog.ColdSummaryPlan allStreamsPlan = catalog.summarizeColdCandidates(
                    List.of(gSparseZero, gEventMatch), wideFilter, null, null,
                    Set.of(gEventMatch.id()), rowCountSpec);
            assertEquals(520L, allStreamsPlan.summarizedCount());
            assertTrue(allStreamsPlan.remainingCandidates().isEmpty());
            assertEquals(List.of(gEventMatch.id()),
                    allStreamsPlan.exactMutatedCandidates().stream().map(ArchiveGeneration::id).toList());

            ArchiveCatalog.ColdSummaryPlan streamFilteredPlan = catalog.summarizeColdCandidates(
                    List.of(gSparseZero, gEventMatch), wideFilter, null, Set.of(10L),
                    Set.of(), rowCountSpec);
            assertEquals(20L, streamFilteredPlan.summarizedCount());
            assertEquals("Stream-filtered sparse-complete telemetry must stay in remainingCandidates",
                    List.of(gSparseZero.id()),
                    streamFilteredPlan.remainingCandidates().stream().map(ArchiveGeneration::id).toList());
        }

        // Part C: selectSummaryMatchedCandidates cluster-level offset skipping
        {
            MockScript script = new MockScript();
            Deque<List<Object[]>> q = new ArrayDeque<>();
            // loadSparseComplete is skipped (no RAW_TELEMETRY in candidates) -> only summary SQL runs
            q.add(List.of(
                    new Object[]{gEventMatch.id(), true, 10L, true, 10L},
                    new Object[]{gEventZero.id(), true, 15L, true, 15L}));
            script.onQuery(call -> q.removeFirst());
            ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_offset_skip", 4);
            TemporalFilter wideFilter = new TemporalFilter.Builder().withRange(t0, t3).build();
            JsonCqlEvaluator.SummaryCounterSpec alarmSpec = new JsonCqlEvaluator.SummaryCounterSpec(
                    "COALESCE(s.gamma_alarm_count, 0)", "COALESCE(s.gamma_alarm_count, 0)", "s.summary_populated");

            // Descending order: cluster 0 = gEventZero (15 rows), cluster 1 = gEventMatch (10 rows).
            // With offsetForSkip=18 and nonColdPreceding=2: 2 + 15 = 17 <= 18 -> skips gEventZero (15 rows), keeps gEventMatch!
            ArchiveCatalog.CandidateSelectionPlan plan = catalog.selectSummaryMatchedCandidates(
                    List.of(gEventMatch, gEventZero), wideFilter, null, Set.of(10L),
                    true, 20L, 20L, false, alarmSpec, null, null, null, 18L,
                    (clusterStart, clusterEnd) -> 2L);
            assertEquals(15L, plan.skippedExactRows());
            assertEquals(List.of(gEventMatch.id()),
                    plan.primaryCandidates().stream().map(ArchiveGeneration::id).toList());
            assertTrue(plan.overflowCandidates().isEmpty());
        }
    }

    // =========================================================================
    // 4. Compaction defrag eligibility & atomic swap lock/fold/vacuum invariants
    // =========================================================================

    @Test
    public void defragEligibilityEnforcesNoClockSkewNoMaxUpdatedGateAndCorrectSettledAges() {
        Instant now = Instant.parse("2026-09-10T12:00:00Z");
        ArchiveGeneration dailyGen = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-02T00:00:00Z"), 500, 1, 500);
        ArchiveGeneration monthlyGen = makeGen(UUID.randomUUID(), TieredArchiveConfig.PROFILE_MONTHLY_EVENTS,
                Instant.parse("2026-07-01T00:00:00Z"), Instant.parse("2026-08-01T00:00:00Z"), 50_000, 1, 50_000);

        MockScript script = new MockScript();
        Deque<List<Object[]>> q = new ArrayDeque<>();
        // Daily: relationExists(obs) -> true, relationExists(stage_owner) -> true, defrag query -> [dailyGen]
        q.add(List.<Object[]>of(new Object[]{true}));
        q.add(List.<Object[]>of(new Object[]{true}));
        q.add(List.<Object[]>of(generationRow(dailyGen)));
        // Monthly: relationExists(obs) -> true, relationExists(stage_owner) -> false, defrag query -> [monthlyGen]
        q.add(List.<Object[]>of(new Object[]{true}));
        q.add(List.<Object[]>of(new Object[]{false}));
        q.add(List.<Object[]>of(generationRow(monthlyGen)));

        script.onQuery(call -> q.removeFirst());
        ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_defrag", 4);

        List<ArchiveCatalog.CompactionWindowCandidate> daily =
                catalog.findEligibleDailyGenerationsForDefrag(now, "obs_table", 128, 2);
        assertEquals(1, daily.size());
        assertEquals(dailyGen.id(), daily.get(0).sourceGenerations().get(0).id());
        RecordedCall dailyCall = script.calls.get(2);
        assertFalse("Must never gate defrag on DB wall-clock g0.activated_at",
                dailyCall.sql().contains("g0.activated_at"));
        assertFalse("Must never gate defrag on MAX(ov.updated_at)",
                dailyCall.sql().toUpperCase(java.util.Locale.ROOT).contains("MAX(OV.UPDATED_AT)"));
        assertTrue(dailyCall.sql().contains("oscar_obs_stage_owner"));
        assertEquals(TieredArchiveConfig.PROFILE_DAILY_EVENTS, dailyCall.binds().get(3));
        assertEquals(Timestamp.from(now.minus(ArchiveCompactionManager.DAILY_DEFRAG_OVERLAY_SETTLED_AGE)),
                dailyCall.binds().get(4));
        assertEquals(128, dailyCall.binds().get(5));

        List<ArchiveCatalog.CompactionWindowCandidate> monthly =
                catalog.findEligibleMonthlyGenerationsForDefrag(now, "obs_table", 256, 1);
        assertEquals(1, monthly.size());
        assertEquals(monthlyGen.id(), monthly.get(0).sourceGenerations().get(0).id());
        RecordedCall monthlyCall = script.calls.get(5);
        assertFalse(monthlyCall.sql().contains("oscar_obs_stage_owner"));
        assertEquals(TieredArchiveConfig.PROFILE_MONTHLY_EVENTS, monthlyCall.binds().get(3));
        assertEquals(Timestamp.from(now.minus(ArchiveCompactionManager.MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE)),
                monthlyCall.binds().get(4));
        assertEquals(256, monthlyCall.binds().get(5));
    }

    @Test
    public void activateCompactionSwapEnforcesExclusiveStoreLockOnlyFoldsUnchangedOverlaysAndVacuumsSafely() {
        Instant t0 = Instant.parse("2026-09-01T00:00:00Z");
        Instant t1 = Instant.parse("2026-09-02T00:00:00Z");
        Instant now = Instant.parse("2026-09-05T12:00:00Z");
        Instant settledAt = Instant.parse("2026-09-02T06:00:00Z");
        Instant modifiedLater = Instant.parse("2026-09-05T11:59:00Z");

        UUID srcGenId = UUID.randomUUID();
        UUID dstGenId = UUID.randomUUID();
        ArchiveGeneration targetGen = makeGen(dstGenId, TieredArchiveConfig.PROFILE_DAILY_EVENTS, t0, t1, 100, 1, 100);
        ArchiveCatalog.CompactedGenerationActivation activation = new ArchiveCatalog.CompactedGenerationActivation(
                targetGen,
                Path.of("datasets/observations/manifest.json"), 1024L,
                "msha", 128L,
                Path.of("datasets/observations/schemas.json.gz"), "ssha", 64L,
                List.of(new ArchiveCatalog.SchemaSnapshot(10L, "{\"outputName\":\"occupancy\"}")),
                Map.of(), List.of(), List.of(), "parity-ok");

        // Create 50 folded overlays (>= OVERLAY_POST_COMPACTION_VACUUM_MIN_DELETED) + 1 concurrently updated overlay
        Map<Long, ArchiveCatalog.FoldedOverlayCandidate> foldedOverlays = new LinkedHashMap<>();
        Map<Long, ArchiveCatalog.CompactedRowOwner> owners = new LinkedHashMap<>();
        List<Object[]> liveOverlayRows = new ArrayList<>();
        for (long id = 1L; id <= 50L; id++) {
            foldedOverlays.put(id, new ArchiveCatalog.FoldedOverlayCandidate(
                    id, srcGenId, 10L, null, t0.plusSeconds(id), t0.plusSeconds(id), "{\"v\":1}", settledAt));
            owners.put(id, new ArchiveCatalog.CompactedRowOwner(
                    dstGenId, targetGen.sha256(), targetGen.profile(), 10L, null, 0));
            liveOverlayRows.add(new Object[]{id, settledAt});
        }
        // Observation 51 was concurrently modified after snapshot -> must be remapped, NOT deleted!
        foldedOverlays.put(51L, new ArchiveCatalog.FoldedOverlayCandidate(
                51L, srcGenId, 10L, null, t0.plusSeconds(51), t0.plusSeconds(51), "{\"v\":1}", settledAt));
        owners.put(51L, new ArchiveCatalog.CompactedRowOwner(
                dstGenId, targetGen.sha256(), targetGen.profile(), 10L, null, 0));
        liveOverlayRows.add(new Object[]{51L, modifiedLater});

        MockScript script = new MockScript();
        script.onQuery(call -> {
            String sql = call.sql();
            if (sql.contains("SELECT to_regclass(?)"))
                return List.<Object[]>of(new Object[]{true});
            if (sql.contains("SELECT count(*) FROM oscar_archive_generation g"))
                return List.<Object[]>of(new Object[]{1});
            if (sql.contains("SELECT COALESCE(max(revision), 0) + 1 FROM oscar_archive_job"))
                return List.<Object[]>of(new Object[]{1});
            if (sql.contains("SELECT observation_id, updated_at FROM oscar_obs_overlay"))
                return liveOverlayRows;
            if (sql.contains("SELECT count(*) FROM oscar_obs_latest"))
                return List.<Object[]>of(new Object[]{0L});
            return List.of();
        });

        ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_swap", 4);
        boolean swapped = catalog.activateCompactionSwap(
                List.of(srcGenId), List.of(activation), foldedOverlays, owners, null, "obs_table", now);

        assertTrue(swapped);
        assertEquals(1, script.commits.get());
        assertEquals(0, script.rollbacks.get());

        // Lock hierarchy invariant: exclusive store lock acquired, NEVER shared or per-observation locks
        assertTrue(script.calls.stream().anyMatch(c -> c.sql().contains("pg_advisory_xact_lock(hashtextextended(?, 0))")));
        assertFalse("Compaction swap must never acquire shared store lock",
                script.calls.stream().anyMatch(c -> c.sql().contains("pg_advisory_xact_lock_shared")));
        assertFalse("Compaction swap must never acquire per-observation advisory locks once lockForActivation is held",
                script.calls.stream().anyMatch(c -> c.sql().contains("WITH ORDINALITY")));
        assertTrue(script.statementSqls.contains("LOCK TABLE oscar_retention_hold IN SHARE ROW EXCLUSIVE MODE"));

        // Overlay fold vs remap check: 50 deleted, 1 remapped (id 51)
        RecordedCall delCall = script.calls.stream()
                .filter(c -> c.sql().startsWith("DELETE FROM oscar_obs_overlay"))
                .findFirst().orElseThrow();
        assertEquals(50, delCall.batches().size());
        RecordedCall remapCall = script.calls.stream()
                .filter(c -> c.sql().startsWith("UPDATE oscar_obs_overlay SET generation_id"))
                .findFirst().orElseThrow();
        assertEquals(1, remapCall.batches().size());
        assertEquals(51L, remapCall.batches().get(0).get(8));

        // Source generation transitioned to DELETING with row_count = 0
        assertTrue(script.calls.stream().anyMatch(c ->
                c.sql().contains("UPDATE oscar_archive_generation SET state = 'DELETING', row_count = 0")));

        // Post-compaction vacuum is non-blocking VACUUM (ANALYZE, PARALLEL 0), never VACUUM FULL
        assertTrue(script.statementSqls.contains("VACUUM (ANALYZE, PARALLEL 0) oscar_obs_overlay"));
        assertFalse(script.statementSqls.stream().anyMatch(s -> s.toUpperCase(java.util.Locale.ROOT).contains("VACUUM FULL")));

        // Watermark advanced to target end
        assertEquals(t1, catalog.cachedMaxActivatedWindowEnd());

        // Eligibility mismatch aborts & rolls back cleanly
        MockScript abortScript = new MockScript();
        abortScript.onQuery(call -> {
            if (call.sql().contains("SELECT to_regclass(?)"))
                return List.<Object[]>of(new Object[]{true});
            if (call.sql().contains("SELECT count(*) FROM oscar_archive_generation g"))
                return List.<Object[]>of(new Object[]{0});
            return List.of();
        });
        ArchiveCatalog abortCatalog = new ArchiveCatalog(abortScript.provider(), "obs_swap_abort", 4);
        assertFalse(abortCatalog.activateCompactionSwap(
                List.of(srcGenId), List.of(activation), Map.of(), Map.of(), null, "obs_table", now));
        assertEquals(0, abortScript.commits.get());
        assertEquals(1, abortScript.rollbacks.get());
    }

    // =========================================================================
    // 5. Conservative watermark & cross-instance namespace epoch invalidation
    // =========================================================================

    @Test
    public void crossInstanceEpochsInvalidateGenerationAndMutationCachesWithinSharedNamespaceOnly() {
        Instant t1 = Instant.parse("2026-09-06T01:00:00Z");
        Instant t2 = Instant.parse("2026-09-06T02:00:00Z");
        AtomicReference<Instant> dbWindowEnd = new AtomicReference<>(t1);
        AtomicReference<Long> dbOverlayCount = new AtomicReference<>(3L);
        UUID mutatedGen = UUID.randomUUID();

        AtomicInteger queriesB = new AtomicInteger();
        AtomicInteger queriesOther = new AtomicInteger();

        MockScript scriptA = new MockScript();
        MockScript scriptB = new MockScript().onQuery(call -> {
            queriesB.incrementAndGet();
            if (call.sql().contains("SELECT max(window_end)"))
                return List.<Object[]>of(new Object[]{dbWindowEnd.get()});
            if (call.sql().contains("SELECT GREATEST("))
                return List.<Object[]>of(new Object[]{dbWindowEnd.get()});
            if (call.sql().contains("SELECT count(*)::bigint FROM oscar_obs_overlay"))
                return List.<Object[]>of(new Object[]{dbOverlayCount.get(), 1L});
            if (call.sql().contains(") mutated LIMIT ?"))
                return List.<Object[]>of(new Object[]{mutatedGen, 77L});
            return List.of();
        });
        MockScript scriptOther = new MockScript().onQuery(call -> {
            queriesOther.incrementAndGet();
            if (call.sql().contains("SELECT max(window_end)"))
                return List.<Object[]>of(new Object[]{t1});
            if (call.sql().contains("SELECT count(*)::bigint FROM oscar_obs_overlay"))
                return List.<Object[]>of(new Object[]{3L, 1L});
            return List.of();
        });

        String sharedStore = "obs_shared_ns_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String otherStore = "obs_other_ns_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);

        ArchiveCatalog catA = new ArchiveCatalog(scriptA.provider(), sharedStore, 4);
        ArchiveCatalog catB = new ArchiveCatalog(scriptB.provider(), sharedStore, 4);
        ArchiveCatalog catOther = new ArchiveCatalog(scriptOther.provider(), otherStore, 4);

        // Prime caches on catB and catOther
        assertEquals(Optional.of(t1), catB.latestWindowEnd());
        assertEquals(Optional.of(t1), catB.latestWindowEnd(10L));
        assertEquals(new ArchiveCatalog.MutationCounts(3L, 1L), catB.countObservationMutationBreakdownCached(Set.of(10L)));
        assertEquals(Map.of(mutatedGen, Set.of(77L)), catB.mutatedObservationIdsByGeneration(List.of(mutatedGen)));
        assertEquals(4, queriesB.get());

        assertEquals(Optional.of(t1), catOther.latestWindowEnd());
        assertEquals(new ArchiveCatalog.MutationCounts(3L, 1L), catOther.countObservationMutationBreakdownCached(Set.of(10L)));
        assertEquals(2, queriesOther.get());

        // Warm hits produce 0 new queries
        assertEquals(Optional.of(t1), catB.latestWindowEnd());
        assertEquals(Optional.of(t1), catB.latestWindowEnd(10L));
        assertEquals(new ArchiveCatalog.MutationCounts(3L, 1L), catB.countObservationMutationBreakdownCached(Set.of(10L)));
        assertEquals(Map.of(mutatedGen, Set.of(77L)), catB.mutatedObservationIdsByGeneration(List.of(mutatedGen)));
        assertEquals(4, queriesB.get());

        // Invalidate generation caches on catA -> catB sees fresh latestWindowEnd AND mutatedIdsSnapshotCache reloads,
        // while mutationBreakdownCache remains warm and catOther stays completely cached!
        dbWindowEnd.set(t2);
        catA.invalidateGenerationCaches();

        assertEquals(Optional.of(t2), catB.latestWindowEnd());
        assertEquals(t2, catB.cachedMaxActivatedWindowEnd());
        assertEquals(Optional.of(t2), catB.latestWindowEnd(10L));
        assertEquals(Map.of(mutatedGen, Set.of(77L)), catB.mutatedObservationIdsByGeneration(List.of(mutatedGen)));
        assertEquals(new ArchiveCatalog.MutationCounts(3L, 1L), catB.countObservationMutationBreakdownCached(Set.of(10L)));
        assertEquals("Generation invalidation must reload global/per-stream windowEnd and mutatedIds snapshot",
                7, queriesB.get());

        assertEquals(Optional.of(t1), catOther.latestWindowEnd());
        assertEquals(2, queriesOther.get());

        // Invalidate mutation cache on catA -> catB reloads mutationBreakdownCache and mutatedIds snapshot
        dbOverlayCount.set(9L);
        catA.invalidateMutationBreakdownCache();
        assertEquals(new ArchiveCatalog.MutationCounts(9L, 1L), catB.countObservationMutationBreakdownCached(Set.of(10L)));
        assertEquals(Map.of(mutatedGen, Set.of(77L)), catB.mutatedObservationIdsByGeneration(List.of(mutatedGen)));
        assertEquals(9, queriesB.get());
        // catOther still completely untouched
        assertEquals(new ArchiveCatalog.MutationCounts(3L, 1L), catOther.countObservationMutationBreakdownCached(Set.of(10L)));
        assertEquals(2, queriesOther.get());

        // Conservative max watermark never regresses when DB returns an older value or null
        dbWindowEnd.set(t1);
        catA.invalidateGenerationCaches();
        assertEquals("Conservative watermark must retain high-water mark t2 even if query returns t1",
                t2, catB.cachedMaxActivatedWindowEnd());
    }

    @Test
    public void migrateClearsConservativeWatermarkInvalidatesEpochsAndResetsBackfillCursors() {
        Instant tHigh = Instant.parse("2026-09-12T10:00:00Z");
        Instant tLow = Instant.parse("2026-09-12T01:00:00Z");
        UUID g1 = UUID.fromString("00000000-0000-4000-8000-000000000901");
        UUID g2 = UUID.fromString("00000000-0000-4000-8000-000000000902");
        AtomicReference<Instant> dbWindow = new AtomicReference<>(tHigh);

        Deque<List<Object[]>> backfillResponses = new ArrayDeque<>();
        backfillResponses.add(List.of(new Object[]{g2, tHigh}, new Object[]{g1, tLow}));
        backfillResponses.add(List.of(new Object[]{g2, false}, new Object[]{g1, false}));

        MockScript script = new MockScript();
        script.onStatementQuery(sql -> {
            if (sql.contains("oscar_archive_schema_blob"))
                return List.of();
            if (sql.toLowerCase(java.util.Locale.ROOT).contains("max(version)"))
                return List.<Object[]>of(new Object[]{ArchiveCatalog.SCHEMA_VERSION});
            if (sql.contains("reloptions"))
                return List.<Object[]>of(new Object[]{
                        "autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_scale_factor=0.05,autovacuum_vacuum_threshold=50"});
            if (sql.contains("oscar_obs_overlay_schema_present_chk"))
                return List.<Object[]>of(new Object[]{true});
            return List.<Object[]>of(new Object[]{0L});
        });
        script.onQuery(call -> {
            String sql = call.sql();
            if (sql.contains("SELECT max(window_end)"))
                return List.<Object[]>of(new Object[]{dbWindow.get()});
            if (sql.contains("SELECT checksum FROM oscar_storage_schema_version")) {
                Integer version = (Integer) call.binds().get(1);
                if (Integer.valueOf(ArchiveCatalog.SCHEMA_VERSION).equals(version))
                    return List.<Object[]>of(new Object[]{ArchiveCatalog.SCHEMA_CHECKSUM});
                return List.of();
            }
            if (sql.contains("pg_attribute") || sql.contains("to_regclass") || sql.contains("SELECT count(*) <= ?"))
                return List.<Object[]>of(new Object[]{false});
            if (sql.contains("oscar_archive_stream_catalog"))
                return List.<Object[]>of(new Object[]{true});
            if (sql.contains("summary_backfill_flags") || sql.contains("has_inline_json"))
                return backfillResponses.removeFirst();
            return List.of();
        });

        String store = "obs_mig_reset_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        ArchiveCatalog catA = new ArchiveCatalog(script.provider(), store, 4);
        ArchiveCatalog catB = new ArchiveCatalog(script.provider(), store, 4);
        catA.setBackfillScanBatchSizeForTesting(2);

        // Prime watermark to tHigh and activate sqlUpgradeCursor
        assertEquals(tHigh, catB.cachedMaxActivatedWindowEnd());
        assertEquals(1, catA.backfillPendingSchemaUpgradeColumnsBatch(1));
        assertTrue(catA.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE));

        // Lower DB window to tLow and run migrate() on catA:
        // must clear conservative watermark (so catB now sees tLow, NOT stale tHigh) and reset backfill cursors!
        dbWindow.set(tLow);
        catA.migrate();

        assertFalse("migrate() must reset active backfill cursors",
                catA.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE));
        assertEquals("migrate() must clear NAMESPACE_CONSERVATIVE_MAX_WINDOW_END and invalidate peer caches",
                tLow, catB.cachedMaxActivatedWindowEnd());
    }

    // =========================================================================
    // 6. Schema blob dedup & .schemas.json.gz sidecar resolution
    // =========================================================================

    @Test
    public void schemaBlobDedupOrdersAscendingAndSidecarResolutionVerifiesChecksumAndCaches() throws Exception {
        Path root = temporary.newFolder("schema-sidecar-root").toPath();
        Path sidecarRel = Path.of("datasets/observations/date=2026-09-07/generation-test.schemas.json.gz");
        Path sidecarAbs = root.resolve(sidecarRel);
        Files.createDirectories(sidecarAbs.getParent());

        String schema10 = "{\"outputName\":\"gammaCounts\"}";
        String schema20 = "{\"outputName\":\"neutronCounts\"}";
        String hash10 = ArchiveCatalog.computeSchemaSha256(schema10);
        String hash20 = ArchiveCatalog.computeSchemaSha256(schema20);
        String sidecarJson = "{\"schemas\":[" +
                "{\"dataStreamId\":10,\"json\":" + com.google.gson.JsonParser.parseString("\"" + schema10.replace("\"", "\\\"") + "\"") + "}," +
                "{\"dataStreamId\":20,\"json\":" + com.google.gson.JsonParser.parseString("\"" + schema20.replace("\"", "\\\"") + "\"") + "}" +
                "]}";

        ByteArrayOutputStream gzBuf = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(gzBuf)) {
            gz.write(sidecarJson.getBytes(StandardCharsets.UTF_8));
        }
        byte[] gzBytes = gzBuf.toByteArray();
        Files.write(sidecarAbs, gzBytes);
        String goodSidecarSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(gzBytes));

        // 6A. ensureSchemaBlobsPersisted skips already-persisted hashes and sorts remaining ascending
        MockScript blobScript = new MockScript();
        ArchiveCatalog blobCatalog = new ArchiveCatalog(blobScript.provider(), "obs_schema", 4, configWithRoot(root));
        blobCatalog.recordPersistedSchemaBlobHashes(List.of("bbbb"));
        Map<String, String> toPersist = new LinkedHashMap<>();
        toPersist.put("dddd", "{\"d\":1}");
        toPersist.put("bbbb", "{\"b\":1}");
        toPersist.put("aaaa", "{\"a\":1}");
        toPersist.put("cccc", "{\"c\":1}");
        try (Connection c = blobScript.openConnection()) {
            blobCatalog.ensureSchemaBlobsPersisted(c, toPersist);
        }
        assertEquals(1, blobScript.calls.size());
        List<String> persistedOrder = blobScript.calls.get(0).batches().stream()
                .map(b -> (String) b.get(1)).toList();
        assertEquals(List.of("aaaa", "cccc", "dddd"), persistedOrder);

        // 6B. schemaReference falls back through schema table -> stream_set -> gzipped sidecar, then hits sidecar cache
        UUID genId = UUID.randomUUID();
        AtomicInteger sidecarDbLookups = new AtomicInteger();
        MockScript sidecarScript = new MockScript().onQuery(call -> {
            if (call.sql().contains("o.kind = 'DATASTREAM_SCHEMAS'")) {
                sidecarDbLookups.incrementAndGet();
                return List.<Object[]>of(new Object[]{genId, sidecarRel.toString(), goodSidecarSha});
            }
            return List.of();
        });
        ArchiveCatalog sidecarCatalog = new ArchiveCatalog(sidecarScript.provider(), "obs_sidecar", 4, configWithRoot(root));

        Optional<ArchiveCatalog.SchemaReference> ref10 = sidecarCatalog.schemaReference(genId, 10L);
        assertTrue(ref10.isPresent());
        assertEquals(hash10, ref10.get().schemaSha256());
        assertEquals(schema10, ref10.get().schemaJson());
        assertEquals(1, sidecarDbLookups.get());

        // Second lookup on same generation must hit sidecarSchemasCache (0 additional oscar_archive_object queries)
        Optional<ArchiveCatalog.SchemaReference> ref20 = sidecarCatalog.schemaReference(genId, 20L);
        assertTrue(ref20.isPresent());
        assertEquals(hash20, ref20.get().schemaSha256());
        assertEquals(1, sidecarDbLookups.get());

        // 6C. loadSchemaReferences: alreadyDecodedHashes avoids unnecessary sidecar read,
        // while an unknown missing blob triggers sidecar fallback and still omits schemaJson for known hashes
        UUID genId2 = UUID.randomUUID();
        AtomicInteger batchSidecarReads = new AtomicInteger();
        MockScript batchScript = new MockScript().onQuery(call -> {
            if (call.sql().contains("oscar_archive_stream_set ss")) {
                // Stream 10 has known hash (alreadyDecodedHashes); stream 20 has unknown missing blob -> needs sidecar
                return List.of(
                        new Object[]{genId2, 10L, hash10, null, false},
                        new Object[]{genId2, 20L, hash20, null, false});
            }
            if (call.sql().contains("o.kind = 'DATASTREAM_SCHEMAS'")) {
                batchSidecarReads.incrementAndGet();
                return List.<Object[]>of(new Object[]{genId2, sidecarRel.toString(), goodSidecarSha});
            }
            return List.of();
        });
        ArchiveCatalog batchCatalog = new ArchiveCatalog(batchScript.provider(), "obs_sidecar_batch", 4, configWithRoot(root));
        List<ArchiveCatalog.GenerationStreamSchemaRef> refs = batchCatalog.loadSchemaReferences(
                List.of(genId2), Set.of(10L, 20L), Set.of(hash10));
        assertEquals(1, batchSidecarReads.get());
        Map<Long, ArchiveCatalog.GenerationStreamSchemaRef> byDs = new HashMap<>();
        for (var r : refs) byDs.put(r.dataStreamId(), r);
        assertEquals(2, byDs.size());
        assertEquals(hash10, byDs.get(10L).schemaSha256());
        assertNull("Already-decoded hash must omit schemaJson text transfer", byDs.get(10L).schemaJson());
        assertEquals(hash20, byDs.get(20L).schemaSha256());
        assertEquals(schema20, byDs.get(20L).schemaJson());

        // When every stream_set hash is already decoded, zero sidecar disk/DB lookups occur even if blobExists=false
        UUID genIdKnownOnly = UUID.randomUUID();
        AtomicInteger knownOnlySidecarReads = new AtomicInteger();
        MockScript knownOnlyScript = new MockScript().onQuery(call -> {
            if (call.sql().contains("oscar_archive_stream_set ss")) {
                return List.<Object[]>of(new Object[]{genIdKnownOnly, 10L, hash10, null, false});
            }
            if (call.sql().contains("o.kind = 'DATASTREAM_SCHEMAS'")) {
                knownOnlySidecarReads.incrementAndGet();
                return List.<Object[]>of(new Object[]{genIdKnownOnly, sidecarRel.toString(), goodSidecarSha});
            }
            return List.of();
        });
        ArchiveCatalog knownOnlyCatalog = new ArchiveCatalog(knownOnlyScript.provider(), "obs_sidecar_known", 4, configWithRoot(root));
        List<ArchiveCatalog.GenerationStreamSchemaRef> knownRefs = knownOnlyCatalog.loadSchemaReferences(
                List.of(genIdKnownOnly), Set.of(10L), Set.of(hash10));
        assertEquals(0, knownOnlySidecarReads.get());
        assertEquals(1, knownRefs.size());
        assertNull(knownRefs.get(0).schemaJson());

        // 6D. Corrupted checksum fails loudly
        UUID badGen = UUID.randomUUID();
        MockScript badShaScript = new MockScript().onQuery(call -> {
            if (call.sql().contains("o.kind = 'DATASTREAM_SCHEMAS'"))
                return List.<Object[]>of(new Object[]{badGen, sidecarRel.toString(), "0000deadbeef"});
            return List.of();
        });
        ArchiveCatalog badShaCatalog = new ArchiveCatalog(badShaScript.provider(), "obs_bad_sha", 4, configWithRoot(root));
        IllegalStateException mismatch = assertThrows(IllegalStateException.class,
                () -> badShaCatalog.schemaReference(badGen, 10L));
        assertTrue(mismatch.getMessage().contains("checksum mismatch"));
    }

    // =========================================================================
    // 7. Overlay cursor lifecycle, resource counters, & CQL prefilter pushdown
    // =========================================================================

    @Test
    public void overlayCursorKeysetPaginationPageGrowthLifecycleAndCqlPrefilterPushdown() {
        UUID genId = UUID.randomUUID();
        Instant t1 = Instant.parse("2026-09-08T01:00:00Z");
        Instant t2 = Instant.parse("2026-09-08T02:00:00Z");
        Instant t3 = Instant.parse("2026-09-08T03:00:00Z");
        String schema = "{\"outputName\":\"occupancy\"}";

        MockScript script = new MockScript();
        Deque<List<Object[]>> pages = new ArrayDeque<>();
        // Page 1 (initialPageSize=2): 1 NULL phenomenon_time + 1 non-null t1 -> full page triggers page 2 with size 4
        pages.add(List.of(
                new Object[]{genId, 1L, 10L, null, null, t1, "{\"gammaAlarm\":true}", schema},
                new Object[]{genId, 2L, 10L, 5L, t1, t1, "{\"gammaAlarm\":true}", schema}));
        // Page 2 (pageSize=4): 2 rows -> < 4 marks exhausted
        pages.add(List.of(
                new Object[]{genId, 3L, 10L, 5L, t2, t2, "{\"gammaAlarm\":true}", schema},
                new Object[]{genId, 4L, 10L, null, t3, t3, "{\"gammaAlarm\":false}", schema}));
        // Page for early-close test (initialPageSize=2): full page so cursor stays open until explicit close
        pages.add(List.of(
                new Object[]{genId, 10L, 10L, null, null, t1, "{\"gammaAlarm\":true}", schema},
                new Object[]{genId, 11L, 10L, null, null, t1, "{\"gammaAlarm\":true}", schema}));
        // Page for countMatchingOverlays without CQL
        pages.add(List.<Object[]>of(new Object[]{7L}));
        // Rows for countMatchingOverlays with CQL
        pages.add(List.of(
                new Object[]{"{\"gammaAlarm\":true,\"maxGamma\":120}"},
                new Object[]{"{\"gammaAlarm\":true,\"maxGamma\":10}"},
                new Object[]{"{\"gammaAlarm\":false,\"maxGamma\":200}"}));

        script.onQuery(call -> pages.removeFirst());
        ArchiveCatalog catalog = new ArchiveCatalog(script.provider(), "obs_overlay", 4);

        // Validation guards
        ObsFilter baseFilter = new ObsFilter.Builder().build();
        assertThrows(IllegalArgumentException.class, () ->
                catalog.streamOverlays(4, baseFilter, null, null, 0));
        assertThrows(IllegalArgumentException.class, () ->
                catalog.streamOverlays(4, baseFilter, null, null, 1_001));
        try (Stream<ArchiveCatalog.ArchivedOverlay> empty = catalog.streamOverlays(4, baseFilter, Set.of(), null)) {
            assertEquals(0L, empty.count());
        }
        assertEquals(0, catalog.getOpenOverlayCursorCount());

        // Multi-page stream with NULL+explicit FOIs and CQL prefilter pushdown
        ObsFilter cqlFilter = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder().withRange(t1, t3).build())
                .withCQLFilter("gammaAlarm = true")
                .build();
        List<Long> observedIds;
        try (Stream<ArchiveCatalog.ArchivedOverlay> stream =
                     catalog.streamOverlays(4, cqlFilter, Set.of(10L), Set.of(0L, 5L), 2)) {
            assertEquals(1, catalog.getOpenOverlayCursorCount());
            observedIds = stream.map(o -> o.observation().id()).toList();
        }
        assertEquals(List.of(1L, 2L, 3L, 4L), observedIds);
        assertEquals(0, catalog.getOpenOverlayCursorCount());
        assertEquals(4L, catalog.getOverlayRowsRead());

        // Verify page 1 SQL: FOI null+explicit, CQL prefilter, zero raw JSONB ? operators, LIMIT=2
        RecordedCall page1 = script.calls.get(0);
        assertTrue(page1.sql().contains("AND (overlay_row.foi_id IS NULL OR overlay_row.foi_id=ANY (?::bigint[]))"));
        assertTrue(page1.sql().contains("ORDER BY overlay_row.phenomenon_time ASC NULLS FIRST, overlay_row.observation_id ASC LIMIT ?"));
        assertFalse("Overlay SQL must never use raw ?| or ?& JSONB operators",
                page1.sql().contains("?|") || page1.sql().contains("?&"));
        assertEquals(2, page1.binds().get(page1.binds().size()));

        // Verify page 2 SQL: continuation after non-null t1, doubled page size LIMIT=4
        RecordedCall page2 = script.calls.get(1);
        assertTrue(page2.sql().contains("AND overlay_row.phenomenon_time IS NOT NULL AND (overlay_row.phenomenon_time>? OR (overlay_row.phenomenon_time=? AND overlay_row.observation_id>?))"));
        assertEquals(4, page2.binds().get(page2.binds().size()));

        // Early close decrements openOverlayCursorCount cleanly
        try (Stream<ArchiveCatalog.ArchivedOverlay> stream = catalog.streamOverlays(4, baseFilter, null, null, 2)) {
            assertEquals(1, catalog.getOpenOverlayCursorCount());
            Optional<ArchiveCatalog.ArchivedOverlay> first = stream.findFirst();
            assertTrue(first.isPresent());
            assertEquals(10L, first.get().observation().id());
        }
        assertEquals(0, catalog.getOpenOverlayCursorCount());

        // countMatchingOverlays without CQL vs with CQL (fetchSize=1000 + rollback + autoCommit restored)
        assertEquals(7L, catalog.countMatchingOverlays(baseFilter, Set.of(10L), null));
        assertTrue(script.calls.get(3).sql().startsWith("SELECT count(*)::bigint FROM oscar_obs_overlay"));

        ObsFilter cqlCountFilter = new ObsFilter.Builder()
                .withCQLFilter("gammaAlarm = true AND maxGamma >= 50")
                .build();
        int rollbacksBefore = script.rollbacks.get();
        assertEquals(1L, catalog.countMatchingOverlays(cqlCountFilter, Set.of(10L), null));
        assertEquals(rollbacksBefore + 1, script.rollbacks.get());
        assertTrue(script.autoCommit.get());
        assertTrue(script.fetchSizes.contains(1_000));
    }

    // =========================================================================
    // 8. O(N) backfill keyset cursor state machine across all 3 flags
    // =========================================================================

    @Test
    public void backfillKeysetCursorStateMachineAdvancesMarksFlagsAndClearsAtTail() throws Exception {
        Instant t1 = Instant.parse("2026-09-09T01:00:00Z");
        Instant t2 = Instant.parse("2026-09-09T02:00:00Z");
        Instant t3 = Instant.parse("2026-09-09T03:00:00Z");
        UUID g3 = UUID.fromString("00000000-0000-4000-8000-000000000103");
        UUID g2 = UUID.fromString("00000000-0000-4000-8000-000000000102");
        UUID g1 = UUID.fromString("00000000-0000-4000-8000-000000000101");

        // 8A. SQL upgrade backfill cursor: 2-item scanBatchSize across 3 generations
        MockScript sqlScript = new MockScript();
        Deque<List<Object[]>> sqlQ = new ArrayDeque<>();
        // Batch 1 (maxGenerations=1, scanBatchSize=2):
        //   select unchecked -> [g3@t3, g2@t2] (full slice)
        //   pending check -> both g3 and g2 need upgrade (no inline json)
        //   stops early after g3 because budget=1 -> cursor saved at (t3, g3)
        sqlQ.add(List.of(new Object[]{g3, t3}, new Object[]{g2, t2}));
        sqlQ.add(List.of(new Object[]{g3, false}, new Object[]{g2, false}));
        // Batch 2 (maxGenerations=2, scanBatchSize=2 -> scanLimit=max(2,2)=2):
        //   select unchecked WITH cursor (t3, g3) -> [g2@t2, g1@t1] (size==scanLimit -> advances cursor to (t1, g1))
        //   pending check -> g2 needs upgrade, g1 is already clean -> marks both, totalUpdated=1 < 2 -> loops again!
        //   next loop iteration: select unchecked WITH cursor (t1, g1) -> empty -> clears cursor!
        sqlQ.add(List.of(new Object[]{g2, t2}, new Object[]{g1, t1}));
        sqlQ.add(List.<Object[]>of(new Object[]{g2, false}));
        sqlQ.add(List.of());

        sqlScript.onQuery(call -> sqlQ.removeFirst());
        ArchiveCatalog sqlCatalog = new ArchiveCatalog(sqlScript.provider(), "obs_bf_sql", 4);
        sqlCatalog.setBackfillScanBatchSizeForTesting(2);

        assertFalse(sqlCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE));
        assertEquals(1, sqlCatalog.backfillPendingSchemaUpgradeColumnsBatch(1));
        assertTrue("Stopped-early batch must retain keyset cursor",
                sqlCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE));

        // Second call resumes from keyset cursor (t3, g3), advances to (t1, g1), then clears at empty tail
        assertEquals(1, sqlCatalog.backfillPendingSchemaUpgradeColumnsBatch(2));
        assertFalse("Cursor must clear once tail is reached",
                sqlCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE));
        long cursorQueries = sqlScript.calls.stream()
                .filter(c -> c.sql().contains("AND g.window_end <= ? AND (g.window_end < ? OR g.id > ?)"))
                .count();
        assertEquals("Both resumption slices must seek via keyset cursor", 2L, cursorQueries);
        assertTrue("Flag bitmask update must run with BACKFILL_FLAG_SQL_UPGRADE",
                sqlScript.calls.stream().anyMatch(c ->
                        c.sql().contains("SET summary_backfill_flags = summary_backfill_flags | ?")
                                && Short.valueOf(ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE).equals(c.binds().get(1))));

        // 8B. Generation summary backfill cursor & fast-path flagging + resetBackfillCursors()
        Path root = temporary.newFolder("bf-summary-root").toPath();
        ArchiveGeneration gen3 = makeGen(g3, TieredArchiveConfig.PROFILE_RAW_EVENTS, t2, t3, 10, 21, 30);
        ArchiveGeneration gen2 = makeGen(g2, TieredArchiveConfig.PROFILE_RAW_EVENTS, t1, t2, 10, 11, 20);
        MockScript genScript = new MockScript();
        Deque<List<Object[]>> genQ = new ArrayDeque<>();
        // Batch 1 (maxGenerations=1, scanBatchSize=2):
        //   select unchecked -> [gen3, gen2] (full slice)
        //   needsWork -> [g3, g2] -> stops early after g3 -> cursor active at (t3, g3)
        //   recheck after fastPath -> empty (fastPath completed g3!)
        genQ.add(List.of(generationRow(gen3), generationRow(gen2)));
        genQ.add(List.of(new Object[]{g3}, new Object[]{g2}));
        genQ.add(List.of());
        genScript.onQuery(call -> genQ.removeFirst());
        ArchiveCatalog genCatalog = new ArchiveCatalog(genScript.provider(), "obs_bf_gen", 4, configWithRoot(root));
        genCatalog.setBackfillScanBatchSizeForTesting(2);

        assertEquals(1, genCatalog.backfillGenerationSummariesBatch(root, 1));
        assertTrue(genCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY));
        assertTrue(genScript.calls.stream().anyMatch(c ->
                c.sql().contains("SET summary_backfill_flags = summary_backfill_flags | ?")
                        && Short.valueOf(ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY).equals(c.binds().get(1))));

        // 8C. Extended summary backfill cursor: clean slice marks BACKFILL_FLAG_EXTENDED_SUMMARY and clears at tail
        MockScript extScript = new MockScript();
        Deque<List<Object[]>> extQ = new ArrayDeque<>();
        // select unchecked -> [gen3] (< scanBatchSize=2 -> reached tail)
        // check pending extended cols -> empty (already clean -> flagged and tail cleared)
        extQ.add(List.<Object[]>of(generationRow(gen3)));
        extQ.add(List.of());
        extScript.onQuery(call -> extQ.removeFirst());
        ArchiveCatalog extCatalog = new ArchiveCatalog(extScript.provider(), "obs_bf_ext", 4, configWithRoot(root));
        extCatalog.setBackfillScanBatchSizeForTesting(2);

        assertEquals(0, extCatalog.backfillExtendedSummaryCountersBatch(root, 4));
        assertFalse(extCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_EXTENDED_SUMMARY));
        assertTrue(extScript.calls.stream().anyMatch(c ->
                c.sql().contains("SET summary_backfill_flags = summary_backfill_flags | ?")
                        && Short.valueOf(ArchiveCatalog.BACKFILL_FLAG_EXTENDED_SUMMARY).equals(c.binds().get(1))));

        // resetBackfillCursors() resets active cursors cleanly
        genCatalog.resetBackfillCursors();
        assertFalse(genCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY));
        assertFalse(genCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE));
        assertFalse(genCatalog.hasActiveBackfillCursorForTesting(ArchiveCatalog.BACKFILL_FLAG_EXTENDED_SUMMARY));
    }
}
