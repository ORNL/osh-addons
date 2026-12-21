package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.collect.Range;
import org.geotools.api.filter.Filter;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ArchivedRow;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ClusterStep;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.PinnedGenerations;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Pre-decomposition characterization tests for {@link ParquetArchiveReader}.
 * Locks down SQL/bind parity, cluster slicing, CQL count caching, authorization,
 * generation pinning/invalidation, latest-across-clusters exclusions, and cursor lifecycle.
 */
public class TestParquetArchiveReaderCharacterization {
    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    private record SeedRow(
            long id,
            long dataStreamId,
            Integer foiScope,
            Long foiId,
            Instant phenomenonTime,
            Instant resultTime,
            String resultJson) {
        SeedRow(long id, long dataStreamId, Instant time, String resultJson) {
            this(id, dataStreamId, null, null, time, time, resultJson);
        }
    }

    // -------------------------------------------------------------------------
    // 1. allowedFois SQL/bind parity, outer slice bounds, cqlExactAggregateCountPlan,
    //    OOM/ENOMEM classifiers, and union_by_name=true across mixed V1/V2
    // -------------------------------------------------------------------------

    @Test
    public void allowedFoisSqlBindAndExecutionParityAcrossNullAndExplicitFois() throws Exception {
        Path root = temporary.newFolder("allowed-fois").toPath();
        Instant winStart = Instant.parse("2026-08-01T00:00:00Z");
        Instant winEnd = Instant.parse("2026-08-01T01:00:00Z");

        ArchiveGeneration gen = writeV1Generation(
                root,
                "datasets/observations/date=2026-08-01/profile=RAW_GATED/fois.parquet",
                TieredArchiveConfig.PROFILE_RAW_GATED,
                winStart, winEnd, true, null, null,
                List.of(
                        new SeedRow(1L, 10L, null, null, winStart.plusSeconds(10), winStart.plusSeconds(10),
                                "{\"gammaAlarm\":true,\"comment\":\"high-alarm\"}"),
                        new SeedRow(2L, 10L, 4, 7L, winStart.plusSeconds(20), winStart.plusSeconds(20),
                                "{\"gammaAlarm\":true,\"comment\":\"high-alarm\"}"),
                        new SeedRow(3L, 10L, 4, 8L, winStart.plusSeconds(30), winStart.plusSeconds(30),
                                "{\"gammaAlarm\":true,\"comment\":\"high-alarm\"}"),
                        new SeedRow(4L, 10L, 4, 9L, winStart.plusSeconds(40), winStart.plusSeconds(40),
                                "{\"gammaAlarm\":true,\"comment\":\"high-alarm\"}")));

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter allFilter = new ObsFilter.Builder().build();

        // Check SQL and bind parameter parity via the preserved authorize + queryPlan contract.
        PlanSnapshot onlyNullFoiPlan = reflectQueryPlan(reader, List.of(gen), allFilter, null, Set.of(0L), false, false, Long.MAX_VALUE, false);
        assertTrue(onlyNullFoiPlan.sql().contains(" AND (foi_id IS NULL)"));
        assertFalse(onlyNullFoiPlan.sql().contains("foi_id IN"));
        assertEquals(List.of(), onlyNullFoiPlan.parameters());

        Set<Long> nullAndExplicit = new LinkedHashSet<>(List.of(0L, 7L, 8L));
        PlanSnapshot mixedFoiPlan = reflectQueryPlan(reader, List.of(gen), allFilter, null, nullAndExplicit, false, false, Long.MAX_VALUE, false);
        assertTrue(mixedFoiPlan.sql().contains(" AND (foi_id IS NULL OR foi_id IN (?,?))"));
        assertEquals(Set.of(7L, 8L), new HashSet<>(mixedFoiPlan.parameters()));
        assertEquals(2, mixedFoiPlan.parameters().size());

        Set<Long> explicitOnly = new LinkedHashSet<>(List.of(7L, 8L));
        PlanSnapshot explicitFoiPlan = reflectQueryPlan(reader, List.of(gen), allFilter, null, explicitOnly, false, false, Long.MAX_VALUE, false);
        assertTrue(explicitFoiPlan.sql().contains(" AND foi_id IN (?,?)"));
        assertFalse(explicitFoiPlan.sql().contains("foi_id IS NULL"));
        assertEquals(Set.of(7L, 8L), new HashSet<>(explicitFoiPlan.parameters()));
        assertEquals(2, explicitFoiPlan.parameters().size());

        // Verify end-to-end execution parity across read, count, forEachMetadata, exact CQL count,
        // Java CQL count, and countMatchingIdsCqlByGeneration.
        ObsFilter exactCql = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build();
        ObsFilter javaOnlyCql = new ObsFilter.Builder().withCQLFilter("comment LIKE '%alarm%'").build();
        assertTrue(JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                javaOnlyCql.getCQLFilter(), "result_json", JsonCqlEvaluator.ProjectedColumnMode.NONE).isEmpty());
        Map<UUID, Set<Long>> allTargetIds = Map.of(gen.id(), Set.of(1L, 2L, 3L, 4L));

        assertFoisParity(reader, gen, Set.of(0L), List.of(1L), allFilter, exactCql, javaOnlyCql, allTargetIds);
        assertFoisParity(reader, gen, nullAndExplicit, List.of(1L, 2L, 3L), allFilter, exactCql, javaOnlyCql, allTargetIds);
        assertFoisParity(reader, gen, explicitOnly, List.of(2L, 3L), allFilter, exactCql, javaOnlyCql, allTargetIds);
        assertEquals(0, reader.getOpenCursorCount());
    }

    private void assertFoisParity(
            ParquetArchiveReader reader,
            ArchiveGeneration gen,
            Set<Long> allowedFois,
            List<Long> expectedIds,
            ObsFilter allFilter,
            ObsFilter exactCql,
            ObsFilter javaOnlyCql,
            Map<UUID, Set<Long>> allTargetIds) {
        List<Long> readIds = reader.read(List.of(gen), allFilter, null, allowedFois, Long.MAX_VALUE).stream()
                .map(r -> r.observation().id())
                .toList();
        assertEquals(expectedIds, readIds);
        assertEquals(expectedIds.size(), reader.count(List.of(gen), allFilter, null, allowedFois));

        List<Long> metaIds = new ArrayList<>();
        reader.forEachMetadata(List.of(gen), allFilter, null, allowedFois, Long.MAX_VALUE, r -> metaIds.add(r.id()));
        assertEquals(expectedIds, metaIds);

        assertEquals(expectedIds.size(), reader.countCql(List.of(gen), exactCql, null, allowedFois, Set.of()));
        assertEquals(expectedIds.size(), reader.countCql(List.of(gen), javaOnlyCql, null, allowedFois, Set.of()));
        assertEquals(Long.valueOf(expectedIds.size()),
                reader.countMatchingIdsCqlByGeneration(List.of(gen), allTargetIds, exactCql, null, allowedFois).get(gen.id()));
        assertEquals(Long.valueOf(expectedIds.size()),
                reader.countMatchingIdsCqlByGeneration(List.of(gen), allTargetIds, javaOnlyCql, null, allowedFois).get(gen.id()));
    }

    @Test
    public void outerSliceBoundsHonorIncludeNullPhenomenonTrueAndFalse() throws Exception {
        Path root = temporary.newFolder("outer-slice-bounds").toPath();
        Instant base = Instant.parse("2026-08-02T00:00:00Z");
        ArchiveGeneration gen1 = writeV1Generation(
                root,
                "datasets/observations/date=2026-08-02/profile=RAW_GATED/slice-1.parquet",
                TieredArchiveConfig.PROFILE_RAW_GATED,
                base, base.plusSeconds(120), true, null, null,
                List.of(
                        new SeedRow(1L, 10L, null, null, null, base.plusSeconds(5), "{\"v\":1}"),
                        new SeedRow(2L, 10L, base.plusSeconds(10), "{\"v\":2}"),
                        new SeedRow(3L, 10L, base.plusSeconds(30), "{\"v\":3}"),
                        new SeedRow(4L, 10L, base.plusSeconds(45), "{\"v\":4}"),
                        new SeedRow(5L, 10L, base.plusSeconds(60), "{\"v\":5}"),
                        new SeedRow(6L, 10L, base.plusSeconds(90), "{\"v\":6}")));
        ArchiveGeneration gen2 = writeV1Generation(
                root,
                "datasets/observations/date=2026-08-02/profile=RAW_GATED/slice-2.parquet",
                TieredArchiveConfig.PROFILE_RAW_GATED,
                base.plusSeconds(120), base.plusSeconds(240), true, null, null,
                List.of(
                        new SeedRow(7L, 10L, null, null, null, base.plusSeconds(125), "{\"v\":7}"),
                        new SeedRow(8L, 10L, base.plusSeconds(150), "{\"v\":8}")));

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter filter = new ObsFilter.Builder().build();
        Instant sliceStart = base.plusSeconds(30);
        Instant sliceEnd = base.plusSeconds(60);

        // Single-generation path with includeNullPhenomenon=false: half-open [30s, 60s) -> [3, 4]
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(gen1), filter, null, null, Long.MAX_VALUE, null, Long.MAX_VALUE,
                sliceStart, sliceEnd, false, null)) {
            assertEquals(List.of(3L, 4L), s.map(r -> r.observation().id()).toList());
        }

        // Single-generation path with includeNullPhenomenon=true: NULLS FIRST + [30s, 60s) -> [1, 3, 4]
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(gen1), filter, null, null, Long.MAX_VALUE, null, Long.MAX_VALUE,
                sliceStart, sliceEnd, true, null)) {
            assertEquals(List.of(1L, 3L, 4L), s.map(r -> r.observation().id()).toList());
        }

        // Multi-cluster path: outerIncludeNullPhenomenon applies only on first step (cluster 0 = gen1), not gen2.
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(gen1, gen2), filter, null, null, Long.MAX_VALUE, null, Long.MAX_VALUE,
                sliceStart, sliceEnd, false, null)) {
            assertEquals(List.of(3L, 4L), s.map(r -> r.observation().id()).toList());
        }
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(gen1, gen2), filter, null, null, Long.MAX_VALUE, null, Long.MAX_VALUE,
                sliceStart, sliceEnd, true, null)) {
            assertEquals(List.of(1L, 3L, 4L), s.map(r -> r.observation().id()).toList());
        }
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void cqlExactAggregateCountCoversInlineVsTempTableByDualCountsQuadrants() throws Exception {
        Path root = temporary.newFolder("cql-exact-quadrants").toPath();
        Instant start = Instant.parse("2026-08-03T00:00:00Z");
        Instant end = Instant.parse("2026-08-03T02:00:00Z");

        // 5000 rows: odd IDs (1, 3, ..., 4999) have gammaAlarm=true (2500 matches), even IDs have gammaAlarm=false.
        List<SeedRow> rows = new ArrayList<>(5_000);
        for (long id = 1; id <= 5_000; id++) {
            boolean alarm = (id % 2L) == 1L;
            rows.add(new SeedRow(
                    id, 10L, start.plusSeconds(id),
                    "{\"gammaAlarm\":" + alarm + ",\"neutronAlarm\":false}"));
        }
        ArchiveGeneration gen = writeV2Generation(
                root,
                "datasets/observations/date=2026-08-03/profile=DAILY_EVENTS/quadrants.parquet",
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                start, end, true, true, start.plusSeconds(1), start.plusSeconds(5_000), rows);

        ObsFilter unboundedExact = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build();
        ObsFilter boundedExact = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").withLimit(10_000L).build();

        // Inline exclusions: 6 IDs (3 odd matching: 1, 3, 5; 3 even non-matching: 2, 4, 6)
        Set<Long> inlineExclusions = Set.of(1L, 2L, 3L, 4L, 5L, 6L);
        // Temp-table exclusions: 4200 IDs (> 4096): IDs 1..4200 -> 2100 odd matching excluded -> 400 remaining
        Set<Long> tempExclusions = new HashSet<>(4_200 * 2);
        for (long id = 1; id <= 4_200; id++) {
            tempExclusions.add(id);
        }

        // Quadrant 1: inline exclusions + dualCounts=false (bounded limit path)
        ParquetArchiveReader reader1 = new ParquetArchiveReader(root);
        assertEquals(2_497L, reader1.countCql(List.of(gen), boundedExact, Set.of(10L), null, inlineExclusions));
        assertEquals(1L, reader1.cqlCountDuckDbSessionOpensForTesting());

        // Quadrant 2: inline exclusions + dualCounts=true (unbounded cacheable path)
        ParquetArchiveReader reader2 = new ParquetArchiveReader(root);
        assertEquals(2_497L, reader2.countCql(List.of(gen), unboundedExact, Set.of(10L), null, inlineExclusions));
        assertEquals(1L, reader2.cqlCountDuckDbSessionOpensForTesting());
        // Base count (2500) must also have been cached via dualCounts -> 0 new DuckDB opens!
        assertEquals(2_500L, reader2.countCql(List.of(gen), unboundedExact, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader2.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(1L, reader2.cqlCountCacheHitsForTesting());

        // Quadrant 3: temp-table exclusions (> 4096) + dualCounts=false (bounded limit path)
        ParquetArchiveReader reader3 = new ParquetArchiveReader(root);
        assertEquals(400L, reader3.countCql(List.of(gen), boundedExact, Set.of(10L), null, tempExclusions));
        assertEquals(1L, reader3.cqlCountDuckDbSessionOpensForTesting());

        // Quadrant 4: temp-table exclusions (> 4096) + dualCounts=true (unbounded cacheable path)
        ParquetArchiveReader reader4 = new ParquetArchiveReader(root);
        assertEquals(400L, reader4.countCql(List.of(gen), unboundedExact, Set.of(10L), null, tempExclusions));
        assertEquals(1L, reader4.cqlCountDuckDbSessionOpensForTesting());
        // Base count (2500) must also have been cached via LEFT JOIN dualCounts -> 0 new DuckDB opens!
        assertEquals(2_500L, reader4.countCql(List.of(gen), unboundedExact, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader4.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(1L, reader4.cqlCountCacheHitsForTesting());

        // Exact FALSE/TRUE filter constants
        ObsFilter excludeFilter = new ObsFilter.Builder().withCQLFilter(Filter.EXCLUDE).build();
        ObsFilter includeFilter = new ObsFilter.Builder().withCQLFilter(Filter.INCLUDE).build();
        assertEquals(0L, reader4.countCql(List.of(gen), excludeFilter, Set.of(10L), null, Set.of()));
        assertEquals(5_000L, reader4.countCql(List.of(gen), includeFilter, Set.of(10L), null, Set.of()));
        assertEquals(0, reader4.getOpenCursorCount());
    }

    @Test
    public void duckdbOomAndTransientReadMemoryErrorCauseChainClassifiers() {
        assertFalse(ParquetArchiveReader.isDuckDbOutOfMemoryError(null));
        assertFalse(ParquetArchiveReader.isTransientReadMemoryError(null));
        assertFalse(ParquetArchiveReader.isDuckDbOutOfMemoryError(new RuntimeException((String) null)));
        assertFalse(ParquetArchiveReader.isTransientReadMemoryError(new RuntimeException((String) null)));

        // Direct OOM matches
        assertTrue(ParquetArchiveReader.isDuckDbOutOfMemoryError(
                new SQLException("Out of Memory Error: could not allocate block of size 262144")));
        assertTrue(ParquetArchiveReader.isDuckDbOutOfMemoryError(
                new RuntimeException("FAILED TO ALLOCATE DATA for parquet buffer")));
        assertFalse(ParquetArchiveReader.isDuckDbOutOfMemoryError(
                new SQLException("IO Error: Could not read from file: Cannot allocate memory")));

        // Direct transient ENOMEM matches (requires BOTH 'cannot allocate memory' AND file/io phrase)
        assertTrue(ParquetArchiveReader.isTransientReadMemoryError(
                new SQLException("IO Error: Could not read from file \"foo.parquet\": Cannot allocate memory")));
        assertTrue(ParquetArchiveReader.isTransientReadMemoryError(
                new SQLException("IO Error: cannot allocate memory")));
        assertTrue(ParquetArchiveReader.isTransientReadMemoryError(
                new SQLException("Could not read from file x.parquet (cannot allocate memory)")));
        assertFalse(ParquetArchiveReader.isTransientReadMemoryError(
                new SQLException("Cannot allocate memory")));
        assertFalse(ParquetArchiveReader.isTransientReadMemoryError(
                new SQLException("IO Error: Could not read from file \"foo.parquet\": Permission denied")));

        // Cause-chain depth limit is strictly < 16 (depths 0..15 match, depth 16 does not).
        Throwable oomRoot = new SQLException("Out of Memory Error: buffer pool exhausted");
        Throwable enomemRoot = new SQLException("IO Error: Could not read from file: Cannot allocate memory");
        Throwable oomDepth15 = wrapCauseChain(oomRoot, 15);
        Throwable oomDepth16 = wrapCauseChain(oomRoot, 16);
        Throwable enomemDepth15 = wrapCauseChain(enomemRoot, 15);
        Throwable enomemDepth16 = wrapCauseChain(enomemRoot, 16);

        assertTrue(ParquetArchiveReader.isDuckDbOutOfMemoryError(oomDepth15));
        assertFalse(ParquetArchiveReader.isDuckDbOutOfMemoryError(oomDepth16));
        assertTrue(ParquetArchiveReader.isTransientReadMemoryError(enomemDepth15));
        assertFalse(ParquetArchiveReader.isTransientReadMemoryError(enomemDepth16));
    }

    @Test
    public void unionByNameTrueUnifiesMixedV1AndV2GenerationsAcrossPlansAndQueries() throws Exception {
        Path root = temporary.newFolder("mixed-v1-v2-union").toPath();
        Instant day1Start = Instant.parse("2026-08-04T00:00:00Z");
        Instant day1End = Instant.parse("2026-08-04T01:00:00Z");
        Instant day2Start = Instant.parse("2026-08-04T01:00:00Z");
        Instant day2End = Instant.parse("2026-08-04T02:00:00Z");

        ArchiveGeneration v1Gen = writeV1Generation(
                root,
                "datasets/observations/date=2026-08-04/profile=RAW_GATED/v1.parquet",
                TieredArchiveConfig.PROFILE_RAW_GATED,
                day1Start, day1End, true, null, null,
                List.of(
                        new SeedRow(101L, 10L, day1Start.plusSeconds(10),
                                "{\"gammaAlarm\":true,\"normalizedValue\":\"MSCU1111110\",\"gammaRate\":700}"),
                        new SeedRow(102L, 10L, day1Start.plusSeconds(20),
                                "{\"gammaAlarm\":false,\"gammaRate\":50}")));

        ArchiveGeneration v2Gen = writeV2Generation(
                root,
                "datasets/observations/date=2026-08-04/profile=DAILY_EVENTS/v2.parquet",
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                day2Start, day2End, true, true, null, null,
                List.of(
                        new SeedRow(201L, 10L, day2Start.plusSeconds(10),
                                "{\"gammaAlarm\":true,\"normalizedValue\":\"MSCU1111110\",\"gammaRate\":800}"),
                        new SeedRow(202L, 10L, day2Start.plusSeconds(20),
                                "{\"gammaAlarm\":false,\"gammaRate\":60}")));

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        List<ArchiveGeneration> mixed = List.of(v1Gen, v2Gen);
        ObsFilter allFilter = new ObsFilter.Builder().build();

        PlanSnapshot plan = reflectQueryPlan(reader, mixed, allFilter, null, null, true, false, Long.MAX_VALUE, true);
        assertTrue("Mixed V1/V2 plan must enable union_by_name=true: " + plan.sql(),
                plan.sql().contains("union_by_name=true"));

        assertEquals(List.of(101L, 102L, 201L, 202L),
                reader.read(mixed, allFilter, null, null, Long.MAX_VALUE).stream()
                        .map(r -> r.observation().id()).toList());
        assertEquals(4L, reader.count(mixed, allFilter, null, null));

        ObsFilter exactCql = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build();
        assertEquals(List.of(101L, 201L),
                reader.read(mixed, exactCql, null, null, Long.MAX_VALUE).stream()
                        .map(r -> r.observation().id()).toList());
        assertEquals(2L, reader.countCql(mixed, exactCql, null, null, Set.of()));

        ObsFilter javaCql = new ObsFilter.Builder().withCQLFilter("gammaRate > 500").build();
        assertEquals(2L, reader.countCql(mixed, javaCql, null, null, Set.of()));

        // Legacy null maxResultTime inspection over mixed V1/V2 uses union_by_name=true too.
        List<ArchiveGeneration> newer = reader.generationsPotentiallyNewerThanResultTime(
                mixed, day2Start.plusSeconds(5));
        assertEquals(List.of(v2Gen), newer);
        assertEquals(0, reader.getOpenCursorCount());
    }

    // -------------------------------------------------------------------------
    // 2. sliceWideCluster, phenomenonTime pruning, resolveProjectedColumnMode,
    //    resolveOperationName override boundaries
    // -------------------------------------------------------------------------

    @Test
    public void sliceWideClusterSqlBoundedTopNGuardVsUnboundedAndJavaOnlyCqlSplitting() {
        Instant start = Instant.parse("2026-10-01T00:00:00Z");
        Instant end = Instant.parse("2026-10-06T00:00:00Z"); // 5 days
        List<ArchiveGeneration> wideHomogeneous = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            wideHomogeneous.add(syntheticGen(
                    TieredArchiveConfig.PROFILE_MONTHLY_EVENTS, start, end, 100L, i * 100L + 1, (i + 1) * 100L, true));
        }

        ObsFilter noCql = new ObsFilter.Builder().build();
        ObsFilter exactCql = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build();
        ObsFilter javaOnlyCql = new ObsFilter.Builder().withCQLFilter("comment LIKE '%alarm%'").build();
        assertTrue(JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                javaOnlyCql.getCQLFilter(), "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS).isEmpty());

        // Bounded callerHintLimit <= 1024 with no CQL -> sqlBoundedTopN=true -> single unsliced step
        List<ClusterStep> boundedNoCql = ParquetArchiveReader.sliceWideCluster(wideHomogeneous, noCql, false, 1_024L);
        assertEquals(1, boundedNoCql.size());
        assertNull(boundedNoCql.get(0).sliceStartInclusive());
        assertNull(boundedNoCql.get(0).sliceEndExclusive());
        assertEquals(20, boundedNoCql.get(0).generations().size());

        // Bounded callerHintLimit <= 1024 with exact DuckDB CQL -> sqlBoundedTopN=true -> single unsliced step
        List<ClusterStep> boundedExactCql = ParquetArchiveReader.sliceWideCluster(wideHomogeneous, exactCql, false, 100L);
        assertEquals(1, boundedExactCql.size());
        assertNull(boundedExactCql.get(0).sliceStartInclusive());

        // callerHintLimit = 1025 (> 1024) -> sqlBoundedTopN=false -> split into 5 daily steps
        List<ClusterStep> aboveTopNBoundary = ParquetArchiveReader.sliceWideCluster(wideHomogeneous, noCql, false, 1_025L);
        assertEquals(5, aboveTopNBoundary.size());
        assertTrue(aboveTopNBoundary.get(0).includeNullPhenomenon());
        for (int i = 1; i < aboveTopNBoundary.size(); i++) {
            assertFalse(aboveTopNBoundary.get(i).includeNullPhenomenon());
        }

        // Unbounded callerHintLimit -> split into 5 daily steps
        List<ClusterStep> unbounded = ParquetArchiveReader.sliceWideCluster(wideHomogeneous, noCql, false, Long.MAX_VALUE);
        assertEquals(5, unbounded.size());

        // Bounded callerHintLimit=20 with Java-only CQL -> sqlBoundedTopN=false -> split into 5 daily steps
        List<ClusterStep> boundedJavaCql = ParquetArchiveReader.sliceWideCluster(wideHomogeneous, javaOnlyCql, true, 20L);
        assertEquals(5, boundedJavaCql.size());
        assertEquals(Instant.parse("2026-10-05T00:00:00Z"), boundedJavaCql.get(0).sliceStartInclusive());
        assertEquals(Instant.parse("2026-10-06T00:00:00Z"), boundedJavaCql.get(0).sliceEndExclusive());
        assertTrue(boundedJavaCql.get(0).includeNullPhenomenon());
        assertFalse(boundedJavaCql.get(1).includeNullPhenomenon());
    }

    @Test
    public void sliceWideClusterPrunesDisjointSlicesAndRespectsPhenomenonTimeUpperBoundType() {
        Instant base = Instant.parse("2026-10-01T00:00:00Z");
        Instant end = Instant.parse("2026-10-07T00:00:00Z"); // 6 days
        List<ArchiveGeneration> wide = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            wide.add(syntheticGen(
                    TieredArchiveConfig.PROFILE_RAW_GATED, base, end, 10L, i * 10L + 1, (i + 1) * 10L, true));
        }

        // Closed upper bound [Oct 3 00:00, Oct 5 00:00] includes slice [Oct 5, Oct 6) because sliceStart == max is allowed!
        ObsFilter closedUpper = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(Range.closed(
                                Instant.parse("2026-10-03T00:00:00Z"),
                                Instant.parse("2026-10-05T00:00:00Z")))
                        .build())
                .build();
        List<ClusterStep> closedSteps = ParquetArchiveReader.sliceWideCluster(wide, closedUpper, false, Long.MAX_VALUE);
        assertEquals(3, closedSteps.size());
        assertEquals(Instant.parse("2026-10-03T00:00:00Z"), closedSteps.get(0).sliceStartInclusive());
        assertEquals(Instant.parse("2026-10-05T00:00:00Z"), closedSteps.get(2).sliceStartInclusive());
        for (ClusterStep step : closedSteps) {
            assertFalse("phenomenonTime filter suppresses includeNullPhenomenon", step.includeNullPhenomenon());
        }

        // Open upper bound [Oct 3 00:00, Oct 5 00:00) excludes slice [Oct 5, Oct 6)!
        ObsFilter openUpper = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(Range.closedOpen(
                                Instant.parse("2026-10-03T00:00:00Z"),
                                Instant.parse("2026-10-05T00:00:00Z")))
                        .build())
                .build();
        List<ClusterStep> openSteps = ParquetArchiveReader.sliceWideCluster(wide, openUpper, false, Long.MAX_VALUE);
        assertEquals(2, openSteps.size());
        assertEquals(Instant.parse("2026-10-03T00:00:00Z"), openSteps.get(0).sliceStartInclusive());
        assertEquals(Instant.parse("2026-10-04T00:00:00Z"), openSteps.get(1).sliceStartInclusive());

        // Completely disjoint temporal filter -> empty step list
        ObsFilter disjoint = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(Range.closed(
                                Instant.parse("2026-11-01T00:00:00Z"),
                                Instant.parse("2026-11-02T00:00:00Z")))
                        .build())
                .build();
        assertTrue(ParquetArchiveReader.sliceWideCluster(wide, disjoint, false, Long.MAX_VALUE).isEmpty());
    }

    @Test
    public void resolveProjectedColumnModeAndOperationNameOverrideBoundaries() {
        Instant t0 = Instant.parse("2026-10-01T00:00:00Z");
        Instant t1 = Instant.parse("2026-10-01T01:00:00Z");
        ArchiveGeneration rawEvents = syntheticGen(TieredArchiveConfig.PROFILE_RAW_EVENTS, t0, t1, 1, 1, 1, true);
        ArchiveGeneration dailyEvents = syntheticGen(TieredArchiveConfig.PROFILE_DAILY_EVENTS, t0, t1, 1, 2, 2, true);
        ArchiveGeneration monthlyEvents = syntheticGen(TieredArchiveConfig.PROFILE_MONTHLY_EVENTS, t0, t1, 1, 3, 3, true);
        ArchiveGeneration rawGated = syntheticGen(TieredArchiveConfig.PROFILE_RAW_GATED, t0, t1, 1, 4, 4, true);
        ArchiveGeneration rawTelemetry = syntheticGen(TieredArchiveConfig.PROFILE_RAW_TELEMETRY, t0, t1, 1, 5, 5, true);

        assertEquals(JsonCqlEvaluator.ProjectedColumnMode.NONE,
                ParquetArchiveReader.resolveProjectedColumnMode(null));
        assertEquals(JsonCqlEvaluator.ProjectedColumnMode.NONE,
                ParquetArchiveReader.resolveProjectedColumnMode(List.of()));
        assertEquals(JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS,
                ParquetArchiveReader.resolveProjectedColumnMode(List.of(rawEvents, dailyEvents, monthlyEvents)));
        assertEquals(JsonCqlEvaluator.ProjectedColumnMode.MIXED_UNION_BY_NAME,
                ParquetArchiveReader.resolveProjectedColumnMode(List.of(dailyEvents, rawGated)));
        assertEquals(JsonCqlEvaluator.ProjectedColumnMode.NONE,
                ParquetArchiveReader.resolveProjectedColumnMode(List.of(rawGated, rawTelemetry)));

        // resolveOperationName override boundaries
        ObsFilter coldFilter = new ObsFilter.Builder().build();
        ObsFilter pointFilter = new ObsFilter.Builder().withInternalIDs(BigId.fromLong(4, 1L)).build();
        ObsFilter pointWithCqlFilter = new ObsFilter.Builder()
                .withInternalIDs(BigId.fromLong(4, 1L))
                .withCQLFilter("gammaAlarm = true")
                .build();

        List<ArchiveGeneration> ninetySixRawTel = Collections.nCopies(
                ParquetArchiveReader.WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD, rawTelemetry);
        List<ArchiveGeneration> ninetySevenRawTel = Collections.nCopies(
                ParquetArchiveReader.WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD + 1, rawTelemetry);

        // Override applies ONLY when base is "cold-query"
        assertEquals("cold-query", ParquetArchiveReader.resolveOperationName(coldFilter, ninetySixRawTel, null));
        assertEquals("custom-op", ParquetArchiveReader.resolveOperationName(coldFilter, ninetySixRawTel, "custom-op"));
        assertEquals("cold-telemetry-wide-query",
                ParquetArchiveReader.resolveOperationName(coldFilter, ninetySevenRawTel, "custom-op"));
        assertEquals("point-query",
                ParquetArchiveReader.resolveOperationName(pointFilter, ninetySevenRawTel, "custom-op"));
        assertEquals("custom-op",
                ParquetArchiveReader.resolveOperationName(pointWithCqlFilter, ninetySixRawTel, "custom-op"));

        // CQL count operation classification boundaries
        assertEquals("cold-count", ParquetArchiveReader.cqlCountOperationName(4));
        assertEquals("cold-cql-count", ParquetArchiveReader.cqlCountOperationName(5));
        assertEquals("cold-count", ParquetArchiveReader.cqlIdCountOperationName(4, 64));
        assertEquals("cold-cql-id-count", ParquetArchiveReader.cqlIdCountOperationName(4, 65));
        assertEquals("cold-cql-id-count", ParquetArchiveReader.cqlIdCountOperationName(5, 1));
    }

    // -------------------------------------------------------------------------
    // 3. CQL count cache eligibility, excludedIdsByGeneration vs flat excludedIds,
    //    wide-slice zero-match safety, sparse base-reuse cutoff
    // -------------------------------------------------------------------------

    @Test
    public void cqlCountCacheEligibilityEnforcesParityOverlapAndResultTimeBounds() throws Exception {
        Path root = temporary.newFolder("cql-cache-eligibility").toPath();
        Instant start = Instant.parse("2026-08-05T00:00:00Z");
        Instant end = Instant.parse("2026-08-05T01:00:00Z");
        List<SeedRow> rows = List.of(
                new SeedRow(1L, 10L, start.plusSeconds(60), "{\"gammaAlarm\":true}"),
                new SeedRow(2L, 10L, start.plusSeconds(120), "{\"gammaAlarm\":false}"));

        ArchiveGeneration unverified = writeV1Generation(
                root, "unverified.parquet", TieredArchiveConfig.PROFILE_RAW_GATED,
                start, end, false, start.plusSeconds(60), start.plusSeconds(120), rows);
        ArchiveGeneration verifiedNoResBounds = writeV1Generation(
                root, "verified-no-res.parquet", TieredArchiveConfig.PROFILE_RAW_GATED,
                start, end, true, null, null, rows);
        ArchiveGeneration verifiedWithResBounds = writeV1Generation(
                root, "verified-with-res.parquet", TieredArchiveConfig.PROFILE_RAW_GATED,
                start, end, true, start.plusSeconds(60), start.plusSeconds(120), rows);

        ObsFilter plainCql = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build();

        // 1) parityVerified=false -> never cached (each call opens DuckDB)
        ParquetArchiveReader reader1 = new ParquetArchiveReader(root);
        assertEquals(1L, reader1.countCql(List.of(unverified), plainCql, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader1.countCql(List.of(unverified), plainCql, Set.of(10L), null, Set.of()));
        assertEquals(2L, reader1.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(0L, reader1.cqlCountCacheHitsForTesting());

        // 2) Partial phenomenonTime overlap -> NOT eligible (opens twice); full containment -> eligible (cached)
        ObsFilter partialPhen = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(Range.closed(start.plusSeconds(30), end)).build())
                .withCQLFilter("gammaAlarm = true").build();
        ObsFilter openLowerSameStart = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(Range.openClosed(start, end)).build())
                .withCQLFilter("gammaAlarm = true").build();
        ObsFilter fullPhen = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(Range.closed(start, end)).build())
                .withCQLFilter("gammaAlarm = true").build();

        ParquetArchiveReader reader2 = new ParquetArchiveReader(root);
        assertEquals(1L, reader2.countCql(List.of(verifiedNoResBounds), partialPhen, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader2.countCql(List.of(verifiedNoResBounds), partialPhen, Set.of(10L), null, Set.of()));
        assertEquals(2L, reader2.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(0L, reader2.cqlCountCacheHitsForTesting());

        assertEquals(1L, reader2.countCql(List.of(verifiedNoResBounds), openLowerSameStart, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader2.countCql(List.of(verifiedNoResBounds), openLowerSameStart, Set.of(10L), null, Set.of()));
        assertEquals(4L, reader2.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(0L, reader2.cqlCountCacheHitsForTesting());

        assertEquals(1L, reader2.countCql(List.of(verifiedNoResBounds), fullPhen, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader2.countCql(List.of(verifiedNoResBounds), fullPhen, Set.of(10L), null, Set.of()));
        assertEquals(5L, reader2.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(1L, reader2.cqlCountCacheHitsForTesting());

        // 3) resultTime filter: null min/max resultTime bounds -> NOT eligible; populated contained bounds -> eligible
        ObsFilter resFilter = new ObsFilter.Builder()
                .withResultTime(new TemporalFilter.Builder()
                        .withRange(Range.closed(start, end)).build())
                .withCQLFilter("gammaAlarm = true").build();
        ObsFilter openUpperResAtMax = new ObsFilter.Builder()
                .withResultTime(new TemporalFilter.Builder()
                        .withRange(Range.closedOpen(start, start.plusSeconds(120))).build())
                .withCQLFilter("gammaAlarm = true").build();

        ParquetArchiveReader reader3 = new ParquetArchiveReader(root);
        assertEquals(1L, reader3.countCql(List.of(verifiedNoResBounds), resFilter, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader3.countCql(List.of(verifiedNoResBounds), resFilter, Set.of(10L), null, Set.of()));
        assertEquals(2L, reader3.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(0L, reader3.cqlCountCacheHitsForTesting());

        // Open upper bound where maxResultTime == max -> NOT eligible
        assertEquals(1L, reader3.countCql(List.of(verifiedWithResBounds), openUpperResAtMax, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader3.countCql(List.of(verifiedWithResBounds), openUpperResAtMax, Set.of(10L), null, Set.of()));
        assertEquals(4L, reader3.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(0L, reader3.cqlCountCacheHitsForTesting());

        // Closed contained resultTime bounds with non-null min/max -> eligible!
        assertEquals(1L, reader3.countCql(List.of(verifiedWithResBounds), resFilter, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader3.countCql(List.of(verifiedWithResBounds), resFilter, Set.of(10L), null, Set.of()));
        assertEquals(5L, reader3.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(1L, reader3.cqlCountCacheHitsForTesting());
    }

    @Test
    public void excludedIdsByGenerationMatchesFlatExcludedIdsAndCachesIndependently() throws Exception {
        Path root = temporary.newFolder("excluded-by-gen").toPath();
        Instant t0 = Instant.parse("2026-08-06T00:00:00Z");
        Instant t1 = Instant.parse("2026-08-06T01:00:00Z");
        Instant t2 = Instant.parse("2026-08-06T02:00:00Z");

        ArchiveGeneration gen1 = writeV1Generation(
                root, "g1.parquet", TieredArchiveConfig.PROFILE_RAW_GATED, t0, t1, true, t0, t1,
                List.of(
                        new SeedRow(10L, 10L, t0.plusSeconds(10), "{\"gammaAlarm\":true}"),
                        new SeedRow(11L, 10L, t0.plusSeconds(20), "{\"gammaAlarm\":true}"),
                        new SeedRow(12L, 10L, t0.plusSeconds(30), "{\"gammaAlarm\":false}")));
        ArchiveGeneration gen2 = writeV1Generation(
                root, "g2.parquet", TieredArchiveConfig.PROFILE_RAW_GATED, t1, t2, true, t1, t2,
                List.of(
                        new SeedRow(20L, 10L, t1.plusSeconds(10), "{\"gammaAlarm\":true}"),
                        new SeedRow(21L, 10L, t1.plusSeconds(20), "{\"gammaAlarm\":true}")));

        ObsFilter cql = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build();
        List<ArchiveGeneration> gens = List.of(gen1, gen2);
        Map<UUID, Set<Long>> byGen = Map.of(gen1.id(), Set.of(10L), gen2.id(), Set.of(21L));
        Set<Long> flat = Set.of(10L, 21L);

        ParquetArchiveReader readerByGen = new ParquetArchiveReader(root);
        assertEquals(2L, readerByGen.countCql(gens, cql, Set.of(10L), null, null, byGen, null));
        assertEquals(1L, readerByGen.cqlCountDuckDbSessionOpensForTesting());
        // Repeat with identical excludedIdsByGeneration hits exact cache for both generations
        assertEquals(2L, readerByGen.countCql(gens, cql, Set.of(10L), null, null, byGen, null));
        assertEquals(1L, readerByGen.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(2L, readerByGen.cqlCountCacheHitsForTesting());

        // Equivalent flat excludedIds yields identical count and cache behavior
        ParquetArchiveReader readerFlat = new ParquetArchiveReader(root);
        assertEquals(2L, readerFlat.countCql(gens, cql, Set.of(10L), null, flat, null, null));
        assertEquals(2L, readerFlat.countCql(gens, cql, Set.of(10L), null, flat, null, null));
        assertEquals(1L, readerFlat.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(2L, readerFlat.cqlCountCacheHitsForTesting());
    }

    @Test
    public void wideSliceZeroMatchDoesNotCacheZeroForStraddlingGeneration() throws Exception {
        Path root = temporary.newFolder("wide-slice-zero-safety").toPath();
        Instant day1 = Instant.parse("2026-08-10T00:00:00Z");
        Instant day2 = Instant.parse("2026-08-11T00:00:00Z");
        Instant day3 = Instant.parse("2026-08-12T00:00:00Z");

        List<ArchiveGeneration> cluster = new ArrayList<>();
        // Straddling generation [day1, day3): has NO matching row on day1, ONLY 1 matching row on day2!
        ArchiveGeneration straddler = writeV1Generation(
                root, "straddler.parquet", TieredArchiveConfig.PROFILE_RAW_GATED, day1, day3, true, day1, day3,
                List.of(
                        new SeedRow(1L, 10L, day1.plusSeconds(60), "{\"comment\":\"normal\"}"),
                        new SeedRow(2L, 10L, day2.plusSeconds(60), "{\"comment\":\"day2-alarm\"}")));
        cluster.add(straddler);

        // 16 additional generations fully contained in [day1, day2) with 0 matching rows
        // (total active on day1 = 17 > MAX_CLUSTER_STEP_FILES=16, triggering daily slicing!).
        List<ArchiveGeneration> day1OnlyGens = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            ArchiveGeneration g = writeV1Generation(
                    root, "day1-" + i + ".parquet", TieredArchiveConfig.PROFILE_RAW_GATED,
                    day1, day2, true, day1, day2,
                    List.of(new SeedRow(100L + i, 10L, day1.plusSeconds(120 + i), "{\"comment\":\"normal\"}")));
            day1OnlyGens.add(g);
            cluster.add(g);
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter javaOnlyCql = new ObsFilter.Builder().withCQLFilter("comment LIKE '%alarm%'").build();
        assertTrue(JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                javaOnlyCql.getCQLFilter(), "result_json", JsonCqlEvaluator.ProjectedColumnMode.NONE).isEmpty());

        // Unbounded stream slices [day1, day2) then [day2, day3).
        // Step 1 scans day1 and sees 0 matches in straddler — MUST NOT cache 0L for straddler!
        try (Stream<ArchivedRow> s = reader.stream(cluster, javaOnlyCql, Set.of(10L), null, Long.MAX_VALUE)) {
            List<Long> matched = s.map(r -> r.observation().id()).toList();
            assertEquals("Straddling generation must still yield its day2 match in step 2",
                    List.of(2L), matched);
        }

        // Subsequent countCql on straddler alone MUST return 1L (proving 0L was NOT falsely cached).
        assertEquals(1L, reader.countCql(List.of(straddler), javaOnlyCql, Set.of(10L), null, Set.of()));

        // By contrast, day1OnlyGens were fully contained in [day1, day2) and had 0 matches ->
        // they WERE safely cached as 0L, so countCql over them opens 0 new DuckDB sessions!
        long opensBefore = reader.cqlCountDuckDbSessionOpensForTesting();
        assertEquals(0L, reader.countCql(day1OnlyGens, javaOnlyCql, Set.of(10L), null, Set.of()));
        assertEquals("Contained zero-match generations should hit the 0L cache populated during stream",
                opensBefore, reader.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(16L, reader.cqlCountCacheHitsForTesting());
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void cqlCountSparseBaseReuseCutoffAt2000Exclusions() throws Exception {
        Path root = temporary.newFolder("sparse-base-reuse-cutoff").toPath();
        Instant start = Instant.parse("2026-08-15T00:00:00Z");
        Instant end = Instant.parse("2026-08-15T01:00:00Z");

        // rowCount = 10 -> sparseLimit = Math.max(2_000L, 10 / 2) = 2_000L.
        List<SeedRow> rows = new ArrayList<>();
        for (long id = 1; id <= 10; id++) {
            rows.add(new SeedRow(id, 10L, start.plusSeconds(id), "{\"gammaAlarm\":true}"));
        }
        ArchiveGeneration gen = writeV2Generation(
                root, "sparse.parquet", TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                start, end, true, true, start.plusSeconds(1), start.plusSeconds(10), rows);

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter cql = new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build();

        // Warm base cache (0 exclusions): 1 DuckDB open, 1 scanned generation.
        assertEquals(10L, reader.countCql(List.of(gen), cql, Set.of(10L), null, Set.of()));
        assertEquals(1L, reader.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(1L, reader.cqlCountScannedGenerationsForTesting());
        assertEquals(0L, reader.cqlCountBaseReuseHitsForTesting());

        // Exactly 2,000 excluded IDs (ids 1..2000 -> excludes 1..10? let's exclude 1,2 + 10001..11998 so 2 real matches excluded -> net 8)
        Set<Long> atCutoff = new HashSet<>(2_000 * 2);
        atCutoff.add(1L);
        atCutoff.add(2L);
        for (long id = 10_001L; id < 10_001L + 1_998L; id++) {
            atCutoff.add(id);
        }
        assertEquals(2_000, atCutoff.size());

        // Use excludedIdsByGeneration so all 2,000 IDs are attributed directly to `gen`.
        assertEquals(8L, reader.countCql(List.of(gen), cql, Set.of(10L), null, null, Map.of(gen.id(), atCutoff), null));
        assertEquals("At sparse cutoff (2000), must reuse cached base count",
                1L, reader.cqlCountBaseReuseHitsForTesting());
        assertEquals("Base reuse must not trigger a full-generation DuckDB count open",
                1L, reader.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(1L, reader.cqlCountScannedGenerationsForTesting());

        // 2,001 excluded IDs (> sparseLimit=2000) -> exceeds cutoff, falls back to full generation scan!
        Set<Long> aboveCutoff = new HashSet<>(atCutoff);
        aboveCutoff.add(3L);
        assertEquals(2_001, aboveCutoff.size());

        assertEquals(7L, reader.countCql(List.of(gen), cql, Set.of(10L), null, null, Map.of(gen.id(), aboveCutoff), null));
        assertEquals("Above sparse cutoff (2001), must NOT reuse base count",
                1L, reader.cqlCountBaseReuseHitsForTesting());
        assertEquals("Above sparse cutoff (2001), must open a full-generation DuckDB count session",
                2L, reader.cqlCountDuckDbSessionOpensForTesting());
        assertEquals(2L, reader.cqlCountScannedGenerationsForTesting());
    }

    // -------------------------------------------------------------------------
    // 4. pinGenerations, invalidateGenerations, authorize path validation,
    //    isVolatileMemoryFileSystemType
    // -------------------------------------------------------------------------

    @Test
    public void pinGenerationsDeduplicatesRefCountsAndClosesIdempotently() throws Exception {
        Path root = temporary.newFolder("pin-lifecycle").toPath();
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        UUID unknown = UUID.randomUUID();

        // Empty / null pins are no-ops
        try (PinnedGenerations pNull = reader.pinGenerations(null);
             PinnedGenerations pEmpty = reader.pinGenerations(List.of())) {
            assertFalse(reader.hasActivePins(List.of(id1)));
            assertFalse(reader.hasActivePins(null));
            assertFalse(reader.hasActivePins(List.of()));
            assertEquals(0, reader.activePinCount(null));
        }

        // Deduplicates duplicate UUIDs and ignores nulls in a single pin call
        PinnedGenerations p1 = reader.pinGenerations(Arrays.asList(id1, null, id1, id2));
        assertEquals(1, reader.activePinCount(id1));
        assertEquals(1, reader.activePinCount(id2));
        assertTrue(reader.hasActivePins(List.of(unknown, id2)));

        PinnedGenerations p2 = reader.pinGenerations(List.of(id1));
        assertEquals(2, reader.activePinCount(id1));
        assertEquals(1, reader.activePinCount(id2));

        // Closing p1 twice is idempotent
        p1.close();
        assertEquals(1, reader.activePinCount(id1));
        assertEquals(0, reader.activePinCount(id2));
        p1.close();
        assertEquals(1, reader.activePinCount(id1));
        assertEquals(0, reader.activePinCount(id2));

        // Closing p2 drops id1 to 0
        p2.close();
        assertEquals(0, reader.activePinCount(id1));
        assertFalse(reader.hasActivePins(List.of(id1, id2)));

        // Direct unpinGenerations on already-unpinned / null / duplicate IDs never goes negative
        reader.unpinGenerations(null);
        reader.unpinGenerations(Arrays.asList(id1, id1, null, unknown));
        assertEquals(0, reader.activePinCount(id1));
    }

    @Test
    public void invalidateGenerationsClearsVerificationMaxResultTimeAndLocalStageCaches() throws Exception {
        Path root = temporary.newFolder("invalidate-caches").toPath();
        Path cacheDir = temporary.newFolder("invalidate-local-cache").toPath();
        Instant start = Instant.parse("2026-08-20T00:00:00Z");
        Instant end = Instant.parse("2026-08-20T01:00:00Z");

        ArchiveGeneration gen = writeV1Generation(
                root, "inv.parquet", TieredArchiveConfig.PROFILE_RAW_GATED,
                start, end, true, null, null,
                List.of(new SeedRow(1L, 10L, start.plusSeconds(10), "{\"v\":1}")));

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        reader.setLocalStageCacheForTesting(cacheDir, 64L * 1024L * 1024L);

        // Populate verifiedObjectsCache, localStageCache, and maxResultTimeCache
        assertEquals(1, reader.read(gen, new ObsFilter.Builder().build(), null, null).size());
        assertEquals(List.of(gen), reader.generationsPotentiallyNewerThanResultTime(List.of(gen), start));
        assertEquals(Optional.of(start.plusSeconds(10)), reader.cachedMaxResultTime(gen));
        assertTrue(reader.localStageCacheTrackedBytesForTesting() > 0L);

        // Invalidate
        reader.invalidateGenerations(List.of(gen.objectPath()), List.of(gen.sha256()));

        assertEquals(Optional.empty(), reader.cachedMaxResultTime(gen));
        assertEquals(0L, reader.localStageCacheTrackedBytesForTesting());

        // Next read must re-stat the cold root and re-copy into local cache
        reader.resetAuthorizeColdStatCountForTesting();
        long copiesBefore = reader.localStageCacheCopyCountForTesting();
        assertEquals(1, reader.read(gen, new ObsFilter.Builder().build(), null, null).size());
        assertTrue(reader.authorizeColdStatCountForTesting() > 0L);
        assertTrue(reader.localStageCacheCopyCountForTesting() > copiesBefore);
    }

    @Test
    public void authorizeRejectsDuplicatePathsTraversalAndAbsolutePaths() throws Exception {
        Path root = temporary.newFolder("authorize-rejects").toPath();
        Instant start = Instant.parse("2026-08-21T00:00:00Z");
        Instant end = Instant.parse("2026-08-21T01:00:00Z");
        ArchiveGeneration valid = writeV1Generation(
                root, "valid.parquet", TieredArchiveConfig.PROFILE_RAW_GATED,
                start, end, true, null, null,
                List.of(new SeedRow(1L, 10L, start.plusSeconds(5), "{\"v\":1}")));
        ArchiveGeneration differentIdSamePath = new ArchiveGeneration(
                UUID.randomUUID(), valid.profile(), valid.start(), valid.end(),
                valid.objectPath(), valid.sha256(), valid.rowCount(),
                valid.minimumId(), valid.maximumId(), valid.state(), valid.parityVerified());

        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        // Duplicate path with distinct generation UUIDs -> rejected
        IllegalStateException dupErr = assertThrows(IllegalStateException.class,
                () -> invokeAuthorize(reader, List.of(valid, differentIdSamePath)));
        assertTrue(dupErr.getMessage().contains("Multiple archive generations reference the same object"));

        // Same generation UUID listed twice -> accepted (idempotent)
        assertNotNull(invokeAuthorize(reader, List.of(valid, valid)));

        // '..' path traversal -> rejected
        ArchiveGeneration traversal = new ArchiveGeneration(
                UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_GATED, start, end,
                Path.of("../outside.parquet"), valid.sha256(), 1, 1, 1, "ACTIVE", true);
        IllegalStateException travErr = assertThrows(IllegalStateException.class,
                () -> invokeAuthorize(reader, List.of(traversal)));
        assertTrue(travErr.getMessage().contains("escapes configured root"));

        // Absolute path -> rejected
        ArchiveGeneration absolute = new ArchiveGeneration(
                UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_GATED, start, end,
                root.resolve("valid.parquet").toAbsolutePath(), valid.sha256(), 1, 1, 1, "ACTIVE", true);
        IllegalStateException absErr = assertThrows(IllegalStateException.class,
                () -> invokeAuthorize(reader, List.of(absolute)));
        assertTrue(absErr.getMessage().contains("non-portable absolute object path"));

        // Root-only relative path "." -> rejected
        ArchiveGeneration dotPath = new ArchiveGeneration(
                UUID.randomUUID(), TieredArchiveConfig.PROFILE_RAW_GATED, start, end,
                Path.of("."), valid.sha256(), 1, 1, 1, "ACTIVE", true);
        IllegalStateException dotErr = assertThrows(IllegalStateException.class,
                () -> invokeAuthorize(reader, List.of(dotPath)));
        assertTrue(dotErr.getMessage().contains("not a regular file"));
    }

    @Test
    public void volatileMemoryAnd9pFileSystemTypeClassification() {
        assertTrue(ParquetArchiveReader.isVolatileMemoryFileSystemType("tmpfs"));
        assertTrue(ParquetArchiveReader.isVolatileMemoryFileSystemType("TMPFS"));
        assertTrue(ParquetArchiveReader.isVolatileMemoryFileSystemType(" ramfs "));
        assertFalse(ParquetArchiveReader.isVolatileMemoryFileSystemType(null));
        assertFalse(ParquetArchiveReader.isVolatileMemoryFileSystemType(""));
        assertFalse(ParquetArchiveReader.isVolatileMemoryFileSystemType("ext4"));
        assertFalse(ParquetArchiveReader.isVolatileMemoryFileSystemType("9p"));
        assertFalse(ParquetArchiveReader.isVolatileMemoryFileSystemType("drvfs"));

        assertTrue(ParquetArchiveReader.is9pFileSystemType("9p"));
        assertTrue(ParquetArchiveReader.is9pFileSystemType("v9fs"));
        assertTrue(ParquetArchiveReader.is9pFileSystemType(" DRVFS "));
        assertFalse(ParquetArchiveReader.is9pFileSystemType(null));
        assertFalse(ParquetArchiveReader.is9pFileSystemType("tmpfs"));
        assertFalse(ParquetArchiveReader.is9pFileSystemType("ext4"));
    }

    // -------------------------------------------------------------------------
    // 5. streamLatestAcrossWindowClusters inline vs Java-side (> 4096) exclusion,
    //    WindowClusterCursor openCursors return to 0 on exhaustion / limit / error
    // -------------------------------------------------------------------------

    @Test
    public void streamLatestAcrossWindowClustersHandlesInlineAndJavaSideExclusionsAbove4096() throws Exception {
        Path root = temporary.newFolder("latest-exclusions").toPath();
        Instant t0 = Instant.parse("2026-08-22T00:00:00Z");
        Instant t1 = Instant.parse("2026-08-22T01:00:00Z");
        Instant t2 = Instant.parse("2026-08-22T02:00:00Z");

        ArchiveGeneration older = writeV1Generation(
                root, "older.parquet", TieredArchiveConfig.PROFILE_RAW_GATED, t0, t1, true, t0, t1,
                List.of(
                        new SeedRow(10L, 1L, t0.plusSeconds(10), "{\"v\":10}"),
                        new SeedRow(20L, 2L, t0.plusSeconds(20), "{\"v\":20}")));
        ArchiveGeneration newer = writeV1Generation(
                root, "newer.parquet", TieredArchiveConfig.PROFILE_RAW_GATED, t1, t2, true, t1, t2,
                List.of(
                        new SeedRow(11L, 1L, t1.plusSeconds(10), "{\"v\":11}"),
                        new SeedRow(12L, 1L, t1.plusSeconds(20), "{\"v\":12}"),
                        new SeedRow(21L, 2L, t1.plusSeconds(30), "{\"v\":21}")));

        ObsFilter latestFilter = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder().withLatestTime().build())
                .build();
        ParquetArchiveReader reader = new ParquetArchiveReader(root);

        // Inline exclusion (<= 4096): mutate newest ID 12L on stream 1 and newest ID 21L on stream 2.
        // Stream 1 falls back to 11L (in newer cluster), Stream 2 falls back to 20L (in older cluster).
        Set<Long> inlineMutated = Set.of(12L, 21L);
        // Single cluster inline pushdown:
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(newer), latestFilter, Set.of(1L, 2L), null, Long.MAX_VALUE, ids -> inlineMutated)) {
            assertEquals(List.of(11L), s.map(r -> r.observation().id()).toList());
        }
        // Multi-cluster inline pushdown:
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(older, newer), latestFilter, Set.of(1L, 2L), null, Long.MAX_VALUE, ids -> inlineMutated)) {
            assertEquals(List.of(20L, 11L), s.map(r -> r.observation().id()).toList());
        }

        // Java-side exclusion (> 4096): 4,100 mutated IDs including 12L and 21L.
        Set<Long> largeMutated = new HashSet<>(4_100 * 2);
        largeMutated.add(12L);
        largeMutated.add(21L);
        for (long id = 100_000L; id < 100_000L + 4_098L; id++) {
            largeMutated.add(id);
        }
        assertEquals(4_100, largeMutated.size());

        // Single cluster exceeding 4096 forces Java-side exclusion path (skips single-cluster SQL pushdown).
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(newer), latestFilter, Set.of(1L, 2L), null, Long.MAX_VALUE, ids -> largeMutated)) {
            assertEquals(List.of(11L), s.map(r -> r.observation().id()).toList());
        }
        // Multi-cluster exceeding 4096 with limit=1
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(older, newer), latestFilter, Set.of(1L, 2L), null, Long.MAX_VALUE, ids -> largeMutated)) {
            assertEquals(List.of(20L, 11L), s.map(r -> r.observation().id()).toList());
        }
        try (Stream<ArchivedRow> s = reader.stream(
                List.of(older, newer), latestFilter, Set.of(1L, 2L), null, 1L, ids -> largeMutated)) {
            assertEquals(List.of(20L), s.map(r -> r.observation().id()).toList());
        }
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void windowClusterCursorReturnsOpenCursorCountToZeroOnExhaustionLimitAndException() throws Exception {
        Path root = temporary.newFolder("window-cursor-lifecycle").toPath();
        Instant base = Instant.parse("2026-08-23T00:00:00Z");

        List<ArchiveGeneration> clusters = new ArrayList<>();
        List<UUID> genIds = new ArrayList<>();
        for (int c = 0; c < 3; c++) {
            Instant s = base.plusSeconds(c * 3_600L);
            Instant e = s.plusSeconds(3_600L);
            ArchiveGeneration g = writeV1Generation(
                    root, "cluster-" + c + ".parquet", TieredArchiveConfig.PROFILE_RAW_GATED, s, e, true, s, e,
                    List.of(
                            new SeedRow(c * 10L + 1, 10L, s.plusSeconds(10), "{\"c\":" + c + "}"),
                            new SeedRow(c * 10L + 2, 10L, s.plusSeconds(20), "{\"c\":" + c + "}")));
            clusters.add(g);
            genIds.add(g.id());
        }

        ParquetArchiveReader reader = new ParquetArchiveReader(root);
        ObsFilter allFilter = new ObsFilter.Builder().build();

        // 1) Exhaustion
        try (Stream<ArchivedRow> stream = reader.stream(clusters, allFilter, null, null, Long.MAX_VALUE)) {
            assertEquals(6, stream.toList().size());
            assertEquals(0, reader.getOpenCursorCount());
        }
        assertEquals(0, reader.getOpenCursorCount());
        assertFalse(reader.hasActivePins(genIds));

        // 2) Early limit closes cursor immediately upon emitting limit-th row
        try (Stream<ArchivedRow> stream = reader.stream(clusters, allFilter, null, null, 2L)) {
            Iterator<ArchivedRow> it = stream.iterator();
            assertTrue(it.hasNext());
            assertEquals(1, reader.getOpenCursorCount());
            assertEquals(1L, it.next().observation().id());
            assertEquals(1, reader.getOpenCursorCount());
            assertTrue(it.hasNext());
            assertEquals(2L, it.next().observation().id());
            assertEquals("Reaching cursor limit must release DuckDB cursor immediately",
                    0, reader.getOpenCursorCount());
            assertFalse(it.hasNext());
        }
        assertEquals(0, reader.getOpenCursorCount());
        assertFalse(reader.hasActivePins(genIds));

        // 3) Explicit early close on unlimited stream
        try (Stream<ArchivedRow> stream = reader.stream(clusters, allFilter, null, null, Long.MAX_VALUE)) {
            Iterator<ArchivedRow> it = stream.iterator();
            assertTrue(it.hasNext());
            assertEquals(1, reader.getOpenCursorCount());
            assertEquals(1L, it.next().observation().id());
        }
        assertEquals(0, reader.getOpenCursorCount());
        assertFalse(reader.hasActivePins(genIds));

        // 4) Non-transient exception on 2nd cluster cleanly closes shared session and pins
        AtomicInteger batchOpens = new AtomicInteger();
        reader.setDirectReadFaultInjectorForTesting(filenames -> {
            if (batchOpens.incrementAndGet() == 2) {
                throw new SQLException("Injected non-transient failure on second cluster");
            }
        });
        try (Stream<ArchivedRow> stream = reader.stream(clusters, allFilter, null, null, Long.MAX_VALUE)) {
            Iterator<ArchivedRow> it = stream.iterator();
            assertEquals(1L, it.next().observation().id());
            assertEquals(2L, it.next().observation().id());
            assertEquals(1, reader.getOpenCursorCount());
            assertThrows(IllegalStateException.class, it::hasNext);
            assertEquals("Mid-stream cluster exception must immediately decrement openCursors to 0",
                    0, reader.getOpenCursorCount());
            assertFalse(reader.hasActivePins(genIds));
        } finally {
            reader.setDirectReadFaultInjectorForTesting(null);
        }
        assertEquals(0, reader.getOpenCursorCount());
        assertFalse(reader.hasActivePins(genIds));
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private record PlanSnapshot(String sql, List<Object> parameters) {}

    @SuppressWarnings("unchecked")
    private static PlanSnapshot reflectQueryPlan(
            ParquetArchiveReader reader,
            List<ArchiveGeneration> generations,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois,
            boolean includeResult,
            boolean applyLatest,
            long limit,
            boolean ordered) throws Exception {
        Method authorize = ParquetArchiveReader.class.getDeclaredMethod("authorize", List.class);
        authorize.setAccessible(true);
        Object authorized = authorize.invoke(reader, generations);
        Method queryPlan = ParquetArchiveReader.class.getDeclaredMethod(
                "queryPlan", authorize.getReturnType(), ObsFilter.class,
                Set.class, Set.class, boolean.class, boolean.class, long.class, boolean.class);
        queryPlan.setAccessible(true);
        Object plan = queryPlan.invoke(reader, authorized, filter,
                allowedDataStreams, allowedFois, includeResult, applyLatest, limit, ordered);
        Method sql = plan.getClass().getDeclaredMethod("sql");
        sql.setAccessible(true);
        Method params = plan.getClass().getDeclaredMethod("parameters");
        params.setAccessible(true);
        return new PlanSnapshot((String) sql.invoke(plan), (List<Object>) params.invoke(plan));
    }

    private static Object invokeAuthorize(ParquetArchiveReader reader, List<ArchiveGeneration> generations)
            throws Exception {
        Method authorize = ParquetArchiveReader.class.getDeclaredMethod("authorize", List.class);
        authorize.setAccessible(true);
        try {
            return authorize.invoke(reader, generations);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException runtime)
                throw runtime;
            if (e.getCause() instanceof Error err)
                throw err;
            throw e;
        }
    }

    private static Throwable wrapCauseChain(Throwable root, int depth) {
        Throwable current = root;
        for (int i = 0; i < depth; i++) {
            current = new RuntimeException("wrapper-" + i, current);
        }
        return current;
    }

    private static ArchiveGeneration syntheticGen(
            String profile, Instant start, Instant end, long rowCount, long minId, long maxId, boolean parityVerified) {
        UUID id = UUID.randomUUID();
        return new ArchiveGeneration(
                id, profile, start, end,
                Path.of("synthetic/" + id + ".parquet"),
                "a".repeat(64),
                rowCount, minId, maxId, "SEALED", parityVerified);
    }

    private ArchiveGeneration writeV1Generation(
            Path root,
            String relativeFilename,
            String profile,
            Instant start,
            Instant end,
            boolean parityVerified,
            Instant minResultTime,
            Instant maxResultTime,
            List<SeedRow> rows) throws Exception {
        Path object = root.resolve(relativeFilename);
        Files.createDirectories(object.getParent());
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = duck.createStatement()) {
            st.execute("CREATE TABLE rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                    "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                    "result_time TIMESTAMP, result_json VARCHAR, archive_version INTEGER, profile VARCHAR)");
            try (PreparedStatement insert = duck.prepareStatement(
                    "INSERT INTO rows VALUES (4, ?, 4, ?, ?, ?, ?, ?, ?, 1, ?)")) {
                for (SeedRow row : rows) {
                    insert.setLong(1, row.id());
                    insert.setLong(2, row.dataStreamId());
                    if (row.foiScope() == null) insert.setNull(3, Types.INTEGER); else insert.setInt(3, row.foiScope());
                    if (row.foiId() == null) insert.setNull(4, Types.BIGINT); else insert.setLong(4, row.foiId());
                    if (row.phenomenonTime() == null) insert.setNull(5, Types.TIMESTAMP);
                    else UtcJdbcTime.setDuckDbInstant(insert, 5, row.phenomenonTime());
                    if (row.resultTime() == null) insert.setNull(6, Types.TIMESTAMP);
                    else UtcJdbcTime.setDuckDbInstant(insert, 6, row.resultTime());
                    insert.setString(7, row.resultJson());
                    insert.setString(8, profile);
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            st.execute("COPY rows TO '" + object.toString().replace("'", "''") + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
        }
        long minId = rows.stream().mapToLong(SeedRow::id).min().orElse(0L);
        long maxId = rows.stream().mapToLong(SeedRow::id).max().orElse(0L);
        return new ArchiveGeneration(
                UUID.randomUUID(), profile, start, end,
                root.relativize(object), ArchiveExporter.sha256(object),
                rows.size(), minId, maxId, "SEALED", parityVerified, maxResultTime, minResultTime);
    }

    private ArchiveGeneration writeV2Generation(
            Path root,
            String relativeFilename,
            String profile,
            Instant start,
            Instant end,
            boolean projectedEventColumns,
            boolean parityVerified,
            Instant minResultTime,
            Instant maxResultTime,
            List<SeedRow> rows) throws Exception {
        Path object = root.resolve(relativeFilename);
        Files.createDirectories(object.getParent());
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = duck.createStatement()) {
            st.execute("CREATE TABLE rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, " +
                    "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, " +
                    "result_time TIMESTAMP, result_json VARCHAR)");
            try (PreparedStatement insert = duck.prepareStatement(
                    "INSERT INTO rows VALUES (4, ?, 4, ?, ?, ?, ?, ?, ?)")) {
                for (SeedRow row : rows) {
                    insert.setLong(1, row.id());
                    insert.setLong(2, row.dataStreamId());
                    if (row.foiScope() == null) insert.setNull(3, Types.INTEGER); else insert.setInt(3, row.foiScope());
                    if (row.foiId() == null) insert.setNull(4, Types.BIGINT); else insert.setLong(4, row.foiId());
                    if (row.phenomenonTime() == null) insert.setNull(5, Types.TIMESTAMP);
                    else UtcJdbcTime.setDuckDbInstant(insert, 5, row.phenomenonTime());
                    if (row.resultTime() == null) insert.setNull(6, Types.TIMESTAMP);
                    else UtcJdbcTime.setDuckDbInstant(insert, 6, row.resultTime());
                    insert.setString(7, row.resultJson());
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            String escOut = object.toString().replace("'", "''");
            String escProf = profile.replace("'", "''");
            if (projectedEventColumns) {
                st.execute("COPY (" +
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
                        ") TO '" + escOut + "' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)");
            } else {
                st.execute("COPY (" +
                        "SELECT id_scope, id_value, datastream_scope, datastream_id, foi_scope, foi_id, " +
                        "phenomenon_time, result_time, result_json, 2 AS archive_version, '" + escProf + "' AS profile " +
                        "FROM rows ORDER BY datastream_id, phenomenon_time, result_time, id_value" +
                        ") TO '" + escOut + "' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)");
            }
        }
        long minId = rows.stream().mapToLong(SeedRow::id).min().orElse(0L);
        long maxId = rows.stream().mapToLong(SeedRow::id).max().orElse(0L);
        return new ArchiveGeneration(
                UUID.randomUUID(), profile, start, end,
                root.relativize(object), ArchiveExporter.sha256(object),
                rows.size(), minId, maxId, "SEALED", parityVerified, maxResultTime, minResultTime);
    }
}
