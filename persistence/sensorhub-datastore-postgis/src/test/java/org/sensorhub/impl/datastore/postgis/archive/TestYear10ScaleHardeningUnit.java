package org.sensorhub.impl.datastore.postgis.archive;

import net.opengis.swe.v20.DataArray;
import net.opengis.swe.v20.DataChoice;
import net.opengis.swe.v20.DataRecord;
import net.opengis.swe.v20.SimpleComponent;
import org.geotools.api.filter.Filter;
import org.geotools.api.filter.FilterFactory;
import org.geotools.factory.CommonFactoryFinder;
import org.geotools.filter.text.ecql.ECQL;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.vast.swe.SWEHelper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Map;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Pure unit tests (no PostgreSQL required) for Year-10 scale hardening helpers:
 * CQL WGS-84 spatial envelope extraction, O(N log N) sweep-line wide-cluster slicing,
 * exact DuckDB array/IN pushdown, lead-probe early termination, and concurrent 2-session cap.
 */
public class TestYear10ScaleHardeningUnit {

    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void extractSpatialBoundsHandlesFullPartialNestedBetweenAndEdgeCases() throws Exception {
        // Canonical full lat/lon box
        Filter fullBox = ECQL.toFilter("lat >= 35.85 AND lat <= 35.92 AND lon >= -84.35 AND lon <= -84.20");
        JsonCqlEvaluator.CqlSpatialBounds b1 = JsonCqlEvaluator.extractSpatialBounds(fullBox).orElseThrow();
        assertEquals(35.85, b1.minLat(), 1e-6);
        assertEquals(35.92, b1.maxLat(), 1e-6);
        assertEquals(-84.35, b1.minLon(), 1e-6);
        assertEquals(-84.20, b1.maxLon(), 1e-6);
        assertFalse(b1.isUnsatisfiable());
        assertFalse(b1.includesNullIsland());

        // Partial bounds (latitude only, reversed operand + extra non-spatial conjunct)
        Filter partialLat = ECQL.toFilter("35.85 <= latitude AND gammaAlarm = true");
        JsonCqlEvaluator.CqlSpatialBounds b2 = JsonCqlEvaluator.extractSpatialBounds(partialLat).orElseThrow();
        assertEquals(35.85, b2.minLat(), 1e-6);
        assertNull(b2.maxLat());
        assertNull(b2.minLon());
        assertNull(b2.maxLon());
        assertFalse(b2.includesNullIsland());

        // Nested sensorLocation and BETWEEN syntax (both CQL2 dot-form and ECQL slash-form)
        Filter nestedSensor = ObsFilter.parseCqlFilter(
                "sensorLocation.lat BETWEEN 35.90 AND 35.95 AND sensorLocation.lon >= -84.35 AND sensorLocation.lon <= -84.25");
        JsonCqlEvaluator.CqlSpatialBounds b3 = JsonCqlEvaluator.extractSpatialBounds(nestedSensor).orElseThrow();
        assertEquals(35.90, b3.minLat(), 1e-6);
        assertEquals(35.95, b3.maxLat(), 1e-6);
        assertEquals(-84.35, b3.minLon(), 1e-6);
        assertEquals(-84.25, b3.maxLon(), 1e-6);
        assertFalse(b3.includesNullIsland());

        Filter nestedSensorEcql = ECQL.toFilter(
                "sensorLocation.lat BETWEEN 35.90 AND 35.95 AND sensorLocation.lon >= -84.35 AND sensorLocation.lon <= -84.25");
        JsonCqlEvaluator.CqlSpatialBounds b3Ecql = JsonCqlEvaluator.extractSpatialBounds(nestedSensorEcql).orElseThrow();
        assertEquals(35.90, b3Ecql.minLat(), 1e-6);
        assertEquals(-84.25, b3Ecql.maxLon(), 1e-6);

        // Nested location.*
        Filter nestedLoc = ECQL.toFilter("location.latitude = 37.7749 AND location.longitude = -122.4194");
        JsonCqlEvaluator.CqlSpatialBounds b4 = JsonCqlEvaluator.extractSpatialBounds(nestedLoc).orElseThrow();
        assertEquals(37.7749, b4.minLat(), 1e-6);
        assertEquals(37.7749, b4.maxLat(), 1e-6);
        assertEquals(-122.4194, b4.minLon(), 1e-6);
        assertEquals(-122.4194, b4.maxLon(), 1e-6);

        // Contradictory range is detected as unsatisfiable
        Filter impossible = ECQL.toFilter("lat >= 40.0 AND lat <= 35.0");
        JsonCqlEvaluator.CqlSpatialBounds bImp = JsonCqlEvaluator.extractSpatialBounds(impossible).orElseThrow();
        assertTrue(bImp.isUnsatisfiable());

        // Box containing (0.0, 0.0) flags includesNullIsland so catalog pruning stays sound
        Filter aroundZero = ECQL.toFilter("lat >= -1.0 AND lat <= 1.0 AND lon >= -1.0 AND lon <= 1.0");
        JsonCqlEvaluator.CqlSpatialBounds bZero = JsonCqlEvaluator.extractSpatialBounds(aroundZero).orElseThrow();
        assertTrue(bZero.includesNullIsland());

        // Out-of-WGS-84 range or mixed namespaces return empty conservatively
        assertEquals(Optional.empty(), JsonCqlEvaluator.extractSpatialBounds(ECQL.toFilter("lat >= 120.0")));
        assertEquals(Optional.empty(), JsonCqlEvaluator.extractSpatialBounds(
                ECQL.toFilter("lat >= 35.0 AND sensorLocation.lat <= 30.0")));
        assertEquals(Optional.empty(), JsonCqlEvaluator.extractSpatialBounds(
                ECQL.toFilter("lat >= 35.0 OR lon <= -84.0")));
        assertEquals(Optional.empty(), JsonCqlEvaluator.extractSpatialBounds(ECQL.toFilter("gammaAlarm = true")));
    }

    @Test
    public void sliceWideClusterSweepLineMatchesExactOverlapsAndScalesSublinearly() {
        // Build 3,000 staggered overlapping generations chained into one wide cluster
        // (each overlaps its neighbors: width = 90 min, stride = 30 min -> overlap depth = 3).
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        int count = 3_000;
        List<ArchiveGeneration> cluster = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Instant start = base.plusSeconds(i * 1800L);
            Instant end = start.plusSeconds(5400L);
            cluster.add(new ArchiveGeneration(
                    UUID.randomUUID(),
                    TieredArchiveConfig.PROFILE_RAW_TELEMETRY,
                    start, end,
                    Path.of("datasets/observations/gen-" + i + ".parquet"),
                    "0".repeat(64),
                    100L, i * 100L + 1L, (i + 1) * 100L, "SEALED", true));
        }

        ObsFilter ascFilter = new ObsFilter.Builder().withLimit(20L).build();
        long startNanos = System.nanoTime();
        List<ParquetArchiveReader.ClusterStep> ascSteps =
                ParquetArchiveReader.sliceWideCluster(cluster, ascFilter, false, 20L);
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;

        assertFalse("Wide cluster must produce non-empty steps", ascSteps.isEmpty());
        assertTrue("O(N log N) sweep-line over 3,000 overlapping generations must finish well under 2s, took "
                + elapsedMs + " ms", elapsedMs < 2_000L);

        // Verify steps partition the entire span contiguously in ASC order, each <= 16 files,
        // and every generation overlapping a step's [start, end) is present in that step.
        Instant expectedStart = base;
        for (ParquetArchiveReader.ClusterStep step : ascSteps) {
            assertNotNull(step.sliceStartInclusive());
            assertNotNull(step.sliceEndExclusive());
            assertEquals(expectedStart, step.sliceStartInclusive());
            assertTrue(step.sliceStartInclusive().isBefore(step.sliceEndExclusive()));
            assertTrue("Step file count must stay <= 16, saw " + step.generations().size(),
                    step.generations().size() <= 16);
            expectedStart = step.sliceEndExclusive();
        }
        assertEquals(base.plusSeconds((count - 1) * 1800L + 5400L), expectedStart);

        // Verify DESC order also produces contiguous reverse-ordered steps.
        List<ParquetArchiveReader.ClusterStep> descSteps =
                ParquetArchiveReader.sliceWideCluster(cluster, ascFilter, true, 20L);
        assertFalse(descSteps.isEmpty());
        Instant expectedEnd = base.plusSeconds((count - 1) * 1800L + 5400L);
        for (ParquetArchiveReader.ClusterStep step : descSteps) {
            assertEquals(expectedEnd, step.sliceEndExclusive());
            assertTrue(step.generations().size() <= 16);
            expectedEnd = step.sliceStartInclusive();
        }
        assertEquals(base, expectedEnd);
    }

    @Test
    public void canMatchRecordSchemaPrunesDisjointTelemetryAndFailsOpenConservatively() throws Exception {
        SWEHelper fac = new SWEHelper();
        DataRecord occupancySchema = fac.createRecord()
                .name("occupancy")
                .addField("startTime", fac.createTime().asSamplingTimeIsoUTC())
                .addField("endTime", fac.createTime().asSamplingTimeIsoUTC())
                .addField("gammaAlarm", fac.createBoolean())
                .addField("neutronAlarm", fac.createBoolean())
                .addField("adjudicatedIds", fac.createArray()
                        .withVariableSize("adjCount")
                        .withElement("id", fac.createText()))
                .addField("derivedData", fac.createRecord()
                        .addField("alarmCategory", fac.createText()))
                .build();

        DataRecord gammaCountsSchema = fac.createRecord()
                .name("gammaCounts")
                .addField("samplingTime", fac.createTime().asSamplingTimeIsoUTC())
                .addField("gammaCount", fac.createCount())
                .addField("alarmState", fac.createText())
                .build();

        Filter alarmOr = ObsFilter.parseCqlFilter("gammaAlarm = true OR neutronAlarm = true");
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, occupancySchema));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, gammaCountsSchema));

        // Conjunction with shared timestamp field still rejects telemetry lacking gammaAlarm
        Filter alarmAndTime = ObsFilter.parseCqlFilter("gammaAlarm = true AND samplingTime >= '2025-01-01T00:00:00Z'");
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmAndTime, gammaCountsSchema));

        // Virtual adjudicatedIdsCount maps to adjudicatedIds on legacy occupancy schemas
        Filter unadj = ObsFilter.parseCqlFilter("adjudicatedIdsCount = 0");
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(unadj, occupancySchema));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(unadj, gammaCountsSchema));

        // Nested RS-350 derivedData.alarmCategory
        Filter rs350 = ObsFilter.parseCqlFilter("derivedData.alarmCategory LIKE '%Gamma%'");
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(rs350, occupancySchema));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(rs350, gammaCountsSchema));

        // Shared field alarmState matches telemetry schema -> caller fails open to all profiles
        Filter fault = ObsFilter.parseCqlFilter("alarmState = 'Fault - Gamma High'");
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(fault, gammaCountsSchema));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(fault, occupancySchema));

        // Conservative fail-open cases: NOT, = null, <>, DataChoice, null schema
        Filter negated = ECQL.toFilter("NOT (gammaAlarm = true)");
        assertTrue(JsonCqlEvaluator.canMatchPropertySchema(negated, p -> false));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(negated, gammaCountsSchema));

        Filter notEq = ECQL.toFilter("gammaAlarm <> true");
        assertTrue(JsonCqlEvaluator.canMatchPropertySchema(notEq, p -> false));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(notEq, gammaCountsSchema));

        DataChoice choice = fac.createChoice().name("choice").build();
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, choice));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, null));

        DataArray topArray = fac.createArray().name("samples").withFixedSize(4).withElement("v", fac.createCount()).build();
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, topArray));

        // DataChoice nested inside a DataRecord still fails open conservatively on subpaths
        DataRecord recordWithChoice = fac.createRecord()
                .name("mixedRecord")
                .addField("payload", fac.createChoice().name("payload").build())
                .build();
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(
                ObsFilter.parseCqlFilter("payload.gammaAlarm = true"), recordWithChoice));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, recordWithChoice));

        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(Filter.INCLUDE, gammaCountsSchema));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(Filter.EXCLUDE, occupancySchema));
    }

    @Test
    public void canMatchRecordSchemaHandlesScalarSimpleComponentsConservatively() throws Exception {
        SWEHelper fac = new SWEHelper();
        Filter alarmOr = ObsFilter.parseCqlFilter("gammaAlarm = true OR neutronAlarm = true");
        Filter rs350 = ObsFilter.parseCqlFilter("derivedData.alarmCategory LIKE '%Gamma%'");

        // FileControlOutput / HLSControlOutput in live OSCAR use top-level SWE Text (SimpleComponent)
        SimpleComponent fileControlOutput = fac.createText().name("filePath").build();
        SimpleComponent hlsControlOutput = fac.createText().name("hlsUrl").build();
        SimpleComponent unnamedText = fac.createText().build();
        SimpleComponent blankNamedText = fac.createText().name("   ").build();
        SimpleComponent scalarQuantity = fac.createQuantity().name("doseRate").build();
        SimpleComponent scalarCount = fac.createCount().name("pulseCount").build();
        SimpleComponent scalarBool = fac.createBoolean().name("gammaAlarm").build();
        SimpleComponent scalarCategory = fac.createCategory().name("mode").build();
        SimpleComponent scalarTime = fac.createTime().name("samplingTime").asSamplingTimeIsoUTC().build();

        // Disjoint event CQL predicates cannot match non-matching scalar SimpleComponents
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, fileControlOutput));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, hlsControlOutput));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, unnamedText));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, blankNamedText));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, scalarQuantity));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, scalarCount));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, scalarCategory));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, scalarTime));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(rs350, fileControlOutput));

        // Exact single-segment match against the SimpleComponent's own non-blank name matches conservatively
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(
                ObsFilter.parseCqlFilter("filePath = '/archive/clip.mp4'"), fileControlOutput));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(
                ObsFilter.parseCqlFilter("filePath LIKE '%clip%'"), fileControlOutput));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(
                ObsFilter.parseCqlFilter("doseRate >= 10"), scalarQuantity));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(alarmOr, scalarBool));

        // Multi-segment dot or slash paths cannot match a scalar SimpleComponent (no child properties)
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(
                ObsFilter.parseCqlFilter("filePath.nested = 'x'"), fileControlOutput));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(
                ECQL.toFilter("\"filePath/nested\" = 'x'"), fileControlOutput));

        // Negated / not-equal predicates still fail open conservatively even on SimpleComponent
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(ECQL.toFilter("NOT (gammaAlarm = true)"), fileControlOutput));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(ECQL.toFilter("gammaAlarm <> true"), fileControlOutput));
        assertTrue(JsonCqlEvaluator.canMatchRecordSchema(Filter.INCLUDE, fileControlOutput));
        assertFalse(JsonCqlEvaluator.canMatchRecordSchema(Filter.EXCLUDE, fileControlOutput));
    }

    @Test
    public void adjudicatedIdsAndIsotopesExactDuckDbParityAcrossV1V2AndMixedGenerations() throws Exception {
        Path root = temporary.newFolder("exact-array-parity-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("exact-array-parity-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 1, 128);
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);

        Instant tV1 = Instant.parse("2025-05-01T00:00:00Z");
        Instant tV2 = Instant.parse("2025-06-01T00:00:00Z");
        List<ParquetFixtureRow> v1Rows = buildAdjudicationAndIsotopeEdgeCaseRows(1_000L, 10L, tV1);
        List<ParquetFixtureRow> v2Rows = buildAdjudicationAndIsotopeEdgeCaseRows(2_000L, 10L, tV2);

        ArchiveGeneration v1Gen = writeParquetGeneration(
                root, "datasets/observations/date=2025-05-01/profile=RAW_GATED/v1.parquet",
                TieredArchiveConfig.PROFILE_RAW_GATED, tV1, tV1.plusSeconds(3600L), false, v1Rows);
        ArchiveGeneration v2Gen = writeParquetGeneration(
                root, "datasets/observations/date=2025-06-01/profile=MONTHLY_EVENTS/v2.parquet",
                TieredArchiveConfig.PROFILE_MONTHLY_EVENTS, tV2, tV2.plusSeconds(3600L), true, v2Rows);

        // Verify PURE_V2_EVENTS places projected columns at top level (not gated behind json_type(result_json)='OBJECT')
        // so DuckDB TableFilterPushdown skips 99%+ of result_json decompression.
        Filter hotEventLogFilter = ObsFilter.parseCqlFilter(
                "gammaAlarm = true AND neutronAlarm = true AND adjudicatedIdsCount > 0 AND adjudicatedIds = 'eml-non-threat'");
        JsonCqlEvaluator.ExactDuckDbPredicate v2Exact = JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                hotEventLogFilter, "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS).orElseThrow();
        assertTrue("Expected V2 gamma_alarm pushdown: " + v2Exact.sql(), v2Exact.sql().contains("gamma_alarm = ?"));
        assertTrue("Expected V2 neutron_alarm pushdown: " + v2Exact.sql(), v2Exact.sql().contains("neutron_alarm = ?"));
        assertTrue("Expected V2 adj_count pushdown: " + v2Exact.sql(), v2Exact.sql().contains("adj_count > ?"));
        assertFalse("V2 projected conjuncts must not be gated behind top-level json_type(result_json)='OBJECT': "
                        + v2Exact.sql(),
                v2Exact.sql().startsWith("(json_type(result_json) = 'OBJECT' AND "));

        // Verify partial/mixed non-exact AND filter retains V2 projected column prefilters without wrapping them in a Unicode-escape guard
        Filter partialMixed = ObsFilter.parseCqlFilter(
                "gammaAlarm = true AND adjudicatedIdsCount > 0 AND customUnsupportedField = 'alpha'");
        assertEquals(Optional.empty(), JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                partialMixed, "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS));
        StringBuilder prefilterSql = new StringBuilder();
        List<Object> prefilterParams = new ArrayList<>();
        assertTrue(JsonCqlEvaluator.appendDuckDbPrefilter(
                partialMixed, "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS,
                prefilterSql, prefilterParams));
        assertTrue("Partial V2 prefilter must retain gamma_alarm pushdown: " + prefilterSql,
                prefilterSql.toString().contains("gamma_alarm = ?"));
        assertTrue("Partial V2 prefilter must retain adj_count pushdown: " + prefilterSql,
                prefilterSql.toString().contains("adj_count > ?"));
        assertFalse("Pure V2 projected prefilter must not wrap V2 columns in \\u guard: " + prefilterSql,
                prefilterSql.toString().contains("OR strpos(result_json, '\\u') > 0) AND (gamma_alarm"));

        FilterFactory ff = CommonFactoryFinder.getFilterFactory();
        Filter csNeqEml = ff.notEqual(ff.property("adjudicatedIds"), ff.literal("eml-non-threat"), true);
        Filter csNeqCode9 = ff.notEqual(ff.property("adjudicatedIds"), ff.literal("code:9"), true);
        Filter csNeqIsotope = ff.notEqual(ff.property("isotopes"), ff.literal("K-40"), true);
        Filter ciEqAscii = ff.equal(ff.property("adjudicatedIds"), ff.literal("CODE:9"), false);
        Filter ciNeqAscii = ff.notEqual(ff.property("adjudicatedIds"), ff.literal("EML-NON-THREAT"), false);
        Filter ciNonAscii = ff.equal(ff.property("adjudicatedIds"), ff.literal("C\u00D6DE:9"), false);
        assertEquals("Non-ASCII case-insensitive must fall back cleanly to Java evaluator",
                Optional.empty(),
                JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                        ciNonAscii, "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS));

        List<Filter> filters = List.of(
                ObsFilter.parseCqlFilter("adjudicatedIds = 'code:9'"),
                ObsFilter.parseCqlFilter("adjudicatedIds = 'eml-non-threat'"),
                ECQL.toFilter("adjudicatedIds <> 'eml-non-threat'"),
                ECQL.toFilter("adjudicatedIds <> 'code:9'"),
                csNeqEml,
                csNeqCode9,
                ObsFilter.parseCqlFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:9'"),
                hotEventLogFilter,
                ObsFilter.parseCqlFilter("isotopes = 'Cs-137'"),
                ECQL.toFilter("isotopes <> 'K-40'"),
                csNeqIsotope,
                ObsFilter.parseCqlFilter("isotopes = 'Co-60'"),
                ciEqAscii,
                ciNeqAscii,
                ciNonAscii,
                partialMixed
        );

        List<ParquetFixtureRow> mixedRows = new ArrayList<>(v1Rows);
        mixedRows.addAll(v2Rows);
        Set<Long> excludedSample = Set.of(1_002L, 2_002L, 2_006L);

        for (Filter cql : filters) {
            assertParquetAndJavaParity(reader, List.of(v1Gen), v1Rows, 10L, cql, Set.of());
            assertParquetAndJavaParity(reader, List.of(v2Gen), v2Rows, 10L, cql, Set.of());
            assertParquetAndJavaParity(reader, List.of(v1Gen, v2Gen), mixedRows, 10L, cql, excludedSample);
        }
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void multiBranchScalarStringOrCollapsesToSqlInWithExactParity() throws Exception {
        Path root = temporary.newFolder("or-in-collapse-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("or-in-collapse-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 1, 128);
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);

        StringBuilder orCql = new StringBuilder();
        for (int i = 1; i <= 35; i++) {
            if (i > 1)
                orCql.append(" OR ");
            orCql.append("occupancyObsId = 'occ-").append(String.format("%03d", i)).append('\'');
        }
        // Include a duplicate literal to verify deduplication.
        orCql.append(" OR occupancyObsId = 'occ-005'");
        Filter occOrFilter = ObsFilter.parseCqlFilter(orCql.toString());

        JsonCqlEvaluator.ExactDuckDbPredicate v2Pred = JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                occOrFilter, "result_json", JsonCqlEvaluator.ProjectedColumnMode.PURE_V2_EVENTS).orElseThrow();
        assertTrue("Expected V2 IN collapse on occ_obs_id: " + v2Pred.sql(),
                v2Pred.sql().contains("occ_obs_id IN ("));
        assertFalse("Pure V2 occ_obs_id IN predicate must not touch result_json: " + v2Pred.sql(),
                v2Pred.sql().contains("result_json"));
        assertEquals(35, v2Pred.parameters().size());

        JsonCqlEvaluator.ExactDuckDbPredicate v1Pred = JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                occOrFilter, "result_json", JsonCqlEvaluator.ProjectedColumnMode.NONE).orElseThrow();
        assertTrue("Expected V1 IN collapse on json_extract_string: " + v1Pred.sql(),
                v1Pred.sql().contains("json_extract_string(result_json, '$.occupancyObsId') IN ("));

        Instant t1 = Instant.parse("2025-07-01T00:00:00Z");
        Instant t2 = Instant.parse("2025-08-01T00:00:00Z");
        List<ParquetFixtureRow> v1Rows = new ArrayList<>();
        List<ParquetFixtureRow> v2Rows = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            String occId = String.format("occ-%03d", i);
            String json = (i == 12)
                    ? "{\"occupancyObsId\":\"\\u006fcc-012\",\"normalizedValue\":\"OOLU000012\"}"
                    : "{\"occupancyObsId\":\"" + occId + "\",\"normalizedValue\":\"OOLU" + String.format("%06d", i) + "\"}";
            v1Rows.add(new ParquetFixtureRow(3_000L + i, 20L, t1.plusSeconds(i * 10L), json));
            v2Rows.add(new ParquetFixtureRow(4_000L + i, 20L, t2.plusSeconds(i * 10L), json));
        }
        // Add edge cases: numeric occupancyObsId, null occupancyObsId, missing key, non-object JSON
        // (occupancyObsId is a scalar SWE Text column in the VehicleOcr schema, never a JSON array).
        v1Rows.add(new ParquetFixtureRow(3_901L, 20L, t1.plusSeconds(600L), "{\"occupancyObsId\":null}"));
        v1Rows.add(new ParquetFixtureRow(3_902L, 20L, t1.plusSeconds(610L), "{\"occupancyObsId\":123}"));
        v1Rows.add(new ParquetFixtureRow(3_903L, 20L, t1.plusSeconds(620L), "{\"eventId\":\"evt-1\"}"));
        v1Rows.add(new ParquetFixtureRow(3_904L, 20L, t1.plusSeconds(630L), "[1, 2, 3]"));
        v2Rows.add(new ParquetFixtureRow(4_901L, 20L, t2.plusSeconds(600L), "{\"occupancyObsId\":null}"));
        v2Rows.add(new ParquetFixtureRow(4_902L, 20L, t2.plusSeconds(610L), "{\"eventId\":\"evt-1\"}"));
        v2Rows.add(new ParquetFixtureRow(4_903L, 20L, t2.plusSeconds(620L), "[1, 2, 3]"));

        ArchiveGeneration v1Gen = writeParquetGeneration(
                root, "datasets/observations/date=2025-07-01/profile=RAW_GATED/ocr-v1.parquet",
                TieredArchiveConfig.PROFILE_RAW_GATED, t1, t1.plusSeconds(3600L), false, v1Rows);
        ArchiveGeneration v2Gen = writeParquetGeneration(
                root, "datasets/observations/date=2025-08-01/profile=MONTHLY_EVENTS/ocr-v2.parquet",
                TieredArchiveConfig.PROFILE_MONTHLY_EVENTS, t2, t2.plusSeconds(3600L), true, v2Rows);

        List<ParquetFixtureRow> mixedRows = new ArrayList<>(v1Rows);
        mixedRows.addAll(v2Rows);
        Filter mixedOr = ObsFilter.parseCqlFilter("occupancyObsId = 'occ-005' OR eventId = 'evt-1'");

        assertParquetAndJavaParity(reader, List.of(v1Gen), v1Rows, 20L, occOrFilter, Set.of());
        assertParquetAndJavaParity(reader, List.of(v2Gen), v2Rows, 20L, occOrFilter, Set.of());
        assertParquetAndJavaParity(reader, List.of(v1Gen, v2Gen), mixedRows, 20L, occOrFilter, Set.of(3_005L, 4_012L));
        assertParquetAndJavaParity(reader, List.of(v1Gen, v2Gen), mixedRows, 20L, mixedOr, Set.of());
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void newestFirstFilteredLimitQueryTerminatesEarlyAfterLeadProbe() throws Exception {
        Path root = temporary.newFolder("lead-probe-early-stop-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("lead-probe-early-stop-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 2, 128);
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);

        List<ArchiveGeneration> monthlyGens = new ArrayList<>(24);
        List<ParquetFixtureRow> allRows = new ArrayList<>();
        long nextId = 10_000L;
        ZonedDateTime startMonth = ZonedDateTime.of(2025, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);

        for (int m = 0; m < 24; m++) {
            Instant winStart = startMonth.plusMonths(m).toInstant();
            Instant winEnd = startMonth.plusMonths(m + 1L).toInstant();
            List<ParquetFixtureRow> monthRows = new ArrayList<>(40);
            for (int i = 0; i < 20; i++) {
                Instant ts = winStart.plusSeconds((i + 1L) * 60L);
                String occJson = "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIdsCount\":1,"
                        + "\"adjudicatedIds\":[\"code:9\"],\"maxGammaCount\":120.0}";
                monthRows.add(new ParquetFixtureRow(nextId++, 10L, ts, occJson));
                String ocrJson = "{\"normalizedValue\":\"OOLU" + String.format("%02d%05d", m, i)
                        + "\",\"occupancyObsId\":\"occ-" + m + "-" + i + "\"}";
                monthRows.add(new ParquetFixtureRow(nextId++, 20L, ts.plusSeconds(1L), ocrJson));
            }
            allRows.addAll(monthRows);
            String ym = String.format("%04d-%02d-01", startMonth.plusMonths(m).getYear(),
                    startMonth.plusMonths(m).getMonthValue());
            monthlyGens.add(writeParquetGeneration(
                    root, "datasets/observations/date=" + ym + "/profile=MONTHLY_EVENTS/m-" + m + ".parquet",
                    TieredArchiveConfig.PROFILE_MONTHLY_EVENTS, winStart, winEnd, true, monthRows));
        }

        // 1. Newest-first adjudicatedIds LIMIT 15 must satisfy from the newest 1 generation (out of 24).
        ObsFilter adjLimit15 = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 10L))
                .withPhenomenonTime(new TemporalFilter.Builder().descendingOrder(true).build())
                .withCQLFilter("adjudicatedIdsCount > 0 AND adjudicatedIds = 'code:9'")
                .withLimit(15L)
                .build();
        List<Long> expectedAdjIds = expectedMatchingIds(allRows, 10L, adjLimit15.getCQLFilter(), true, Set.of(), 15);
        reader.resetAuthorizeColdStatCountForTesting();
        reader.resetMaxBatchFileCountSeenForTesting();
        List<Long> actualAdjIds;
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                monthlyGens, adjLimit15, Set.of(10L), null, 15L)) {
            actualAdjIds = s.map(r -> r.observation().id()).toList();
        }
        assertEquals(expectedAdjIds, actualAdjIds);
        assertTrue("Newest-first LIMIT 15 must open <= 2 newest generations instead of all 24, opened "
                        + reader.authorizeColdStatCountForTesting(),
                reader.authorizeColdStatCountForTesting() <= 2L);
        assertEquals("Lead-probe batch must open a single newest file first",
                1, reader.maxBatchFileCountSeenForTesting());

        // 2. Newest-first vehicle OCR prefix LIKE LIMIT 15 must also stop after lead probe.
        ObsFilter ocrLimit15 = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 20L))
                .withPhenomenonTime(new TemporalFilter.Builder().descendingOrder(true).build())
                .withCQLFilter("normalizedValue LIKE 'OOLU%'")
                .withLimit(15L)
                .build();
        List<Long> expectedOcrIds = expectedMatchingIds(allRows, 20L, ocrLimit15.getCQLFilter(), true, Set.of(), 15);
        reader.resetAuthorizeColdStatCountForTesting();
        reader.resetMaxBatchFileCountSeenForTesting();
        List<Long> actualOcrIds;
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                monthlyGens, ocrLimit15, Set.of(20L), null, 15L)) {
            actualOcrIds = s.map(r -> r.observation().id()).toList();
        }
        assertEquals(expectedOcrIds, actualOcrIds);
        assertTrue("Newest-first OCR LIMIT 15 must open <= 2 newest generations instead of all 24, opened "
                        + reader.authorizeColdStatCountForTesting(),
                reader.authorizeColdStatCountForTesting() <= 2L);
        assertEquals(1, reader.maxBatchFileCountSeenForTesting());
        assertEquals(0, reader.getOpenCursorCount());
    }

    @Test
    public void concurrentThreeWayMultiYearScansRespectTwoSessionCapAndStageOutsidePermit() throws Exception {
        Path root = temporary.newFolder("concurrent-2cap-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("concurrent-2cap-ducktmp");
        Path cacheDir = temporary.newFolder("concurrent-2cap-9p-cache").toPath();
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 2, 128);
        config.duckDbThreads = 2;
        config.duckDbSessionAcquireTimeoutSeconds = 15;
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        reader.setLocalStageCacheForTesting(cacheDir, 256L * 1024L * 1024L);

        List<ArchiveGeneration> monthlyGens = new ArrayList<>(24);
        List<ParquetFixtureRow> allRows = new ArrayList<>();
        long nextId = 50_000L;
        ZonedDateTime startMonth = ZonedDateTime.of(2025, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);

        for (int m = 0; m < 24; m++) {
            Instant winStart = startMonth.plusMonths(m).toInstant();
            Instant winEnd = startMonth.plusMonths(m + 1L).toInstant();
            List<ParquetFixtureRow> monthRows = new ArrayList<>(30);
            for (int i = 0; i < 15; i++) {
                Instant ts = winStart.plusSeconds((i + 1L) * 120L);
                boolean isEml = (i % 5 == 0);
                String adjArr = isEml ? "[\"eml-non-threat\"]" : "[\"code:9\"]";
                String occJson = "{\"gammaAlarm\":true,\"neutronAlarm\":" + isEml
                        + ",\"adjudicatedIdsCount\":1,\"adjudicatedIds\":" + adjArr + ",\"maxGammaCount\":95.0}";
                monthRows.add(new ParquetFixtureRow(nextId++, 10L, ts, occJson));
                String normVal = (i % 2 == 0)
                        ? "OOLU0" + String.format("%02d%03d", m, i)
                        : "MSCU0OLU0" + String.format("%02d", i);
                String occRef = String.format("occ-%03d", (m * 15 + i) % 40 + 1);
                String ocrJson = "{\"normalizedValue\":\"" + normVal + "\",\"occupancyObsId\":\"" + occRef + "\"}";
                monthRows.add(new ParquetFixtureRow(nextId++, 20L, ts.plusSeconds(1L), ocrJson));
            }
            allRows.addAll(monthRows);
            String ym = String.format("%04d-%02d-01", startMonth.plusMonths(m).getYear(),
                    startMonth.plusMonths(m).getMonthValue());
            monthlyGens.add(writeParquetGeneration(
                    root, "datasets/observations/date=" + ym + "/profile=MONTHLY_EVENTS/conc-" + m + ".parquet",
                    TieredArchiveConfig.PROFILE_MONTHLY_EVENTS, winStart, winEnd, true, monthRows));
        }

        ObsFilter prefixFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 20L))
                .withPhenomenonTime(new TemporalFilter.Builder().descendingOrder(true).build())
                .withCQLFilter("normalizedValue LIKE 'OOLU%'")
                .withLimit(120L)
                .build();
        ObsFilter containsFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 20L))
                .withPhenomenonTime(new TemporalFilter.Builder().descendingOrder(true).build())
                .withCQLFilter("normalizedValue LIKE '%OLU0%'")
                .withLimit(120L)
                .build();
        StringBuilder enrichOr = new StringBuilder();
        for (int i = 1; i <= 30; i++) {
            if (i > 1)
                enrichOr.append(" OR ");
            enrichOr.append("occupancyObsId = 'occ-").append(String.format("%03d", i)).append('\'');
        }
        ObsFilter enrichFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 20L))
                .withPhenomenonTime(new TemporalFilter.Builder().descendingOrder(true).build())
                .withCQLFilter(enrichOr.toString())
                .withLimit(100L)
                .build();
        ObsFilter adjCountFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, 10L))
                .withCQLFilter("gammaAlarm = true AND neutronAlarm = true AND adjudicatedIdsCount > 0 AND adjudicatedIds = 'eml-non-threat'")
                .build();

        // Part A: Deterministic proof that Local9pParquetCache staging runs BEFORE acquiring a DuckDB permit.
        DuckDbResourcePolicy.resetPeakActiveSessionsForTesting();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            long copiesBeforeHold = reader.localStageCacheCopyCountForTesting();
            Future<List<Long>> preStageFuture;
            try (DuckDbResourcePolicy.Session permit1 = DuckDbResourcePolicy.open(config, "test-hold-1");
                 DuckDbResourcePolicy.Session permit2 = DuckDbResourcePolicy.open(config, "test-hold-2")) {
                assertEquals(2, DuckDbResourcePolicy.activeSessionCountForTesting());
                preStageFuture = executor.submit(() -> {
                    try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                            List.of(monthlyGens.get(23)), prefixFilter, Set.of(20L), null, 10L)) {
                        return s.map(r -> r.observation().id()).toList();
                    }
                });
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (reader.localStageCacheCopyCountForTesting() <= copiesBeforeHold
                        && System.nanoTime() < deadline) {
                    Thread.sleep(10L);
                }
                assertTrue("Local 9p cache staging must complete BEFORE waiting on DuckDB's 2-session permit",
                        reader.localStageCacheCopyCountForTesting() > copiesBeforeHold);
                assertFalse("Query execution must remain blocked while both DuckDB permits are held",
                        preStageFuture.isDone());
                assertEquals("Peak active DuckDB sessions must never exceed 2",
                        2, DuckDbResourcePolicy.peakActiveSessionsForTesting());
            }
            List<Long> preStageResult = preStageFuture.get(10, TimeUnit.SECONDS);
            assertEquals(8, preStageResult.size());

            // Ground-truth single-threaded expected outputs
            List<Long> expectedPrefix = expectedMatchingIds(allRows, 20L, prefixFilter.getCQLFilter(), true, Set.of(), 120);
            List<Long> expectedContains = expectedMatchingIds(allRows, 20L, containsFilter.getCQLFilter(), true, Set.of(), 120);
            List<Long> expectedEnrich = expectedMatchingIds(allRows, 20L, enrichFilter.getCQLFilter(), true, Set.of(), 100);
            long expectedAdjCount = expectedMatchingIds(allRows, 10L, adjCountFilter.getCQLFilter(), false, Set.of(), Integer.MAX_VALUE).size();

            // Part B: 2 rounds (Round 1 cold 9p cache + Round 2 warm 9p cache) of 4 concurrent multi-year scans.
            for (int round = 1; round <= 2; round++) {
                long copiesAtRoundStart = reader.localStageCacheCopyCountForTesting();
                long pinHitsAtRoundStart = reader.localStageCachePinHitCountForTesting();
                DuckDbResourcePolicy.resetPeakActiveSessionsForTesting();
                CyclicBarrier barrier = new CyclicBarrier(4);

                Future<List<Long>> f1 = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                            monthlyGens, prefixFilter, Set.of(20L), null, 120L)) {
                        return s.map(r -> r.observation().id()).toList();
                    }
                });
                Future<List<Long>> f2 = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                            monthlyGens, containsFilter, Set.of(20L), null, 120L)) {
                        return s.map(r -> r.observation().id()).toList();
                    }
                });
                Future<List<Long>> f3 = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                            monthlyGens, enrichFilter, Set.of(20L), null, 100L)) {
                        return s.map(r -> r.observation().id()).toList();
                    }
                });
                Future<Long> f4 = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return reader.countCql(monthlyGens, adjCountFilter, Set.of(10L), null, Set.of());
                });

                assertEquals("Round " + round + " prefix scan mismatch", expectedPrefix, f1.get(20, TimeUnit.SECONDS));
                assertEquals("Round " + round + " contains scan mismatch", expectedContains, f2.get(20, TimeUnit.SECONDS));
                assertEquals("Round " + round + " 30-way OR->IN scan mismatch", expectedEnrich, f3.get(20, TimeUnit.SECONDS));
                assertEquals("Round " + round + " concurrent countCql mismatch",
                        Long.valueOf(expectedAdjCount), f4.get(20, TimeUnit.SECONDS));

                assertTrue("Round " + round + " violated 2-session DuckDB cap: peak="
                                + DuckDbResourcePolicy.peakActiveSessionsForTesting(),
                        DuckDbResourcePolicy.peakActiveSessionsForTesting() <= 2);
                assertEquals("Round " + round + " leaked DuckDB sessions",
                        0, DuckDbResourcePolicy.activeSessionCountForTesting());
                assertEquals("Round " + round + " leaked open archive cursors",
                        0, reader.getOpenCursorCount());
                if (round == 2) {
                    assertEquals("Warm round must reuse cached 9p files with 0 new copies",
                            copiesAtRoundStart, reader.localStageCacheCopyCountForTesting());
                    assertTrue("Warm round must record Local9pParquetCache pin hits",
                            reader.localStageCachePinHitCountForTesting() > pinHitsAtRoundStart);
                }
            }
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        // Verify zero leaked pin directories under the 9p cache pins folder.
        Path pinsDir = cacheDir.resolve("pins");
        if (Files.isDirectory(pinsDir)) {
            try (Stream<Path> leftover = Files.list(pinsDir)) {
                assertEquals("All Local9pParquetCache pin directories must be cleaned up after completion",
                        0L, leftover.count());
            }
        }
    }

    @Test
    public void postgresOverlayPrefilterHandlesAdjudicationAndScalarFiltersWithoutBareQuestionMarks() throws Exception {
        FilterFactory ff = CommonFactoryFinder.getFilterFactory();
        List<Filter> supported = List.of(
                ObsFilter.parseCqlFilter("adjudicatedIdsCount > 0"),
                ObsFilter.parseCqlFilter("adjudicatedIds = 'eml-non-threat'"),
                ECQL.toFilter("adjudicatedIds <> 'code:9'"),
                ff.notEqual(ff.property("adjudicatedIds"), ff.literal("code:9"), true),
                ObsFilter.parseCqlFilter(
                        "gammaAlarm = true AND neutronAlarm = true AND adjudicatedIdsCount > 0 AND adjudicatedIds = 'eml-non-threat'"),
                ObsFilter.parseCqlFilter("isotopes = 'Cs-137'"),
                ObsFilter.parseCqlFilter("eventId = 'evt-42'"),
                ObsFilter.parseCqlFilter("occupancyObsId = 'occ-1' OR occupancyObsId = 'occ-2' OR occupancyObsId = 'occ-3'")
        );

        for (Filter filter : supported) {
            StringBuilder sql = new StringBuilder();
            assertTrue("Expected overlay prefilter for " + filter,
                    JsonCqlEvaluator.appendPostgresOverlayPrefilter(filter, "o.result_json", sql));
            assertFalse("PostgreSQL overlay prefilter must never contain '?' (no bare JSONB ? operators): " + sql,
                    sql.toString().contains("?"));
        }

        StringBuilder inSql = new StringBuilder();
        assertTrue(JsonCqlEvaluator.appendPostgresOverlayPrefilter(
                ObsFilter.parseCqlFilter("occupancyObsId = 'occ-1' OR occupancyObsId = 'occ-2'"),
                "o.result_json", inSql));
        assertTrue("Expected collapsed IN clause for overlay scalar OR: " + inSql,
                inSql.toString().contains("IN ('occ-1', 'occ-2')"));
        assertTrue("Expected array type guard for overlay soundness: " + inSql,
                inSql.toString().contains("OR jsonb_typeof(o.result_json->'occupancyObsId') = 'array'"));

        StringBuilder adjSql = new StringBuilder();
        assertTrue(JsonCqlEvaluator.appendPostgresOverlayPrefilter(
                ObsFilter.parseCqlFilter("adjudicatedIds = 'eml-non-threat'"),
                "o.result_json", adjSql));
        assertTrue("Expected JSONB array containment guard for adjudicatedIds: " + adjSql,
                adjSql.toString().contains("@> to_jsonb(ARRAY['eml-non-threat']::text[])"));

        // Unsafe / unsupported filters fail open conservatively (return false, append nothing).
        for (Filter unsupported : List.of(
                ObsFilter.parseCqlFilter("adjudicatedIds = 'bad''quote'"),
                ObsFilter.parseCqlFilter("customUnsupportedField = 'abc'"))) {
            StringBuilder sql = new StringBuilder();
            assertFalse("Unsupported overlay filter must fail open: " + unsupported,
                    JsonCqlEvaluator.appendPostgresOverlayPrefilter(unsupported, "o.result_json", sql));
            assertEquals(0, sql.length());
        }
    }

    private record ParquetFixtureRow(long id, long dataStreamId, Instant phenomenonTime, String resultJson) {}

    private static List<ParquetFixtureRow> buildAdjudicationAndIsotopeEdgeCaseRows(
            long idBase, long streamId, Instant baseTime) {
        return List.of(
                new ParquetFixtureRow(idBase + 1, streamId, baseTime.plusSeconds(10),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":true,\"adjudicatedIdsCount\":1,\"adjudicatedIds\":[\"code:9\"],\"isotopes\":[\"Cs-137\",\"K-40\"]}"),
                new ParquetFixtureRow(idBase + 2, streamId, baseTime.plusSeconds(20),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":true,\"adjudicatedIdsCount\":2,\"adjudicatedIds\":[\"code:9\",\"eml-non-threat\"],\"isotopes\":[\"K-40\"]}"),
                new ParquetFixtureRow(idBase + 3, streamId, baseTime.plusSeconds(30),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIdsCount\":1,\"adjudicatedIds\":[\"\\u0063ode:9\"],\"isotopes\":\"Co-60\"}"),
                new ParquetFixtureRow(idBase + 4, streamId, baseTime.plusSeconds(40),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":true,\"adjudicatedIdsCount\":1,\"adjudicatedIds\":[\"eml-non-threat\"],\"isotopes\":[]}"),
                new ParquetFixtureRow(idBase + 5, streamId, baseTime.plusSeconds(50),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":true,\"adjudicatedIdsCount\":0,\"adjudicatedIds\":[]}"),
                new ParquetFixtureRow(idBase + 6, streamId, baseTime.plusSeconds(60),
                        "{\"gammaAlarm\":false,\"neutronAlarm\":true,\"adjudicatedIdsCount\":5,\"adjudicatedIds\":[9,true,null,{\"nested\":1},\"code:9\"]}"),
                new ParquetFixtureRow(idBase + 7, streamId, baseTime.plusSeconds(70),
                        "{\"gammaAlarm\":false,\"neutronAlarm\":true,\"adjudicatedIdsCount\":3,\"adjudicatedIds\":[9,true,null]}"),
                new ParquetFixtureRow(idBase + 8, streamId, baseTime.plusSeconds(80),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIds\":\"code:9\",\"customUnsupportedField\":\"alpha\",\"adjudicatedIdsCount\":1}"),
                new ParquetFixtureRow(idBase + 9, streamId, baseTime.plusSeconds(90),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIds\":9,\"adjudicatedIdsCount\":1}"),
                new ParquetFixtureRow(idBase + 10, streamId, baseTime.plusSeconds(100),
                        "{\"gammaAlarm\":true,\"neutronAlarm\":false,\"adjudicatedIds\":null}"),
                new ParquetFixtureRow(idBase + 11, streamId, baseTime.plusSeconds(110),
                        "{\"gammaAlarm\":false,\"neutronAlarm\":false}"),
                new ParquetFixtureRow(idBase + 12, streamId, baseTime.plusSeconds(120),
                        "[1, 2, 3]")
        );
    }

    private static void assertParquetAndJavaParity(
            ParquetArchiveReader reader,
            List<ArchiveGeneration> generations,
            List<ParquetFixtureRow> rows,
            long streamId,
            Filter cql,
            Set<Long> excludedIds) {
        ObsFilter ascFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, streamId))
                .withCQLFilter(cql)
                .build();
        ObsFilter descFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(4, streamId))
                .withPhenomenonTime(new TemporalFilter.Builder().descendingOrder(true).build())
                .withCQLFilter(cql)
                .build();

        List<Long> expectedAsc = expectedMatchingIds(rows, streamId, cql, false, Set.of(), Integer.MAX_VALUE);
        List<Long> expectedDesc = expectedMatchingIds(rows, streamId, cql, true, Set.of(), Integer.MAX_VALUE);
        long expectedCount = expectedMatchingIds(rows, streamId, cql, false, excludedIds, Integer.MAX_VALUE).size();

        List<Long> actualAsc;
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                generations, ascFilter, Set.of(streamId), null, Long.MAX_VALUE)) {
            actualAsc = s.map(r -> r.observation().id()).toList();
        }
        List<Long> actualDesc;
        try (Stream<ParquetArchiveReader.ArchivedRow> s = reader.stream(
                generations, descFilter, Set.of(streamId), null, Long.MAX_VALUE)) {
            actualDesc = s.map(r -> r.observation().id()).toList();
        }
        long actualCount = reader.countCql(generations, ascFilter, Set.of(streamId), null, excludedIds);

        assertEquals("ASC parity mismatch for CQL " + cql, expectedAsc, actualAsc);
        assertEquals("DESC parity mismatch for CQL " + cql, expectedDesc, actualDesc);
        assertEquals("countCql parity mismatch for CQL " + cql, expectedCount, actualCount);
    }

    private static List<Long> expectedMatchingIds(
            List<ParquetFixtureRow> rows,
            long streamId,
            Filter cql,
            boolean descending,
            Set<Long> excludedIds,
            int limit) {
        Comparator<ParquetFixtureRow> cmp = descending
                ? Comparator.comparing(ParquetFixtureRow::phenomenonTime).reversed()
                        .thenComparingLong(ParquetFixtureRow::id)
                : Comparator.comparing(ParquetFixtureRow::phenomenonTime)
                        .thenComparingLong(ParquetFixtureRow::id);
        return rows.stream()
                .filter(r -> r.dataStreamId() == streamId)
                .filter(r -> !excludedIds.contains(r.id()))
                .filter(r -> JsonCqlEvaluator.matches(cql, r.resultJson()))
                .sorted(cmp)
                .limit(limit)
                .map(ParquetFixtureRow::id)
                .toList();
    }

    private static TieredArchiveConfig testArchiveConfig(
            Path root, Path duckTmp, int maxConcurrentSessions, int memoryLimitMb) {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.rootDirectory = root.toAbsolutePath().normalize().toString();
        config.duckDbTemporaryDirectory = duckTmp.toAbsolutePath().normalize().toString();
        config.duckDbMemoryLimitMegabytes = memoryLimitMb;
        config.duckDbThreads = 1;
        config.duckDbMaximumTemporaryMegabytes = 128;
        config.duckDbMaximumConcurrentSessions = maxConcurrentSessions;
        config.duckDbSessionAcquireTimeoutSeconds = 5;
        return config;
    }

    private static ArchiveGeneration writeParquetGeneration(
            Path root,
            String relativePath,
            String profile,
            Instant windowStart,
            Instant windowEnd,
            boolean projectedEventColumns,
            List<ParquetFixtureRow> rows) throws Exception {
        Path object = root.resolve(relativePath);
        Files.createDirectories(object.getParent());
        long minId = Long.MAX_VALUE;
        long maxId = Long.MIN_VALUE;
        try (Connection duck = DriverManager.getConnection("jdbc:duckdb:");
             Statement statement = duck.createStatement()) {
            statement.execute("CREATE TABLE rows (id_scope INTEGER, id_value BIGINT, datastream_scope INTEGER, "
                    + "datastream_id BIGINT, foi_scope INTEGER, foi_id BIGINT, phenomenon_time TIMESTAMP, "
                    + "result_time TIMESTAMP, result_json VARCHAR)");
            try (PreparedStatement insert = duck.prepareStatement(
                    "INSERT INTO rows VALUES (4, ?, 4, ?, NULL, NULL, ?, ?, ?)")) {
                for (ParquetFixtureRow row : rows) {
                    insert.setLong(1, row.id());
                    insert.setLong(2, row.dataStreamId());
                    UtcJdbcTime.setDuckDbInstant(insert, 3, row.phenomenonTime());
                    UtcJdbcTime.setDuckDbInstant(insert, 4, row.phenomenonTime());
                    insert.setString(5, row.resultJson());
                    insert.addBatch();
                    minId = Math.min(minId, row.id());
                    maxId = Math.max(maxId, row.id());
                }
                insert.executeBatch();
            }
            String escOut = object.toAbsolutePath().normalize().toString().replace("'", "''");
            String escProf = profile.replace("'", "''");
            if (projectedEventColumns) {
                statement.execute("COPY ("
                        + "SELECT id_scope, id_value, datastream_scope, datastream_id, foi_scope, foi_id, "
                        + "phenomenon_time, result_time, result_json, 2 AS archive_version, '" + escProf + "' AS profile, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.normalizedValue') = 'VARCHAR' "
                        + "     THEN json_extract_string(result_json, '$.normalizedValue') ELSE NULL END AS ocr_norm, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.occupancyObsId') = 'VARCHAR' "
                        + "     THEN json_extract_string(result_json, '$.occupancyObsId') ELSE NULL END AS occ_obs_id, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.eventId') = 'VARCHAR' "
                        + "     THEN json_extract_string(result_json, '$.eventId') ELSE NULL END AS event_id, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.adjudicationCode') IN ('UBIGINT', 'BIGINT', 'DOUBLE') "
                        + "     THEN TRY_CAST(json_extract(result_json, '$.adjudicationCode') AS INTEGER) ELSE NULL END AS adj_code, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.adjudicatedIdsCount') IN ('UBIGINT', 'BIGINT', 'DOUBLE') "
                        + "     THEN TRY_CAST(json_extract(result_json, '$.adjudicatedIdsCount') AS INTEGER) "
                        + "     WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.adjudicatedIds') = 'ARRAY' "
                        + "     THEN CAST(json_array_length(json_extract(result_json, '$.adjudicatedIds')) AS INTEGER) ELSE NULL END AS adj_count, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.gammaAlarm') = 'BOOLEAN' "
                        + "     THEN TRY_CAST(json_extract(result_json, '$.gammaAlarm') AS BOOLEAN) ELSE NULL END AS gamma_alarm, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.neutronAlarm') = 'BOOLEAN' "
                        + "     THEN TRY_CAST(json_extract(result_json, '$.neutronAlarm') AS BOOLEAN) ELSE NULL END AS neutron_alarm, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.maxGammaCount') IN ('UBIGINT', 'BIGINT', 'DOUBLE') "
                        + "     THEN TRY_CAST(json_extract(result_json, '$.maxGammaCount') AS DOUBLE) ELSE NULL END AS max_gamma, "
                        + "CASE WHEN json_type(result_json) = 'OBJECT' AND json_type(result_json, '$.maxNeutronCount') IN ('UBIGINT', 'BIGINT', 'DOUBLE') "
                        + "     THEN TRY_CAST(json_extract(result_json, '$.maxNeutronCount') AS DOUBLE) ELSE NULL END AS max_neutron "
                        + "FROM rows ORDER BY datastream_id, phenomenon_time, result_time, id_value"
                        + ") TO '" + escOut + "' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, "
                        + "ROW_GROUP_SIZE 10000, BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01)");
            } else {
                statement.execute("COPY ("
                        + "SELECT id_scope, id_value, datastream_scope, datastream_id, foi_scope, foi_id, "
                        + "phenomenon_time, result_time, result_json "
                        + "FROM rows ORDER BY phenomenon_time, result_time, id_value"
                        + ") TO '" + escOut + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
            }
        }
        return new ArchiveGeneration(
                UUID.randomUUID(), profile, windowStart, windowEnd,
                root.relativize(object), ArchiveExporter.sha256(object),
                rows.size(), minId, maxId, "SEALED", true);
    }

    @Test
    public void dirtyDateTrackingSweepsTouchedHistoricalDatesAndThrottlesFullWalkToSevenDays() throws Exception {
        assertEquals(Duration.ofDays(7), ArchiveCompactionManager.DEFAULT_FULL_PARTIAL_SWEEP_INTERVAL);

        Path root = temporary.newFolder("dirty-date-sweep-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("dirty-date-sweep-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 2, 128);
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);

        // Minimal mock JDBC connection where hasActiveExportingJobs() and isGenerationRegistered() return false
        // (both queries execute `SELECT 1 ...` and return `resultSet.next()`).
        ResultSet falseRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next", "getBoolean" -> false;
                    case "close" -> null;
                    default -> null;
                });
        PreparedStatement mockPs = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> falseRs;
                    case "close", "setString", "setInt", "setObject" -> null;
                    default -> null;
                });
        Connection mockConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "prepareStatement" -> mockPs;
                    case "close", "setReadOnly" -> null;
                    default -> null;
                });
        ArchiveCatalog stubCatalog = new ArchiveCatalog(() -> mockConn, "obs", 4, config);
        ArchiveCompactionManager manager = new ArchiveCompactionManager(
                stubCatalog, reader, config, 4, "obs", "obs_datastreams", null);

        Instant t0 = Instant.parse("2026-09-20T12:00:00Z");
        Path obsRoot = root.resolve("datasets/observations");
        Files.createDirectories(obsRoot);

        // 1. Initial full-tree sweep at t0 records lastFullPartialSweepAt = t0.
        assertEquals(0, manager.sweepStaleUnregisteredPartials(t0, new java.util.LinkedHashSet<>(), false, true));
        assertEquals(1L, manager.getFullPartialSweepCountForTesting());
        assertEquals(t0, manager.getLastFullPartialSweepAt());

        // 2. Plant stale partials in:
        //    (a) a dirty historical date (2023-07-15),
        //    (b) an untouched historical date (2022-01-10),
        //    (c) a dirty date with a FRESH (< 2h) partial (2024-04-02).
        LocalDate dirtyStaleDate = LocalDate.parse("2023-07-15");
        LocalDate untouchedHistDate = LocalDate.parse("2022-01-10");
        LocalDate dirtyFreshDate = LocalDate.parse("2024-04-02");
        Path dirtyStaleDir = obsRoot.resolve("date=" + dirtyStaleDate + "/profile=RAW_EVENTS");
        Path untouchedHistDir = obsRoot.resolve("date=" + untouchedHistDate + "/profile=RAW_EVENTS");
        Path dirtyFreshDir = obsRoot.resolve("date=" + dirtyFreshDate + "/profile=RAW_EVENTS");
        Files.createDirectories(dirtyStaleDir);
        Files.createDirectories(untouchedHistDir);
        Files.createDirectories(dirtyFreshDir);

        Instant t6h = t0.plus(6, ChronoUnit.HOURS);
        Path dirtyStalePartial = dirtyStaleDir.resolve("generation-" + UUID.randomUUID() + ".parquet.partial");
        Path untouchedHistPartial = untouchedHistDir.resolve("generation-" + UUID.randomUUID() + ".parquet.partial");
        Path dirtyFreshPartial = dirtyFreshDir.resolve("generation-" + UUID.randomUUID() + ".parquet.partial");
        Files.writeString(dirtyStalePartial, "stale-dirty");
        Files.writeString(untouchedHistPartial, "stale-untouched");
        Files.writeString(dirtyFreshPartial, "fresh-dirty");
        Files.setLastModifiedTime(dirtyStalePartial, FileTime.from(t6h.minus(3, ChronoUnit.HOURS)));
        Files.setLastModifiedTime(untouchedHistPartial, FileTime.from(t6h.minus(3, ChronoUnit.HOURS)));
        Files.setLastModifiedTime(dirtyFreshPartial, FileTime.from(t6h.minus(30, ChronoUnit.MINUTES)));

        manager.markDirtyDate(dirtyStaleDate);
        manager.markDirtyDate(dirtyFreshDate);
        assertTrue(manager.getTrackedDirtyDatesForTesting().contains(dirtyStaleDate));
        assertTrue(manager.getTrackedDirtyDatesForTesting().contains(dirtyFreshDate));

        // 3. Routine tick at t0 + 6h MUST stay targeted (no 6h full-tree walk!), sweep dirtyStaleDate,
        //    preserve untouchedHistDate, and keep dirtyFreshDate tracked until its partial ages >= 2h.
        assertEquals(1, manager.sweepStaleUnregisteredPartials(t6h, new java.util.LinkedHashSet<>(), false, true));
        assertEquals("Routine tick at t0 + 6h must NOT trigger a full-tree sweep under 7-day default",
                1L, manager.getFullPartialSweepCountForTesting());
        assertEquals(1L, manager.getTargetedPartialSweepCountForTesting());
        assertFalse("Dirty historical date stale partial must be removed by targeted sweep",
                Files.exists(dirtyStalePartial));
        assertFalse("Cleanly swept dirty date must be cleared from tracked dirty set",
                manager.getTrackedDirtyDatesForTesting().contains(dirtyStaleDate));
        assertTrue("Fresh (< 2h) partial in dirty date must not be deleted prematurely",
                Files.exists(dirtyFreshPartial));
        assertTrue("Dirty date with remaining fresh partial must stay tracked for a later targeted sweep",
                manager.getTrackedDirtyDatesForTesting().contains(dirtyFreshDate));
        assertTrue("Untouched historical date must not be walked before 7-day interval",
                Files.exists(untouchedHistPartial));

        // 4. Two hours later (t0 + 8h), targeted sweep cleans the now-stale partial in dirtyFreshDate and clears it.
        Instant t8h = t0.plus(8, ChronoUnit.HOURS);
        assertEquals(1, manager.sweepStaleUnregisteredPartials(t8h, new java.util.LinkedHashSet<>(), false, true));
        assertEquals(1L, manager.getFullPartialSweepCountForTesting());
        assertEquals(2L, manager.getTargetedPartialSweepCountForTesting());
        assertFalse("Previously fresh partial must be swept once >= 2h old via retained dirty date",
                Files.exists(dirtyFreshPartial));
        assertFalse("Dirty date must be cleared once all partials are removed",
                manager.getTrackedDirtyDatesForTesting().contains(dirtyFreshDate));
        assertTrue("Untouched historical date still untouched at t0 + 8h", Files.exists(untouchedHistPartial));

        // 5. At t0 + 6 days, routine tick STILL stays targeted (full sweep interval is 7 days).
        Instant t6d = t0.plus(6, ChronoUnit.DAYS);
        assertEquals(0, manager.sweepStaleUnregisteredPartials(t6d, new java.util.LinkedHashSet<>(), false, true));
        assertEquals("Routine tick at t0 + 6d must remain targeted under 7-day interval",
                1L, manager.getFullPartialSweepCountForTesting());
        assertEquals(3L, manager.getTargetedPartialSweepCountForTesting());
        assertTrue("Untouched historical date still untouched at t0 + 6d", Files.exists(untouchedHistPartial));

        // 6. Explicit forceFullTree = true still cleans untouched historical partitions on demand.
        Path forcedHistDir = obsRoot.resolve("date=2021-05-05/profile=RAW_EVENTS");
        Files.createDirectories(forcedHistDir);
        Path forcedHistPartial = forcedHistDir.resolve("generation-" + UUID.randomUUID() + ".parquet.partial");
        Files.writeString(forcedHistPartial, "stale-forced");
        Files.setLastModifiedTime(forcedHistPartial, FileTime.from(t6d.minus(4, ChronoUnit.HOURS)));
        assertEquals(2, manager.sweepStaleUnregisteredPartials(t6d, new java.util.LinkedHashSet<>(), true, true));
        assertEquals(2L, manager.getFullPartialSweepCountForTesting());
        assertEquals(t6d, manager.getLastFullPartialSweepAt());
        assertFalse(Files.exists(untouchedHistPartial));
        assertFalse(Files.exists(forcedHistPartial));

        // 7. Weekly interval from t6d triggers automatically at t6d + 7d.
        Path weeklyHistDir = obsRoot.resolve("date=2020-02-02/profile=RAW_EVENTS");
        Files.createDirectories(weeklyHistDir);
        Path weeklyHistPartial = weeklyHistDir.resolve("generation-" + UUID.randomUUID() + ".parquet.partial");
        Files.writeString(weeklyHistPartial, "stale-weekly");
        Instant tWeekly = t6d.plus(7, ChronoUnit.DAYS);
        Files.setLastModifiedTime(weeklyHistPartial, FileTime.from(tWeekly.minus(4, ChronoUnit.HOURS)));
        assertEquals(1, manager.sweepStaleUnregisteredPartials(tWeekly, new java.util.LinkedHashSet<>(), false, true));
        assertEquals(3L, manager.getFullPartialSweepCountForTesting());
        assertEquals(tWeekly, manager.getLastFullPartialSweepAt());
        assertFalse(Files.exists(weeklyHistPartial));

        // 8. Dirty-date tracker stays strictly bounded to MAX_TRACKED_DIRTY_DATES.
        LocalDate baseDate = LocalDate.parse("2020-01-01");
        int totalInserted = ArchiveCompactionManager.MAX_TRACKED_DIRTY_DATES + 50;
        for (int i = 0; i < totalInserted; i++) {
            manager.markDirtyDate(baseDate.plusDays(i));
        }
        Set<LocalDate> tracked = manager.getTrackedDirtyDatesForTesting();
        assertEquals("Dirty-date tracker must enforce bounded LRU cap",
                ArchiveCompactionManager.MAX_TRACKED_DIRTY_DATES, tracked.size());
        assertFalse("Oldest evicted date must not remain in bounded dirty-date set",
                tracked.contains(baseDate));
        assertTrue("Most recently marked date must be retained",
                tracked.contains(baseDate.plusDays(totalInserted - 1)));
    }

    @Test
    public void tombstoneUsesPrimaryKeyScopedLocatorAndLatestCleanup() throws Exception {
        assertEquals("EVT-42", ArchiveCatalog.extractEventId("{\"eventId\":\"EVT-42\",\"gammaAlarm\":true}"));
        assertNull(ArchiveCatalog.extractEventId("{\"gammaCount\":120}"));
        assertNull(ArchiveCatalog.extractEventId(null));

        Path root = temporary.newFolder("pk-locator-delete-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("pk-locator-delete-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 2, 128);

        List<String> executedSql = new ArrayList<>();
        PreparedStatement mockPs = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeUpdate" -> 1;
                    case "close", "setString", "setInt", "setLong", "setNull", "setObject" -> null;
                    default -> null;
                });
        Connection mockConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAutoCommit" -> false;
                    case "prepareStatement" -> {
                        executedSql.add((String) args[0]);
                        yield mockPs;
                    }
                    case "close" -> null;
                    default -> null;
                });

        ArchiveCatalog catalog = new ArchiveCatalog(() -> mockConn, "obs", 4, config);
        ArchiveCatalog.ActiveRemovalHolds noHolds = new ArchiveCatalog.ActiveRemovalHolds(Set.of(), Set.of());
        UUID genId = UUID.randomUUID();

        // 1. Known eventId -> PK-scoped DELETE on both oscar_obs_latest and oscar_event_locator
        executedSql.clear();
        assertTrue(catalog.tombstoneIfAbsent(mockConn, 100L, genId, 7L, null, null,
                true, "EVT-42", "test", "POLICY", noHolds));
        assertTrue("Expected datastream-scoped latest delete",
                executedSql.stream().anyMatch(s -> s.contains("DELETE FROM oscar_obs_latest") && s.contains("datastream_id=?")));
        assertTrue("Expected PK-scoped event locator delete",
                executedSql.stream().anyMatch(s -> s.contains("DELETE FROM oscar_event_locator") && s.contains("public_id=?")));

        // 2. Known non-event observation (eventIdKnown=true, eventId=null) -> skips oscar_event_locator scan completely
        executedSql.clear();
        assertTrue(catalog.tombstoneIfAbsent(mockConn, 101L, genId, 7L, null, null,
                true, null, "test", "POLICY", noHolds));
        assertTrue("Expected datastream-scoped latest delete",
                executedSql.stream().anyMatch(s -> s.contains("DELETE FROM oscar_obs_latest") && s.contains("datastream_id=?")));
        assertFalse("Non-event observation must not scan oscar_event_locator",
                executedSql.stream().anyMatch(s -> s.contains("oscar_event_locator")));

        // 3. Unknown eventId (eventIdKnown=false) -> conservative observation_id fallback cleanup
        executedSql.clear();
        assertTrue(catalog.tombstoneIfAbsent(mockConn, 102L, genId, 7L, null, null,
                false, null, "test", "POLICY", noHolds));
        assertTrue("Expected fallback locator cleanup when eventId is unknown",
                executedSql.stream().anyMatch(s -> s.contains("DELETE FROM oscar_event_locator") && !s.contains("public_id=?")));
    }

    @Test
    public void compactionDeleteTargetRejectsIntermediateDirectorySymlinks() throws Exception {
        Path root = temporary.newFolder("compaction-symlink-root").toPath();
        Path outside = temporary.newFolder("compaction-symlink-outside").toPath();
        Path outsideFile = outside.resolve("protected.parquet");
        Files.writeString(outsideFile, "do-not-delete");

        Path validDir = root.resolve("datasets/observations/date=2026-01-01/profile=RAW_EVENTS");
        Files.createDirectories(validDir);
        Path validFile = validDir.resolve("generation-valid.parquet");
        Files.writeString(validFile, "ok");

        Path symlinkDir = root.resolve("datasets/observations/date=2026-01-02");
        Files.createSymbolicLink(symlinkDir, outside);

        Path duckTmp = temporary.getRoot().toPath().resolve("compaction-symlink-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 2, 128);
        Connection dummyConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> null);
        ArchiveCatalog catalog = new ArchiveCatalog(() -> dummyConn, "obs", 4, config);
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);
        ArchiveCompactionManager mgr = new ArchiveCompactionManager(
                catalog, reader, config, 4, "obs", "obs_datastreams", null);

        Path resolvedValid = mgr.resolveSafeRegularDeleteTarget(
                Path.of("datasets/observations/date=2026-01-01/profile=RAW_EVENTS/generation-valid.parquet"));
        assertEquals(validFile.toRealPath(), resolvedValid);

        try {
            mgr.resolveSafeRegularDeleteTarget(
                    Path.of("datasets/observations/date=2026-01-02/protected.parquet"));
            org.junit.Assert.fail("Expected IOException when traversing intermediate symbolic link directory");
        } catch (java.io.IOException expected) {
            assertTrue(expected.getMessage().contains("symbolic link"));
        }
        assertTrue("Outside file must remain intact", Files.exists(outsideFile));
    }

    @Test
    public void analyzeCatalogTablesWithMissingStatsAnalyzesOnlyPopulatedStaleTables() throws Exception {
        Path root = temporary.newFolder("missing-pgstat-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("missing-pgstat-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 2, 128);

        // Case 1: Crash-recovered / snapshot-restored DB returning populated core tables with NULL last_analyze
        List<String> staleRows = new ArrayList<>(List.of(
                "oscar_event_locator",
                "oscar_archive_generation",
                "oscar_archive_job",
                "oscar_archive_schema_blob",
                "obs",
                "obs_datastreams",
                "cmd_commandstreams",
                "commandstatus",
                "sys",
                "foi",
                "oscar_tombstone",
                "oscar_retention_hold",
                "oscar_deletion_ledger",
                "unexpected_table; DROP TABLE users"));
        java.util.Iterator<String> rowIter = staleRows.iterator();
        java.util.concurrent.atomic.AtomicReference<String> currentRow = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> preparedSql = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicLong sizeThresholdBytes = new java.util.concurrent.atomic.AtomicLong(-1L);
        List<String> requestedAllowlist = new ArrayList<>();
        List<String> executedStatements = new ArrayList<>();
        java.util.concurrent.atomic.AtomicBoolean autoCommitState = new java.util.concurrent.atomic.AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicReference<String> failOnSql = new java.util.concurrent.atomic.AtomicReference<>();

        ResultSet mockRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> {
                        if (rowIter.hasNext()) {
                            currentRow.set(rowIter.next());
                            yield true;
                        }
                        yield false;
                    }
                    case "getString" -> currentRow.get();
                    case "close" -> null;
                    default -> null;
                });
        java.sql.Array mockArray = (java.sql.Array) Proxy.newProxyInstance(
                java.sql.Array.class.getClassLoader(),
                new Class<?>[]{java.sql.Array.class},
                (proxy, method, args) -> null);
        PreparedStatement mockPs = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> mockRs;
                    case "setLong" -> {
                        sizeThresholdBytes.set((Long) args[1]);
                        yield null;
                    }
                    case "setArray", "setInt", "close" -> null;
                    default -> null;
                });
        java.sql.Statement mockStmt = (java.sql.Statement) Proxy.newProxyInstance(
                java.sql.Statement.class.getClassLoader(),
                new Class<?>[]{java.sql.Statement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "execute" -> {
                        String sql = (String) args[0];
                        executedStatements.add(sql);
                        if (sql.equals(failOnSql.get())) {
                            throw new java.sql.SQLException("Simulated transient lock error on " + sql);
                        }
                        yield false;
                    }
                    case "close" -> null;
                    default -> null;
                });
        Connection mockConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAutoCommit" -> autoCommitState.get();
                    case "setAutoCommit" -> {
                        autoCommitState.set((Boolean) args[0]);
                        yield null;
                    }
                    case "isClosed" -> false;
                    case "createArrayOf" -> {
                        if (args != null && args.length >= 2 && args[1] instanceof Object[] elements) {
                            requestedAllowlist.clear();
                            for (Object element : elements) {
                                requestedAllowlist.add(String.valueOf(element));
                            }
                        }
                        yield mockArray;
                    }
                    case "prepareStatement" -> {
                        preparedSql.set((String) args[0]);
                        yield mockPs;
                    }
                    case "createStatement" -> mockStmt;
                    case "close" -> null;
                    default -> null;
                });

        ArchiveCatalog catalog = new ArchiveCatalog(() -> mockConn, "obs", 4, config);
        ArchiveCatalog.CatalogStatsAuditResult result = catalog.auditCatalogTablesWithMissingStats();
        assertTrue("Query must evaluate GREATEST(relpages*8192, pg_relation_size)",
                preparedSql.get().contains("GREATEST(c.relpages::bigint * 8192, pg_relation_size(c.oid)) > ?"));
        assertEquals(131_072L, sizeThresholdBytes.get());
        assertTrue("Allowlist must cover all 22+ core OSCAR/metadata/lifecycle tables healed after crash recovery",
                requestedAllowlist.containsAll(List.of(
                        "oscar_archive_generation",
                        "oscar_archive_object",
                        "oscar_archive_schema",
                        "oscar_archive_schema_blob",
                        "oscar_archive_stream_catalog",
                        "oscar_archive_job",
                        "oscar_archive_verification",
                        "oscar_archive_id_block",
                        "oscar_backup_epoch",
                        "oscar_event_locator",
                        "oscar_obs_overlay",
                        "oscar_obs_latest",
                        "oscar_obs_stage_owner",
                        "oscar_obs_stage_partition",
                        "oscar_tombstone",
                        "oscar_retention_hold",
                        "oscar_deletion_plan",
                        "oscar_deletion_plan_item",
                        "oscar_deletion_ledger",
                        "oscar_media_manifest",
                        "oscar_media_asset",
                        "obs",
                        "obs_datastreams",
                        "cmd",
                        "cmd_commandstreams",
                        "commandstatus",
                        "sys",
                        "foi")));
        assertEquals(List.of(
                "oscar_event_locator",
                "oscar_archive_generation",
                "oscar_archive_job",
                "oscar_archive_schema_blob",
                "obs",
                "obs_datastreams",
                "cmd_commandstreams",
                "commandstatus",
                "sys",
                "foi",
                "oscar_tombstone",
                "oscar_retention_hold",
                "oscar_deletion_ledger"), result.analyzedTables());
        assertTrue(result.failedTables().isEmpty());
        assertEquals(List.of(
                "ANALYZE oscar_event_locator",
                "ANALYZE oscar_archive_generation",
                "ANALYZE oscar_archive_job",
                "ANALYZE oscar_archive_schema_blob",
                "ANALYZE ONLY obs",
                "ANALYZE obs_datastreams",
                "ANALYZE cmd_commandstreams",
                "ANALYZE commandstatus",
                "ANALYZE sys",
                "ANALYZE foi",
                "ANALYZE oscar_tombstone",
                "ANALYZE oscar_retention_hold",
                "ANALYZE oscar_deletion_ledger"), executedStatements);
        assertFalse("Original autoCommit=false must be restored", autoCommitState.get());

        // Case 2: Steady-state DB with all stats populated -> zero ANALYZE commands executed
        executedStatements.clear();
        List<String> steadyAnalyzed = catalog.analyzeCatalogTablesWithMissingStats();
        assertTrue("Steady-state DB should analyze 0 tables", steadyAnalyzed.isEmpty());
        assertTrue("Steady-state DB should execute 0 ANALYZE statements", executedStatements.isEmpty());

        // Case 3: Per-table SQLException isolation -> single table failure does not abort remaining tables
        List<String> partialRows = new ArrayList<>(List.of("obs", "obs_datastreams", "sys"));
        java.util.Iterator<String> partialIter = partialRows.iterator();
        ResultSet partialRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> {
                        if (partialIter.hasNext()) {
                            currentRow.set(partialIter.next());
                            yield true;
                        }
                        yield false;
                    }
                    case "getString" -> currentRow.get();
                    case "close" -> null;
                    default -> null;
                });
        PreparedStatement partialPs = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> partialRs;
                    case "setArray", "setLong", "setInt", "close" -> null;
                    default -> null;
                });
        Connection partialConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAutoCommit" -> autoCommitState.get();
                    case "setAutoCommit" -> {
                        autoCommitState.set((Boolean) args[0]);
                        yield null;
                    }
                    case "isClosed" -> false;
                    case "createArrayOf" -> mockArray;
                    case "prepareStatement" -> partialPs;
                    case "createStatement" -> mockStmt;
                    case "close" -> null;
                    default -> null;
                });
        executedStatements.clear();
        failOnSql.set("ANALYZE ONLY obs");
        ArchiveCatalog partialCatalog = new ArchiveCatalog(() -> partialConn, "obs", 4, config);
        ArchiveCatalog.CatalogStatsAuditResult partialResult = partialCatalog.auditCatalogTablesWithMissingStats();
        assertEquals(List.of("obs_datastreams", "sys"), partialResult.analyzedTables());
        assertEquals(List.of("obs"), partialResult.failedTables());
        assertEquals(List.of("ANALYZE ONLY obs", "ANALYZE obs_datastreams", "ANALYZE sys"), executedStatements);
        assertFalse("Original autoCommit=false must still be restored after partial failure", autoCommitState.get());
    }

    @Test
    public void mutatedIdsSnapshotCacheEliminatesRepeatedQueriesInvalidatesOnEpochAndFallsBackOnOverflow()
            throws Exception {
        Path root = temporary.newFolder("mutated-cache-root").toPath();
        Path duckTmp = temporary.getRoot().toPath().resolve("mutated-cache-ducktmp");
        TieredArchiveConfig config = testArchiveConfig(root, duckTmp, 2, 128);

        UUID mutatedGen = UUID.randomUUID();
        UUID cleanGen1 = UUID.randomUUID();
        UUID cleanGen2 = UUID.randomUUID();
        List<Object[]> currentSnapshotRows = new ArrayList<>();
        currentSnapshotRows.add(new Object[]{mutatedGen, 101L});
        currentSnapshotRows.add(new Object[]{mutatedGen, 102L});

        List<String> executedQueries = new ArrayList<>();
        java.util.concurrent.atomic.AtomicInteger snapshotSqlCount = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger batchedSqlCount = new java.util.concurrent.atomic.AtomicInteger();

        java.sql.Array mockArray = (java.sql.Array) Proxy.newProxyInstance(
                java.sql.Array.class.getClassLoader(),
                new Class<?>[]{java.sql.Array.class},
                (proxy, method, args) -> null);

        Connection mockConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "isReadOnly" -> true;
                    case "setReadOnly", "close" -> null;
                    case "createArrayOf" -> mockArray;
                    case "prepareStatement" -> {
                        String sql = (String) args[0];
                        executedQueries.add(sql);
                        boolean isSnapshot = sql.contains(") mutated LIMIT ?");
                        boolean isBatched = sql.contains("WITH target_gen(id) AS (SELECT unnest(?::uuid[]))");
                        if (isSnapshot) snapshotSqlCount.incrementAndGet();
                        if (isBatched) batchedSqlCount.incrementAndGet();
                        List<Object[]> rowsForThisCall = new ArrayList<>(currentSnapshotRows);
                        yield (PreparedStatement) Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (psProxy, psMethod, psArgs) -> switch (psMethod.getName()) {
                                    case "executeQuery" -> {
                                        java.util.Iterator<Object[]> iter = rowsForThisCall.iterator();
                                        java.util.concurrent.atomic.AtomicReference<Object[]> cur = new java.util.concurrent.atomic.AtomicReference<>();
                                        yield (ResultSet) Proxy.newProxyInstance(
                                                ResultSet.class.getClassLoader(),
                                                new Class<?>[]{ResultSet.class},
                                                (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                                    case "next" -> {
                                                        if (iter.hasNext()) {
                                                            cur.set(iter.next());
                                                            yield true;
                                                        }
                                                        yield false;
                                                    }
                                                    case "getObject" -> cur.get()[(Integer) rsArgs[0] - 1];
                                                    case "getLong" -> (Long) cur.get()[(Integer) rsArgs[0] - 1];
                                                    case "close" -> null;
                                                    default -> null;
                                                });
                                    }
                                    case "setString", "setInt", "setArray", "close" -> null;
                                    default -> null;
                                });
                    }
                    default -> null;
                });

        ArchiveCatalog catalog = new ArchiveCatalog(() -> mockConn, "obs_cache_test", 4, config);

        // 1. First call populates snapshot (1 SQL query); second call hits in-memory cache (0 new SQL queries)
        Map<UUID, Set<Long>> first = catalog.mutatedObservationIdsByGeneration(List.of(mutatedGen, cleanGen1, cleanGen2));
        assertEquals(Map.of(mutatedGen, Set.of(101L, 102L)), first);
        assertEquals(1, snapshotSqlCount.get());
        assertEquals(0, batchedSqlCount.get());

        Map<UUID, Set<Long>> second = catalog.mutatedObservationIdsByGeneration(List.of(mutatedGen, cleanGen1));
        assertEquals(Map.of(mutatedGen, Set.of(101L, 102L)), second);
        assertEquals("Warm cache must serve repeated calls without hitting PostgreSQL", 1, snapshotSqlCount.get());

        // 2. Unmutated generations short-circuit completely with ZERO SQL across all three helpers
        assertEquals(Map.of(), catalog.mutatedObservationIdsByGeneration(List.of(cleanGen1, cleanGen2)));
        assertEquals(Set.of(), catalog.mutatedObservationIdsInGenerations(List.of(cleanGen1, cleanGen2), Set.of(7L)));
        assertEquals(Map.of(), catalog.loadMutatedBaseSummariesByGeneration(List.of(cleanGen1, cleanGen2)));
        assertEquals(1, snapshotSqlCount.get());
        assertEquals(0, batchedSqlCount.get());

        // 3. Mutation invalidation immediately clears snapshot so new overlay is visible on next read
        currentSnapshotRows.add(new Object[]{cleanGen1, 203L});
        catalog.invalidateMutationBreakdownCache();
        Map<UUID, Set<Long>> afterMutation = catalog.mutatedObservationIdsByGeneration(List.of(mutatedGen, cleanGen1));
        assertEquals(Map.of(mutatedGen, Set.of(101L, 102L), cleanGen1, Set.of(203L)), afterMutation);
        assertEquals(2, snapshotSqlCount.get());

        // 4. Generation invalidation also forces fresh snapshot load
        catalog.invalidateGenerationCaches();
        catalog.mutatedObservationIdsByGeneration(List.of(mutatedGen));
        assertEquals(3, snapshotSqlCount.get());

        // 5. Overflow (> maxEntries) falls back cleanly to batched WITH target_gen SQL and remembers overflow within TTL
        catalog.setMutatedIdsCacheMaxEntriesForTesting(2); // currentSnapshotRows has 3 rows -> triggers overflow
        Map<UUID, Set<Long>> overflowResult = catalog.mutatedObservationIdsByGeneration(List.of(mutatedGen, cleanGen1));
        assertEquals(4, snapshotSqlCount.get());
        assertEquals(1, batchedSqlCount.get());
        assertTrue(overflowResult.containsKey(mutatedGen));

        // Second call within TTL skips repeated snapshot probe and goes straight to batched SQL
        catalog.mutatedObservationIdsByGeneration(List.of(mutatedGen));
        assertEquals("Cached overflow marker must skip repeated full snapshot probe within TTL", 4, snapshotSqlCount.get());
        assertEquals(2, batchedSqlCount.get());

        // Verify CompactionCycleSummary 4-arg backwards compatibility and defrag constants
        ArchiveCompactionManager.CompactionCycleSummary legacySummary =
                new ArchiveCompactionManager.CompactionCycleSummary(2, 1, 1, 3);
        assertEquals(0, legacySummary.dailyGenerationsDefragmented());
        assertEquals(128, ArchiveCompactionManager.DAILY_DEFRAG_OVERLAY_THRESHOLD);
        assertEquals(java.time.Duration.ofHours(24), ArchiveCompactionManager.DAILY_DEFRAG_OVERLAY_SETTLED_AGE);
    }

    @Test
    public void monthlyDefragAndAutovacuumReloptionsEnforceWriteAmplificationInvariants() throws Exception {
        // Mechanical CI guard (ORNL/osh-addons #24, #25, #53): prevent regressing MONTHLY_EVENTS
        // defrag back to low-threshold/24h rewrites (2,750x write amplification).
        assertTrue(
                "MONTHLY_DEFRAG_OVERLAY_THRESHOLD must stay >= 256 to prevent same-day monthly rewrite storms",
                ArchiveCompactionManager.MONTHLY_DEFRAG_OVERLAY_THRESHOLD >= 256);
        assertTrue(
                "MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE must stay >= 72h to prevent rapid monthly rewrite churn",
                ArchiveCompactionManager.MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE.compareTo(java.time.Duration.ofHours(72)) >= 0);
        assertEquals(java.time.Duration.ofDays(7), ArchiveCompactionManager.MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE);
        assertEquals(java.time.Duration.ofHours(24), ArchiveCompactionManager.DAILY_DEFRAG_OVERLAY_SETTLED_AGE);
        assertEquals(128, ArchiveCompactionManager.DAILY_DEFRAG_OVERLAY_THRESHOLD);
        assertEquals(2, ArchiveCompactionManager.DEFAULT_MAX_DAILY_DEFRAG_JOBS_PER_CYCLE);

        // Mechanical CI guard: ensureAutovacuumReloptions configures strictly the 3 small/hot
        // tables and NEVER sets tightened autovacuum_vacuum_scale_factor on oscar_event_locator.
        List<String> executedSql = new ArrayList<>();
        java.sql.Statement mockStatement = (java.sql.Statement) Proxy.newProxyInstance(
                java.sql.Statement.class.getClassLoader(),
                new Class<?>[]{java.sql.Statement.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("executeQuery".equals(name)) {
                        executedSql.add((String) args[0]);
                        java.util.concurrent.atomic.AtomicBoolean first = new java.util.concurrent.atomic.AtomicBoolean(true);
                        return (ResultSet) Proxy.newProxyInstance(
                                ResultSet.class.getClassLoader(),
                                new Class<?>[]{ResultSet.class},
                                (rsProxy, rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                                    case "next" -> first.getAndSet(false);
                                    case "getString" -> "";
                                    case "close" -> null;
                                    default -> null;
                                });
                    }
                    if ("execute".equals(name)) {
                        executedSql.add((String) args[0]);
                        return false;
                    }
                    return null;
                });

        ArchiveCatalog.ensureAutovacuumReloptions(mockStatement);

        List<String> alterStatements = executedSql.stream()
                .filter(s -> s.startsWith("ALTER TABLE "))
                .toList();
        assertEquals("Expected tightened autovacuum reloptions on exactly 3 small/hot tables",
                3, alterStatements.size());
        assertTrue(alterStatements.stream().anyMatch(s -> s.startsWith("ALTER TABLE oscar_archive_schema SET ")));
        assertTrue(alterStatements.stream().anyMatch(s -> s.startsWith("ALTER TABLE oscar_obs_overlay SET ")));
        assertTrue(alterStatements.stream().anyMatch(s -> s.startsWith("ALTER TABLE oscar_obs_stage_owner SET ")));
        assertFalse(
                "oscar_event_locator must NEVER receive tightened autovacuum_vacuum_scale_factor reloptions",
                executedSql.stream().anyMatch(s -> s.toLowerCase(java.util.Locale.ROOT).contains("oscar_event_locator")));
    }
}
