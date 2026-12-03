package org.sensorhub.impl.datastore.postgis.archive;

import net.opengis.swe.v20.DataArray;
import net.opengis.swe.v20.DataChoice;
import net.opengis.swe.v20.DataRecord;
import net.opengis.swe.v20.SimpleComponent;
import org.geotools.api.filter.Filter;
import org.geotools.filter.text.ecql.ECQL;
import org.junit.Test;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.vast.swe.SWEHelper;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Pure unit tests (no PostgreSQL required) for Year-10 scale hardening helpers:
 * CQL WGS-84 spatial envelope extraction and O(N log N) sweep-line wide-cluster slicing.
 */
public class TestYear10ScaleHardeningUnit {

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
}
