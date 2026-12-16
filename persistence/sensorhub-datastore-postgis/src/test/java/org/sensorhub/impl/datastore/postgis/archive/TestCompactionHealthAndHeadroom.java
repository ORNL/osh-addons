package org.sensorhub.impl.datastore.postgis.archive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TestCompactionHealthAndHeadroom {

    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    private ArchiveCompactionManager createStubManager(Path root, Path duckTmp, long pendingRawCount) {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.enabled = true;
        config.rootDirectory = root.toString();
        config.duckDbTemporaryDirectory = duckTmp.toString();
        ParquetArchiveReader reader = new ParquetArchiveReader(root, config);

        ResultSet emptyRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> false;
                    case "close" -> null;
                    default -> null;
                });
        ResultSet countRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> true;
                    case "getLong" -> pendingRawCount;
                    case "close" -> null;
                    default -> null;
                });
        Connection mockConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "prepareStatement" -> {
                        String sql = String.valueOf(args[0]);
                        ResultSet rs = sql.contains("SELECT COUNT(*)") ? countRs : emptyRs;
                        yield Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (p, m, a) -> switch (m.getName()) {
                                    case "executeQuery" -> rs;
                                    case "close", "setString", "setInt", "setObject", "setTimestamp" -> null;
                                    default -> null;
                                });
                    }
                    case "isReadOnly" -> false;
                    case "setReadOnly", "close" -> null;
                    default -> null;
                });
        ArchiveCatalog stubCatalog = new ArchiveCatalog(() -> mockConn, "obs", 4, config);
        return new ArchiveCompactionManager(
                stubCatalog, reader, config, 4, "obs", "obs_datastreams", null);
    }

    @Test
    public void requiredHeadroomBytesRespectsFloorMultiplierAndCap() {
        assertEquals(ArchiveCompactionManager.MIN_COMPACTION_FREE_BYTES,
                ArchiveCompactionManager.computeRequiredHeadroomBytes(0L));
        assertEquals(ArchiveCompactionManager.MIN_COMPACTION_FREE_BYTES,
                ArchiveCompactionManager.computeRequiredHeadroomBytes(64L * 1024L * 1024L));
        assertEquals(1024L * 1024L * 1024L,
                ArchiveCompactionManager.computeRequiredHeadroomBytes(512L * 1024L * 1024L));
        assertEquals(ArchiveCompactionManager.MAX_REQUIRED_HEADROOM_BYTES,
                ArchiveCompactionManager.computeRequiredHeadroomBytes(4L * 1024L * 1024L * 1024L));
    }

    @Test
    public void compactUtcDayDefersCleanlyOnLowDiskHeadroomWithoutThrowing() throws Exception {
        Path root = temporary.newFolder("archive-lowdisk").toPath();
        Path duckTmp = temporary.newFolder("ducktmp-lowdisk").toPath();
        ArchiveCompactionManager manager = createStubManager(root, duckTmp, 42L);
        manager.setFreeSpaceProbeForTesting(() -> 64L * 1024L * 1024L); // 64 MiB < 256 MiB floor

        Instant t0 = Instant.parse("2026-12-10T00:00:00Z");
        Instant t1 = Instant.parse("2026-12-10T01:00:00Z");
        ArchiveGeneration gen = new ArchiveGeneration(
                UUID.randomUUID(),
                TieredArchiveConfig.PROFILE_RAW_EVENTS,
                t0,
                t1,
                Path.of("datasets/observations/date=2026-12-10/raw_events/generation-test.parquet"),
                "0".repeat(64),
                100L,
                1L,
                100L,
                "SEALED",
                true,
                t1,
                t0);
        ArchiveCatalog.CompactionWindowCandidate candidate =
                new ArchiveCatalog.CompactionWindowCandidate(t0, t0.plusSeconds(86400), List.of(gen));

        boolean compacted = manager.compactUtcDay(candidate, Instant.parse("2026-12-16T00:00:00Z"));
        assertFalse("Compaction must defer cleanly when free space is below required headroom", compacted);

        ArchiveCompactionManager.CompactionHealthSnapshot snap = manager.getHealthSnapshot();
        assertTrue(snap.deferredLowDisk());
        assertEquals(64L * 1024L * 1024L, snap.lastObservedFreeBytes());
        assertEquals(ArchiveCompactionManager.MIN_COMPACTION_FREE_BYTES, snap.requiredHeadroomBytes());
        assertNotNull(snap.lastErrorSummary());
        assertTrue(snap.lastErrorSummary().contains("low free disk headroom"));
    }

    @Test
    public void consecutiveFailuresSanitizeErrorsAndResetOnCleanCycle() throws Exception {
        Path root = temporary.newFolder("archive-health").toPath();
        Path duckTmp = temporary.newFolder("ducktmp-health").toPath();
        ArchiveCompactionManager manager = createStubManager(root, duckTmp, 17L);

        Instant failAt = Instant.parse("2026-12-16T12:00:00Z");
        RuntimeException nested = new RuntimeException("outer",
                new IllegalStateException("line1\nline2  " + "x".repeat(300)));
        manager.recordCycleFailure(nested, failAt);
        manager.recordCycleFailure(nested, failAt.plusSeconds(60));
        manager.recordCycleFailure(nested, failAt.plusSeconds(120));

        ArchiveCompactionManager.CompactionHealthSnapshot failedSnap = manager.getHealthSnapshot();
        assertEquals(3, failedSnap.consecutiveFailures());
        assertEquals(3L, failedSnap.totalFailures());
        assertEquals(failAt.plusSeconds(120), failedSnap.lastFailureAt());
        assertNotNull(failedSnap.lastErrorSummary());
        assertFalse(failedSnap.lastErrorSummary().contains("\n"));
        assertTrue(failedSnap.lastErrorSummary().length() <= 240);
        assertTrue(failedSnap.lastErrorSummary().startsWith("IllegalStateException: line1 line2"));

        // Run a clean no-op cycle and verify consecutiveFailures resets to 0 and pending count populates.
        Instant okAt = failAt.plusSeconds(180);
        manager.runCompactionCycle(okAt, 0, 0);
        ArchiveCompactionManager.CompactionHealthSnapshot okSnap = manager.getHealthSnapshot();
        assertEquals(0, okSnap.consecutiveFailures());
        assertEquals(3L, okSnap.totalFailures());
        assertEquals(1L, okSnap.totalCyclesSucceeded());
        assertEquals(okAt, okSnap.lastSuccessAt());
        assertEquals(17L, okSnap.pendingUncompactedEventFiles());
        assertNull(okSnap.lastErrorSummary());

        Map<String, Object> map = okSnap.toMap();
        assertEquals(Boolean.TRUE, map.get("available"));
        assertEquals(0, map.get("consecutiveFailures"));
        assertEquals(17L, map.get("pendingUncompactedEventFiles"));
    }
}
