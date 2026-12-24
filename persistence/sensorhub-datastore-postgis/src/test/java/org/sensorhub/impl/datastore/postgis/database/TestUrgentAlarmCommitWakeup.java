package org.sensorhub.impl.datastore.postgis.database;

import org.junit.Test;
import org.sensorhub.impl.datastore.postgis.archive.ProjectedEventColumns;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for ORNL/oscar#338 urgent alarm batch-commit wakeup and
 * {@link ProjectedEventColumns#hasAlarmFlag(String)} classification.
 */
public class TestUrgentAlarmCommitWakeup {

    @Test
    public void hasAlarmFlagDetectsGammaAndNeutronBooleanFlagsOnly() {
        assertTrue(ProjectedEventColumns.hasAlarmFlag("{\"gammaAlarm\":true,\"neutronAlarm\":false}"));
        assertTrue(ProjectedEventColumns.hasAlarmFlag("{\"gammaAlarm\":false,\"neutronAlarm\":true}"));
        assertTrue(ProjectedEventColumns.hasAlarmFlag("{\"gammaAlarm\":true,\"neutronAlarm\":true}"));
        assertFalse(ProjectedEventColumns.hasAlarmFlag("{\"gammaAlarm\":false,\"neutronAlarm\":false}"));
        assertFalse(ProjectedEventColumns.hasAlarmFlag("{\"gammaCounts\":125.0,\"neutronCounts\":2.0}"));
        assertFalse(ProjectedEventColumns.hasAlarmFlag("{\"gammaAlarm\":\"true\"}"));
        assertFalse(ProjectedEventColumns.hasAlarmFlag("{not-valid-json"));
        assertFalse(ProjectedEventColumns.hasAlarmFlag(""));
        assertFalse(ProjectedEventColumns.hasAlarmFlag(null));
    }

    @Test
    public void urgentWakeupCoalescesConcurrentAlarmsAndSchedulesFollowUpMidCommit() throws Exception {
        AtomicInteger commitCalls = new AtomicInteger();
        CountDownLatch initialPeriodicDone = new CountDownLatch(1);
        CountDownLatch firstUrgentEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstUrgent = new CountDownLatch(1);
        CountDownLatch secondUrgentDone = new CountDownLatch(1);
        AtomicReference<Throwable> unexpected = new AtomicReference<>();

        PostgisObsSystemDatabase db = new PostgisObsSystemDatabase() {
            @Override
            protected void runBatchCommitSafely() {
                int call = commitCalls.incrementAndGet();
                if (call == 1) {
                    initialPeriodicDone.countDown();
                    return;
                }
                if (call == 2) {
                    firstUrgentEntered.countDown();
                    try {
                        if (!releaseFirstUrgent.await(5, TimeUnit.SECONDS))
                            unexpected.compareAndSet(null, new AssertionError("Timed out releasing first urgent commit"));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        unexpected.compareAndSet(null, e);
                    }
                    return;
                }
                if (call == 3) {
                    secondUrgentDone.countDown();
                }
            }
        };

        PostgisObsSystemDatabaseConfig cfg = new PostgisObsSystemDatabaseConfig();
        cfg.useBatch = true;
        cfg.autoCommitPeriod = 60; // Keep periodic tick well out of the test window
        db.setConfiguration(cfg);
        db.startBatchCommitScheduler();
        try {
            assertTrue("Initial periodic commit should run at t=0",
                    initialPeriodicDone.await(5, TimeUnit.SECONDS));

            // 50 simultaneous alarm wakeups must coalesce into a single scheduled urgent commit
            for (int i = 0; i < 50; i++) {
                db.requestUrgentObsCommit();
            }
            assertTrue("Coalesced urgent commit should execute well before 60s periodic interval",
                    firstUrgentEntered.await(2, TimeUnit.SECONDS));

            // While commit #2 is in flight, queue more alarms: must schedule exactly one follow-up commit
            for (int i = 0; i < 10; i++) {
                db.requestUrgentObsCommit();
            }
            releaseFirstUrgent.countDown();

            assertTrue("Mid-commit alarm wakeup should trigger one coalesced follow-up commit",
                    secondUrgentDone.await(2, TimeUnit.SECONDS));
            Thread.sleep(100L);
            assertEquals("Expected initial + 1 coalesced + 1 follow-up commit", 3, commitCalls.get());
            if (unexpected.get() != null)
                throw new AssertionError(unexpected.get());
        } finally {
            if (db.commitExecutor != null) {
                db.commitExecutor.shutdownNow();
            }
        }
    }
}
