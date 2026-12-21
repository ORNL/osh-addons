/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.
 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.store.obs;

import net.opengis.swe.v20.DataBlock;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.data.ObsData;
import org.sensorhub.api.datastore.SpatialFilter;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.IObsStore;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.api.datastore.obs.ObsStats;
import org.sensorhub.api.datastore.obs.ObsStatsQuery;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ArchivedObservation;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.vast.data.DataBlockByte;
import org.vast.data.DataBlockDouble;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Characterization and collaborator-level zero-Postgres unit tests for
 * {@link OscarTieredObsStore} and its package-private collaborators:
 * {@link TieredStreamCombinators}, {@link TieredQuerySupport},
 * {@link TieredCountStrategy}, {@link RemovalCandidateSpool},
 * {@link TieredOverlayTombstoneResolver}, and {@link TieredMetadataStatsCoordinator}.
 */
public class TestOscarTieredObsStoreCharacterization {

    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    private record KeyedItem(long key, String source) {}

    // -------------------------------------------------------------------------
    // 1. lazyStream lifecycle contracts
    // -------------------------------------------------------------------------

    @Test
    public void lazyStreamDefersOpenClosesOnceAndHandlesCloseRaceInsideSupplier() {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();

        Stream<String> unused = OscarTieredObsStore.lazyStream(() -> {
            opened.incrementAndGet();
            return Stream.of("a", "b").onClose(closed::incrementAndGet);
        });
        assertEquals(0, opened.get());
        unused.close();
        unused.close();
        assertEquals("Closing unused lazy stream must never invoke supplier", 0, opened.get());
        assertEquals(0, closed.get());

        // Close racing while the supplier is opening its delegate must close the delegate immediately.
        AtomicReference<Stream<String>> holder = new AtomicReference<>();
        AtomicInteger racedClosed = new AtomicInteger();
        Stream<String> raced = OscarTieredObsStore.lazyStream(() -> {
            holder.get().close();
            return Stream.of("x", "y").onClose(racedClosed::incrementAndGet);
        });
        holder.set(raced);
        assertEquals(List.of(), raced.toList());
        assertEquals("Delegate opened concurrently with close() must be closed immediately",
                1, racedClosed.get());

        // Double close on an opened lazyStream invokes delegate close exactly once.
        AtomicInteger delegateCloseCount = new AtomicInteger();
        Stream<Integer> openedStream = OscarTieredObsStore.lazyStream(() ->
                Stream.of(10, 20, 30).onClose(delegateCloseCount::incrementAndGet));
        assertEquals(List.of(10, 20, 30), openedStream.toList());
        openedStream.close();
        openedStream.close();
        assertEquals(1, delegateCloseCount.get());
    }

    @Test
    public void lazyStreamPropagatesSupplierException() {
        Stream<String> failing = OscarTieredObsStore.lazyStream(() -> {
            throw new IllegalStateException("boom-supplier");
        });
        IllegalStateException err = assertThrows(IllegalStateException.class, failing::toList);
        assertEquals("boom-supplier", err.getMessage());
        // Closing after supplier failure is a safe no-op
        failing.close();
    }

    // -------------------------------------------------------------------------
    // 2. mergeSortedForTest ordering, preferred-left deduplication & close safety
    // -------------------------------------------------------------------------

    @Test
    public void mergeSortedPrefersLeftOnEqualKeysAndHandlesEmptyInputs() {
        Comparator<KeyedItem> byKey = Comparator.comparingLong(KeyedItem::key);
        Stream<KeyedItem> left = Stream.of(
                new KeyedItem(1L, "hot"),
                new KeyedItem(3L, "hot"),
                new KeyedItem(5L, "hot"));
        Stream<KeyedItem> right = Stream.of(
                new KeyedItem(2L, "cold"),
                new KeyedItem(3L, "cold"),
                new KeyedItem(4L, "cold"),
                new KeyedItem(5L, "cold"),
                new KeyedItem(6L, "cold"));

        try (Stream<KeyedItem> merged = OscarTieredObsStore.mergeSortedForTest(left, right, byKey)) {
            List<KeyedItem> result = merged.toList();
            assertEquals(List.of(
                    new KeyedItem(1L, "hot"),
                    new KeyedItem(2L, "cold"),
                    new KeyedItem(3L, "hot"),
                    new KeyedItem(4L, "cold"),
                    new KeyedItem(5L, "hot"),
                    new KeyedItem(6L, "cold")), result);
        }

        // Empty left, empty right, both empty
        assertEquals(List.of(1, 2),
                OscarTieredObsStore.mergeSortedForTest(
                        Stream.<Integer>empty(), Stream.of(1, 2), Comparator.naturalOrder()).toList());
        assertEquals(List.of(1, 2),
                OscarTieredObsStore.mergeSortedForTest(
                        Stream.of(1, 2), Stream.<Integer>empty(), Comparator.naturalOrder()).toList());
        assertEquals(List.of(),
                OscarTieredObsStore.mergeSortedForTest(
                        Stream.<Integer>empty(), Stream.<Integer>empty(), Comparator.naturalOrder()).toList());
    }

    @Test
    public void mergeSortedDescendingOrderWorksDeterministically() {
        Comparator<KeyedItem> descByKey = Comparator.comparingLong(KeyedItem::key).reversed();
        Stream<KeyedItem> left = Stream.of(new KeyedItem(10L, "hot"), new KeyedItem(4L, "hot"));
        Stream<KeyedItem> right = Stream.of(
                new KeyedItem(12L, "cold"),
                new KeyedItem(10L, "cold"),
                new KeyedItem(2L, "cold"));

        List<KeyedItem> result = OscarTieredObsStore.mergeSortedForTest(left, right, descByKey).toList();
        assertEquals(List.of(
                new KeyedItem(12L, "cold"),
                new KeyedItem(10L, "hot"),
                new KeyedItem(4L, "hot"),
                new KeyedItem(2L, "cold")), result);
    }

    @Test
    public void mergeSortedClosesBothStreamsOnExhaustionErrorAndLeftCloseFailure() {
        AtomicInteger leftCloses = new AtomicInteger();
        AtomicInteger rightCloses = new AtomicInteger();

        // Exhaustion closes both sides once (idempotent on extra close).
        Stream<Integer> merged = OscarTieredObsStore.mergeSortedForTest(
                Stream.of(1, 3).onClose(leftCloses::incrementAndGet),
                Stream.of(2).onClose(rightCloses::incrementAndGet),
                Comparator.naturalOrder());
        assertEquals(List.of(1, 2, 3), merged.toList());
        assertEquals(1, leftCloses.get());
        assertEquals(1, rightCloses.get());
        merged.close();
        assertEquals(1, leftCloses.get());
        assertEquals(1, rightCloses.get());

        // Upstream iteration failure closes both streams.
        AtomicInteger errLeftCloses = new AtomicInteger();
        AtomicInteger errRightCloses = new AtomicInteger();
        Iterator<Integer> failingIter = new Iterator<>() {
            private int count;
            @Override
            public boolean hasNext() {
                if (count == 1)
                    throw new IllegalStateException("upstream-error");
                return true;
            }
            @Override
            public Integer next() {
                count++;
                return 1;
            }
        };
        Stream<Integer> failingLeft = StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(failingIter, Spliterator.ORDERED), false)
                .onClose(errLeftCloses::incrementAndGet);
        Stream<Integer> healthyRight = Stream.of(2, 4).onClose(errRightCloses::incrementAndGet);

        Stream<Integer> errMerged = OscarTieredObsStore.mergeSortedForTest(
                failingLeft, healthyRight, Comparator.naturalOrder());
        IllegalStateException thrown = assertThrows(IllegalStateException.class, errMerged::toList);
        assertEquals("upstream-error", thrown.getMessage());
        assertEquals(1, errLeftCloses.get());
        assertEquals(1, errRightCloses.get());

        // Even if left.close() throws, right.close() still runs.
        AtomicBoolean rightClosedDespiteLeftThrow = new AtomicBoolean();
        Stream<Integer> leftThrowsOnClose = Stream.of(1).onClose(() -> {
            throw new RuntimeException("left-close-fail");
        });
        Stream<Integer> rightTracksClose = Stream.of(2).onClose(() -> rightClosedDespiteLeftThrow.set(true));
        Stream<Integer> closeFailureMerged = OscarTieredObsStore.mergeSortedForTest(
                leftThrowsOnClose, rightTracksClose, Comparator.naturalOrder());
        assertThrows(RuntimeException.class, closeFailureMerged::close);
        assertTrue("Right stream must close even when left stream close() throws",
                rightClosedDespiteLeftThrow.get());
    }

    // -------------------------------------------------------------------------
    // 3. limitAndClose contracts
    // -------------------------------------------------------------------------

    @Test
    public void limitAndCloseHandlesUnboundedZeroNegativeExactAndExhaustion() {
        // Long.MAX_VALUE returns the original stream instance untouched.
        Stream<Integer> original = Stream.of(1, 2, 3);
        assertSame(original, OscarTieredObsStore.limitAndClose(original, Long.MAX_VALUE));

        // Negative limit closes source immediately and throws IllegalArgumentException.
        AtomicBoolean negClosed = new AtomicBoolean();
        Stream<Integer> negSource = Stream.of(1, 2).onClose(() -> negClosed.set(true));
        assertThrows(IllegalArgumentException.class, () -> OscarTieredObsStore.limitAndClose(negSource, -1L));
        assertTrue("Source must be closed when limit is negative", negClosed.get());

        // Zero limit closes source immediately and yields empty stream.
        AtomicInteger zeroClosed = new AtomicInteger();
        AtomicBoolean zeroOpened = new AtomicBoolean();
        Stream<Integer> zeroSource = OscarTieredObsStore.lazyStream(() -> {
            zeroOpened.set(true);
            return Stream.of(1, 2).onClose(zeroClosed::incrementAndGet);
        });
        Stream<Integer> zeroLimited = OscarTieredObsStore.limitAndClose(zeroSource, 0L);
        assertEquals(List.of(), zeroLimited.toList());
        assertFalse("Zero limit must not open lazy upstream", zeroOpened.get());
        zeroLimited.close();

        // Positive limit closes source immediately as soon as the limit-th item is emitted.
        AtomicInteger exactClosed = new AtomicInteger();
        Stream<Integer> source = Stream.of(10, 20, 30, 40).onClose(exactClosed::incrementAndGet);
        Stream<Integer> limited = OscarTieredObsStore.limitAndClose(source, 2L);
        Iterator<Integer> it = limited.iterator();
        assertTrue(it.hasNext());
        assertEquals(Integer.valueOf(10), it.next());
        assertEquals("Upstream must remain open before limit is reached", 0, exactClosed.get());
        assertTrue(it.hasNext());
        assertEquals(Integer.valueOf(20), it.next());
        assertEquals("Upstream must auto-close immediately upon emitting the limit-th element",
                1, exactClosed.get());
        assertFalse(it.hasNext());
        assertThrows(NoSuchElementException.class, it::next);
        limited.close();
        assertEquals("Subsequent explicit close must be idempotent", 1, exactClosed.get());

        // Limit exceeding source length closes source on natural exhaustion.
        AtomicInteger exhaustedClosed = new AtomicInteger();
        Stream<Integer> shortSource = Stream.of(1, 2).onClose(exhaustedClosed::incrementAndGet);
        assertEquals(List.of(1, 2), OscarTieredObsStore.limitAndClose(shortSource, 10L).toList());
        assertEquals(1, exhaustedClosed.get());
    }

    @Test
    public void limitAndCloseClosesSourceWhenUpstreamThrows() {
        AtomicInteger closes = new AtomicInteger();
        Iterator<Integer> failing = new Iterator<>() {
            @Override
            public boolean hasNext() {
                throw new IllegalStateException("iter-boom");
            }
            @Override
            public Integer next() {
                throw new NoSuchElementException();
            }
        };
        Stream<Integer> src = StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(failing, Spliterator.ORDERED), false)
                .onClose(closes::incrementAndGet);
        Stream<Integer> limited = OscarTieredObsStore.limitAndClose(src, 5L);
        assertThrows(IllegalStateException.class, limited::toList);
        assertEquals(1, closes.get());
    }

    // -------------------------------------------------------------------------
    // 4. minResultTimeBound and maxResultTimeBound
    // -------------------------------------------------------------------------

    @Test
    public void minAndMaxResultTimeBoundExtractConcreteAndIgnoreLatestOrUnbounded() {
        Instant lower = Instant.parse("2026-05-10T01:02:03.456Z");
        Instant upper = Instant.parse("2026-05-10T04:05:06.789Z");

        assertNull(OscarTieredObsStore.minResultTimeBound(null));
        assertNull(OscarTieredObsStore.maxResultTimeBound(null));

        ObsFilter noResultTime = new ObsFilter.Builder()
                .withPhenomenonTimeDuring(lower, upper)
                .build();
        assertNull(OscarTieredObsStore.minResultTimeBound(noResultTime));
        assertNull(OscarTieredObsStore.maxResultTimeBound(noResultTime));

        ObsFilter latestResult = new ObsFilter.Builder().withLatestResult().build();
        assertNull(OscarTieredObsStore.minResultTimeBound(latestResult));
        assertNull(OscarTieredObsStore.maxResultTimeBound(latestResult));

        ObsFilter allResultTimes = new ObsFilter.Builder()
                .withResultTime(new TemporalFilter.Builder().withAllTimes().build())
                .build();
        assertNull(OscarTieredObsStore.minResultTimeBound(allResultTimes));
        assertNull(OscarTieredObsStore.maxResultTimeBound(allResultTimes));

        ObsFilter openLower = new ObsFilter.Builder()
                .withResultTime(new TemporalFilter.Builder().withRange(Instant.MIN, upper).build())
                .build();
        assertNull(OscarTieredObsStore.minResultTimeBound(openLower));
        assertEquals(upper, OscarTieredObsStore.maxResultTimeBound(openLower));

        ObsFilter openUpper = new ObsFilter.Builder()
                .withResultTime(new TemporalFilter.Builder().withRange(lower, Instant.MAX).build())
                .build();
        assertEquals(lower, OscarTieredObsStore.minResultTimeBound(openUpper));
        assertNull(OscarTieredObsStore.maxResultTimeBound(openUpper));

        ObsFilter closed = new ObsFilter.Builder()
                .withResultTimeDuring(lower, upper)
                .build();
        assertEquals(lower, OscarTieredObsStore.minResultTimeBound(closed));
        assertEquals(upper, OscarTieredObsStore.maxResultTimeBound(closed));

        ObsFilter singleValue = new ObsFilter.Builder()
                .withResultTime(new TemporalFilter.Builder().withSingleValue(lower).build())
                .build();
        assertEquals(lower, OscarTieredObsStore.minResultTimeBound(singleValue));
        assertEquals(lower, OscarTieredObsStore.maxResultTimeBound(singleValue));

        Instant beforeNow = Instant.now().minusSeconds(1);
        ObsFilter currentTime = new ObsFilter.Builder()
                .withResultTime(new TemporalFilter.Builder().withCurrentTime().build())
                .build();
        Instant currentMin = OscarTieredObsStore.minResultTimeBound(currentTime);
        Instant currentMax = OscarTieredObsStore.maxResultTimeBound(currentTime);
        Instant afterNow = Instant.now().plusSeconds(1);
        assertNotNull(currentMin);
        assertNotNull(currentMax);
        assertFalse(currentMax.isBefore(beforeNow));
        assertFalse(currentMax.isAfter(afterNow));
    }

    // -------------------------------------------------------------------------
    // 5. bisectArchiveWindowEnd deterministic UTC window bisection
    // -------------------------------------------------------------------------

    @Test
    public void bisectArchiveWindowEndRejectsInvalidOrMinimumWindows() {
        Instant base = Instant.parse("2026-06-01T12:00:00Z");

        assertThrows(IllegalArgumentException.class,
                () -> OscarTieredObsStore.bisectArchiveWindowEnd(null, base.plusSeconds(10)));
        assertThrows(IllegalArgumentException.class,
                () -> OscarTieredObsStore.bisectArchiveWindowEnd(base, null));
        assertThrows(IllegalArgumentException.class,
                () -> OscarTieredObsStore.bisectArchiveWindowEnd(base, base));
        assertThrows(IllegalArgumentException.class,
                () -> OscarTieredObsStore.bisectArchiveWindowEnd(base.plusSeconds(5), base));
        assertThrows(IllegalArgumentException.class,
                () -> OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusMillis(500)));
        assertThrows(IllegalArgumentException.class,
                () -> OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusNanos(1)));
    }

    @Test
    public void bisectArchiveWindowEndSplitsDeterministicallyAndClampsToOneSecondMinimum() {
        Instant base = Instant.parse("2026-06-01T12:00:00Z");

        assertEquals(base.plus(Duration.ofMinutes(30)),
                OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plus(Duration.ofHours(1))));
        assertEquals(base.plusSeconds(5),
                OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusSeconds(10)));
        assertEquals(base.plusMillis(1500),
                OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusSeconds(3)));
        assertEquals(base.plusSeconds(1),
                OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusSeconds(2)));
        // Half of 1.5s is 750ms < 1s -> clamps up to start + 1s
        assertEquals(base.plusSeconds(1),
                OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusMillis(1500)));
        assertEquals(base.plusSeconds(1),
                OscarTieredObsStore.bisectArchiveWindowEnd(base, base.plusSeconds(1).plusNanos(1)));

        // Repeated bisection from a 1-hour window strictly decreases and terminates at 1 second.
        Instant cursor = base.plus(Duration.ofHours(1));
        List<Duration> widths = new ArrayList<>();
        while (Duration.between(base, cursor).compareTo(Duration.ofSeconds(1)) > 0) {
            Instant next = OscarTieredObsStore.bisectArchiveWindowEnd(base, cursor);
            assertTrue("Bisected end must strictly shrink", next.isBefore(cursor));
            assertFalse("Bisected end must never fall below start + 1s",
                    next.isBefore(base.plusSeconds(1)));
            widths.add(Duration.between(base, next));
            cursor = next;
        }
        assertEquals(base.plusSeconds(1), cursor);
        assertFalse(widths.isEmpty());
    }

    // -------------------------------------------------------------------------
    // 6. ArchiveCandidateFootprint invariants
    // -------------------------------------------------------------------------

    @Test
    public void archiveCandidateFootprintEnforcesNonNegativeAndTimePresenceInvariants() {
        Instant t0 = Instant.parse("2026-07-01T00:00:00Z");

        OscarTieredObsStore.ArchiveCandidateFootprint empty =
                new OscarTieredObsStore.ArchiveCandidateFootprint(0L, 0L, null);
        assertEquals(0L, empty.rowCount());
        assertEquals(0L, empty.estimatedUncompressedBytes());
        assertNull(empty.earliestPhenomenonTime());

        OscarTieredObsStore.ArchiveCandidateFootprint nonEmpty =
                new OscarTieredObsStore.ArchiveCandidateFootprint(42L, 8192L, t0);
        assertEquals(42L, nonEmpty.rowCount());
        assertEquals(8192L, nonEmpty.estimatedUncompressedBytes());
        assertEquals(t0, nonEmpty.earliestPhenomenonTime());

        assertThrows(IllegalArgumentException.class,
                () -> new OscarTieredObsStore.ArchiveCandidateFootprint(-1L, 0L, null));
        assertThrows(IllegalArgumentException.class,
                () -> new OscarTieredObsStore.ArchiveCandidateFootprint(1L, -1L, t0));
        assertThrows(IllegalArgumentException.class,
                () -> new OscarTieredObsStore.ArchiveCandidateFootprint(0L, 0L, t0));
        assertThrows(IllegalArgumentException.class,
                () -> new OscarTieredObsStore.ArchiveCandidateFootprint(1L, 100L, null));
    }

    // -------------------------------------------------------------------------
    // 7. TieredStreamCombinators collaborator unit tests
    // -------------------------------------------------------------------------

    @Test
    public void mutationFilteringIteratorDoublesBatchSizesToCapSkipsFullyExcludedPagesAndClosesSource() {
        List<Integer> observedBatchSizes = new ArrayList<>();
        AtomicInteger sourceCloses = new AtomicInteger();
        // 3000 items starting at 1; initialBatchSize=100 -> 100, 200, 400, 800, 1000, 500
        Stream<Long> source = LongStream.rangeClosed(1L, 3_000L).boxed()
                .onClose(sourceCloses::incrementAndGet);

        Stream<Long> filtered = TieredStreamCombinators.excludeByIds(
                source,
                Long::longValue,
                ids -> {
                    observedBatchSizes.add(ids.size());
                    // Exclude the entire 2nd page (101..300) and all even numbers elsewhere
                    Set<Long> excluded = new HashSet<>();
                    for (Long id : ids) {
                        if ((id >= 101L && id <= 300L) || id % 2L == 0L)
                            excluded.add(id);
                    }
                    return excluded;
                },
                100);

        List<Long> kept = filtered.toList();
        assertEquals(List.of(100, 200, 400, 800, 1_000, 500), observedBatchSizes);
        // Expected: all odd numbers in 1..3000 (1500) minus odd numbers in 101..300 (100) = 1400
        assertEquals(1_400, kept.size());
        assertEquals(Long.valueOf(1L), kept.get(0));
        assertEquals(Long.valueOf(99L), kept.get(49));
        assertEquals(Long.valueOf(301L), kept.get(50));
        assertEquals(Long.valueOf(2_999L), kept.get(kept.size() - 1));
        assertEquals(1, sourceCloses.get());

        // Clamping: initialBatchSize <= 0 clamps to 1, > LOOKUP_BATCH_SIZE clamps to 1000
        List<Integer> clampedSmall = new ArrayList<>();
        assertEquals(List.of(1L, 2L, 3L),
                TieredStreamCombinators.excludeByIds(
                        Stream.of(1L, 2L, 3L), Long::longValue,
                        ids -> {
                            clampedSmall.add(ids.size());
                            return Set.of();
                        }, 0).toList());
        assertEquals(List.of(1, 2), clampedSmall);

        // Lookup failure closes source immediately
        AtomicInteger errCloses = new AtomicInteger();
        Stream<Long> failing = TieredStreamCombinators.excludeByIds(
                Stream.of(1L, 2L).onClose(errCloses::incrementAndGet),
                Long::longValue,
                ids -> {
                    throw new IllegalStateException("lookup-failed");
                }, 10);
        assertThrows(IllegalStateException.class, failing::toList);
        assertEquals(1, errCloses.get());
    }

    @Test
    public void splitIntoDisjointBatchesKeepsOverlappingClustersAtomicAndRespectsDirection() {
        Instant base = Instant.parse("2026-08-01T00:00:00Z");
        // Cluster A (3 overlapping gens): [00:00, 01:00), [00:30, 01:30), [01:00, 02:00)
        ArchiveGeneration a1 = stubGeneration(base, base.plusSeconds(3600));
        ArchiveGeneration a2 = stubGeneration(base.plusSeconds(1800), base.plusSeconds(5400));
        ArchiveGeneration a3 = stubGeneration(base.plusSeconds(3600), base.plusSeconds(7200));
        // Cluster B (1 gen, disjoint): [03:00, 04:00)
        ArchiveGeneration b1 = stubGeneration(base.plusSeconds(10800), base.plusSeconds(14400));
        // Cluster C (2 overlapping gens, disjoint from B): [05:00, 06:00), [05:15, 06:30)
        ArchiveGeneration c1 = stubGeneration(base.plusSeconds(18000), base.plusSeconds(21600));
        ArchiveGeneration c2 = stubGeneration(base.plusSeconds(18900), base.plusSeconds(23400));

        // When total <= targetBatchSize, returned as one batch as-is
        List<ArchiveGeneration> allUnordered = List.of(c2, b1, a3, a1, c1, a2);
        assertEquals(1, TieredStreamCombinators.splitIntoDisjointBatches(allUnordered, false, 6).size());

        // targetBatchSize = 2:
        // Cluster A has size 3 (> 2) -> stays intact in batch 1!
        // Cluster B (size 1) -> batch 2; Cluster C (size 2, 1+2 > 2) -> batch 3!
        List<List<ArchiveGeneration>> ascBatches =
                TieredStreamCombinators.splitIntoDisjointBatches(allUnordered, false, 2);
        assertEquals(3, ascBatches.size());
        assertEquals(Set.of(a1.id(), a2.id(), a3.id()),
                Set.of(ascBatches.get(0).get(0).id(), ascBatches.get(0).get(1).id(), ascBatches.get(0).get(2).id()));
        assertEquals(List.of(b1), ascBatches.get(1));
        assertEquals(2, ascBatches.get(2).size());
        assertEquals(Set.of(c1.id(), c2.id()), Set.of(ascBatches.get(2).get(0).id(), ascBatches.get(2).get(1).id()));

        // Descending reverses cluster order: [C], [B], [A] -> with targetBatchSize=3, [C+B] fit in batch 1 (2+1=3), [A] in batch 2!
        List<List<ArchiveGeneration>> descBatches =
                TieredStreamCombinators.splitIntoDisjointBatches(allUnordered, true, 3);
        assertEquals(2, descBatches.size());
        assertEquals(3, descBatches.get(0).size());
        assertEquals(Set.of(c1.id(), c2.id(), b1.id()),
                Set.of(descBatches.get(0).get(0).id(), descBatches.get(0).get(1).id(), descBatches.get(0).get(2).id()));
        assertEquals(3, descBatches.get(1).size());
        assertEquals(Set.of(a1.id(), a2.id(), a3.id()),
                Set.of(descBatches.get(1).get(0).id(), descBatches.get(1).get(1).id(), descBatches.get(1).get(2).id()));

        // mergeUniqueGenerations preserves existing first and deduplicates by UUID
        List<ArchiveGeneration> merged = TieredStreamCombinators.mergeUniqueGenerations(
                List.of(a1, b1), List.of(b1, c1));
        assertEquals(List.of(a1, b1, c1), merged);
    }

    @Test
    public void countPrecedingNonColdSaturateAddAndAdaptiveSizesMatchContract() {
        Instant t1 = Instant.parse("2026-08-01T01:00:00Z");
        Instant t2 = Instant.parse("2026-08-01T02:00:00Z");
        Instant t3 = Instant.parse("2026-08-01T03:00:00Z");
        Instant t4 = Instant.parse("2026-08-01T04:00:00Z");

        assertEquals(0L, TieredStreamCombinators.countPrecedingNonCold(List.of(), false, t2, t3));

        // Ascending order (nulls first, then t1, t2, t3, t4)
        List<Map.Entry<BigId, IObsData>> ascEntries = List.of(
                stubEntry(1L, null),
                stubEntry(2L, t1),
                stubEntry(3L, t2),
                stubEntry(4L, t3),
                stubEntry(5L, t4));
        // clusterMaxEnd = t3 -> null, t1, t2 precede (< t3); t3 stops loop -> count = 3
        assertEquals(3L, TieredStreamCombinators.countPrecedingNonCold(ascEntries, false, t2, t3));

        // Descending order (nulls first, then t4, t3, t2, t1)
        List<Map.Entry<BigId, IObsData>> descEntries = List.of(
                stubEntry(1L, null),
                stubEntry(5L, t4),
                stubEntry(4L, t3),
                stubEntry(3L, t2),
                stubEntry(2L, t1));
        // clusterMinStart = t2 -> null, t4, t3, t2 precede (!isBefore(t2)); t1 stops loop -> count = 4
        assertEquals(4L, TieredStreamCombinators.countPrecedingNonCold(descEntries, true, t2, t3));

        // saturateAdd
        assertEquals(Long.MAX_VALUE, TieredStreamCombinators.saturateAdd(Long.MAX_VALUE, 10L));
        assertEquals(42L, TieredStreamCombinators.saturateAdd(42L, 0L));
        assertEquals(42L, TieredStreamCombinators.saturateAdd(42L, -5L));
        assertEquals(150L, TieredStreamCombinators.saturateAdd(100L, 50L));
        assertEquals(Long.MAX_VALUE, TieredStreamCombinators.saturateAdd(Long.MAX_VALUE - 5L, 10L));

        // adaptiveInitialPageSize
        assertEquals(PostgisObsStoreImpl.STREAM_FETCH_SIZE,
                TieredStreamCombinators.adaptiveInitialPageSize(Long.MAX_VALUE));
        assertEquals(1, TieredStreamCombinators.adaptiveInitialPageSize(0L));
        assertEquals(1, TieredStreamCombinators.adaptiveInitialPageSize(-10L));
        assertEquals(32, TieredStreamCombinators.adaptiveInitialPageSize(1L));
        assertEquals(32, TieredStreamCombinators.adaptiveInitialPageSize(16L));
        assertEquals(66, TieredStreamCombinators.adaptiveInitialPageSize(50L));
        assertEquals(PostgisObsStoreImpl.STREAM_FETCH_SIZE,
                TieredStreamCombinators.adaptiveInitialPageSize(PostgisObsStoreImpl.STREAM_FETCH_SIZE));
        assertEquals(PostgisObsStoreImpl.STREAM_FETCH_SIZE,
                TieredStreamCombinators.adaptiveInitialPageSize(PostgisObsStoreImpl.STREAM_FETCH_SIZE - 5L));

        // adaptiveMutationBatchSize
        int maxMut = TieredStreamCombinators.MutationFilteringIterator.LOOKUP_BATCH_SIZE;
        assertEquals(maxMut, TieredStreamCombinators.adaptiveMutationBatchSize(Long.MAX_VALUE));
        assertEquals(1, TieredStreamCombinators.adaptiveMutationBatchSize(0L));
        assertEquals(32, TieredStreamCombinators.adaptiveMutationBatchSize(5L));
        assertEquals(66, TieredStreamCombinators.adaptiveMutationBatchSize(50L));
        assertEquals(maxMut, TieredStreamCombinators.adaptiveMutationBatchSize(maxMut - 5L));
        assertEquals(maxMut, TieredStreamCombinators.adaptiveMutationBatchSize(50_000L));
    }

    // -------------------------------------------------------------------------
    // 8. TieredQuerySupport collaborator unit tests
    // -------------------------------------------------------------------------

    @Test
    public void archiveBoundsTightensFromPhenomenonTimeCqlAndHotBoundary() {
        Instant t1 = Instant.parse("2026-09-01T00:00:00Z");
        Instant t2 = Instant.parse("2026-09-01T12:00:00Z");
        Instant hotMid = Instant.parse("2026-09-01T06:00:00Z");

        ObsFilter unbounded = new ObsFilter.Builder().build();
        TieredQuerySupport.ArchiveBounds all = TieredQuerySupport.archiveBounds(unbounded);
        assertEquals(TieredQuerySupport.MIN_ARCHIVE_TIME, all.start());
        assertEquals(TieredQuerySupport.MAX_ARCHIVE_TIME, all.end());

        // Latest phenomenonTime leaves bounds open
        ObsFilter latest = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder().withLatestTime().build())
                .build();
        TieredQuerySupport.ArchiveBounds latestBounds = TieredQuerySupport.archiveBounds(latest);
        assertEquals(TieredQuerySupport.MIN_ARCHIVE_TIME, latestBounds.start());
        assertEquals(TieredQuerySupport.MAX_ARCHIVE_TIME, latestBounds.end());

        // Bounded phenomenonTime ascending + hotBoundaryTime tightens upper end to hotBoundary + 1ns
        ObsFilter ascBounded = new ObsFilter.Builder()
                .withPhenomenonTimeDuring(t1, t2)
                .build();
        TieredQuerySupport.ArchiveBounds ascNoBoundary = TieredQuerySupport.archiveBounds(ascBounded);
        assertEquals(t1, ascNoBoundary.start());
        assertEquals(t2.plusNanos(1), ascNoBoundary.end());

        TieredQuerySupport.ArchiveBounds ascWithBoundary = TieredQuerySupport.archiveBounds(ascBounded, hotMid);
        assertEquals(t1, ascWithBoundary.start());
        assertEquals(hotMid.plusNanos(1), ascWithBoundary.end());

        // Descending + hotBoundaryTime tightens lower start to hotBoundary
        ObsFilter descBounded = new ObsFilter.Builder()
                .withPhenomenonTime(new TemporalFilter.Builder()
                        .withRange(t1, t2)
                        .descendingOrder(true)
                        .build())
                .build();
        TieredQuerySupport.ArchiveBounds descWithBoundary = TieredQuerySupport.archiveBounds(descBounded, hotMid);
        assertEquals(hotMid, descWithBoundary.start());
        assertEquals(t2.plusNanos(1), descWithBoundary.end());

        // Hot boundary outside existing bounds never widens them
        TieredQuerySupport.ArchiveBounds ascOutside =
                TieredQuerySupport.archiveBounds(ascBounded, t2.plusSeconds(3600));
        assertEquals(t2.plusNanos(1), ascOutside.end());
        TieredQuerySupport.ArchiveBounds descOutside =
                TieredQuerySupport.archiveBounds(descBounded, t1.minusSeconds(3600));
        assertEquals(t1, descOutside.start());
    }

    @Test
    public void lazyArchivedObsDataDefersDecodeAndExecutesExactlyOnceUnderConcurrency() throws Exception {
        Instant phen = Instant.parse("2026-09-10T08:00:00Z");
        Instant res = Instant.parse("2026-09-10T08:00:05Z");
        ArchivedObservation archived = new ArchivedObservation(
                4, 999L, 4, 12L, 4, 77L, phen, res,
                "{\"location\":{\"lat\":35.93,\"lon\":-84.31,\"alt\":250.5},\"gammaAlarm\":true}",
                "RAW_EVENTS");

        AtomicInteger decodeCalls = new AtomicInteger();
        DataBlock expectedBlock = new DataBlockDouble(2);
        expectedBlock.setDoubleValue(0, 42.5);
        expectedBlock.setDoubleValue(1, 99.0);

        TieredQuerySupport.LazyArchivedObsData lazy = new TieredQuerySupport.LazyArchivedObsData(
                archived,
                () -> {
                    decodeCalls.incrementAndGet();
                    try {
                        Thread.sleep(15L);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                    return expectedBlock;
                });

        // Metadata and lazy spatial extraction must NOT trigger DataBlock decoding.
        assertEquals(0, decodeCalls.get());
        assertEquals(BigId.fromLong(4, 12L), lazy.getDataStreamID());
        assertEquals(BigId.fromLong(4, 77L), lazy.getFoiID());
        assertEquals(phen, lazy.getPhenomenonTime());
        assertEquals(res, lazy.getResultTime());
        Geometry loc = lazy.getPhenomenonLocation();
        assertNotNull(loc);
        assertEquals(-84.31, loc.getCoordinate().x, 1e-6);
        assertEquals(35.93, loc.getCoordinate().y, 1e-6);
        assertEquals(250.5, loc.getCoordinate().z, 1e-6);
        assertSame(loc, lazy.getPhenomenonLocation());
        assertEquals("Reading metadata and phenomenonLocation must never decode DataBlock", 0, decodeCalls.get());

        // 16 concurrent threads requesting getResult() must invoke decoder exactly once.
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        try {
            List<Callable<DataBlock>> tasks = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                tasks.add(() -> {
                    startGate.await(5, TimeUnit.SECONDS);
                    return lazy.getResult();
                });
            }
            List<Future<DataBlock>> futures = new ArrayList<>();
            for (Callable<DataBlock> task : tasks)
                futures.add(pool.submit(task));
            startGate.countDown();
            for (Future<DataBlock> f : futures) {
                assertSame(expectedBlock, f.get(5, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals("Concurrent getResult() calls must decode exactly once", 1, decodeCalls.get());

        // Null FOI maps to IObsData.NO_FOI and absent location returns null
        ArchivedObservation noFoi = new ArchivedObservation(
                4, 1000L, 4, 12L, null, null, phen, null, "{\"gammaAlarm\":false}", "RAW_EVENTS");
        TieredQuerySupport.LazyArchivedObsData lazyNoFoi =
                new TieredQuerySupport.LazyArchivedObsData(noFoi, DataBlockByte::new);
        assertEquals(IObsData.NO_FOI, lazyNoFoi.getFoiID());
        assertNull(lazyNoFoi.getPhenomenonLocation());
    }

    // -------------------------------------------------------------------------
    // 9. TieredCountStrategy collaborator unit tests
    // -------------------------------------------------------------------------

    @Test
    public void countStrategyHotPredicatesRespectStageParentOnlyMutationsAndSqlEscaping() {
        String noStageNoMut = TieredCountStrategy.buildUnownedHotCountPredicate(
                "obs_tbl", 4, false, false, false);
        assertTrue(noStageNoMut.contains("obs_tbl.archivegenerationid IS NULL"));
        assertFalse(noStageNoMut.contains("oscar_obs_stage_owner"));
        assertFalse(noStageNoMut.contains("oscar_obs_overlay"));
        assertFalse(noStageNoMut.contains("oscar_tombstone"));
        assertFalse("Hot SQL predicate must never contain raw '?'", noStageNoMut.contains("?"));

        String stageNonParentNoMut = TieredCountStrategy.buildUnownedHotCountPredicate(
                "obs_tbl", 4, true, false, false);
        assertTrue(stageNonParentNoMut.contains("oscar_obs_stage_owner"));
        assertFalse(stageNonParentNoMut.contains("oscar_obs_overlay"));

        String stageParentOnly = TieredCountStrategy.buildUnownedHotCountPredicate(
                "obs_tbl", 4, true, true, false);
        assertFalse("parentTableOnly queries must omit oscar_obs_stage_owner check",
                stageParentOnly.contains("oscar_obs_stage_owner"));

        String fullWithQuote = TieredCountStrategy.buildUnownedHotCountPredicate(
                "obs'tbl", 7, true, false, true);
        assertTrue(fullWithQuote.contains("store_key='obs''tbl'"));
        assertTrue(fullWithQuote.contains("id_scope=7"));
        assertTrue(fullWithQuote.contains("oscar_obs_stage_owner"));
        assertTrue(fullWithQuote.contains("oscar_obs_overlay"));
        assertTrue(fullWithQuote.contains("oscar_tombstone"));
        assertFalse(fullWithQuote.contains("?"));

        String unmutated = TieredCountStrategy.buildUnmutatedHotCandidatePredicate("obs'tbl", 4, "cand");
        assertTrue(unmutated.contains("overlay_row.observation_id=cand.id"));
        assertTrue(unmutated.contains("tombstone.subject_id=cand.id::text"));
        assertTrue(unmutated.contains("store_key='obs''tbl'"));
        assertFalse(unmutated.contains("?"));

        String untombstoned = TieredCountStrategy.buildUntombstonedHotCandidatePredicate("obs_tbl", 4, "h");
        assertTrue(untombstoned.contains("tombstone.subject_id=h.id::text"));
        assertFalse(untombstoned.contains("oscar_obs_overlay"));
        assertFalse(untombstoned.contains("?"));
    }

    @Test
    public void supportsDirectTieredCountAndIsUnfilteredMatchContract() {
        Instant t1 = Instant.parse("2026-09-01T00:00:00Z");
        Instant t2 = Instant.parse("2026-09-02T00:00:00Z");

        ObsFilter all = new ObsFilter.Builder().build();
        assertTrue(TieredCountStrategy.isUnfiltered(all));
        assertTrue(TieredCountStrategy.supportsDirectTieredCount(all));

        ObsFilter withCqlAndTime = new ObsFilter.Builder()
                .withPhenomenonTimeDuring(t1, t2)
                .withCQLFilter("gammaAlarm = true")
                .build();
        assertFalse(TieredCountStrategy.isUnfiltered(withCqlAndTime));
        assertTrue(TieredCountStrategy.supportsDirectTieredCount(withCqlAndTime));

        // Disqualifiers for direct tiered count
        assertFalse(TieredCountStrategy.supportsDirectTieredCount(
                new ObsFilter.Builder().withLimit(10).build()));
        assertFalse(TieredCountStrategy.supportsDirectTieredCount(
                new ObsFilter.Builder().withValuePredicate(obs -> true).build()));
        assertFalse(TieredCountStrategy.supportsDirectTieredCount(
                new ObsFilter.Builder().withPhenomenonLocation(
                        new SpatialFilter.Builder()
                                .withRoi(new GeometryFactory().createPoint(new Coordinate(0, 0)))
                                .build()).build()));
        assertFalse(TieredCountStrategy.supportsDirectTieredCount(
                new ObsFilter.Builder().withLatestResult().build()));
        assertFalse(TieredCountStrategy.supportsDirectTieredCount(
                new ObsFilter.Builder().withPhenomenonTime(
                        new TemporalFilter.Builder().withLatestTime().build()).build()));
        assertFalse(TieredCountStrategy.supportsDirectTieredCount(
                new ObsFilter.Builder().withPhenomenonTime(
                        new TemporalFilter.Builder().withCurrentTime().build()).build()));
        assertFalse(TieredCountStrategy.supportsDirectTieredCount(
                new ObsFilter.Builder().withResultTime(
                        new TemporalFilter.Builder().withCurrentTime().build()).build()));
    }

    @Test
    public void countMutatedSummaryBaseMatchesCachesBackfillsFallsBackAndInvalidatesRetiredGens() {
        Instant base = Instant.parse("2026-10-01T00:00:00Z");
        ArchiveGeneration gen1 = stubGenerationWithSha(base, base.plusSeconds(1800), "sha-gen-1");
        ArchiveGeneration gen2 = stubGenerationWithSha(base.plusSeconds(1800), base.plusSeconds(3600), "sha-gen-2");
        ArchiveGeneration gen3 = stubGenerationWithSha(base.plusSeconds(3600), base.plusSeconds(5400), "sha-gen-3");

        int gammaAlarmMask = JsonCqlEvaluator.computeSummaryMask("{\"gammaAlarm\":true,\"neutronAlarm\":false}");
        int benignMask = JsonCqlEvaluator.computeSummaryMask("{\"gammaAlarm\":false,\"neutronAlarm\":false}");

        Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> persistedStore = new HashMap<>();
        // gen1: fully ready (obs 10 matches on ds 100 foi null, obs 11 benign on ds 100, obs 12 matches on ds 200)
        persistedStore.put(gen1.id(), Map.of(
                10L, new ArchiveCatalog.MutatedBaseSummaryRow(gen1.id(), 10L, "sha-gen-1", 100L, null, gammaAlarmMask),
                11L, new ArchiveCatalog.MutatedBaseSummaryRow(gen1.id(), 11L, "sha-gen-1", 100L, 5L, benignMask),
                12L, new ArchiveCatalog.MutatedBaseSummaryRow(gen1.id(), 12L, "sha-gen-1", 200L, 5L, gammaAlarmMask)));
        // gen2: stale SHA initially -> will be backfilled on demand
        persistedStore.put(gen2.id(), new HashMap<>(Map.of(
                20L, new ArchiveCatalog.MutatedBaseSummaryRow(gen2.id(), 20L, "stale-sha", 100L, null, gammaAlarmMask))));
        // gen3: missing row even after backfill -> falls back to Parquet CQL count

        AtomicInteger loadCalls = new AtomicInteger();
        AtomicInteger backfillCalls = new AtomicInteger();
        AtomicInteger parquetFallbackCalls = new AtomicInteger();

        TieredCountStrategy.MutatedBaseSummaryBackend backend =
                new TieredCountStrategy.MutatedBaseSummaryBackend() {
                    @Override
                    public Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> loadMutatedBaseSummariesByGeneration(
                            List<UUID> generationIds) {
                        loadCalls.incrementAndGet();
                        Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> out = new HashMap<>();
                        for (UUID id : generationIds) {
                            Map<Long, ArchiveCatalog.MutatedBaseSummaryRow> m = persistedStore.get(id);
                            if (m != null)
                                out.put(id, Map.copyOf(m));
                        }
                        return out;
                    }

                    @Override
                    public void backfillBaseSummariesFromParquet(
                            List<ArchiveGeneration> generations,
                            Map<UUID, Set<Long>> missingIdsByGen) {
                        backfillCalls.incrementAndGet();
                        if (missingIdsByGen.containsKey(gen2.id())) {
                            persistedStore.put(gen2.id(), Map.of(
                                    20L, new ArchiveCatalog.MutatedBaseSummaryRow(
                                            gen2.id(), 20L, "sha-gen-2", 100L, null, gammaAlarmMask)));
                        }
                    }

                    @Override
                    public Map<UUID, Long> countMatchingIdsCqlByGeneration(
                            List<ArchiveGeneration> generations,
                            Map<UUID, Set<Long>> targetIdsByGen,
                            ObsFilter resolvedFilter,
                            Set<Long> dataStreams,
                            Set<Long> fois) {
                        parquetFallbackCalls.incrementAndGet();
                        return Map.of(gen3.id(), 1L);
                    }
                };

        TieredCountStrategy strategy = new TieredCountStrategy(
                "obs_test", 4, new TieredArchiveConfig(), new AtomicBoolean(), backend);

        ObsFilter gammaFilter = new ObsFilter.Builder()
                .withCQLFilter("gammaAlarm = true")
                .build();
        Map<UUID, Set<Long>> mutatedByGen = Map.of(
                gen1.id(), Set.of(10L, 11L, 12L),
                gen2.id(), Set.of(20L),
                gen3.id(), Set.of(30L));

        Map<UUID, Long> first = strategy.countMutatedSummaryBaseMatchesByGeneration(
                List.of(gen1, gen2, gen3), mutatedByGen, gammaFilter, Set.of(100L), null);
        // gen1: only obs 10 matches (ds 100 + gammaAlarm); obs 11 benign; obs 12 is ds 200 -> 1
        // gen2: backfilled sha-gen-2 obs 20 matches -> 1
        // gen3: fell back to Parquet -> 1
        assertEquals(Map.of(gen1.id(), 1L, gen2.id(), 1L, gen3.id(), 1L), first);
        assertEquals(2, loadCalls.get()); // initial load + refresh after backfill
        assertEquals(1, backfillCalls.get());
        assertEquals(1, parquetFallbackCalls.get());
        assertEquals(3L, strategy.mutatedGenSummaryCountCacheSizeForTesting());

        // Second identical call must be a 100% cache hit with ZERO backend calls
        Map<UUID, Long> second = strategy.countMutatedSummaryBaseMatchesByGeneration(
                List.of(gen1, gen2, gen3), mutatedByGen, gammaFilter, Set.of(100L), null);
        assertEquals(first, second);
        assertEquals(2, loadCalls.get());
        assertEquals(1, backfillCalls.get());
        assertEquals(1, parquetFallbackCalls.get());

        // Retiring gen1 evicts ONLY gen1 while keeping gen2 and gen3 cached
        strategy.invalidateRetiredGenerations(Set.of(gen1.id()));
        assertEquals(2L, strategy.mutatedGenSummaryCountCacheSizeForTesting());

        // Re-querying all 3 reloads ONLY gen1 (no backfill, no parquet fallback)
        Map<UUID, Long> afterRetire = strategy.countMutatedSummaryBaseMatchesByGeneration(
                List.of(gen1, gen2, gen3), mutatedByGen, gammaFilter, Set.of(100L), null);
        assertEquals(first, afterRetire);
        assertEquals(3, loadCalls.get());
        assertEquals(1, backfillCalls.get());
        assertEquals(1, parquetFallbackCalls.get());

        // FOI filter with 0L (null FOI) matches obs 10 but excludes obs 12 (foi=5)
        List<org.geotools.api.filter.Filter> conjuncts =
                JsonCqlEvaluator.extractSummaryMaskConjuncts(gammaFilter.getCQLFilter(), true);
        assertEquals(1L, TieredCountStrategy.countMatchingPersistedBaseMasks(
                Set.of(10L, 11L, 12L), persistedStore.get(gen1.id()), null, Set.of(0L), conjuncts));
        assertEquals(1L, TieredCountStrategy.countMatchingPersistedBaseMasks(
                Set.of(10L, 11L, 12L), persistedStore.get(gen1.id()), null, Set.of(5L), conjuncts));
    }

    // -------------------------------------------------------------------------
    // 10. RemovalCandidateSpool permissions, symlink rejection, byte cap & semaphore
    // -------------------------------------------------------------------------

    @Test
    public void removalCandidateSpoolEnforcesPosixPermissionsRoundTripAndByteCap() throws Exception {
        assertEquals("Precondition: ADMISSION permit must be available",
                1, RemovalCandidateSpool.ADMISSION.availablePermits());

        Path spoolRoot = temporary.getRoot().toPath().resolve("spool-private-ok");
        Path createdFile;
        try (RemovalCandidateSpool spool = RemovalCandidateSpool.createWithByteCap(spoolRoot, 24L, 2)) {
            assertEquals("Active spool must hold the sole ADMISSION permit",
                    0, RemovalCandidateSpool.ADMISSION.availablePermits());
            createdFile = spool.path();
            assertTrue(Files.exists(createdFile, LinkOption.NOFOLLOW_LINKS));

            if (Files.getFileAttributeView(spoolRoot, PosixFileAttributeView.class,
                    LinkOption.NOFOLLOW_LINKS) != null) {
                Set<PosixFilePermission> dirPerms =
                        Files.getPosixFilePermissions(spoolRoot, LinkOption.NOFOLLOW_LINKS);
                Set<PosixFilePermission> filePerms =
                        Files.getPosixFilePermissions(createdFile, LinkOption.NOFOLLOW_LINKS);
                assertEquals(RemovalCandidateSpool.PRIVATE_DIRECTORY_PERMISSIONS, dirPerms);
                assertEquals(RemovalCandidateSpool.PRIVATE_FILE_PERMISSIONS, filePerms);
            }

            // Reading before finishWriting is rejected
            assertThrows(IllegalStateException.class, () -> spool.readBatch(2, 4));

            // 24 bytes / 8 = 3 entries max
            spool.append(101L);
            spool.append(202L);
            spool.append(303L);
            assertThrows("4th long must exceed 24-byte cap",
                    IllegalStateException.class, () -> spool.append(404L));

            // Concurrent admission must time out immediately when permit is held
            assertThrows(IllegalStateException.class,
                    () -> RemovalCandidateSpool.createWithByteCap(spoolRoot, 64L, 0));

            spool.finishWriting();
            // Appending after finishWriting is rejected
            assertThrows(IllegalStateException.class, () -> spool.append(505L));

            assertEquals(List.of(BigId.fromLong(4, 101L), BigId.fromLong(4, 202L)),
                    spool.readBatch(2, 4));
            assertEquals(List.of(BigId.fromLong(4, 303L)),
                    spool.readBatch(2, 4));
            assertEquals(List.of(),
                    spool.readBatch(2, 4));
        }

        assertFalse("Temp spool file must be deleted on close", Files.exists(createdFile));
        assertEquals("ADMISSION permit must be released on close",
                1, RemovalCandidateSpool.ADMISSION.availablePermits());
    }

    @Test
    public void removalCandidateSpoolRejectsLoosePermissionsAndSymlinkAndReleasesPermitOnError() throws Exception {
        assertEquals(1, RemovalCandidateSpool.ADMISSION.availablePermits());

        // 1. Loose 0755 root directory must be rejected and release ADMISSION
        Path looseDir = temporary.newFolder("spool-loose-perms").toPath();
        if (Files.getFileAttributeView(looseDir, PosixFileAttributeView.class,
                LinkOption.NOFOLLOW_LINKS) != null) {
            Files.setPosixFilePermissions(looseDir, PosixFilePermissions.fromString("rwxr-xr-x"));
            IllegalStateException permErr = assertThrows(IllegalStateException.class,
                    () -> RemovalCandidateSpool.createWithByteCap(looseDir, 64L, 2));
            assertTrue(permErr.getMessage().contains("0700"));
            assertEquals("ADMISSION permit must be released after permission error",
                    1, RemovalCandidateSpool.ADMISSION.availablePermits());
        }

        // 2. Symlinked scratch root must be rejected and release ADMISSION
        Path realTarget = temporary.newFolder("spool-symlink-target").toPath();
        if (Files.getFileAttributeView(realTarget, PosixFileAttributeView.class,
                LinkOption.NOFOLLOW_LINKS) != null) {
            Files.setPosixFilePermissions(realTarget, RemovalCandidateSpool.PRIVATE_DIRECTORY_PERMISSIONS);
        }
        Path symlinkRoot = temporary.getRoot().toPath().resolve("spool-symlink-root");
        Files.createSymbolicLink(symlinkRoot, realTarget);
        IllegalStateException symErr = assertThrows(IllegalStateException.class,
                () -> RemovalCandidateSpool.createWithByteCap(symlinkRoot, 64L, 2));
        assertTrue(symErr.getMessage().contains("not a real directory"));
        assertEquals("ADMISSION permit must be released after symlink rejection",
                1, RemovalCandidateSpool.ADMISSION.availablePermits());
    }

    // -------------------------------------------------------------------------
    // 11. TieredOverlayTombstoneResolver coalescer batching & fault isolation
    // -------------------------------------------------------------------------

    @Test
    public void overlayWriteCoalescerBatchesConcurrentWritesAndIsolatesSingleCallerFailures() throws Exception {
        CountDownLatch leaderEnteredSingle = new CountDownLatch(1);
        CountDownLatch releaseLeader = new CountDownLatch(1);
        AtomicInteger singleCalls = new AtomicInteger();
        AtomicInteger batchCalls = new AtomicInteger();
        List<Integer> observedBatchSizes = Collections.synchronizedList(new ArrayList<>());

        TieredOverlayTombstoneResolver.OverlayWriteCoalescer coalescer =
                new TieredOverlayTombstoneResolver.OverlayWriteCoalescer(
                        (key, obs) -> {
                            singleCalls.incrementAndGet();
                            if (key.getIdAsLong() == 1L) {
                                leaderEnteredSingle.countDown();
                                try {
                                    releaseLeader.await(5, TimeUnit.SECONDS);
                                } catch (InterruptedException ie) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                            if (key.getIdAsLong() == 999L) {
                                throw new UnsupportedOperationException("Missing entry 999");
                            }
                            return obs;
                        },
                        batch -> {
                            batchCalls.incrementAndGet();
                            observedBatchSizes.add(batch.size());
                            for (TieredOverlayTombstoneResolver.PendingPut item : batch) {
                                if (item.key().getIdAsLong() == 999L) {
                                    throw new UnsupportedOperationException("Batch failed due to missing 999");
                                }
                            }
                            return batch.stream().map(TieredOverlayTombstoneResolver.PendingPut::observation).toList();
                        },
                        64);

        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            // Leader submits key 1 (single-item batch -> goes to singleWriter and blocks while others queue)
            IObsData obs1 = stubObs(10L, Instant.parse("2026-10-01T00:00:01Z"));
            Future<IObsData> f1 = pool.submit(() -> coalescer.submit(BigId.fromLong(4, 1L), obs1));
            assertTrue(leaderEnteredSingle.await(5, TimeUnit.SECONDS));

            // Queue 3 concurrent followers (keys 2, 999 [poison], 3) while worker is busy
            IObsData obs2 = stubObs(10L, Instant.parse("2026-10-01T00:00:02Z"));
            IObsData obsBad = stubObs(10L, Instant.parse("2026-10-01T00:00:03Z"));
            IObsData obs3 = stubObs(10L, Instant.parse("2026-10-01T00:00:04Z"));
            Future<IObsData> f2 = pool.submit(() -> coalescer.submit(BigId.fromLong(4, 2L), obs2));
            Future<IObsData> fBad = pool.submit(() -> coalescer.submit(BigId.fromLong(4, 999L), obsBad));
            Future<IObsData> f3 = pool.submit(() -> coalescer.submit(BigId.fromLong(4, 3L), obs3));

            // Give followers a brief moment to enqueue behind the active worker
            Thread.sleep(50L);
            releaseLeader.countDown();

            assertSame(obs1, f1.get(5, TimeUnit.SECONDS));
            assertSame("Healthy follower 2 must succeed despite sibling 999 failing the batch",
                    obs2, f2.get(5, TimeUnit.SECONDS));
            assertSame("Healthy follower 3 must succeed despite sibling 999 failing the batch",
                    obs3, f3.get(5, TimeUnit.SECONDS));
            Throwable badFailure = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> fBad.get(5, TimeUnit.SECONDS)).getCause();
            assertTrue("Failing caller must receive exact UnsupportedOperationException",
                    badFailure instanceof UnsupportedOperationException);
            assertEquals("Missing entry 999", badFailure.getMessage());

            assertTrue("Queued followers should have attempted a coalesced batch call", batchCalls.get() >= 1);
            assertTrue("Coalesced batch should have contained >1 item",
                    observedBatchSizes.stream().anyMatch(sz -> sz >= 2));

            // Healthy batch path after fault recovery (enqueue 2 clean writes behind a blocked leader)
            CountDownLatch leader2Ready = new CountDownLatch(1);
            CountDownLatch releaseLeader2 = new CountDownLatch(1);
            AtomicInteger cleanBatchCalls = new AtomicInteger();
            TieredOverlayTombstoneResolver.OverlayWriteCoalescer cleanCoalescer =
                    new TieredOverlayTombstoneResolver.OverlayWriteCoalescer(
                            (k, o) -> {
                                if (k.getIdAsLong() == 10L) {
                                    leader2Ready.countDown();
                                    try {
                                        releaseLeader2.await(5, TimeUnit.SECONDS);
                                    } catch (InterruptedException ie) {
                                        Thread.currentThread().interrupt();
                                    }
                                }
                                return o;
                            },
                            batch -> {
                                cleanBatchCalls.incrementAndGet();
                                return batch.stream()
                                        .map(TieredOverlayTombstoneResolver.PendingPut::observation)
                                        .toList();
                            },
                            64);
            Future<IObsData> c1 = pool.submit(() -> cleanCoalescer.submit(BigId.fromLong(4, 10L), obs1));
            assertTrue(leader2Ready.await(5, TimeUnit.SECONDS));
            Future<IObsData> c2 = pool.submit(() -> cleanCoalescer.submit(BigId.fromLong(4, 11L), obs2));
            Future<IObsData> c3 = pool.submit(() -> cleanCoalescer.submit(BigId.fromLong(4, 12L), obs3));
            Thread.sleep(50L);
            releaseLeader2.countDown();
            assertSame(obs1, c1.get(5, TimeUnit.SECONDS));
            assertSame(obs2, c2.get(5, TimeUnit.SECONDS));
            assertSame(obs3, c3.get(5, TimeUnit.SECONDS));
            assertEquals("Clean concurrent followers must complete in one coalesced batch",
                    1, cleanBatchCalls.get());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void coldPointReadCoalescerUsesCacheCoalescesDeduplicatesAndRecoversFromErrors() throws Exception {
        ArchiveGeneration gen = stubGenerationWithSha(
                Instant.parse("2026-10-01T00:00:00Z"),
                Instant.parse("2026-10-01T01:00:00Z"),
                "sha-cold");
        ParquetArchiveReader.ArchivedRow cachedRow1 = stubArchivedRow(gen, 1L);
        ParquetArchiveReader.ArchivedRow coldRow2 = stubArchivedRow(gen, 2L);
        ParquetArchiveReader.ArchivedRow coldRow3 = stubArchivedRow(gen, 3L);

        AtomicBoolean failNextLoad = new AtomicBoolean(false);
        AtomicInteger batchLoaderCalls = new AtomicInteger();
        List<Set<Long>> loadedIdSets = Collections.synchronizedList(new ArrayList<>());

        TieredOverlayTombstoneResolver.ColdPointReadCoalescer coalescer =
                new TieredOverlayTombstoneResolver.ColdPointReadCoalescer(
                        id -> id == 1L ? cachedRow1 : null,
                        missingIds -> {
                            batchLoaderCalls.incrementAndGet();
                            loadedIdSets.add(new HashSet<>(missingIds));
                            if (failNextLoad.get()) {
                                throw new IllegalStateException("transient-duckdb-failure");
                            }
                            Map<Long, ParquetArchiveReader.ArchivedRow> out = new HashMap<>();
                            if (missingIds.contains(2L)) out.put(2L, coldRow2);
                            if (missingIds.contains(3L)) out.put(3L, coldRow3);
                            return out;
                        },
                        TimeUnit.MILLISECONDS.toNanos(15),
                        64);

        // Cache hit only -> batchLoader must never be invoked
        assertSame(cachedRow1, coalescer.readOne(1L));
        assertEquals(0, batchLoaderCalls.get());

        // Mixed cache + cold miss + missing ID (99L)
        Map<Long, ParquetArchiveReader.ArchivedRow> mixed = coalescer.readMany(List.of(1L, 2L, 3L, 99L));
        assertEquals(Set.of(1L, 2L, 3L), mixed.keySet());
        assertSame(cachedRow1, mixed.get(1L));
        assertSame(coldRow2, mixed.get(2L));
        assertSame(coldRow3, mixed.get(3L));
        assertEquals(1, batchLoaderCalls.get());
        assertEquals("Cached ID 1 must not be passed to batchLoader",
                Set.of(2L, 3L, 99L), loadedIdSets.get(0));

        // Failure propagates and leaves worker pool clean for subsequent reads
        failNextLoad.set(true);
        IllegalStateException err = assertThrows(IllegalStateException.class, () -> coalescer.readOne(2L));
        assertEquals("transient-duckdb-failure", err.getMessage());

        failNextLoad.set(false);
        assertSame("Coalescer must recover cleanly after batchLoader failure",
                coldRow2, coalescer.readOne(2L));
    }

    // -------------------------------------------------------------------------
    // 12. TieredMetadataStatsCoordinator unit tests
    // -------------------------------------------------------------------------

    @Test
    public void metadataStatsCoordinatorSupportsPredicateCheckAndGraceOverlapDeduplication() {
        Instant t0 = Instant.parse("2026-10-05T00:00:00Z");
        Instant t1 = t0.plusSeconds(30);
        Instant t2 = t0.plusSeconds(90);

        assertTrue(TieredMetadataStatsCoordinator.supportsMetadataScan(
                new ObsFilter.Builder().withPhenomenonTimeDuring(t0, t2).build()));
        assertFalse(TieredMetadataStatsCoordinator.supportsMetadataScan(
                new ObsFilter.Builder().withCQLFilter("gammaAlarm = true").build()));
        assertFalse(TieredMetadataStatsCoordinator.supportsMetadataScan(
                new ObsFilter.Builder().withLimit(50).build()));

        ObsFilter filter = new ObsFilter.Builder().withPhenomenonTimeDuring(t0, t2).build();
        ObsStatsQuery query = new ObsStatsQuery.Builder()
                .selectObservations(filter)
                .aggregateFois(true)
                .withHistogramBinSize(Duration.ofSeconds(60))
                .build();

        TieredMetadataStatsCoordinator.StatsAccumulator acc =
                new TieredMetadataStatsCoordinator.StatsAccumulator(4, query, filter);

        // Hot row 1 (also in cold -> +1 hot, -1 overlap, +1 cold) + cold-only row 2
        TieredMetadataStatsCoordinator.ObservationMetadata m1 =
                new TieredMetadataStatsCoordinator.ObservationMetadata(1L, 4, 10L, null, null, t1, t1);
        TieredMetadataStatsCoordinator.ObservationMetadata m2 =
                new TieredMetadataStatsCoordinator.ObservationMetadata(2L, 4, 10L, null, null, t2, t2);
        acc.accept(m1, 1, true);
        acc.accept(m1, -1, false);
        acc.accept(m1, 1, true);
        acc.accept(m2, 1, true);

        acc.prepareHistogram();
        acc.acceptHistogram(m1, 1, false);
        acc.acceptHistogram(m1, -1, false);
        acc.acceptHistogram(m1, 1, false);
        acc.acceptHistogram(m2, 1, false);

        List<ObsStats> stats = acc.results();
        assertEquals(1, stats.size());
        assertEquals(2L, stats.get(0).getTotalObsCount());
        assertEquals(2, stats.get(0).getObsCountsByTime().length);
        assertEquals(1, stats.get(0).getObsCountsByTime()[0]);
        assertEquals(1, stats.get(0).getObsCountsByTime()[1]);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static ArchiveGeneration stubGeneration(Instant start, Instant end) {
        return stubGenerationWithSha(start, end, "sha-" + UUID.randomUUID());
    }

    private static ArchiveGeneration stubGenerationWithSha(Instant start, Instant end, String sha) {
        return new ArchiveGeneration(
                UUID.randomUUID(),
                TieredArchiveConfig.PROFILE_RAW_EVENTS,
                start,
                end,
                Path.of("datasets/observations/gen.parquet"),
                sha,
                10L,
                1L,
                10L,
                "ACTIVE",
                true);
    }

    private static ParquetArchiveReader.ArchivedRow stubArchivedRow(ArchiveGeneration gen, long id) {
        Instant t = gen.start().plusSeconds(id);
        ArchivedObservation obs = new ArchivedObservation(
                4, id, 4, 10L, null, null, t, t, "{\"gammaAlarm\":true}", "RAW_EVENTS");
        return new ParquetArchiveReader.ArchivedRow(gen, obs);
    }

    private static IObsData stubObs(long streamId, Instant phenomenonTime) {
        ObsData.Builder b = new ObsData.Builder()
                .withDataStream(BigId.fromLong(4, streamId))
                .withResult(new DataBlockByte());
        if (phenomenonTime != null)
            b.withPhenomenonTime(phenomenonTime);
        return b.build();
    }

    private static Map.Entry<BigId, IObsData> stubEntry(long id, Instant phenomenonTime) {
        ArchivedObservation archived = new ArchivedObservation(
                4, id, 4, 10L, null, null, phenomenonTime, null, "{}", "RAW_EVENTS");
        IObsData obs = new TieredQuerySupport.LazyArchivedObsData(archived, DataBlockByte::new);
        return Map.entry(BigId.fromLong(4, id), obs);
    }
}
