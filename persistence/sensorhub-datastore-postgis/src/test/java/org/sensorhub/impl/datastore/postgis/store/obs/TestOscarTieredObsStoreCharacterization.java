/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.
 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.store.obs;

import org.junit.Test;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
 * Characterization tests for {@link OscarTieredObsStore} and its package-private
 * collaborators. Locks down stream combinator lifecycle, temporal bound extraction,
 * deterministic archive window bisection, and candidate footprint invariants without
 * requiring a live PostgreSQL instance.
 */
public class TestOscarTieredObsStoreCharacterization {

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
}
