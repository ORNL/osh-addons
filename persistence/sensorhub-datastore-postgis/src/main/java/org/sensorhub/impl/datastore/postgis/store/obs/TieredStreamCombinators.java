package org.sensorhub.impl.datastore.postgis.store.obs;

import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.data.ObsData;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.IObsStore;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.vast.data.DataBlockByte;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Pure stream combinators, bounded iterators, adaptive sizing helpers, and
 * generation batching utilities shared across tiered observation store
 * coordinators.
 */
final class TieredStreamCombinators {

    private TieredStreamCombinators() {
    }

    /**
     * Defers opening a resource-backed stream (such as a cold DuckDB Parquet
     * cursor or JDBC overlay cursor) until terminal iteration actually begins,
     * while propagating explicit {@link Stream#close()} if opened.
     */
    static <T> Stream<T> lazyStream(Supplier<Stream<T>> supplier) {
        AtomicReference<Stream<T>> opened = new AtomicReference<>();
        AtomicBoolean closed = new AtomicBoolean();
        Supplier<Spliterator<T>> spliteratorSupplier = () -> {
            if (closed.get())
                return Spliterators.emptySpliterator();
            Stream<T> delegate = supplier.get();
            opened.set(delegate);
            if (closed.get()) {
                Stream<T> raced = opened.getAndSet(null);
                if (raced != null)
                    raced.close();
                return Spliterators.emptySpliterator();
            }
            return delegate.spliterator();
        };
        return StreamSupport.stream(spliteratorSupplier,
                        Spliterator.ORDERED | Spliterator.NONNULL, false)
                .onClose(() -> {
                    closed.set(true);
                    Stream<T> delegate = opened.getAndSet(null);
                    if (delegate != null)
                        delegate.close();
                });
    }

    /** Closes the upstream stream as soon as its externally visible limit is reached. */
    static <T> Stream<T> limitAndClose(Stream<T> source, long limit) {
        if (limit == Long.MAX_VALUE)
            return source;
        if (limit < 0) {
            source.close();
            throw new IllegalArgumentException("Observation query limit cannot be negative");
        }
        ClosingLimitIterator<T> iterator = new ClosingLimitIterator<>(source, limit);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator,
                        Spliterator.ORDERED | Spliterator.NONNULL), false)
                .onClose(iterator::close);
    }

    /**
     * Merges two ordered streams without materializing either side. Equal
     * entries are emitted once and the preferred (left) tier wins. Both
     * streams are closed on exhaustion, errors, and explicit close.
     */
    static <T> Stream<T> mergeSorted(
            Stream<T> preferred, Stream<T> other, Comparator<? super T> comparator) {
        MergingIterator<T> iterator = new MergingIterator<>(preferred, other, comparator);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator,
                        Spliterator.ORDERED | Spliterator.NONNULL), false)
                .onClose(iterator::close);
    }

    /**
     * Filters base rows through bounded set-based exclusion lookups. Only one
     * page of IDs and surviving rows is retained; the source closes on
     * exhaustion, failure, or an explicit short-circuit close.
     */
    static <T> Stream<T> excludeByIds(
            Stream<T> source,
            ToLongFunction<T> idExtractor,
            Function<Collection<Long>, Set<Long>> exclusionLookup,
            int initialBatchSize) {
        MutationFilteringIterator<T> iterator = new MutationFilteringIterator<>(
                source, idExtractor, exclusionLookup, initialBatchSize);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator,
                        Spliterator.ORDERED | Spliterator.NONNULL), false)
                .onClose(iterator::close);
    }

    static List<ArchiveGeneration> mergeUniqueGenerations(
            List<ArchiveGeneration> existing, List<ArchiveGeneration> added) {
        if (added.isEmpty())
            return existing;
        Map<UUID, ArchiveGeneration> byId = new LinkedHashMap<>((existing.size() + added.size()) * 2);
        for (ArchiveGeneration gen : existing)
            byId.put(gen.id(), gen);
        for (ArchiveGeneration gen : added)
            byId.putIfAbsent(gen.id(), gen);
        return new ArrayList<>(byId.values());
    }

    static List<List<ArchiveGeneration>> splitIntoDisjointBatches(
            List<ArchiveGeneration> generations, boolean descending, int targetBatchSize) {
        if (generations.size() <= targetBatchSize)
            return List.of(generations);
        List<ArchiveGeneration> ordered = generations.stream()
                .sorted(Comparator.comparing(ArchiveGeneration::start)
                        .thenComparing(ArchiveGeneration::end)
                        .thenComparing(ArchiveGeneration::id))
                .toList();
        List<List<ArchiveGeneration>> clusters = new ArrayList<>();
        Instant clusterEnd = null;
        for (ArchiveGeneration generation : ordered) {
            if (clusters.isEmpty() || !generation.start().isBefore(clusterEnd)) {
                clusters.add(new ArrayList<>());
                clusterEnd = generation.end();
            } else if (generation.end().isAfter(clusterEnd)) {
                clusterEnd = generation.end();
            }
            clusters.get(clusters.size() - 1).add(generation);
        }
        if (descending)
            Collections.reverse(clusters);
        List<List<ArchiveGeneration>> batches = new ArrayList<>();
        List<ArchiveGeneration> current = new ArrayList<>();
        for (List<ArchiveGeneration> cluster : clusters) {
            if (!current.isEmpty() && current.size() + cluster.size() > targetBatchSize) {
                batches.add(current);
                current = new ArrayList<>();
            }
            current.addAll(cluster);
        }
        if (!current.isEmpty())
            batches.add(current);
        return batches;
    }

    static long countPrecedingNonCold(
            List<Map.Entry<BigId, IObsData>> nonCold,
            boolean descending,
            Instant clusterMinStart,
            Instant clusterMaxEnd) {
        if (nonCold.isEmpty())
            return 0L;
        long count = 0L;
        for (Map.Entry<BigId, IObsData> entry : nonCold) {
            Instant t = entry.getValue().getPhenomenonTime();
            if (descending) {
                if (t == null || !t.isBefore(clusterMinStart))
                    count++;
                else
                    break;
            } else {
                if (t == null || t.isBefore(clusterMaxEnd))
                    count++;
                else
                    break;
            }
        }
        return count;
    }

    static long saturateAdd(long a, long b) {
        if (a == Long.MAX_VALUE || b <= 0L)
            return a;
        long r = a + b;
        return r < 0L ? Long.MAX_VALUE : r;
    }

    static int adaptiveInitialPageSize(long callerLimit) {
        if (callerLimit == Long.MAX_VALUE)
            return PostgisObsStoreImpl.STREAM_FETCH_SIZE;
        if (callerLimit <= 0)
            return 1;
        long padded = callerLimit > PostgisObsStoreImpl.STREAM_FETCH_SIZE - 16L
                ? PostgisObsStoreImpl.STREAM_FETCH_SIZE
                : Math.max(32L, callerLimit + 16L);
        return (int) Math.min(PostgisObsStoreImpl.STREAM_FETCH_SIZE, padded);
    }

    static int adaptiveMutationBatchSize(long callerLimit) {
        int maxBatch = MutationFilteringIterator.LOOKUP_BATCH_SIZE;
        if (callerLimit == Long.MAX_VALUE)
            return maxBatch;
        if (callerLimit <= 0)
            return 1;
        long padded = callerLimit > maxBatch - 16L
                ? maxBatch
                : Math.max(32L, callerLimit + 16L);
        return (int) Math.min(maxBatch, padded);
    }

    static Comparator<Map.Entry<BigId, IObsData>> entryComparator(ObsFilter filter) {
        boolean descending = filter.getPhenomenonTime() != null &&
                filter.getPhenomenonTime().descendingOrder();
        Comparator<Instant> timeOrder = descending
                ? Comparator.nullsFirst(Comparator.reverseOrder())
                : Comparator.nullsFirst(Comparator.naturalOrder());
        return Comparator.<Map.Entry<BigId, IObsData>, Instant>comparing(
                        entry -> entry.getValue().getPhenomenonTime(), timeOrder)
                .thenComparingLong(entry -> entry.getKey().getIdAsLong());
    }

    static boolean hasLatestSelection(ObsFilter filter) {
        return (filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) ||
                (filter.getResultTime() != null && filter.getResultTime().isLatestTime());
    }

    /** Latest selection is evaluated only after the logical hot/cold union. */
    static ObsFilter withoutLatestSelection(ObsFilter filter, long limit) {
        ObsFilter.Builder builder = ObsFilter.Builder.from(filter).withLimit(limit);
        if (filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) {
            builder.withPhenomenonTime(new TemporalFilter.Builder().withAllTimes()
                    .descendingOrder(filter.getPhenomenonTime().descendingOrder()).build());
        }
        if (filter.getResultTime() != null && filter.getResultTime().isLatestTime()) {
            builder.withResultTime(new TemporalFilter.Builder().withAllTimes()
                    .descendingOrder(filter.getResultTime().descendingOrder()).build());
        }
        return builder.build();
    }

    static IObsData project(IObsData observation, Set<IObsStore.ObsField> fields) {
        ObsData.Builder builder = new ObsData.Builder();
        if (fields.contains(IObsStore.ObsField.DATASTREAM_ID))
            builder.withDataStream(observation.getDataStreamID());
        if (fields.contains(IObsStore.ObsField.FOI_ID) && observation.hasFoi())
            builder.withFoi(observation.getFoiID());
        // The base PostgreSQL store always includes phenomenon time as the
        // stable result-order field, even for a narrow projection.
        if (observation.getPhenomenonTime() != null)
            builder.withPhenomenonTime(observation.getPhenomenonTime());
        if (fields.contains(IObsStore.ObsField.RESULT_TIME) && observation.getResultTime() != null)
            builder.withResultTime(observation.getResultTime());
        if (fields.contains(IObsStore.ObsField.PHENOMENON_LOCATION) && observation.getPhenomenonLocation() != null)
            builder.withPhenomenonLocation(observation.getPhenomenonLocation());
        builder.withResult(fields.contains(IObsStore.ObsField.RESULT)
                ? observation.getResult() : new DataBlockByte());
        return builder.build();
    }

    static <T> T awaitFuture(CompletableFuture<T> future, String interruptMessage) {
        try {
            return future.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interruptMessage, interrupted);
        } catch (ExecutionException execution) {
            Throwable cause = execution.getCause();
            if (cause instanceof RuntimeException runtime)
                throw runtime;
            if (cause instanceof Error err)
                throw err;
            throw new IllegalStateException(interruptMessage, cause);
        }
    }

    static final class MergingIterator<T> implements Iterator<T>, AutoCloseable {
        private final Stream<T> leftStream;
        private final Stream<T> rightStream;
        private Iterator<T> left;
        private Iterator<T> right;
        private final Comparator<? super T> comparator;
        private final AtomicBoolean closed = new AtomicBoolean();
        private T leftValue;
        private T rightValue;
        private boolean leftReady;
        private boolean rightReady;
        private boolean leftEnded;
        private boolean rightEnded;

        MergingIterator(Stream<T> leftStream, Stream<T> rightStream,
                        Comparator<? super T> comparator) {
            this.leftStream = leftStream;
            this.rightStream = rightStream;
            this.comparator = comparator;
        }

        @Override
        public boolean hasNext() {
            if (closed.get())
                return false;
            try {
                loadLeft();
                loadRight();
                boolean available = leftReady || rightReady;
                if (!available)
                    close();
                return available;
            } catch (RuntimeException | Error error) {
                close();
                throw error;
            }
        }

        @Override
        public T next() {
            if (!hasNext())
                throw new NoSuchElementException();
            if (!leftReady) {
                T value = rightValue;
                rightValue = null;
                rightReady = false;
                return value;
            }
            if (!rightReady) {
                T value = leftValue;
                leftValue = null;
                leftReady = false;
                return value;
            }

            int compared = comparator.compare(leftValue, rightValue);
            if (compared <= 0) {
                T value = leftValue;
                leftValue = null;
                leftReady = false;
                if (compared == 0) {
                    // The left (preferred) tier wins the overlap.
                    rightValue = null;
                    rightReady = false;
                }
                return value;
            }
            T value = rightValue;
            rightValue = null;
            rightReady = false;
            return value;
        }

        private void loadLeft() {
            if (!leftReady && !leftEnded) {
                if (left == null)
                    left = leftStream.iterator();
                if (left.hasNext()) {
                    leftValue = left.next();
                    leftReady = true;
                } else {
                    leftEnded = true;
                }
            }
        }

        private void loadRight() {
            if (!rightReady && !rightEnded) {
                if (right == null)
                    right = rightStream.iterator();
                if (right.hasNext()) {
                    rightValue = right.next();
                    rightReady = true;
                } else {
                    rightEnded = true;
                }
            }
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true))
                return;
            try {
                leftStream.close();
            } finally {
                rightStream.close();
            }
            leftValue = null;
            rightValue = null;
            leftReady = false;
            rightReady = false;
        }
    }

    static final class MutationFilteringIterator<T> implements Iterator<T>, AutoCloseable {
        static final int LOOKUP_BATCH_SIZE = 1_000;

        private final Stream<T> source;
        private Iterator<T> sourceIterator;
        private final ToLongFunction<T> idExtractor;
        private final Function<Collection<Long>, Set<Long>> exclusionLookup;
        private final ArrayDeque<T> ready = new ArrayDeque<>();
        private final AtomicBoolean closed = new AtomicBoolean();
        private int currentBatchSize;
        private boolean sourceEnded;

        MutationFilteringIterator(Stream<T> source, ToLongFunction<T> idExtractor,
                                  Function<Collection<Long>, Set<Long>> exclusionLookup,
                                  int initialBatchSize) {
            this.source = source;
            this.idExtractor = idExtractor;
            this.exclusionLookup = exclusionLookup;
            this.currentBatchSize = Math.min(LOOKUP_BATCH_SIZE, Math.max(1, initialBatchSize));
        }

        @Override
        public boolean hasNext() {
            if (closed.get())
                return false;
            try {
                while (ready.isEmpty() && !sourceEnded)
                    fillPage();
                if (ready.isEmpty())
                    close();
                return !ready.isEmpty();
            } catch (RuntimeException | Error error) {
                close();
                throw error;
            }
        }

        private void fillPage() {
            if (sourceIterator == null)
                sourceIterator = source.iterator();
            int batchTarget = currentBatchSize;
            List<T> page = new ArrayList<>(batchTarget);
            List<Long> ids = new ArrayList<>(batchTarget);
            while (page.size() < batchTarget && sourceIterator.hasNext()) {
                T value = sourceIterator.next();
                page.add(value);
                ids.add(idExtractor.applyAsLong(value));
            }
            if (page.size() < batchTarget) {
                sourceEnded = true;
            } else if (currentBatchSize < LOOKUP_BATCH_SIZE) {
                currentBatchSize = (int) Math.min((long) LOOKUP_BATCH_SIZE, (long) currentBatchSize * 2L);
            }
            if (ids.isEmpty())
                return;
            Set<Long> mutated = exclusionLookup.apply(ids);
            for (int i = 0; i < page.size(); i++) {
                if (!mutated.contains(ids.get(i)))
                    ready.addLast(page.get(i));
            }
        }

        @Override
        public T next() {
            if (!hasNext())
                throw new NoSuchElementException();
            return ready.removeFirst();
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true))
                return;
            ready.clear();
            source.close();
        }
    }

    static final class ClosingLimitIterator<T> implements Iterator<T>, AutoCloseable {
        private final Stream<T> source;
        private Iterator<T> iterator;
        private final long limit;
        private final AtomicBoolean closed = new AtomicBoolean();
        private long emitted;

        ClosingLimitIterator(Stream<T> source, long limit) {
            this.source = source;
            this.limit = limit;
            if (limit == 0)
                close();
        }

        @Override
        public boolean hasNext() {
            if (closed.get() || emitted >= limit)
                return false;
            try {
                if (iterator == null)
                    iterator = source.iterator();
                boolean available = iterator.hasNext();
                if (!available)
                    close();
                return available;
            } catch (RuntimeException | Error error) {
                close();
                throw error;
            }
        }

        @Override
        public T next() {
            if (!hasNext())
                throw new NoSuchElementException();
            T value = iterator.next();
            emitted++;
            if (emitted >= limit)
                close();
            return value;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true))
                source.close();
        }
    }
}
