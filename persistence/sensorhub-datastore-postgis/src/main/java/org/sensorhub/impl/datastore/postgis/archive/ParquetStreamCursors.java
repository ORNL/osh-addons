package org.sensorhub.impl.datastore.postgis.archive;

import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ArchivedRow;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ClusterStep;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.PinnedGenerations;
import org.sensorhub.impl.datastore.postgis.archive.ParquetCqlCountEngine.CqlGenerationCountKey;
import org.sensorhub.impl.datastore.postgis.archive.ParquetDuckDbQueryBuilder.OpenedQuery;
import org.sensorhub.impl.datastore.postgis.archive.ParquetDuckDbQueryBuilder.ParquetQueryPlan;
import org.sensorhub.impl.datastore.postgis.archive.ParquetObjectAuthorizer.AuthorizedObjects;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Lazy DuckDB row streaming, multi-cluster window iteration, latest-per-stream
 * reduction across disjoint clusters, and auto-closing limit iterators for
 * {@link ParquetArchiveReader}.
 */
final class ParquetStreamCursors {
    private final TieredArchiveConfig config;
    private final ParquetObjectAuthorizer authorizer;
    private final ParquetCqlCountEngine cqlCountEngine;
    private final Function<Collection<ArchiveGeneration>, PinnedGenerations> pinner;
    private final BiFunction<List<ArchiveGeneration>, Instant, List<ArchiveGeneration>> newerByResultTimeFilter;
    private final IntConsumer batchFileCountRecorder;
    private final AtomicLong wideTelemetrySessionOpens = new AtomicLong();
    private final AtomicInteger openCursors = new AtomicInteger();

    ParquetStreamCursors(
            TieredArchiveConfig config,
            ParquetObjectAuthorizer authorizer,
            ParquetCqlCountEngine cqlCountEngine,
            Function<Collection<ArchiveGeneration>, PinnedGenerations> pinner,
            BiFunction<List<ArchiveGeneration>, Instant, List<ArchiveGeneration>> newerByResultTimeFilter,
            IntConsumer batchFileCountRecorder) {
        this.config = config;
        this.authorizer = authorizer;
        this.cqlCountEngine = cqlCountEngine;
        this.pinner = pinner;
        this.newerByResultTimeFilter = newerByResultTimeFilter;
        this.batchFileCountRecorder = batchFileCountRecorder;
    }

    int getOpenCursorCount() {
        return openCursors.get();
    }

    long wideTelemetrySessionOpensForTesting() {
        return wideTelemetrySessionOpens.get();
    }

    void resetWideTelemetrySessionOpensForTesting() {
        wideTelemetrySessionOpens.set(0L);
    }

    Stream<ArchivedRow> stream(List<ArchiveGeneration> generations, ObsFilter filter,
                               Set<Long> allowedDataStreams, Set<Long> allowedFois, long limit,
                               Function<Collection<UUID>, Set<Long>> mutatedIdsByClusterLookup,
                               long callerHintLimit,
                               Instant sliceStartInclusive,
                               Instant sliceEndExclusive,
                               boolean includeNullPhenomenon,
                               String operationNameOverride) {
        if (limit < 0)
            throw new IllegalArgumentException("Archive query limit cannot be negative");
        if (limit == 0 || generations.isEmpty() ||
                (allowedDataStreams != null && allowedDataStreams.isEmpty()) ||
                (allowedFois != null && allowedFois.isEmpty()))
            return Stream.empty();

        boolean latestSelection = (filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) ||
                (filter.getResultTime() != null && filter.getResultTime().isLatestTime());
        boolean javaCql = filter.getCQLFilter() != null;
        long effectiveHint = callerHintLimit > 0L
                ? Math.min(callerHintLimit, Math.min(limit, filter.getLimit()))
                : Math.min(limit, filter.getLimit());
        if (!latestSelection && !javaCql && (limit != Long.MAX_VALUE || generations.size() > 1))
            return streamWindowClusters(generations, filter, allowedDataStreams, allowedFois, limit, effectiveHint,
                    null, sliceStartInclusive, sliceEndExclusive, includeNullPhenomenon, operationNameOverride);
        if (latestSelection && !javaCql &&
                filter.getValuePredicate() == null && filter.getPhenomenonLocation() == null &&
                (generations.size() > 1 || mutatedIdsByClusterLookup != null))
            return streamLatestAcrossWindowClusters(
                    generations, filter, allowedDataStreams, allowedFois, limit, mutatedIdsByClusterLookup);

        // CQL is evaluated against the decoded JSON map. It must run before
        // latest-per-stream selection and before LIMIT or matching rows can be
        // silently lost. Structured predicates remain pushed into Parquet.
        boolean javaLatest = javaCql && latestSelection;
        Predicate<String> cqlMatcher = javaCql ? JsonCqlEvaluator.compileMatcher(filter.getCQLFilter()) : null;
        Stream<ArchivedRow> rows;
        if (generations.size() > 1) {
            long cqlHint = javaLatest ? Long.MAX_VALUE : effectiveHint;
            long cursorLimit = javaLatest ? Long.MAX_VALUE : limit;
            rows = streamWindowClusters(generations, filter, allowedDataStreams, allowedFois,
                    cursorLimit, cqlHint, javaLatest ? null : cqlMatcher,
                    sliceStartInclusive, sliceEndExclusive, includeNullPhenomenon, operationNameOverride);
            if (javaLatest && cqlMatcher != null) {
                rows = rows.filter(row -> cqlMatcher.test(row.observation().resultJson()));
            }
        } else {
            PinnedGenerations pinned = pinner.apply(generations);
            try {
                AuthorizedObjects objects = authorizer.authorize(generations);
                if (objects.byFilename().isEmpty()) {
                    pinned.close();
                    return Stream.empty();
                }
                JsonCqlEvaluator.ProjectedColumnMode singleMode =
                        ParquetClusterPlanner.resolveProjectedColumnMode(generations);
                JsonCqlEvaluator.ExactDuckDbPredicate singleExact = (!javaLatest && javaCql)
                        ? JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                                filter.getCQLFilter(), "result_json", singleMode).orElse(null)
                        : null;
                boolean applySqlLimit = !javaCql || singleExact != null;
                String opName = ParquetClusterPlanner.resolveOperationName(filter, generations, operationNameOverride);
                rows = openRowStreamWithPins(objects, auth -> ParquetDuckDbQueryBuilder.queryPlan(
                                auth, filter, allowedDataStreams, allowedFois,
                                Set.of(), true, !javaCql, applySqlLimit ? limit : Long.MAX_VALUE, true,
                                singleExact, sliceStartInclusive, sliceEndExclusive, includeNullPhenomenon),
                        generations.size(), opName, pinned);
                if (cqlMatcher != null && singleExact == null) {
                    rows = rows.filter(row -> cqlMatcher.test(row.observation().resultJson()));
                }
            } catch (RuntimeException | Error error) {
                pinned.close();
                throw error;
            }
        }

        if (javaLatest) {
            Set<Long> mutatedIds = resolveClusterMutatedIds(generations, mutatedIdsByClusterLookup);
            Map<Long, ArchivedRow> latest = new HashMap<>();
            try (Stream<ArchivedRow> latestRows = rows) {
                latestRows.forEach(row -> {
                    if (!mutatedIds.isEmpty() && mutatedIds.contains(row.observation().id()))
                        return;
                    latest.merge(row.observation().dataStreamId(), row,
                            (previous, candidate) -> ParquetClusterPlanner.later(candidate, previous,
                                    filter.getResultTime() != null && filter.getResultTime().isLatestTime())
                                    ? candidate : previous);
                });
            }
            Stream<ArchivedRow> reduced = latest.values().stream()
                    .sorted(ParquetClusterPlanner.rowComparator(filter));
            return limit == Long.MAX_VALUE ? reduced : reduced.limit(limit);
        }
        return (javaCql || generations.size() > 1) && limit != Long.MAX_VALUE ? limitAndClose(rows, limit) : rows;
    }

    /**
     * Opens and verifies only the time-window cluster needed by a query.
     * Revisions and genuinely overlapping windows stay in one DuckDB query;
     * disjoint windows are streamed sequentially so DuckDB memory stays bounded
     * by a single window cluster regardless of multi-year archive depth.
     */
    private Stream<ArchivedRow> streamWindowClusters(
            List<ArchiveGeneration> generations, ObsFilter filter,
            Set<Long> allowedDataStreams, Set<Long> allowedFois,
            long cursorLimit, long callerHintLimit, Predicate<String> cqlMatcher,
            Instant outerSliceStartInclusive, Instant outerSliceEndExclusive,
            boolean outerIncludeNullPhenomenon, String operationNameOverride) {
        List<ClusterStep> steps = ParquetClusterPlanner.planWindowClusterSteps(
                generations, filter, allowedDataStreams, cursorLimit, callerHintLimit,
                outerSliceStartInclusive, outerSliceEndExclusive, outerIncludeNullPhenomenon);
        if (steps.isEmpty())
            return Stream.empty();

        PinnedGenerations pinned = pinner.apply(generations);
        try {
            String opName = ParquetClusterPlanner.resolveOperationName(filter, generations, operationNameOverride);
            WindowClusterCursor cursor = new WindowClusterCursor(
                    steps.iterator(), filter, allowedDataStreams, allowedFois, cursorLimit, cqlMatcher, pinned,
                    opName);
            return StreamSupport.stream(Spliterators.spliteratorUnknownSize(cursor,
                            Spliterator.ORDERED | Spliterator.NONNULL), false)
                    .onClose(cursor::close);
        } catch (RuntimeException | Error error) {
            pinned.close();
            throw error;
        }
    }

    static Set<Long> resolveClusterMutatedIds(
            List<ArchiveGeneration> clusterGenerations,
            Function<Collection<UUID>, Set<Long>> mutatedIdsByClusterLookup) {
        if (mutatedIdsByClusterLookup == null || clusterGenerations.isEmpty())
            return Set.of();
        List<UUID> ids = clusterGenerations.stream().map(ArchiveGeneration::id).toList();
        Set<Long> resolved = mutatedIdsByClusterLookup.apply(ids);
        return resolved == null ? Set.of() : resolved;
    }

    /**
     * Evaluates latest-per-stream queries across disjoint window clusters from
     * newest to oldest so that once every requested datastream has a non-null
     * timestamp in a newer cluster, older clusters do not need to be scanned.
     */
    Stream<ArchivedRow> streamLatestAcrossWindowClusters(
            List<ArchiveGeneration> generations, ObsFilter filter,
            Set<Long> allowedDataStreams, Set<Long> allowedFois, long limit,
            Function<Collection<UUID>, Set<Long>> mutatedIdsByClusterLookup) {
        List<List<ArchiveGeneration>> clusters = ParquetClusterPlanner.windowClusters(generations);
        if (clusters.size() <= 1 && generations.size() <= ParquetClusterPlanner.MAX_CLUSTER_STEP_FILES) {
            Set<Long> singleClusterMutated = resolveClusterMutatedIds(generations, mutatedIdsByClusterLookup);
            if (singleClusterMutated.size() <= ParquetDuckDbQueryBuilder.MAX_INLINE_MUTATION_EXCLUSIONS) {
                PinnedGenerations pinned = pinner.apply(generations);
                try {
                    AuthorizedObjects objects = authorizer.authorize(generations);
                    if (objects.byFilename().isEmpty()) {
                        pinned.close();
                        return Stream.empty();
                    }
                    return openRowStreamWithPins(objects, auth -> ParquetDuckDbQueryBuilder.queryPlan(
                                    auth, filter, allowedDataStreams, allowedFois,
                                    singleClusterMutated, true, true, limit, true),
                            generations.size(), "cold-query", pinned);
                } catch (RuntimeException | Error error) {
                    pinned.close();
                    throw error;
                }
            }
        }

        try (PinnedGenerations ignored = pinner.apply(generations)) {
            boolean latestResult = filter.getResultTime() != null && filter.getResultTime().isLatestTime();
            Map<Long, ArchivedRow> bestByStream = new HashMap<>();
            Set<Long> remainingNonNullPhenomenonStreams = allowedDataStreams != null
                    ? new HashSet<>(allowedDataStreams)
                    : null;

            for (int index = clusters.size() - 1; index >= 0; index--) {
                List<ArchiveGeneration> cluster = clusters.get(index);
                Set<Long> clusterStreams;
                List<ArchiveGeneration> clusterGenerations;
                if (allowedDataStreams == null) {
                    clusterStreams = null;
                    clusterGenerations = cluster;
                } else if (!latestResult) {
                    if (remainingNonNullPhenomenonStreams.isEmpty())
                        break;
                    clusterStreams = new HashSet<>(remainingNonNullPhenomenonStreams);
                    clusterGenerations = cluster;
                } else {
                    clusterStreams = new HashSet<>();
                    Set<UUID> neededGenerationIds = new HashSet<>();
                    for (Long dataStreamId : allowedDataStreams) {
                        ArchivedRow best = bestByStream.get(dataStreamId);
                        if (best == null || best.observation().resultTime() == null) {
                            clusterStreams.add(dataStreamId);
                            for (ArchiveGeneration generation : cluster)
                                neededGenerationIds.add(generation.id());
                        } else {
                            List<ArchiveGeneration> newer = newerByResultTimeFilter.apply(
                                    cluster, best.observation().resultTime());
                            if (!newer.isEmpty()) {
                                clusterStreams.add(dataStreamId);
                                for (ArchiveGeneration generation : newer)
                                    neededGenerationIds.add(generation.id());
                            }
                        }
                    }
                    if (clusterStreams.isEmpty() || neededGenerationIds.isEmpty())
                        continue;
                    clusterGenerations = cluster.stream()
                            .filter(generation -> neededGenerationIds.contains(generation.id()))
                            .toList();
                }

                for (int subStart = 0; subStart < clusterGenerations.size(); subStart += ParquetClusterPlanner.MAX_CLUSTER_STEP_FILES) {
                    List<ArchiveGeneration> subCluster = clusterGenerations.subList(
                            subStart, Math.min(clusterGenerations.size(), subStart + ParquetClusterPlanner.MAX_CLUSTER_STEP_FILES));
                    AuthorizedObjects objects = authorizer.authorize(subCluster);
                    if (objects.byFilename().isEmpty())
                        continue;
                    final Set<Long> effectiveClusterStreams = clusterStreams;
                    final Set<Long> clusterMutatedIds = resolveClusterMutatedIds(
                            subCluster, mutatedIdsByClusterLookup);
                    final boolean pushDownMutated =
                            clusterMutatedIds.size() <= ParquetDuckDbQueryBuilder.MAX_INLINE_MUTATION_EXCLUSIONS;
                    try (Stream<ArchivedRow> clusterRows = openRowStream(objects,
                            auth -> ParquetDuckDbQueryBuilder.queryPlan(auth, filter, effectiveClusterStreams, allowedFois,
                                    pushDownMutated ? clusterMutatedIds : Set.of(),
                                    true, pushDownMutated, Long.MAX_VALUE, pushDownMutated),
                            subCluster.size())) {
                        clusterRows.forEach(row -> {
                            if (!pushDownMutated && clusterMutatedIds.contains(row.observation().id()))
                                return;
                            long streamId = row.observation().dataStreamId();
                            bestByStream.merge(streamId, row,
                                    (previous, candidate) -> ParquetClusterPlanner.later(candidate, previous, latestResult)
                                            ? candidate : previous);
                            if (!latestResult && remainingNonNullPhenomenonStreams != null &&
                                    row.observation().phenomenonTime() != null)
                                remainingNonNullPhenomenonStreams.remove(streamId);
                        });
                    }
                }
            }

            Stream<ArchivedRow> ordered = bestByStream.values().stream()
                    .sorted(ParquetClusterPlanner.rowComparator(filter));
            return limit == Long.MAX_VALUE ? ordered : ordered.limit(limit);
        }
    }

    private Stream<ArchivedRow> openRowStream(AuthorizedObjects objects,
                                              Function<AuthorizedObjects, ParquetQueryPlan> planFactory,
                                              int generationCount) {
        PinnedGenerations pinned = pinner.apply(objects.byFilename().values());
        return openRowStreamWithPins(objects, planFactory, generationCount, "cold-query", pinned);
    }

    Stream<ArchivedRow> openRowStreamWithPins(AuthorizedObjects objects,
                                              Function<AuthorizedObjects, ParquetQueryPlan> planFactory,
                                              int generationCount,
                                              String operationName,
                                              PinnedGenerations pinned) {
        DuckDbResourcePolicy.Session duckSession = null;
        AuthorizedObjects preStaged = null;
        try {
            batchFileCountRecorder.accept(objects.byFilename().size());
            if (authorizer.shouldProactivelyStageIntoLocalCache(objects)) {
                preStaged = authorizer.stageAuthorizedObjectsLocally(objects, null);
            }
            duckSession = DuckDbResourcePolicy.open(config, operationName);
            if ("cold-telemetry-wide-query".equals(operationName))
                wideTelemetrySessionOpens.incrementAndGet();
            OpenedQuery opened = ParquetDuckDbQueryBuilder.openStreamingQuery(
                    authorizer, duckSession, objects, preStaged, planFactory, "DuckDB cold query");
            RowCursor cursor = new RowCursor(
                    duckSession, opened.statement(), opened.result(),
                    opened.activeObjects(), opened.stagedObjects(), pinned);
            openCursors.incrementAndGet();
            return StreamSupport.stream(Spliterators.spliteratorUnknownSize(cursor,
                            Spliterator.ORDERED | Spliterator.NONNULL), false)
                    .onClose(cursor::close);
        } catch (Exception | Error error) {
            if (preStaged != null)
                ParquetObjectAuthorizer.cleanupStagedBatchObjects(preStaged);
            ParquetDuckDbQueryBuilder.closeAndSuppress(duckSession, error);
            ParquetDuckDbQueryBuilder.closeAndSuppress(pinned, error);
            if (error instanceof Error fatal)
                throw fatal;
            throw new IllegalStateException("Cannot query " + generationCount + " archive generation(s)", error);
        }
    }

    /**
     * Unlike {@link Stream#limit(long)}, this wrapper closes a live DuckDB
     * cursor immediately after returning the last requested row. It also
     * closes on source exhaustion, failure, and an explicit stream close.
     */
    static <T> Stream<T> limitAndClose(Stream<T> source, long limit) {
        ClosingLimitIterator<T> iterator = new ClosingLimitIterator<>(source, limit);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator,
                        Spliterator.ORDERED | Spliterator.NONNULL), false)
                .onClose(iterator::close);
    }

    static final class ClosingLimitIterator<T> implements Iterator<T>, AutoCloseable {
        private final Stream<T> source;
        private final Iterator<T> iterator;
        private final long limit;
        private final AtomicBoolean closed = new AtomicBoolean();
        private long emitted;

        ClosingLimitIterator(Stream<T> source, long limit) {
            this.source = source;
            this.iterator = source.iterator();
            this.limit = limit;
            if (limit == 0)
                close();
        }

        @Override
        public boolean hasNext() {
            if (closed.get() || emitted >= limit)
                return false;
            try {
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

    final class WindowClusterCursor implements Iterator<ArchivedRow>, AutoCloseable {
        private final Iterator<ClusterStep> steps;
        private final ObsFilter filter;
        private final Set<Long> allowedDataStreams;
        private final Set<Long> allowedFois;
        private final Predicate<String> fallbackCqlMatcher;
        private final boolean canAttemptExactCql;
        private final boolean zeroCacheAllowed;
        private final String cqlCacheKey;
        private final String streamsCacheKey;
        private final String foisCacheKey;
        private final boolean nonNullPhenomenonRequired;
        private final boolean nonNullResultTimeRequired;
        private final PinnedGenerations pinnedGenerations;
        private final String sessionOperationName;
        private final AtomicBoolean closed = new AtomicBoolean();

        private DuckDbResourcePolicy.Session sharedSession;
        private boolean sessionCountedInOpenCursors;
        private PreparedStatement currentStatement;
        private ResultSet currentResult;
        private AuthorizedObjects currentActiveObjects;
        private AuthorizedObjects currentStagedObjects;
        private List<ArchiveGeneration> currentBatchGenerations;
        private ClusterStep currentStep;
        private Predicate<String> currentBatchJavaMatcher;
        private Set<UUID> currentBatchMatchedGenIds;
        private long currentBatchLimit = Long.MAX_VALUE;
        private long currentBatchEmitted;
        private ArchivedRow prefetchedNext;
        private boolean hasPrefetched;
        private long remaining;

        WindowClusterCursor(Iterator<ClusterStep> steps, ObsFilter filter,
                            Set<Long> allowedDataStreams, Set<Long> allowedFois, long limit,
                            Predicate<String> cqlMatcher, PinnedGenerations pinnedGenerations,
                            String sessionOperationName) {
            this.steps = steps;
            this.filter = filter;
            this.allowedDataStreams = allowedDataStreams;
            this.allowedFois = allowedFois;
            this.remaining = limit;
            this.pinnedGenerations = pinnedGenerations;
            this.sessionOperationName = sessionOperationName != null
                    ? sessionOperationName
                    : ParquetClusterPlanner.queryOperationName(filter);
            boolean hasLatest = (filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) ||
                    (filter.getResultTime() != null && filter.getResultTime().isLatestTime());
            this.fallbackCqlMatcher = cqlMatcher;
            this.canAttemptExactCql = !hasLatest && cqlMatcher != null && filter.getCQLFilter() != null;
            boolean allowCache = cqlMatcher != null &&
                    !authorizer.hasDirectReadFaultInjector() &&
                    (filter.getInternalIDs() == null || filter.getInternalIDs().isEmpty());
            String resolvedKey = allowCache
                    ? JsonCqlEvaluator.canonicalCacheKey(filter.getCQLFilter()).orElse(null)
                    : null;
            this.zeroCacheAllowed = resolvedKey != null;
            this.cqlCacheKey = resolvedKey;
            this.streamsCacheKey = zeroCacheAllowed ? ParquetCqlCountEngine.canonicalIdSetKey(allowedDataStreams) : null;
            this.foisCacheKey = zeroCacheAllowed ? ParquetCqlCountEngine.canonicalIdSetKey(allowedFois) : null;
            this.nonNullPhenomenonRequired = filter.getPhenomenonTime() != null;
            this.nonNullResultTimeRequired = filter.getResultTime() != null;
        }

        private CqlGenerationCountKey cacheKeyFor(ArchiveGeneration generation) {
            return new CqlGenerationCountKey(
                    generation.sha256(),
                    streamsCacheKey,
                    foisCacheKey,
                    cqlCacheKey,
                    nonNullPhenomenonRequired,
                    nonNullResultTimeRequired,
                    "");
        }

        @Override
        public boolean hasNext() {
            if (hasPrefetched)
                return true;
            if (closed.get() || remaining == 0)
                return false;
            try {
                while (true) {
                    if (currentResult != null) {
                        while (ParquetDuckDbQueryBuilder.nextCancellable(currentResult)) {
                            String resultJson = currentResult.getString(10);
                            if (currentBatchJavaMatcher != null && !currentBatchJavaMatcher.test(resultJson)) {
                                continue;
                            }
                            currentBatchEmitted++;
                            ArchivedRow decoded = ParquetDuckDbQueryBuilder.decodeArchivedRow(
                                    currentResult, currentActiveObjects, resultJson);
                            if (currentBatchMatchedGenIds != null) {
                                currentBatchMatchedGenIds.add(decoded.generation().id());
                            }
                            prefetchedNext = decoded;
                            hasPrefetched = true;
                            return true;
                        }
                        if (currentBatchLimit == Long.MAX_VALUE || currentBatchEmitted < currentBatchLimit) {
                            recordBatchZeroMatches();
                        }
                        closeCurrentBatch();
                        if (sharedSession != null && sharedSession.hasWaitingRequests()) {
                            releaseSharedSession();
                        }
                    }
                    if (!steps.hasNext()) {
                        close();
                        return false;
                    }
                    ClusterStep step = steps.next();
                    List<ArchiveGeneration> cluster = step.generations();
                    if (zeroCacheAllowed) {
                        List<ArchiveGeneration> uncachedPreAuth = new ArrayList<>(cluster.size());
                        for (ArchiveGeneration gen : cluster) {
                            if (gen.parityVerified() && cqlCountEngine.isCachedZeroMatch(cacheKeyFor(gen))) {
                                continue;
                            }
                            uncachedPreAuth.add(gen);
                        }
                        if (uncachedPreAuth.isEmpty())
                            continue;
                        cluster = uncachedPreAuth;
                    }
                    if (sharedSession != null &&
                            (sharedSession.hasWaitingRequests() || !authorizer.allHaveFreshInMemoryStamps(cluster))) {
                        releaseSharedSession();
                    }
                    AuthorizedObjects objects = authorizer.authorize(cluster);
                    if (objects.byFilename().isEmpty())
                        continue;
                    List<ArchiveGeneration> activeGenerations = cluster;
                    if (zeroCacheAllowed) {
                        Map<String, ArchiveGeneration> uncachedMap = new LinkedHashMap<>(objects.byFilename().size() * 2);
                        List<ArchiveGeneration> uncachedGens = new ArrayList<>(cluster.size());
                        for (Map.Entry<String, ArchiveGeneration> entry : objects.byFilename().entrySet()) {
                            ArchiveGeneration gen = entry.getValue();
                            if (gen.rowCount() <= 0L || (gen.parityVerified() &&
                                    cqlCountEngine.isCachedZeroMatch(cacheKeyFor(gen)))) {
                                continue;
                            }
                            uncachedMap.put(entry.getKey(), gen);
                            uncachedGens.add(gen);
                        }
                        if (uncachedMap.isEmpty())
                            continue;
                        if (uncachedMap.size() != objects.byFilename().size()) {
                            objects = new AuthorizedObjects(uncachedMap, objects.stampsByGenId());
                            activeGenerations = uncachedGens;
                        }
                    }
                    openNextBatch(objects, activeGenerations, step);
                }
            } catch (RuntimeException | Error error) {
                ParquetDuckDbQueryBuilder.closeAndSuppress(this, error);
                throw error;
            } catch (Exception checked) {
                ParquetDuckDbQueryBuilder.closeAndSuppress(this, checked);
                throw new IllegalStateException("Cannot decode archived observation", checked);
            }
        }

        private void openNextBatch(
                AuthorizedObjects objects,
                List<ArchiveGeneration> activeGenerations,
                ClusterStep step) {
            ParquetDuckDbQueryBuilder.throwIfInterruptedOrCancelled();
            batchFileCountRecorder.accept(objects.byFilename().size());
            boolean hasCql = filter.getCQLFilter() != null;
            JsonCqlEvaluator.ProjectedColumnMode batchMode =
                    ParquetClusterPlanner.resolveProjectedColumnMode(activeGenerations);
            JsonCqlEvaluator.ExactDuckDbPredicate batchExactCql = canAttemptExactCql
                    ? JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                            filter.getCQLFilter(), "result_json", batchMode).orElse(null)
                    : null;
            final long clusterLimit = (hasCql && batchExactCql == null) ? Long.MAX_VALUE : remaining;
            Function<AuthorizedObjects, ParquetQueryPlan> planFactory = auth -> ParquetDuckDbQueryBuilder.queryPlan(
                    auth, filter, allowedDataStreams, allowedFois, Set.of(),
                    true, !hasCql, clusterLimit, true, batchExactCql,
                    step.sliceStartInclusive(), step.sliceEndExclusive(), step.includeNullPhenomenon());
            AuthorizedObjects preStaged = null;
            try {
                if (authorizer.shouldProactivelyStageIntoLocalCache(objects)) {
                    if (sharedSession != null && !authorizer.allCachedInLocalCache(objects)) {
                        releaseSharedSession();
                    }
                    preStaged = authorizer.stageAuthorizedObjectsLocally(objects, null);
                }
                if (sharedSession == null) {
                    sharedSession = DuckDbResourcePolicy.open(config, sessionOperationName);
                    if ("cold-telemetry-wide-query".equals(sessionOperationName))
                        wideTelemetrySessionOpens.incrementAndGet();
                    openCursors.incrementAndGet();
                    sessionCountedInOpenCursors = true;
                }
                OpenedQuery opened = ParquetDuckDbQueryBuilder.openStreamingQuery(
                        authorizer, sharedSession, objects, preStaged, planFactory, "DuckDB cold query");
                currentStatement = opened.statement();
                currentResult = opened.result();
                currentActiveObjects = opened.activeObjects();
                currentStagedObjects = opened.stagedObjects();
                currentBatchGenerations = zeroCacheAllowed ? activeGenerations : null;
                currentStep = step;
                currentBatchJavaMatcher = batchExactCql != null ? null : fallbackCqlMatcher;
                currentBatchMatchedGenIds = zeroCacheAllowed ? new HashSet<>() : null;
                currentBatchLimit = clusterLimit;
                currentBatchEmitted = 0;
            } catch (Exception | Error error) {
                if (preStaged != null)
                    ParquetObjectAuthorizer.cleanupStagedBatchObjects(preStaged);
                if (error instanceof Error fatal)
                    throw fatal;
                throw new IllegalStateException(
                        "Cannot query " + activeGenerations.size() + " archive generation(s)", error);
            }
        }

        private void recordBatchZeroMatches() {
            if (!zeroCacheAllowed || currentBatchGenerations == null || currentBatchMatchedGenIds == null)
                return;
            Instant sliceStart = currentStep != null ? currentStep.sliceStartInclusive() : null;
            Instant sliceEnd = currentStep != null ? currentStep.sliceEndExclusive() : null;
            for (ArchiveGeneration generation : currentBatchGenerations) {
                if ((sliceStart != null && generation.start().isBefore(sliceStart)) ||
                        (sliceEnd != null && generation.end().isAfter(sliceEnd))) {
                    continue;
                }
                if (!currentBatchMatchedGenIds.contains(generation.id()) &&
                        ParquetCqlCountEngine.isEligibleForCqlCountCache(generation, filter)) {
                    cqlCountEngine.cacheZeroMatch(cacheKeyFor(generation));
                }
            }
        }

        @Override
        public ArchivedRow next() {
            if (!hasNext())
                throw new NoSuchElementException();
            ArchivedRow value = prefetchedNext;
            prefetchedNext = null;
            hasPrefetched = false;
            if (remaining != Long.MAX_VALUE) {
                remaining--;
                if (remaining == 0)
                    close();
            }
            return value;
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true))
                return;
            Throwable failure = null;
            try {
                failure = closeCurrentBatchAndCollect(failure);
                failure = ParquetDuckDbQueryBuilder.closeAndCollect(sharedSession, failure);
                failure = ParquetDuckDbQueryBuilder.closeAndCollect(pinnedGenerations, failure);
            } finally {
                if (sessionCountedInOpenCursors) {
                    openCursors.decrementAndGet();
                    sessionCountedInOpenCursors = false;
                }
                sharedSession = null;
                prefetchedNext = null;
                hasPrefetched = false;
            }
            if (failure != null)
                throw new IllegalStateException("Cannot close archive query resources", failure);
        }

        private void releaseSharedSession() {
            if (sharedSession == null)
                return;
            DuckDbResourcePolicy.Session toClose = sharedSession;
            sharedSession = null;
            if (sessionCountedInOpenCursors) {
                openCursors.decrementAndGet();
                sessionCountedInOpenCursors = false;
            }
            toClose.close();
        }

        private void closeCurrentBatch() {
            Throwable failure = closeCurrentBatchAndCollect(null);
            if (failure != null)
                throw new IllegalStateException("Cannot close archive batch resources", failure);
        }

        private Throwable closeCurrentBatchAndCollect(Throwable failure) {
            failure = ParquetDuckDbQueryBuilder.closeAndCollect(currentResult, failure);
            failure = ParquetDuckDbQueryBuilder.closeAndCollect(currentStatement, failure);
            if (currentStagedObjects != null)
                ParquetObjectAuthorizer.cleanupStagedBatchObjects(currentStagedObjects);
            currentResult = null;
            currentStatement = null;
            currentActiveObjects = null;
            currentStagedObjects = null;
            currentBatchGenerations = null;
            currentStep = null;
            currentBatchJavaMatcher = null;
            currentBatchMatchedGenIds = null;
            return failure;
        }
    }

    final class RowCursor implements Iterator<ArchivedRow>, AutoCloseable {
        private final DuckDbResourcePolicy.Session duckSession;
        private final PreparedStatement statement;
        private final ResultSet result;
        private final AuthorizedObjects objects;
        private final AuthorizedObjects stagedObjects;
        private final PinnedGenerations pinnedGenerations;
        private final AtomicBoolean closed = new AtomicBoolean();
        private ArchivedRow next;
        private boolean prefetched;

        RowCursor(DuckDbResourcePolicy.Session duckSession, PreparedStatement statement, ResultSet result,
                  AuthorizedObjects objects, AuthorizedObjects stagedObjects,
                  PinnedGenerations pinnedGenerations) {
            this.duckSession = duckSession;
            this.statement = statement;
            this.result = result;
            this.objects = objects;
            this.stagedObjects = stagedObjects;
            this.pinnedGenerations = pinnedGenerations;
        }

        @Override
        public boolean hasNext() {
            if (prefetched)
                return true;
            if (closed.get())
                return false;
            try {
                if (ParquetDuckDbQueryBuilder.nextCancellable(result)) {
                    next = ParquetDuckDbQueryBuilder.decodeArchivedRow(result, objects);
                    prefetched = true;
                    return true;
                }
            } catch (Exception error) {
                ParquetDuckDbQueryBuilder.closeAndSuppress(this, error);
                throw new IllegalStateException("Cannot decode archived observation", error);
            }
            close();
            return false;
        }

        @Override
        public ArchivedRow next() {
            if (!hasNext())
                throw new NoSuchElementException();
            ArchivedRow value = next;
            next = null;
            prefetched = false;
            return value;
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true))
                return;
            Throwable failure = null;
            try {
                failure = ParquetDuckDbQueryBuilder.closeAndCollect(result, failure);
                failure = ParquetDuckDbQueryBuilder.closeAndCollect(statement, failure);
                if (stagedObjects != null)
                    ParquetObjectAuthorizer.cleanupStagedBatchObjects(stagedObjects);
                failure = ParquetDuckDbQueryBuilder.closeAndCollect(duckSession, failure);
                failure = ParquetDuckDbQueryBuilder.closeAndCollect(pinnedGenerations, failure);
            } finally {
                openCursors.decrementAndGet();
                next = null;
                prefetched = false;
            }
            if (failure != null)
                throw new IllegalStateException("Cannot close archive query resources", failure);
        }
    }
}
