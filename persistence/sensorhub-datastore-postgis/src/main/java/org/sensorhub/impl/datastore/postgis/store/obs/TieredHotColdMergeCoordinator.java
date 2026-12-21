package org.sensorhub.impl.datastore.postgis.store.obs;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.geotools.api.filter.Filter;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.datastore.obs.IObsStore;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ArchivedObservation;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongBiFunction;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Coordinates lazy hot/cold/overlay stream merging, summary-accelerated offset
 * pagination, progressive chunked cold candidate scanning, and latest-per-stream
 * pushdown for {@link OscarTieredObsStore}.
 */
final class TieredHotColdMergeCoordinator {
    private static final int COLD_CHUNK_SMALL_LIMIT = 32;
    private static final int COLD_CHUNK_STANDARD_LIMIT = 64;
    private static final int COLD_CHUNK_PRUNED_MAX_LIMIT = 1_024;
    private static final int MAX_EAGER_NON_COLD_OFFSET_ROWS = 4_096;
    private static final long EAGER_NON_COLD_COMPLETE_FLOOR = 1_024L;
    private static final long MIN_SUMMARY_SKIP_OFFSET = 15L;

    interface HotTierReader {
        Stream<Map.Entry<BigId, IObsData>> selectEntries(
                ObsFilter filter, Set<IObsStore.ObsField> fields,
                boolean parentTableOnly, int initialPageSize);

        Stream<Map.Entry<BigId, IObsData>> selectLatestPerDataStreamEntries(
                ObsFilter filter, Set<IObsStore.ObsField> fields,
                boolean parentTableOnly, int initialPageSize,
                Function<String, String> candidatePredicateByAlias);

        Stream<Map.Entry<BigId, IObsData>> selectEntriesWithCondition(
                ObsFilter filter, Set<IObsStore.ObsField> fields,
                boolean parentTableOnly, int initialPageSize,
                String extraWhereClause);
    }

    private final int idScope;
    private final TieredArchiveConfig archiveConfig;
    private final ArchiveCatalog archiveCatalog;
    private final ParquetArchiveReader archiveReader;
    private final QueryBuilderObsStore queryBuilder;
    private final TieredQuerySupport querySupport;
    private final TieredCountStrategy countStrategy;
    private final HotTierReader hotReader;

    private final AtomicLong coldCandidateChunksFetched = new AtomicLong();
    private volatile int coldChunkInitialLimitOverride = -1;
    private volatile int coldChunkSubsequentLimitOverride = -1;
    private final Cache<LegacyColdLatestKey, Optional<Map.Entry<BigId, IObsData>>> legacyColdLatestCache =
            CacheBuilder.newBuilder()
                    .maximumSize(4_096)
                    .build();

    TieredHotColdMergeCoordinator(
            int idScope,
            TieredArchiveConfig archiveConfig,
            ArchiveCatalog archiveCatalog,
            ParquetArchiveReader archiveReader,
            QueryBuilderObsStore queryBuilder,
            TieredQuerySupport querySupport,
            TieredCountStrategy countStrategy,
            HotTierReader hotReader) {
        this.idScope = idScope;
        this.archiveConfig = archiveConfig;
        this.archiveCatalog = archiveCatalog;
        this.archiveReader = archiveReader;
        this.queryBuilder = queryBuilder;
        this.querySupport = querySupport;
        this.countStrategy = countStrategy;
        this.hotReader = hotReader;
    }

    void invalidateRetiredGenerations() {
        legacyColdLatestCache.invalidateAll();
    }

    void evictDataStreamCaches(long dataStreamId) {
        legacyColdLatestCache.asMap().keySet().removeIf(k -> k.streamId() == dataStreamId);
    }

    void clearDataStreamCaches() {
        legacyColdLatestCache.invalidateAll();
    }

    long getColdCandidateChunksFetchedForTesting() {
        return coldCandidateChunksFetched.get();
    }

    void resetColdCandidateChunksFetchedForTesting() {
        coldCandidateChunksFetched.set(0L);
    }

    void setColdChunkLimitsForTesting(int initialLimit, int subsequentLimit) {
        this.coldChunkInitialLimitOverride = initialLimit;
        this.coldChunkSubsequentLimitOverride = subsequentLimit;
    }

    Stream<Map.Entry<BigId, IObsData>> selectEntries(
            ObsFilter filter, Set<IObsStore.ObsField> fields) {
        if (!archiveConfig.enabled) {
            TieredQuerySupport.ResolvedRelatedFilter related = querySupport.resolveRelatedFilter(filter);
            if (!related.matches())
                return Stream.empty();
            ObsFilter unbounded = filter.getLimit() == Long.MAX_VALUE ? related.filter() :
                    ObsFilter.Builder.from(related.filter()).withLimit(Long.MAX_VALUE).build();
            boolean parentTableOnly = querySupport.isAllMutableOnlyDataStreams(related.dataStreams());
            int initialHotPageSize = TieredStreamCombinators.adaptiveInitialPageSize(filter.getLimit());
            if (queryBuilder.supportsLatestResultPerDataStreamQuery(unbounded)) {
                Stream<Map.Entry<BigId, IObsData>> hot = hotReader.selectLatestPerDataStreamEntries(
                        unbounded, fields, parentTableOnly, initialHotPageSize,
                        countStrategy::buildUntombstonedHotCandidatePredicate);
                return TieredStreamCombinators.limitAndClose(hot, filter.getLimit());
            }
            int mutationBatchSize = TieredStreamCombinators.adaptiveMutationBatchSize(filter.getLimit());
            Stream<Map.Entry<BigId, IObsData>> hot = hotReader.selectEntries(
                    unbounded, fields, parentTableOnly, initialHotPageSize);
            return TieredStreamCombinators.limitAndClose(
                    excludeTombstoned(hot, entry -> entry.getKey().getIdAsLong(), mutationBatchSize),
                    filter.getLimit());
        }

        return selectTieredEntries(filter, fields, archiveCatalog.hasObservationMutations());
    }

    Stream<Map.Entry<BigId, IObsData>> selectEntries(
            ObsFilter filter,
            Set<IObsStore.ObsField> fields,
            long offset,
            BiFunction<ObsFilter, Set<IObsStore.ObsField>, Stream<Map.Entry<BigId, IObsData>>> virtualSelectEntries) {
        if (offset < 0L)
            throw new IllegalArgumentException("Observation query offset cannot be negative");
        if (offset == 0L)
            return virtualSelectEntries.apply(filter, fields);
        if (filter.getLimit() <= offset)
            return Stream.empty();
        if (!archiveConfig.enabled || offset < MIN_SUMMARY_SKIP_OFFSET)
            return virtualSelectEntries.apply(filter, fields).skip(offset);
        return selectTieredEntriesWithOffset(
                filter, fields, offset, archiveCatalog.hasObservationMutations());
    }

    private record ColdOffsetStream(
            Stream<Map.Entry<BigId, IObsData>> stream,
            long skippedExactRows) {}

    private record PendingColdSubBatch(
            List<ArchiveGeneration> generations,
            Set<Long> dataStreams,
            Instant sliceStartInclusive,
            Instant sliceEndExclusive,
            boolean includeNullPhenomenon) {}

    private record LegacyColdLatestKey(
            long streamId,
            List<String> generationSha256s,
            Set<Long> mutatedIds,
            boolean latestResult) {}

    private Stream<Map.Entry<BigId, IObsData>> selectTieredEntriesWithOffset(
            ObsFilter filter, Set<IObsStore.ObsField> fields, long offset, boolean hasMutations) {
        TieredQuerySupport.ResolvedRelatedFilter related = querySupport.resolveRelatedFilter(filter);
        if (!related.matches())
            return Stream.empty();
        Set<Long> dataStreams = related.dataStreams();
        Set<Long> fois = related.fois();
        ObsFilter resolvedFilter = related.filter();
        boolean parentTableOnly = querySupport.isAllMutableOnlyDataStreams(dataStreams);
        boolean latest = TieredStreamCombinators.hasLatestSelection(filter);
        boolean boundedMerge = !latest && filter.getLimit() != Long.MAX_VALUE &&
                filter.getValuePredicate() == null &&
                filter.getPhenomenonLocation() == null;
        boolean hasExplicitIds = resolvedFilter.getInternalIDs() != null &&
                !resolvedFilter.getInternalIDs().isEmpty();
        String exactEventId = fois == null && resolvedFilter.getCQLFilter() != null
                ? JsonCqlEvaluator.extractExactEventIdFilter(resolvedFilter.getCQLFilter()).orElse(null)
                : null;
        JsonCqlEvaluator.SummaryCounterSpec summarySpec = fois == null
                ? JsonCqlEvaluator.summaryCounterSpec(resolvedFilter.getCQLFilter()).orElse(null)
                : null;
        JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec =
                fois == null && (summarySpec == null || "false".equals(summarySpec.exactReadyExpr()))
                        ? JsonCqlEvaluator.timeContainedSummarySpec(resolvedFilter.getCQLFilter()).orElse(null)
                        : null;
        if (parentTableOnly || !boundedMerge || fois != null || hasExplicitIds ||
                exactEventId != null || (summarySpec == null && timeContainedSpec == null)) {
            return selectTieredEntries(filter, fields, hasMutations).skip(offset);
        }

        ArchiveCatalog.MutationCounts mutationCounts = hasMutations
                ? archiveCatalog.countObservationMutationBreakdownCached(dataStreams)
                : new ArchiveCatalog.MutationCounts(0L, 0L);
        long mutationCount = mutationCounts.total();
        boolean effectiveHasMutations = mutationCount > 0L;
        boolean hasOverlays = mutationCounts.overlayCount() > 0L;

        long eagerCompleteFloor = Math.min(EAGER_NON_COLD_COMPLETE_FLOOR, MAX_EAGER_NON_COLD_OFFSET_ROWS);
        long probeCap = filter.getLimit() <= eagerCompleteFloor
                ? eagerCompleteFloor + 1L
                : Math.min(filter.getLimit(), MAX_EAGER_NON_COLD_OFFSET_ROWS + 1L);
        ObsFilter nonColdFilter = ObsFilter.Builder.from(resolvedFilter).withLimit(probeCap).build();
        int initialNonColdPageSize = TieredStreamCombinators.adaptiveInitialPageSize(
                Math.min(probeCap, PostgisObsStoreImpl.STREAM_FETCH_SIZE));

        List<Map.Entry<BigId, IObsData>> hotUnowned;
        try (Stream<Map.Entry<BigId, IObsData>> hotStream = hotReader.selectEntriesWithCondition(
                nonColdFilter, null, false, initialNonColdPageSize,
                countStrategy.buildUnownedHotCountPredicate(false, effectiveHasMutations))) {
            hotUnowned = hotStream.limit(probeCap).toList();
        }
        List<Map.Entry<BigId, IObsData>> overlayEntries;
        if (hasOverlays) {
            try (Stream<Map.Entry<BigId, IObsData>> ovStream = streamOverlays(
                    nonColdFilter, dataStreams, null, true,
                    Math.min(1_000, initialNonColdPageSize))) {
                overlayEntries = ovStream.limit(probeCap).toList();
            }
        } else {
            overlayEntries = List.of();
        }

        if ((hotUnowned.size() > MAX_EAGER_NON_COLD_OFFSET_ROWS ||
                overlayEntries.size() > MAX_EAGER_NON_COLD_OFFSET_ROWS) &&
                filter.getLimit() > MAX_EAGER_NON_COLD_OFFSET_ROWS) {
            return selectTieredEntries(filter, fields, hasMutations).skip(offset);
        }

        boolean nonColdComplete = hotUnowned.size() < probeCap && overlayEntries.size() < probeCap;
        Comparator<Map.Entry<BigId, IObsData>> comparator = TieredStreamCombinators.entryComparator(filter);
        List<Map.Entry<BigId, IObsData>> allNonCold = null;
        List<Map.Entry<BigId, IObsData>> nonCold;
        if (overlayEntries.isEmpty()) {
            allNonCold = nonColdComplete ? hotUnowned : null;
            nonCold = hotUnowned.size() > filter.getLimit()
                    ? hotUnowned.subList(0, (int) filter.getLimit())
                    : hotUnowned;
        } else if (hotUnowned.isEmpty()) {
            allNonCold = nonColdComplete ? overlayEntries : null;
            nonCold = overlayEntries.size() > filter.getLimit()
                    ? overlayEntries.subList(0, (int) filter.getLimit())
                    : overlayEntries;
        } else if (nonColdComplete) {
            try (Stream<Map.Entry<BigId, IObsData>> mergedNonCold =
                         TieredStreamCombinators.mergeSorted(
                                 hotUnowned.stream(), overlayEntries.stream(), comparator)) {
                allNonCold = mergedNonCold.toList();
            }
            nonCold = allNonCold.size() > filter.getLimit()
                    ? allNonCold.subList(0, (int) filter.getLimit())
                    : allNonCold;
        } else {
            try (Stream<Map.Entry<BigId, IObsData>> mergedNonCold =
                         TieredStreamCombinators.mergeSorted(
                                 hotUnowned.stream(), overlayEntries.stream(), comparator)) {
                nonCold = mergedNonCold.limit(filter.getLimit()).toList();
            }
        }

        Instant hotBoundaryTime = filter.getLimit() > 0L && nonCold.size() >= filter.getLimit()
                ? nonCold.get((int) filter.getLimit() - 1).getValue().getPhenomenonTime()
                : null;
        boolean descending = filter.getPhenomenonTime() != null &&
                filter.getPhenomenonTime().descendingOrder();
        List<Map.Entry<BigId, IObsData>> precedingSource = allNonCold != null ? allNonCold : nonCold;
        ToLongBiFunction<Instant, Instant> nonColdPrecedingFn = nonColdComplete
                ? (clusterMinStart, clusterMaxEnd) -> TieredStreamCombinators.countPrecedingNonCold(
                        precedingSource, descending, clusterMinStart, clusterMaxEnd)
                : null;

        ColdOffsetStream coldPlan = streamColdBasesWithSkip(
                resolvedFilter, filter.getLimit(), mutationCount, dataStreams,
                effectiveHasMutations, hotBoundaryTime, summarySpec, timeContainedSpec,
                nonColdComplete ? offset : 0L, nonColdPrecedingFn);

        long skipped = coldPlan.skippedExactRows();
        long remainingTotalLimit = filter.getLimit() - skipped;
        long remainingOffset = offset - skipped;
        Stream<Map.Entry<BigId, IObsData>> merged = nonCold.isEmpty()
                ? coldPlan.stream()
                : TieredStreamCombinators.mergeSorted(nonCold.stream(), coldPlan.stream(), comparator);
        Stream<Map.Entry<BigId, IObsData>> windowed =
                TieredStreamCombinators.limitAndClose(merged, remainingTotalLimit).skip(remainingOffset);
        return fields == null || fields.isEmpty()
                ? windowed
                : windowed.map(entry -> Map.<BigId, IObsData>entry(
                        entry.getKey(), TieredStreamCombinators.project(entry.getValue(), fields)));
    }

    private ColdOffsetStream streamColdBasesWithSkip(
            ObsFilter resolvedFilter,
            long callerLimit,
            long mutationCount,
            Set<Long> dataStreams,
            boolean hasMutations,
            Instant hotBoundaryTime,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec,
            long offsetForSkip,
            ToLongBiFunction<Instant, Instant> nonColdPrecedingFn) {
        TieredQuerySupport.ArchiveBounds bounds =
                TieredQuerySupport.archiveBounds(resolvedFilter, hotBoundaryTime);
        if (!bounds.start().isBefore(bounds.end()))
            return new ColdOffsetStream(Stream.empty(), 0L);
        Instant minResultTime = TieredQuerySupport.minResultTimeBound(resolvedFilter);
        Instant maxResultTime = TieredQuerySupport.maxResultTimeBound(resolvedFilter);
        Set<String> allowedProfiles = querySupport.resolveAllowedProfilesForQuery(
                dataStreams, resolvedFilter.getCQLFilter());
        List<ArchiveGeneration> allCandidates = querySupport.pruneAndBackfillLegacyResultTimeCandidates(
                archiveCatalog.candidates(
                        bounds.start(), bounds.end(), null, null, null, dataStreams,
                        minResultTime, maxResultTime, allowedProfiles),
                minResultTime);
        if (!allCandidates.isEmpty() && resolvedFilter.getCQLFilter() != null) {
            allCandidates = archiveCatalog.pruneOcrCandidates(
                    allCandidates, dataStreams, resolvedFilter.getCQLFilter());
        }
        Set<Long> effectiveDataStreams = dataStreams;
        if (!allCandidates.isEmpty()) {
            ArchiveCatalog.SpatialPruneResult spatial =
                    querySupport.pruneSpatialCandidatesAndStreams(
                            allCandidates, effectiveDataStreams, resolvedFilter);
            allCandidates = spatial.generations();
            effectiveDataStreams = spatial.matchedDataStreams();
        }
        if (allCandidates.isEmpty())
            return new ColdOffsetStream(Stream.empty(), 0L);

        boolean descending = resolvedFilter.getPhenomenonTime() != null &&
                resolvedFilter.getPhenomenonTime().descendingOrder();
        long readerLimit = TieredStreamCombinators.saturateAdd(callerLimit, mutationCount);
        final Set<Long> planDataStreams = effectiveDataStreams;
        ArchiveCatalog.CandidateSelectionPlan plan = archiveCatalog.selectSummaryMatchedCandidates(
                allCandidates,
                resolvedFilter.getPhenomenonTime(),
                resolvedFilter.getResultTime(),
                planDataStreams,
                descending,
                callerLimit,
                readerLimit,
                hasMutations,
                summarySpec,
                timeContainedSpec,
                null,
                hasMutations
                        ? (chunk, mutatedByGen) -> countStrategy.countMutatedSummaryBaseMatchesByGeneration(
                                chunk, mutatedByGen, resolvedFilter, planDataStreams, null)
                        : null,
                offsetForSkip,
                nonColdPrecedingFn);

        long skipped = plan.skippedExactRows();
        if (plan.primaryCandidates().isEmpty())
            return new ColdOffsetStream(Stream.empty(), skipped);

        long remainingCallerLimit = Math.max(1L, callerLimit - skipped);
        long remainingReaderLimit = TieredStreamCombinators.saturateAdd(remainingCallerLimit, mutationCount);
        int mutationBatchSize = TieredStreamCombinators.adaptiveMutationBatchSize(remainingCallerLimit);
        ObsFilter coldStreamFilter = ObsFilter.Builder.from(resolvedFilter)
                .withLimit(remainingCallerLimit)
                .build();
        if (plan.overflowCandidates().isEmpty()) {
            return new ColdOffsetStream(
                    TieredStreamCombinators.lazyStream(() -> streamColdBasesFromPreprunedCandidates(
                            plan.primaryCandidates(), coldStreamFilter, remainingReaderLimit,
                            planDataStreams, null, hasMutations, mutationBatchSize)),
                    skipped);
        }
        AtomicLong emitted = new AtomicLong();
        Supplier<Stream<Map.Entry<BigId, IObsData>>> primarySupplier = () ->
                streamColdBasesFromPreprunedCandidates(
                        plan.primaryCandidates(), coldStreamFilter, remainingReaderLimit,
                        planDataStreams, null, hasMutations, mutationBatchSize)
                        .peek(ignored -> emitted.incrementAndGet());
        Supplier<Stream<Map.Entry<BigId, IObsData>>> overflowSupplier = () -> {
            long remainingLimit = remainingReaderLimit == Long.MAX_VALUE
                    ? Long.MAX_VALUE
                    : remainingReaderLimit - emitted.get();
            if (remainingReaderLimit != Long.MAX_VALUE && remainingLimit <= 0L)
                return Stream.empty();
            return streamColdBasesFromPreprunedCandidates(
                    plan.overflowCandidates(), coldStreamFilter, remainingLimit,
                    planDataStreams, null, hasMutations, mutationBatchSize);
        };
        return new ColdOffsetStream(
                Stream.of(primarySupplier, overflowSupplier).flatMap(Supplier::get),
                skipped);
    }

    private Stream<Map.Entry<BigId, IObsData>> selectTieredEntries(
            ObsFilter filter, Set<IObsStore.ObsField> fields,
            boolean hasMutations) {
        TieredQuerySupport.ResolvedRelatedFilter related = querySupport.resolveRelatedFilter(filter);
        if (!related.matches())
            return Stream.empty();
        Set<Long> dataStreams = related.dataStreams();
        Set<Long> fois = related.fois();
        ObsFilter resolvedFilter = related.filter();
        ArchiveCatalog.MutationCounts mutationCounts = hasMutations
                ? archiveCatalog.countObservationMutationBreakdownCached(dataStreams)
                : new ArchiveCatalog.MutationCounts(0L, 0L);
        long mutationCount = mutationCounts.total();
        boolean effectiveHasMutations = mutationCount > 0L;
        boolean hasOverlays = mutationCounts.overlayCount() > 0L;
        boolean parentTableOnly = querySupport.isAllMutableOnlyDataStreams(dataStreams);
        boolean latest = TieredStreamCombinators.hasLatestSelection(filter);
        boolean pushDownLatest = latest &&
                queryBuilder.supportsLatestResultPerDataStreamQuery(resolvedFilter);

        // The top N of a union can only contain rows from the top N of either
        // ordered tier. Both PostgreSQL and Parquet evaluate CQL predicates
        // before applying the tier limit, so CQL queries remain eligible for a
        // bounded merge in the common mutation-free case. When sparse mutations
        // exist, at most mutationCount rows can be suppressed by excludeMutated,
        // so saturateAdd(limit, mutationCount) preserves the bounded merge.
        boolean boundedMerge = !latest && filter.getLimit() != Long.MAX_VALUE &&
                filter.getValuePredicate() == null &&
                filter.getPhenomenonLocation() == null;
        // Do not push the caller's final LIMIT into latest-per-stream tiers.
        // The PostgreSQL and Parquet plans already reduce to one row per
        // explicitly selected stream, but they order those rows differently
        // from the final logical union. Applying (for example) LIMIT 1 in each
        // tier could discard a different stream that belongs in the union's
        // final top row. Leaving this small, stream-bounded candidate set
        // unbounded preserves the public ordering/limit contract.
        long tierLimit = boundedMerge
                ? TieredStreamCombinators.saturateAdd(filter.getLimit(), mutationCount)
                : Long.MAX_VALUE;
        ObsFilter tierFilter = latest && !pushDownLatest
                ? TieredStreamCombinators.withoutLatestSelection(resolvedFilter, tierLimit)
                : ObsFilter.Builder.from(resolvedFilter).withLimit(tierLimit).build();
        Comparator<Map.Entry<BigId, IObsData>> comparator = TieredStreamCombinators.entryComparator(filter);
        int initialHotPageSize = latest
                ? PostgisObsStoreImpl.STREAM_FETCH_SIZE
                : TieredStreamCombinators.adaptiveInitialPageSize(filter.getLimit());
        int mutationBatchSize = latest
                ? TieredStreamCombinators.MutationFilteringIterator.LOOKUP_BATCH_SIZE
                : TieredStreamCombinators.adaptiveMutationBatchSize(filter.getLimit());

        // Read complete internal rows even when the caller requested a narrow
        // projection. The union, latest-per-stream reduction, predicates, and
        // ordering all need datastream/time/result fields. Projection is
        // applied only after those semantics are complete.
        Stream<Map.Entry<BigId, IObsData>> hot;
        Stream<Map.Entry<BigId, IObsData>> cold;
        if (parentTableOnly) {
            if (pushDownLatest && effectiveHasMutations) {
                hot = hotReader.selectLatestPerDataStreamEntries(
                        tierFilter, null, true, initialHotPageSize,
                        countStrategy::buildUnmutatedHotCandidatePredicate);
            } else {
                hot = hotReader.selectEntries(tierFilter, null, true, initialHotPageSize);
                if (effectiveHasMutations)
                    hot = excludeMutated(hot, entry -> entry.getKey().getIdAsLong(), mutationBatchSize);
            }
            cold = Stream.empty();
        } else if (pushDownLatest && dataStreams != null && !dataStreams.isEmpty()) {
            List<Map.Entry<BigId, IObsData>> hotEntries;
            try (Stream<Map.Entry<BigId, IObsData>> hotStream = effectiveHasMutations
                    ? hotReader.selectLatestPerDataStreamEntries(
                            tierFilter, null, false, initialHotPageSize,
                            countStrategy::buildUnmutatedHotCandidatePredicate)
                    : hotReader.selectEntries(tierFilter, null, false, initialHotPageSize)) {
                hotEntries = hotStream.toList();
            }
            hot = hotEntries.stream();
            cold = TieredStreamCombinators.lazyStream(() -> streamColdBasesForLatest(tierFilter, tierLimit,
                    dataStreams, fois, hotEntries, effectiveHasMutations));
        } else if (boundedMerge && filter.getLimit() <= PostgisObsStoreImpl.STREAM_FETCH_SIZE) {
            List<Map.Entry<BigId, IObsData>> hotEntries;
            try (Stream<Map.Entry<BigId, IObsData>> hotStream =
                         hotReader.selectEntries(tierFilter, null, false, initialHotPageSize)) {
                Stream<Map.Entry<BigId, IObsData>> effectiveHot = effectiveHasMutations
                        ? excludeMutated(hotStream, entry -> entry.getKey().getIdAsLong(), mutationBatchSize)
                        : hotStream;
                hotEntries = effectiveHot.limit(filter.getLimit()).toList();
            }
            hot = hotEntries.stream();
            Instant hotBoundaryTime = (filter.getLimit() > 0 && hotEntries.size() >= filter.getLimit())
                    ? hotEntries.get((int) filter.getLimit() - 1).getValue().getPhenomenonTime()
                    : null;
            cold = TieredStreamCombinators.lazyStream(() -> streamColdBases(tierFilter, filter.getLimit(), tierLimit,
                    dataStreams, fois, effectiveHasMutations, mutationBatchSize, hotBoundaryTime));
        } else {
            hot = hotReader.selectEntries(tierFilter, null, false, initialHotPageSize);
            if (effectiveHasMutations)
                hot = excludeMutated(hot, entry -> entry.getKey().getIdAsLong(), mutationBatchSize);
            cold = TieredStreamCombinators.lazyStream(() -> streamColdBases(tierFilter, filter.getLimit(), tierLimit,
                    dataStreams, fois, effectiveHasMutations, mutationBatchSize, null));
        }
        boolean smallPlainRead = !latest && filter.getCQLFilter() == null &&
                filter.getValuePredicate() == null &&
                filter.getPhenomenonLocation() == null &&
                filter.getLimit() != Long.MAX_VALUE;
        int overlayInitialPageSize = smallPlainRead
                ? Math.min(1_000, TieredStreamCombinators.adaptiveInitialPageSize(filter.getLimit()))
                : 1_000;
        Stream<Map.Entry<BigId, IObsData>> overlays = parentTableOnly
                ? Stream.empty()
                : TieredStreamCombinators.lazyStream(
                        () -> streamOverlays(tierFilter, dataStreams, fois, hasOverlays, overlayInitialPageSize));

        // Each source is already ordered by phenomenon time and ID. Merge it
        // lazily so cold payloads are never accumulated in a JVM collection.
        // The left side wins equal keys, making the deliberate hot/cold grace
        // overlap deterministic without retaining a global ID set.
        Stream<Map.Entry<BigId, IObsData>> merged =
                TieredStreamCombinators.mergeSorted(hot, cold, comparator);
        merged = TieredStreamCombinators.mergeSorted(merged, overlays, comparator);
        if (latest)
            merged = applyLatestAndOrder(merged, filter);
        Stream<Map.Entry<BigId, IObsData>> limited =
                TieredStreamCombinators.limitAndClose(merged, filter.getLimit());
        return fields == null || fields.isEmpty() ? limited :
                limited.map(entry -> Map.<BigId, IObsData>entry(
                        entry.getKey(), TieredStreamCombinators.project(entry.getValue(), fields)));
    }

    Optional<IObsData> readCold(ObsFilter filter) {
        Set<Long> dataStreams = querySupport.resolveDataStreams(filter.getDataStreamFilter());
        Set<Long> fois = querySupport.resolveFois(filter.getFoiFilter());
        boolean hasMutations = archiveCatalog.hasObservationMutations();
        Comparator<Map.Entry<BigId, IObsData>> comparator = TieredStreamCombinators.entryComparator(filter);
        try (Stream<Map.Entry<BigId, IObsData>> bases = streamColdBases(filter, Long.MAX_VALUE,
                dataStreams, fois, hasMutations, 32);
             Stream<Map.Entry<BigId, IObsData>> overlays = streamOverlays(filter,
                     dataStreams, fois, hasMutations);
             Stream<Map.Entry<BigId, IObsData>> merged =
                     TieredStreamCombinators.mergeSorted(bases, overlays, comparator)) {
            return merged.map(Map.Entry::getValue).findFirst();
        }
    }

    private Stream<Map.Entry<BigId, IObsData>> streamColdBasesForLatest(
            ObsFilter filter, long readerLimit, Set<Long> dataStreams, Set<Long> fois,
            List<Map.Entry<BigId, IObsData>> hotEntries, boolean hasMutations) {
        TieredQuerySupport.ArchiveBounds bounds = TieredQuerySupport.archiveBounds(filter);
        if (!bounds.start().isBefore(bounds.end()))
            return Stream.empty();

        boolean latestResult = filter.getResultTime() != null && filter.getResultTime().isLatestTime();
        Instant minResultTime = TieredQuerySupport.minResultTimeBound(filter);
        Map<Long, Instant> hotTimeByStream = new HashMap<>();
        for (Map.Entry<BigId, IObsData> entry : hotEntries) {
            if (entry == null || entry.getValue() == null || entry.getValue().getDataStreamID() == null)
                continue;
            long streamId = entry.getValue().getDataStreamID().getIdAsLong();
            if (!dataStreams.contains(streamId))
                continue;
            Instant time = latestResult
                    ? entry.getValue().getResultTime()
                    : entry.getValue().getPhenomenonTime();
            if (time != null)
                hotTimeByStream.merge(streamId, time,
                        (existing, candidate) -> candidate.isAfter(existing) ? candidate : existing);
        }

        Set<Long> hotStreams = hotTimeByStream.keySet();
        Set<Long> missingHotStreams = dataStreams.stream()
                .filter(id -> !hotTimeByStream.containsKey(id))
                .collect(Collectors.toSet());

        Map<UUID, ArchiveGeneration> candidateById = new HashMap<>();
        Set<Long> coldDataStreams = new HashSet<>();
        Set<UUID> neededGenerationIds = new HashSet<>();
        List<Map.Entry<BigId, IObsData>> cachedColdEntries = new ArrayList<>();
        boolean canUseIndexedColdLatest = fois == null && minResultTime == null &&
                bounds.start().equals(TieredQuerySupport.MIN_ARCHIVE_TIME) &&
                bounds.end().equals(TieredQuerySupport.MAX_ARCHIVE_TIME);

        if (!hotStreams.isEmpty()) {
            Set<Long> unresolvedHotStreams = new HashSet<>(hotStreams);
            if (canUseIndexedColdLatest) {
                Map<Long, ArchiveCatalog.ArchivedOverlay> indexedHotLatest =
                        archiveCatalog.loadVerifiedColdLatestByDataStream(idScope, hotStreams);
                for (Map.Entry<Long, ArchiveCatalog.ArchivedOverlay> entry : indexedHotLatest.entrySet()) {
                    long streamId = entry.getKey();
                    Instant hotTime = hotTimeByStream.get(streamId);
                    if (hotTime == null)
                        continue;
                    ArchiveCatalog.ArchivedOverlay latestCold = entry.getValue();
                    ArchivedObservation obs = latestCold.observation();
                    Instant coldTime = latestResult ? obs.resultTime() : obs.phenomenonTime();
                    if (coldTime == null || !coldTime.isAfter(hotTime)) {
                        unresolvedHotStreams.remove(streamId);
                    } else {
                        IObsData decoded = querySupport.toObservation(
                                latestCold.generationId(), latestCold.schemaJson(), obs);
                        if (querySupport.matchesObservation(
                                filter, hotStreams, fois, obs.id(), obs.resultJson(), decoded)) {
                            cachedColdEntries.add(Map.entry(BigId.fromLong(idScope, obs.id()), decoded));
                            unresolvedHotStreams.remove(streamId);
                        }
                    }
                }
            }

            if (!unresolvedHotStreams.isEmpty()) {
                Instant minHotTime = unresolvedHotStreams.stream()
                        .map(hotTimeByStream::get)
                        .filter(Objects::nonNull)
                        .min(Comparator.naturalOrder())
                        .orElse(null);
                List<ArchiveGeneration> hotCandidates;
                Set<Long> archivedHotStreams = unresolvedHotStreams;
                if (latestResult && minHotTime != null) {
                    hotCandidates = archiveCatalog.candidatesPotentiallyNewerThanResultTime(
                            bounds.start(), bounds.end(), unresolvedHotStreams, minHotTime,
                            querySupport.resolveAllowedProfilesForDataStreams(unresolvedHotStreams));
                    if (!hotCandidates.isEmpty() && unresolvedHotStreams.size() > 1) {
                        archivedHotStreams = archiveCatalog.filterPresentDataStreams(
                                bounds.start(), bounds.end(), unresolvedHotStreams);
                    }
                } else if (!latestResult && minHotTime != null) {
                    archivedHotStreams = archiveCatalog.filterPresentDataStreams(
                            bounds.start(), bounds.end(), unresolvedHotStreams);
                    Instant effectiveStart = minHotTime.isAfter(bounds.start()) ? minHotTime : bounds.start();
                    hotCandidates = !archivedHotStreams.isEmpty() && effectiveStart.isBefore(bounds.end())
                            ? archiveCatalog.candidates(
                                    effectiveStart, bounds.end(), null, null, null, archivedHotStreams,
                                    minResultTime, null,
                                    querySupport.resolveAllowedProfilesForDataStreams(archivedHotStreams))
                            : List.of();
                } else {
                    archivedHotStreams = archiveCatalog.filterPresentDataStreams(
                            bounds.start(), bounds.end(), unresolvedHotStreams);
                    hotCandidates = !archivedHotStreams.isEmpty()
                            ? archiveCatalog.candidates(
                                    bounds.start(), bounds.end(), null, null, null, archivedHotStreams,
                                    minResultTime, null,
                                    querySupport.resolveAllowedProfilesForDataStreams(archivedHotStreams))
                            : List.of();
                }
                for (ArchiveGeneration generation : hotCandidates)
                    candidateById.put(generation.id(), generation);

                boolean inspectedResultTimes = false;
                if (!hotCandidates.isEmpty()) {
                    for (Long streamId : archivedHotStreams) {
                        Instant hotTime = hotTimeByStream.get(streamId);
                        if (latestResult) {
                            inspectedResultTimes = true;
                            List<ArchiveGeneration> newer = archiveReader.generationsPotentiallyNewerThanResultTime(
                                    hotCandidates, hotTime);
                            if (!newer.isEmpty()) {
                                coldDataStreams.add(streamId);
                                for (ArchiveGeneration generation : newer)
                                    neededGenerationIds.add(generation.id());
                            }
                        } else {
                            boolean anyNewer = false;
                            for (ArchiveGeneration generation : hotCandidates) {
                                if (generation.end().isAfter(hotTime)) {
                                    anyNewer = true;
                                    neededGenerationIds.add(generation.id());
                                }
                            }
                            if (anyNewer)
                                coldDataStreams.add(streamId);
                        }
                    }
                }
                if (inspectedResultTimes) {
                    for (ArchiveGeneration generation : hotCandidates) {
                        if (generation.maxResultTime() == null) {
                            archiveReader.cachedMaxResultTime(generation).ifPresent(
                                    discovered -> archiveCatalog.backfillMaxResultTime(generation.id(), discovered));
                        }
                    }
                }
            }
        }

        if (!missingHotStreams.isEmpty()) {
            Set<Long> unresolvedMissingStreams = new HashSet<>(missingHotStreams);
            if (canUseIndexedColdLatest) {
                Map<Long, ArchiveCatalog.ArchivedOverlay> indexedLatest =
                        archiveCatalog.loadVerifiedColdLatestByDataStream(idScope, missingHotStreams);
                for (Map.Entry<Long, ArchiveCatalog.ArchivedOverlay> entry : indexedLatest.entrySet()) {
                    ArchiveCatalog.ArchivedOverlay latestCold = entry.getValue();
                    ArchivedObservation obs = latestCold.observation();
                    IObsData decoded = querySupport.toObservation(
                            latestCold.generationId(), latestCold.schemaJson(), obs);
                    if (querySupport.matchesObservation(
                            filter, missingHotStreams, fois, obs.id(), obs.resultJson(), decoded)) {
                        cachedColdEntries.add(Map.entry(BigId.fromLong(idScope, obs.id()), decoded));
                        unresolvedMissingStreams.remove(entry.getKey());
                    }
                }
            }
            if (!unresolvedMissingStreams.isEmpty()) {
                Set<Long> archivedUnresolvedStreams = archiveCatalog.filterPresentDataStreams(
                        bounds.start(), bounds.end(), unresolvedMissingStreams);
                if (!archivedUnresolvedStreams.isEmpty()) {
                    boolean canCacheLegacyLatest = canUseIndexedColdLatest &&
                            filter.getCQLFilter() == null &&
                            filter.getValuePredicate() == null &&
                            filter.getPhenomenonLocation() == null &&
                            (filter.getInternalIDs() == null || filter.getInternalIDs().isEmpty());
                    List<ArchiveGeneration> missingCandidates = archiveCatalog.candidates(
                            bounds.start(), bounds.end(), null, null, null, archivedUnresolvedStreams,
                            minResultTime, null,
                            querySupport.resolveAllowedProfilesForDataStreams(archivedUnresolvedStreams));
                    if (!missingCandidates.isEmpty()) {
                        if (canCacheLegacyLatest && missingCandidates.size() <= 16
                                && archivedUnresolvedStreams.size() <= 16) {
                            List<String> genShas = missingCandidates.stream().map(ArchiveGeneration::sha256).toList();
                            Set<Long> mutIds = hasMutations
                                    ? archiveCatalog.mutatedObservationIdsByGeneration(
                                                    missingCandidates.stream().map(ArchiveGeneration::id).toList())
                                            .values().stream().flatMap(Set::stream)
                                            .collect(Collectors.toUnmodifiableSet())
                                    : Set.of();
                            Set<Long> stillUnresolved = new HashSet<>();
                            for (Long streamId : archivedUnresolvedStreams) {
                                LegacyColdLatestKey cacheKey = new LegacyColdLatestKey(
                                        streamId, genShas, mutIds, latestResult);
                                Optional<Map.Entry<BigId, IObsData>> hit =
                                        legacyColdLatestCache.getIfPresent(cacheKey);
                                if (hit != null) {
                                    hit.ifPresent(cachedColdEntries::add);
                                } else {
                                    stillUnresolved.add(streamId);
                                }
                            }
                            if (!stillUnresolved.isEmpty()) {
                                List<ArchiveGeneration> orderedMissing = missingCandidates.stream()
                                        .sorted(Comparator.comparing(ArchiveGeneration::start)
                                                .thenComparing(ArchiveGeneration::end)
                                                .thenComparing(ArchiveGeneration::id))
                                        .toList();
                                Map<Long, Map.Entry<BigId, IObsData>> resolvedByStream = new HashMap<>();
                                try (Stream<Map.Entry<BigId, IObsData>> s = streamColdBasesFromCandidates(
                                        orderedMissing, filter, Long.MAX_VALUE, stillUnresolved, fois, hasMutations,
                                        TieredStreamCombinators.MutationFilteringIterator.LOOKUP_BATCH_SIZE)) {
                                    s.forEach(e -> {
                                        if (e != null && e.getValue() != null && e.getValue().getDataStreamID() != null) {
                                            resolvedByStream.put(e.getValue().getDataStreamID().getIdAsLong(), e);
                                        }
                                    });
                                }
                                for (Long streamId : stillUnresolved) {
                                    Optional<Map.Entry<BigId, IObsData>> val =
                                            Optional.ofNullable(resolvedByStream.get(streamId));
                                    legacyColdLatestCache.put(
                                            new LegacyColdLatestKey(streamId, genShas, mutIds, latestResult), val);
                                    val.ifPresent(cachedColdEntries::add);
                                }
                            }
                        } else {
                            coldDataStreams.addAll(archivedUnresolvedStreams);
                            for (ArchiveGeneration generation : missingCandidates) {
                                candidateById.put(generation.id(), generation);
                                neededGenerationIds.add(generation.id());
                            }
                        }
                    }
                }
            }
        }

        Comparator<Map.Entry<BigId, IObsData>> comparator = TieredStreamCombinators.entryComparator(filter);
        if (!cachedColdEntries.isEmpty())
            cachedColdEntries.sort(comparator);

        if (coldDataStreams.isEmpty() || neededGenerationIds.isEmpty())
            return cachedColdEntries.stream();

        List<ArchiveGeneration> filteredCandidates = candidateById.values().stream()
                .filter(generation -> neededGenerationIds.contains(generation.id()))
                .sorted(Comparator.comparing(ArchiveGeneration::start)
                        .thenComparing(ArchiveGeneration::end)
                        .thenComparing(ArchiveGeneration::id))
                .toList();
        Stream<Map.Entry<BigId, IObsData>> scannedCold = streamColdBasesFromCandidates(
                filteredCandidates, filter, readerLimit, coldDataStreams, fois, hasMutations,
                TieredStreamCombinators.MutationFilteringIterator.LOOKUP_BATCH_SIZE);
        return cachedColdEntries.isEmpty()
                ? scannedCold
                : TieredStreamCombinators.mergeSorted(cachedColdEntries.stream(), scannedCold, comparator);
    }

    private Stream<Map.Entry<BigId, IObsData>> streamColdBases(
            ObsFilter filter, long readerLimit, Set<Long> dataStreams, Set<Long> fois,
            boolean hasMutations, int mutationBatchSize) {
        return streamColdBases(filter, readerLimit, readerLimit, dataStreams, fois, hasMutations, mutationBatchSize, null);
    }

    private Stream<Map.Entry<BigId, IObsData>> streamColdBases(
            ObsFilter filter, long callerLimit, long readerLimit, Set<Long> dataStreams, Set<Long> fois,
            boolean hasMutations, int mutationBatchSize, Instant hotBoundaryTime) {
        TieredQuerySupport.ArchiveBounds bounds =
                TieredQuerySupport.archiveBounds(filter, hotBoundaryTime);
        if (!bounds.start().isBefore(bounds.end()))
            return Stream.empty();
        Instant minResultTime = TieredQuerySupport.minResultTimeBound(filter);
        Instant maxResultTime = TieredQuerySupport.maxResultTimeBound(filter);
        Set<String> allowedProfiles = querySupport.resolveAllowedProfilesForQuery(
                dataStreams, filter.getCQLFilter());
        Long oneId = filter.getInternalIDs() != null && filter.getInternalIDs().size() == 1
                ? filter.getInternalIDs().first().getIdAsLong() : null;
        Long minId = filter.getInternalIDs() != null && filter.getInternalIDs().size() > 1
                ? filter.getInternalIDs().first().getIdAsLong() : null;
        Long maxId = filter.getInternalIDs() != null && filter.getInternalIDs().size() > 1
                ? filter.getInternalIDs().last().getIdAsLong() : null;

        if (oneId == null && minId == null && !TieredStreamCombinators.hasLatestSelection(filter)) {
            if (filter.getCQLFilter() != null) {
                JsonCqlEvaluator.CqlSpatialBounds cqlBounds =
                        JsonCqlEvaluator.extractSpatialBounds(filter.getCQLFilter()).orElse(null);
                if (cqlBounds != null && cqlBounds.isUnsatisfiable()) {
                    return Stream.empty();
                }
            }
            boolean descending = filter.getPhenomenonTime() != null &&
                    filter.getPhenomenonTime().descendingOrder();
            JsonCqlEvaluator.SummaryCounterSpec summarySpec =
                    fois == null && filter.getCQLFilter() != null
                            ? JsonCqlEvaluator.summaryCounterSpec(filter.getCQLFilter()).orElse(null)
                            : null;
            if (summarySpec != null && filter.getPhenomenonLocation() != null
                    && !"0::bigint".equals(summarySpec.upperBoundExpr())) {
                summarySpec = new JsonCqlEvaluator.SummaryCounterSpec(
                        summarySpec.upperBoundExpr(), "0::bigint", "false");
            }
            JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec =
                    fois == null && filter.getCQLFilter() != null &&
                            filter.getPhenomenonLocation() == null &&
                            (summarySpec == null || "false".equals(summarySpec.exactReadyExpr()))
                            ? JsonCqlEvaluator.timeContainedSummarySpec(filter.getCQLFilter()).orElse(null)
                            : null;
            String exactEventId = fois == null && filter.getCQLFilter() != null
                    ? JsonCqlEvaluator.extractExactEventIdFilter(filter.getCQLFilter()).orElse(null)
                    : null;
            if (summarySpec != null || timeContainedSpec != null || exactEventId != null) {
                List<ArchiveGeneration> allCandidates = querySupport.pruneAndBackfillLegacyResultTimeCandidates(
                        archiveCatalog.candidates(
                                bounds.start(), bounds.end(), null, null, null, dataStreams,
                                minResultTime, maxResultTime, allowedProfiles),
                        minResultTime);
                if (allCandidates.isEmpty())
                    return Stream.empty();
                ArchiveCatalog.SpatialPruneResult spatial =
                        querySupport.pruneSpatialCandidatesAndStreams(allCandidates, dataStreams, filter);
                allCandidates = spatial.generations();
                final Set<Long> effectiveDataStreams = spatial.matchedDataStreams();
                if (allCandidates.isEmpty())
                    return Stream.empty();
                ArchiveCatalog.CandidateSelectionPlan plan =
                        archiveCatalog.selectSummaryMatchedCandidates(
                                allCandidates, filter.getPhenomenonTime(), filter.getResultTime(),
                                effectiveDataStreams, descending, callerLimit, readerLimit, hasMutations,
                                summarySpec, timeContainedSpec, exactEventId,
                                (summarySpec != null || timeContainedSpec != null) && hasMutations
                                        ? (chunk, mutatedByGen) -> countStrategy.countMutatedSummaryBaseMatchesByGeneration(
                                                chunk, mutatedByGen, filter, effectiveDataStreams, fois)
                                        : null,
                                0L, null);
                if (plan.primaryCandidates().isEmpty())
                    return Stream.empty();
                long hintLimit = Math.min(callerLimit, readerLimit);
                ObsFilter coldStreamFilter = callerLimit == readerLimit
                        ? filter
                        : ObsFilter.Builder.from(filter).withLimit(callerLimit).build();
                if (plan.overflowCandidates().isEmpty()) {
                    return streamColdBasesFromPreprunedCandidates(
                            plan.primaryCandidates(), coldStreamFilter, readerLimit, hintLimit,
                            effectiveDataStreams, fois, hasMutations, mutationBatchSize,
                            null, null, false, null);
                }
                AtomicLong emitted = new AtomicLong();
                Supplier<Stream<Map.Entry<BigId, IObsData>>> primarySupplier = () ->
                        streamColdBasesFromPreprunedCandidates(
                                plan.primaryCandidates(), coldStreamFilter, readerLimit, hintLimit,
                                effectiveDataStreams, fois, hasMutations, mutationBatchSize,
                                null, null, false, null)
                                .peek(ignored -> emitted.incrementAndGet());
                Supplier<Stream<Map.Entry<BigId, IObsData>>> overflowSupplier = () -> {
                    long remainingLimit = readerLimit == Long.MAX_VALUE
                            ? Long.MAX_VALUE
                            : readerLimit - emitted.get();
                    if (readerLimit != Long.MAX_VALUE && remainingLimit <= 0)
                        return Stream.empty();
                    return streamColdBasesFromPreprunedCandidates(
                            plan.overflowCandidates(), coldStreamFilter, remainingLimit, hintLimit,
                            effectiveDataStreams, fois, hasMutations, mutationBatchSize,
                            null, null, false, null);
                };
                return Stream.of(primarySupplier, overflowSupplier).flatMap(Supplier::get);
            }

            ChunkedColdCandidateIterator chunkedIterator = new ChunkedColdCandidateIterator(
                    bounds, filter, callerLimit, readerLimit, dataStreams, fois,
                    hasMutations, mutationBatchSize, minResultTime, maxResultTime,
                    allowedProfiles, descending);
            return StreamSupport.stream(
                            Spliterators.spliteratorUnknownSize(
                                    chunkedIterator, Spliterator.ORDERED | Spliterator.NONNULL),
                            false)
                    .onClose(chunkedIterator::close);
        }

        List<ArchiveGeneration> candidates;
        if (filter.getInternalIDs() != null &&
                filter.getInternalIDs().size() > 1 &&
                filter.getInternalIDs().size() <= 4_096) {
            List<Long> targetLongIds = filter.getInternalIDs().stream()
                    .filter(id -> id.getScope() == idScope)
                    .map(BigId::getIdAsLong)
                    .distinct()
                    .toList();
            if (targetLongIds.isEmpty())
                return Stream.empty();
            candidates = archiveCatalog.candidatesForObservationIds(
                    targetLongIds, bounds.start(), bounds.end(), dataStreams, minResultTime, maxResultTime);
        } else {
            candidates = archiveCatalog.candidates(
                    bounds.start(), bounds.end(), oneId, minId, maxId, dataStreams,
                    minResultTime, maxResultTime, allowedProfiles);
        }
        return streamColdBasesFromCandidates(
                candidates, filter, callerLimit, readerLimit, dataStreams, fois, hasMutations, mutationBatchSize);
    }

    /**
     * Progressively streams keyset-paginated candidate chunks ({@code 32}–{@code 64}
     * generations per chunk) instead of materializing all multi-year catalog rows
     * after a tiny prefix, applying spatial/OCR pruning per chunk and escalating
     * DuckDB admission from {@code cold-query} to {@code cold-telemetry-wide-query}
     * once a request scans more than {@code 96} {@code RAW_TELEMETRY} generations.
     */
    private final class ChunkedColdCandidateIterator
            implements Iterator<Map.Entry<BigId, IObsData>>, AutoCloseable {
        private final TieredQuerySupport.ArchiveBounds bounds;
        private final ObsFilter filter;
        private final ObsFilter coldStreamFilter;
        private final long callerLimit;
        private final long readerLimit;
        private final long effectiveHintLimit;
        private final Set<Long> dataStreams;
        private final Set<Long> fois;
        private final boolean hasMutations;
        private final int mutationBatchSize;
        private final Instant minResultTime;
        private final Instant maxResultTime;
        private final Set<String> allowedProfiles;
        private final boolean descending;
        private final boolean plainUnfilteredBounded;
        private final boolean hasCatalogPruner;
        private final int standardChunkSize;
        private final ArrayDeque<PendingColdSubBatch> pendingSubBatches = new ArrayDeque<>();

        private ArchiveCatalog.CandidateCursor cursor;
        private boolean catalogExhausted;
        private List<ArchiveGeneration> carryOver = new ArrayList<>();
        private Instant activeSliceBound;
        private boolean isFirstSlice = true;
        private int nextCatalogChunkSize;
        private long emitted;
        private int cumulativeRawTelemetryScanned;
        private Stream<Map.Entry<BigId, IObsData>> currentChunkStream;
        private Iterator<Map.Entry<BigId, IObsData>> currentChunkIterator;
        private Map.Entry<BigId, IObsData> prefetched;
        private boolean hasPrefetched;
        private boolean closed;

        ChunkedColdCandidateIterator(
                TieredQuerySupport.ArchiveBounds bounds,
                ObsFilter filter,
                long callerLimit,
                long readerLimit,
                Set<Long> dataStreams,
                Set<Long> fois,
                boolean hasMutations,
                int mutationBatchSize,
                Instant minResultTime,
                Instant maxResultTime,
                Set<String> allowedProfiles,
                boolean descending) {
            this.bounds = bounds;
            this.filter = filter;
            this.callerLimit = callerLimit;
            this.readerLimit = readerLimit;
            this.effectiveHintLimit = Math.min(callerLimit, readerLimit);
            this.coldStreamFilter = callerLimit == readerLimit
                    ? filter
                    : ObsFilter.Builder.from(filter).withLimit(callerLimit).build();
            this.dataStreams = dataStreams;
            this.fois = fois;
            this.hasMutations = hasMutations;
            this.mutationBatchSize = mutationBatchSize;
            this.minResultTime = minResultTime;
            this.maxResultTime = maxResultTime;
            this.allowedProfiles = allowedProfiles;
            this.descending = descending;
            this.plainUnfilteredBounded = fois == null &&
                    readerLimit != Long.MAX_VALUE &&
                    filter.getPhenomenonLocation() == null &&
                    (filter.getCQLFilter() == null || filter.getCQLFilter() == Filter.INCLUDE);
            boolean hasCqlSpatial = filter.getCQLFilter() != null &&
                    JsonCqlEvaluator.extractSpatialBounds(filter.getCQLFilter())
                            .map(b -> !b.includesNullIsland()).orElse(false);
            boolean hasCqlOcr = filter.getCQLFilter() != null &&
                    JsonCqlEvaluator.extractOcrGenerationMatcher(filter.getCQLFilter()).isPresent();
            this.hasCatalogPruner = filter.getPhenomenonLocation() != null || hasCqlSpatial || hasCqlOcr;
            int defaultInitial = effectiveHintLimit <= 64 ? COLD_CHUNK_SMALL_LIMIT : COLD_CHUNK_STANDARD_LIMIT;
            this.nextCatalogChunkSize = coldChunkInitialLimitOverride > 0
                    ? coldChunkInitialLimitOverride
                    : defaultInitial;
            this.standardChunkSize = coldChunkSubsequentLimitOverride > 0
                    ? coldChunkSubsequentLimitOverride
                    : COLD_CHUNK_STANDARD_LIMIT;
        }

        @Override
        public boolean hasNext() {
            if (hasPrefetched)
                return true;
            if (closed)
                return false;
            if (readerLimit != Long.MAX_VALUE && emitted >= readerLimit) {
                close();
                return false;
            }
            try {
                while (true) {
                    if (currentChunkIterator != null && currentChunkIterator.hasNext()) {
                        prefetched = currentChunkIterator.next();
                        hasPrefetched = true;
                        return true;
                    }
                    closeCurrentChunkStream();
                    if (readerLimit != Long.MAX_VALUE && emitted >= readerLimit) {
                        close();
                        return false;
                    }
                    if (!openNextSubBatch()) {
                        close();
                        return false;
                    }
                }
            } catch (RuntimeException | Error err) {
                close();
                throw err;
            }
        }

        @Override
        public Map.Entry<BigId, IObsData> next() {
            if (!hasNext())
                throw new NoSuchElementException();
            Map.Entry<BigId, IObsData> next = prefetched;
            prefetched = null;
            hasPrefetched = false;
            emitted++;
            return next;
        }

        private boolean openNextSubBatch() {
            while (true) {
                if (pendingSubBatches.isEmpty()) {
                    if (!enqueueNextCatalogSlice())
                        return false;
                }
                PendingColdSubBatch batch = pendingSubBatches.poll();
                if (batch == null || batch.generations().isEmpty())
                    continue;
                int batchRawTelemetry = 0;
                for (ArchiveGeneration gen : batch.generations()) {
                    if (TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(gen.profile())) {
                        batchRawTelemetry++;
                    }
                }
                int cumulativeAfter = cumulativeRawTelemetryScanned + batchRawTelemetry;
                String opNameOverride = cumulativeAfter > ParquetArchiveReader.WIDE_RAW_TELEMETRY_GENERATION_THRESHOLD
                        ? "cold-telemetry-wide-query"
                        : null;
                cumulativeRawTelemetryScanned = cumulativeAfter;

                long remainingLimit = readerLimit == Long.MAX_VALUE
                        ? Long.MAX_VALUE
                        : Math.max(0L, readerLimit - emitted);
                if (readerLimit != Long.MAX_VALUE && remainingLimit <= 0L)
                    return false;
                long batchHint = callerLimit == Long.MAX_VALUE
                        ? remainingLimit
                        : Math.min(remainingLimit, Math.max(1L, callerLimit - emitted));
                currentChunkStream = streamColdBasesFromPreprunedCandidates(
                        batch.generations(),
                        plainUnfilteredBounded ? coldStreamFilter : filter,
                        remainingLimit,
                        batchHint,
                        batch.dataStreams(),
                        fois,
                        hasMutations,
                        mutationBatchSize,
                        batch.sliceStartInclusive(),
                        batch.sliceEndExclusive(),
                        batch.includeNullPhenomenon(),
                        opNameOverride);
                currentChunkIterator = currentChunkStream.iterator();
                return true;
            }
        }

        private boolean enqueueNextCatalogSlice() {
            while (pendingSubBatches.isEmpty()) {
                if (catalogExhausted && carryOver.isEmpty())
                    return false;

                List<ArchiveGeneration> sliceGens;
                Instant sliceStart;
                Instant sliceEnd;

                if (catalogExhausted) {
                    sliceGens = carryOver;
                    carryOver = List.of();
                    sliceStart = descending ? null : activeSliceBound;
                    sliceEnd = descending ? activeSliceBound : null;
                } else {
                    ArchiveCatalog.CandidateChunk chunk = archiveCatalog.candidatesNextChunk(
                            bounds.start(), bounds.end(), dataStreams, minResultTime, maxResultTime,
                            descending, allowedProfiles, cursor, nextCatalogChunkSize);
                    coldCandidateChunksFetched.incrementAndGet();
                    cursor = chunk.nextCursor();
                    catalogExhausted = !chunk.hasMore();

                    List<ArchiveGeneration> combined = carryOver.isEmpty()
                            ? chunk.generations()
                            : TieredStreamCombinators.mergeUniqueGenerations(carryOver, chunk.generations());

                    if (chunk.hasMore()) {
                        Instant lookaheadBoundary = chunk.lookaheadBoundary();
                        List<ArchiveGeneration> ready = new ArrayList<>(combined.size());
                        List<ArchiveGeneration> nextCarry = new ArrayList<>();
                        if (descending) {
                            for (ArchiveGeneration gen : combined) {
                                if (gen.end().isAfter(lookaheadBoundary)) {
                                    ready.add(gen);
                                }
                                if (gen.start().isBefore(lookaheadBoundary)) {
                                    nextCarry.add(gen);
                                }
                            }
                            if (ready.isEmpty()) {
                                carryOver = nextCarry;
                                continue;
                            }
                            sliceGens = ready;
                            sliceStart = lookaheadBoundary;
                            sliceEnd = activeSliceBound;
                            activeSliceBound = lookaheadBoundary;
                            carryOver = nextCarry;
                        } else {
                            for (ArchiveGeneration gen : combined) {
                                if (gen.start().isBefore(lookaheadBoundary)) {
                                    ready.add(gen);
                                }
                                if (gen.end().isAfter(lookaheadBoundary)) {
                                    nextCarry.add(gen);
                                }
                            }
                            if (ready.isEmpty()) {
                                carryOver = nextCarry;
                                continue;
                            }
                            sliceGens = ready;
                            sliceStart = activeSliceBound;
                            sliceEnd = lookaheadBoundary;
                            activeSliceBound = lookaheadBoundary;
                            carryOver = nextCarry;
                        }
                    } else {
                        sliceGens = combined;
                        carryOver = List.of();
                        sliceStart = descending ? null : activeSliceBound;
                        sliceEnd = descending ? activeSliceBound : null;
                    }
                }

                boolean needsSliceBounds = false;
                if (sliceStart != null || sliceEnd != null) {
                    for (ArchiveGeneration gen : sliceGens) {
                        if ((sliceStart != null && gen.start().isBefore(sliceStart))
                                || (sliceEnd != null && gen.end().isAfter(sliceEnd))) {
                            needsSliceBounds = true;
                            break;
                        }
                    }
                }
                Instant effectiveSliceStart = needsSliceBounds ? sliceStart : null;
                Instant effectiveSliceEnd = needsSliceBounds ? sliceEnd : null;
                boolean sliceIncludeNull = needsSliceBounds && isFirstSlice && filter.getPhenomenonTime() == null;
                isFirstSlice = false;

                if (sliceGens.isEmpty())
                    continue;

                List<ArchiveGeneration> effectiveCandidates =
                        querySupport.pruneAndBackfillLegacyResultTimeCandidates(sliceGens, minResultTime);
                Set<Long> effectiveDataStreams = dataStreams;
                if (!effectiveCandidates.isEmpty() && filter.getCQLFilter() != null) {
                    effectiveCandidates = archiveCatalog.pruneOcrCandidates(
                            effectiveCandidates, effectiveDataStreams, filter.getCQLFilter());
                }
                if (!effectiveCandidates.isEmpty()) {
                    ArchiveCatalog.SpatialPruneResult spatial =
                            querySupport.pruneSpatialCandidatesAndStreams(
                                    effectiveCandidates, effectiveDataStreams, filter);
                    effectiveCandidates = spatial.generations();
                    effectiveDataStreams = spatial.matchedDataStreams();
                }

                if (effectiveCandidates.isEmpty()) {
                    if (hasCatalogPruner && coldChunkSubsequentLimitOverride <= 0) {
                        nextCatalogChunkSize = Math.min(
                                COLD_CHUNK_PRUNED_MAX_LIMIT,
                                Math.max(standardChunkSize, nextCatalogChunkSize * 2));
                    } else {
                        nextCatalogChunkSize = standardChunkSize;
                    }
                    continue;
                }

                nextCatalogChunkSize = standardChunkSize;

                if (plainUnfilteredBounded && effectiveCandidates.size() > 1 && !needsSliceBounds) {
                    long remainingReader = Math.max(1L, readerLimit - emitted);
                    long remainingCaller = callerLimit == Long.MAX_VALUE
                            ? remainingReader
                            : Math.max(1L, callerLimit - emitted);
                    JsonCqlEvaluator.SummaryCounterSpec rowCountSpec =
                            JsonCqlEvaluator.summaryCounterSpec(null).orElseThrow();
                    final Set<Long> streamsForPlan = effectiveDataStreams;
                    ArchiveCatalog.CandidateSelectionPlan plan = archiveCatalog.selectSummaryMatchedCandidates(
                            effectiveCandidates, filter.getPhenomenonTime(), filter.getResultTime(),
                            streamsForPlan, descending, remainingCaller, remainingReader, hasMutations,
                            rowCountSpec, null, null,
                            hasMutations
                                    ? (chunk, mutatedByGen) -> countStrategy.countMutatedSummaryBaseMatchesByGeneration(
                                            chunk, mutatedByGen, filter, streamsForPlan, fois)
                                    : null,
                            0L, null);
                    if (!plan.primaryCandidates().isEmpty()) {
                        pendingSubBatches.add(new PendingColdSubBatch(
                                plan.primaryCandidates(), effectiveDataStreams, null, null, false));
                    }
                    if (!plan.overflowCandidates().isEmpty()) {
                        for (List<ArchiveGeneration> sub : TieredStreamCombinators.splitIntoDisjointBatches(
                                plan.overflowCandidates(), descending, standardChunkSize)) {
                            pendingSubBatches.add(new PendingColdSubBatch(
                                    sub, effectiveDataStreams, null, null, false));
                        }
                    }
                } else if (!needsSliceBounds && effectiveCandidates.size() > standardChunkSize) {
                    for (List<ArchiveGeneration> sub : TieredStreamCombinators.splitIntoDisjointBatches(
                            effectiveCandidates, descending, standardChunkSize)) {
                        pendingSubBatches.add(new PendingColdSubBatch(
                                sub, effectiveDataStreams, null, null, false));
                    }
                } else {
                    pendingSubBatches.add(new PendingColdSubBatch(
                            effectiveCandidates, effectiveDataStreams,
                            effectiveSliceStart, effectiveSliceEnd, sliceIncludeNull));
                }
            }
            return !pendingSubBatches.isEmpty();
        }

        private void closeCurrentChunkStream() {
            currentChunkIterator = null;
            if (currentChunkStream != null) {
                Stream<Map.Entry<BigId, IObsData>> toClose = currentChunkStream;
                currentChunkStream = null;
                toClose.close();
            }
        }

        @Override
        public void close() {
            closed = true;
            hasPrefetched = false;
            prefetched = null;
            pendingSubBatches.clear();
            closeCurrentChunkStream();
        }
    }

    private Stream<Map.Entry<BigId, IObsData>> streamColdBasesFromCandidates(
            List<ArchiveGeneration> candidates, ObsFilter filter, long readerLimit,
            Set<Long> dataStreams, Set<Long> fois, boolean hasMutations, int mutationBatchSize) {
        return streamColdBasesFromCandidates(
                candidates, filter, readerLimit, readerLimit, dataStreams, fois, hasMutations, mutationBatchSize);
    }

    private Stream<Map.Entry<BigId, IObsData>> streamColdBasesFromCandidates(
            List<ArchiveGeneration> candidates, ObsFilter filter, long callerLimit, long readerLimit,
            Set<Long> dataStreams, Set<Long> fois, boolean hasMutations, int mutationBatchSize) {
        List<ArchiveGeneration> effectiveCandidates = querySupport.pruneAndBackfillLegacyResultTimeCandidates(
                candidates, TieredQuerySupport.minResultTimeBound(filter));
        if (!effectiveCandidates.isEmpty() && fois == null &&
                (filter.getInternalIDs() == null || filter.getInternalIDs().isEmpty()) &&
                !TieredStreamCombinators.hasLatestSelection(filter) && filter.getCQLFilter() != null) {
            String summaryExpr = JsonCqlEvaluator.summaryCounterExpression(filter.getCQLFilter()).orElse(null);
            String exactEventId = JsonCqlEvaluator.extractExactEventIdFilter(filter.getCQLFilter()).orElse(null);
            if (summaryExpr != null || exactEventId != null) {
                effectiveCandidates = archiveCatalog.pruneZeroMatchSummaryCandidates(
                        effectiveCandidates, dataStreams, summaryExpr, exactEventId);
            }
        }
        if (!effectiveCandidates.isEmpty() && !TieredStreamCombinators.hasLatestSelection(filter)
                && filter.getCQLFilter() != null) {
            effectiveCandidates = archiveCatalog.pruneOcrCandidates(
                    effectiveCandidates, dataStreams, filter.getCQLFilter());
        }
        Set<Long> effectiveDataStreams = dataStreams;
        if (!effectiveCandidates.isEmpty()) {
            ArchiveCatalog.SpatialPruneResult spatial =
                    querySupport.pruneSpatialCandidatesAndStreams(
                            effectiveCandidates, effectiveDataStreams, filter);
            effectiveCandidates = spatial.generations();
            effectiveDataStreams = spatial.matchedDataStreams();
        }
        return streamColdBasesFromPreprunedCandidates(
                effectiveCandidates, filter, readerLimit, Math.min(callerLimit, readerLimit),
                effectiveDataStreams, fois, hasMutations, mutationBatchSize,
                null, null, false, null);
    }

    private Stream<Map.Entry<BigId, IObsData>> streamColdBasesFromPreprunedCandidates(
            List<ArchiveGeneration> effectiveCandidates, ObsFilter filter, long readerLimit,
            Set<Long> dataStreams, Set<Long> fois, boolean hasMutations, int mutationBatchSize) {
        return streamColdBasesFromPreprunedCandidates(
                effectiveCandidates, filter, readerLimit, Math.min(readerLimit, filter.getLimit()),
                dataStreams, fois, hasMutations, mutationBatchSize, null, null, false, null);
    }

    private Stream<Map.Entry<BigId, IObsData>> streamColdBasesFromPreprunedCandidates(
            List<ArchiveGeneration> effectiveCandidates, ObsFilter filter, long readerLimit, long callerHintLimit,
            Set<Long> dataStreams, Set<Long> fois, boolean hasMutations, int mutationBatchSize,
            Instant sliceStartInclusive, Instant sliceEndExclusive, boolean includeNullPhenomenon,
            String operationNameOverride) {
        if (effectiveCandidates.isEmpty())
            return Stream.empty();
        querySupport.preloadGenerationSchemas(effectiveCandidates, dataStreams);
        boolean pushDownMutatedIdsForLatest = hasMutations && TieredStreamCombinators.hasLatestSelection(filter);
        Stream<ParquetArchiveReader.ArchivedRow> rows = pushDownMutatedIdsForLatest
                ? archiveReader.stream(
                        effectiveCandidates, filter, dataStreams, fois, readerLimit,
                        clusterGenIds -> archiveCatalog.mutatedObservationIdsInGenerations(
                                clusterGenIds, dataStreams),
                        callerHintLimit, sliceStartInclusive, sliceEndExclusive,
                        includeNullPhenomenon, operationNameOverride)
                : archiveReader.stream(
                        effectiveCandidates, filter, dataStreams, fois, readerLimit,
                        null, callerHintLimit, sliceStartInclusive, sliceEndExclusive,
                        includeNullPhenomenon, operationNameOverride);
        if (hasMutations && !pushDownMutatedIdsForLatest)
            rows = excludeMutated(rows, row -> row.observation().id(), mutationBatchSize);
        return rows
                .map(row -> {
                    long id = row.observation().id();
                    IObsData observation = querySupport.toLazyObservation(
                            row.generation().id(), null, row.observation());
                    return Map.entry(BigId.fromLong(idScope, id), observation);
                })
                .filter(entry -> filter.test(entry.getValue()));
    }

    private Stream<Map.Entry<BigId, IObsData>> streamOverlays(
            ObsFilter filter, Set<Long> dataStreams, Set<Long> fois,
            boolean hasMutations) {
        return streamOverlays(filter, dataStreams, fois, hasMutations, 1_000);
    }

    private Stream<Map.Entry<BigId, IObsData>> streamOverlays(
            ObsFilter filter, Set<Long> dataStreams, Set<Long> fois,
            boolean hasMutations, int initialPageSize) {
        if (!hasMutations)
            return Stream.empty();
        Filter cqlFilter = filter.getCQLFilter();
        boolean canPrecheckCql = cqlFilter != null &&
                JsonCqlEvaluator.canonicalCacheKey(cqlFilter).isPresent();
        Predicate<String> cqlMatcher = canPrecheckCql
                ? JsonCqlEvaluator.compileMatcher(cqlFilter)
                : null;
        return archiveCatalog.streamOverlays(idScope, filter, dataStreams, fois, initialPageSize)
                .flatMap(mutation -> {
                    ArchivedObservation overlay = mutation.observation();
                    if (cqlMatcher != null && !cqlMatcher.test(overlay.resultJson()))
                        return Stream.empty();
                    long id = overlay.id();
                    IObsData observation = querySupport.toLazyObservation(
                            mutation.generationId(), mutation.schemaJson(), overlay);
                    return querySupport.matchesObservationWithoutCqlIfPrechecked(
                            filter, dataStreams, fois, id, overlay.resultJson(), observation, cqlMatcher != null)
                            ? Stream.of(Map.entry(BigId.fromLong(idScope, id), observation))
                            : Stream.empty();
                });
    }

    private Stream<Map.Entry<BigId, IObsData>> applyLatestAndOrder(
            Stream<Map.Entry<BigId, IObsData>> entries, ObsFilter filter) {
        boolean latestPhenomenon = filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime();
        boolean latestResult = filter.getResultTime() != null && filter.getResultTime().isLatestTime();
        if (!latestPhenomenon && !latestResult)
            return entries;

        // Latest selection is intentionally deferred until after the hot/cold
        // union and sparse mutation layer. State is bounded by the number of
        // datastreams, rather than the number of archived observations.
        Map<BigId, Map.Entry<BigId, IObsData>> latest;
        try (entries) {
            latest = entries
                    .filter(entry -> entry != null && entry.getValue() != null
                            && entry.getValue().getDataStreamID() != null)
                    .collect(Collectors.toMap(
                            entry -> entry.getValue().getDataStreamID(), Function.identity(), (left, right) -> {
                                Instant leftTime = latestResult ? left.getValue().getResultTime() :
                                        left.getValue().getPhenomenonTime();
                                Instant rightTime = latestResult ? right.getValue().getResultTime() :
                                        right.getValue().getPhenomenonTime();
                                if (leftTime == null && rightTime == null)
                                    return right.getKey().getIdAsLong() > left.getKey().getIdAsLong() ? right : left;
                                if (leftTime == null) return right;
                                if (rightTime == null) return left;
                                int compared = rightTime.compareTo(leftTime);
                                return compared > 0 || (compared == 0 &&
                                        right.getKey().getIdAsLong() > left.getKey().getIdAsLong()) ? right : left;
                            }, HashMap::new));
        }
        return latest.values().stream().sorted(TieredStreamCombinators.entryComparator(filter));
    }

    private <T> Stream<T> excludeMutated(Stream<T> source, ToLongFunction<T> idExtractor,
                                         int initialBatchSize) {
        return TieredStreamCombinators.excludeByIds(
                source, idExtractor, archiveCatalog::mutatedObservationIds, initialBatchSize);
    }

    private <T> Stream<T> excludeTombstoned(Stream<T> source, ToLongFunction<T> idExtractor,
                                            int initialBatchSize) {
        return TieredStreamCombinators.excludeByIds(
                source, idExtractor, archiveCatalog::tombstonedObservationIds, initialBatchSize);
    }
}
