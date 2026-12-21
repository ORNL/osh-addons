package org.sensorhub.impl.datastore.postgis.store.obs;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.geotools.api.filter.Filter;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ImmutableObservationStageManager;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.builder.ParameterizedQuery;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Coordinates direct tiered counting, mutated summary-base mask evaluation and
 * caching, hot SQL exclusion predicates, and background/lifecycle summary
 * backfill for {@link OscarTieredObsStore}.
 */
final class TieredCountStrategy {
    private static final Logger LOG = LoggerFactory.getLogger(TieredCountStrategy.class);

    private final String tableName;
    private final int idScope;
    private final TieredArchiveConfig archiveConfig;
    private final ArchiveCatalog archiveCatalog;
    private final ParquetArchiveReader archiveReader;
    private final Supplier<Connection> connectionProvider;
    private final QueryBuilderObsStore queryBuilder;
    private final Supplier<ImmutableObservationStageManager> immutableStageSupplier;
    private final TieredQuerySupport querySupport;
    private final Function<ObsFilter, Stream<Map.Entry<BigId, IObsData>>> selectEntriesFallback;
    private final AtomicBoolean storeClosed;
    private final MutatedBaseSummaryBackend summaryBackend;

    private final Cache<MutatedGenSummaryCountKey, Long> mutatedGenSummaryCounts = CacheBuilder.newBuilder()
            .maximumSize(16_384)
            .build();
    private volatile boolean schemaUpgradeSqlBackfillComplete;
    private volatile boolean generationSummaryBackfillComplete;
    private volatile boolean extendedSummaryBackfillComplete;
    private volatile Thread baseSummaryBackfillThread;

    interface MutatedBaseSummaryBackend {
        Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> loadMutatedBaseSummariesByGeneration(
                List<UUID> generationIds);

        void backfillBaseSummariesFromParquet(
                List<ArchiveGeneration> generations,
                Map<UUID, Set<Long>> missingIdsByGen);

        Map<UUID, Long> countMatchingIdsCqlByGeneration(
                List<ArchiveGeneration> generations,
                Map<UUID, Set<Long>> targetIdsByGen,
                ObsFilter resolvedFilter,
                Set<Long> dataStreams,
                Set<Long> fois);
    }

    record MutatedGenSummaryCountKey(
            UUID generationId,
            String generationSha256,
            Set<Long> mutatedIds,
            Set<Long> dataStreams,
            Object filterKey) {}

    TieredCountStrategy(
            String tableName,
            int idScope,
            TieredArchiveConfig archiveConfig,
            ArchiveCatalog archiveCatalog,
            ParquetArchiveReader archiveReader,
            Supplier<Connection> connectionProvider,
            QueryBuilderObsStore queryBuilder,
            Supplier<ImmutableObservationStageManager> immutableStageSupplier,
            TieredQuerySupport querySupport,
            Function<ObsFilter, Stream<Map.Entry<BigId, IObsData>>> selectEntriesFallback,
            AtomicBoolean storeClosed) {
        this.tableName = tableName;
        this.idScope = idScope;
        this.archiveConfig = archiveConfig;
        this.archiveCatalog = archiveCatalog;
        this.archiveReader = archiveReader;
        this.connectionProvider = connectionProvider;
        this.queryBuilder = queryBuilder;
        this.immutableStageSupplier = immutableStageSupplier;
        this.querySupport = querySupport;
        this.selectEntriesFallback = selectEntriesFallback;
        this.storeClosed = storeClosed;
        this.summaryBackend = new MutatedBaseSummaryBackend() {
            @Override
            public Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> loadMutatedBaseSummariesByGeneration(
                    List<UUID> generationIds) {
                return archiveCatalog.loadMutatedBaseSummariesByGeneration(generationIds);
            }

            @Override
            public void backfillBaseSummariesFromParquet(
                    List<ArchiveGeneration> generations,
                    Map<UUID, Set<Long>> missingIdsByGen) {
                TieredCountStrategy.this.backfillBaseSummariesFromParquet(generations, missingIdsByGen);
            }

            @Override
            public Map<UUID, Long> countMatchingIdsCqlByGeneration(
                    List<ArchiveGeneration> generations,
                    Map<UUID, Set<Long>> targetIdsByGen,
                    ObsFilter resolvedFilter,
                    Set<Long> dataStreams,
                    Set<Long> fois) {
                return archiveReader.countMatchingIdsCqlByGeneration(
                        generations, targetIdsByGen, resolvedFilter, dataStreams, fois);
            }
        };
    }

    /** Zero-Postgres testing constructor with an injected mutated summary backend. */
    TieredCountStrategy(
            String tableName,
            int idScope,
            TieredArchiveConfig archiveConfig,
            AtomicBoolean storeClosed,
            MutatedBaseSummaryBackend summaryBackend) {
        this.tableName = tableName;
        this.idScope = idScope;
        this.archiveConfig = archiveConfig;
        this.archiveCatalog = null;
        this.archiveReader = null;
        this.connectionProvider = null;
        this.queryBuilder = null;
        this.immutableStageSupplier = () -> null;
        this.querySupport = null;
        this.selectEntriesFallback = null;
        this.storeClosed = storeClosed;
        this.summaryBackend = summaryBackend;
    }

    void startBackgroundBackfill(String dataStoreName) {
        Thread backfill = new Thread(this::runBackgroundBaseSummaryBackfill,
                "oscar-base-summary-backfill-" + dataStoreName);
        backfill.setDaemon(true);
        backfill.start();
        this.baseSummaryBackfillThread = backfill;
    }

    void stopBackgroundBackfill() {
        Thread backfill = this.baseSummaryBackfillThread;
        if (backfill != null) {
            backfill.interrupt();
            try {
                backfill.join(2_000L);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    void maintainLifecycleBackfills(Path archiveRoot) {
        if (!schemaUpgradeSqlBackfillComplete) {
            if (archiveCatalog.backfillPendingSchemaUpgradeColumnsBatch(128) == 0)
                schemaUpgradeSqlBackfillComplete = true;
        }
        if (schemaUpgradeSqlBackfillComplete && !generationSummaryBackfillComplete) {
            if (archiveCatalog.backfillGenerationSummariesBatch(archiveRoot, 64) == 0)
                generationSummaryBackfillComplete = true;
        }
        if (schemaUpgradeSqlBackfillComplete && !extendedSummaryBackfillComplete) {
            int extBatch = archiveCatalog.backfillExtendedSummaryCountersBatch(archiveRoot, 32);
            if (extBatch == 0)
                extendedSummaryBackfillComplete = true;
        }
    }

    void invalidateRetiredGenerations(Set<UUID> retiredSet) {
        mutatedGenSummaryCounts.asMap().keySet().removeIf(
                key -> retiredSet.contains(key.generationId()));
    }

    long mutatedGenSummaryCountCacheSizeForTesting() {
        return mutatedGenSummaryCounts.size();
    }

    long countMatchingEntries(ObsFilter filter, Supplier<ObsFilter> selectAllFilterSupplier) {
        if (!archiveConfig.enabled) {
            ObsFilter unbounded = ObsFilter.Builder.from(filter).withLimit(Long.MAX_VALUE).build();
            if (supportsDirectTieredCount(unbounded)) {
                TieredQuerySupport.ResolvedRelatedFilter related = querySupport.resolveRelatedFilter(unbounded);
                if (!related.matches())
                    return 0;
                boolean parentTableOnly = querySupport.isAllMutableOnlyDataStreams(related.dataStreams());
                String escapedTbl = tableName.replace("'", "''");
                String excludeTombstoned = "NOT EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                        "WHERE tombstone.subject_type='OBSERVATION' AND tombstone.store_key='" + escapedTbl +
                        "' AND tombstone.id_scope=" + idScope +
                        " AND tombstone.subject_id=" + tableName + ".id::text)";
                long count = countHotRows(related.filter(), parentTableOnly, excludeTombstoned);
                return filter.getLimit() == Long.MAX_VALUE ? count : Math.min(count, filter.getLimit());
            }
            try (Stream<Map.Entry<BigId, IObsData>> stream = selectEntriesFallback.apply(filter)) {
                return stream.count();
            }
        }
        if (isUnfiltered(filter))
            return getNumRecords(selectAllFilterSupplier);
        ObsFilter unbounded = ObsFilter.Builder.from(filter).withLimit(Long.MAX_VALUE).build();
        if (supportsDirectTieredCount(unbounded)) {
            boolean hasVisibleCold = archiveCatalog.hasQueryVisibleGenerations();
            boolean hasMutations = archiveCatalog.hasObservationMutations();
            long count = countDirectTiered(unbounded, hasVisibleCold, hasMutations);
            return filter.getLimit() == Long.MAX_VALUE ? count : Math.min(count, filter.getLimit());
        }
        try (Stream<Map.Entry<BigId, IObsData>> stream = selectEntriesFallback.apply(filter)) {
            return stream.count();
        }
    }

    static boolean supportsDirectTieredCount(ObsFilter filter) {
        return filter.getValuePredicate() == null &&
                filter.getPhenomenonLocation() == null &&
                filter.getLimit() == Long.MAX_VALUE &&
                (filter.getPhenomenonTime() == null ||
                        (!filter.getPhenomenonTime().isLatestTime() && !filter.getPhenomenonTime().isCurrentTime())) &&
                (filter.getResultTime() == null ||
                        (!filter.getResultTime().isLatestTime() && !filter.getResultTime().isCurrentTime()));
    }

    private long countDirectTiered(ObsFilter unbounded, boolean hasVisibleCold, boolean hasMutations) {
        TieredQuerySupport.ResolvedRelatedFilter related = querySupport.resolveRelatedFilter(unbounded);
        if (!related.matches())
            return 0L;
        ObsFilter resolvedFilter = related.filter();
        Set<Long> dataStreams = related.dataStreams();
        Set<Long> fois = related.fois();
        if (hasMutations)
            hasMutations = archiveCatalog.countObservationMutationBreakdownCached(dataStreams).total() > 0L;
        boolean parentTableOnly = querySupport.isAllMutableOnlyDataStreams(dataStreams);
        ImmutableObservationStageManager immutableStage = immutableStageSupplier.get();

        if (!hasVisibleCold && !hasMutations) {
            if (parentTableOnly && immutableStage != null &&
                    immutableStage.supportsFastMutableStreamCount(resolvedFilter, dataStreams, fois)) {
                return immutableStage.countMutableStreamObservations(resolvedFilter, dataStreams);
            }
            return countHotRows(resolvedFilter, parentTableOnly, null);
        }

        long hotUnownedCount;
        if (!hasMutations && parentTableOnly && immutableStage != null &&
                immutableStage.supportsFastMutableStreamCount(resolvedFilter, dataStreams, fois)) {
            hotUnownedCount = immutableStage.countMutableStreamObservations(resolvedFilter, dataStreams);
        } else {
            hotUnownedCount = countHotRows(
                    resolvedFilter,
                    parentTableOnly,
                    buildUnownedHotCountPredicate(parentTableOnly, hasMutations));
        }

        long coldUnmutatedCount = 0L;
        if (hasVisibleCold && !parentTableOnly) {
            TieredQuerySupport.ArchiveBounds bounds = TieredQuerySupport.archiveBounds(resolvedFilter);
            Instant minResultTime = TieredQuerySupport.minResultTimeBound(resolvedFilter);
            Instant maxResultTime = TieredQuerySupport.maxResultTimeBound(resolvedFilter);
            Long oneId = resolvedFilter.getInternalIDs() != null && resolvedFilter.getInternalIDs().size() == 1
                    ? resolvedFilter.getInternalIDs().first().getIdAsLong() : null;
            Long minId = resolvedFilter.getInternalIDs() != null && resolvedFilter.getInternalIDs().size() > 1
                    ? resolvedFilter.getInternalIDs().first().getIdAsLong() : null;
            Long maxId = resolvedFilter.getInternalIDs() != null && resolvedFilter.getInternalIDs().size() > 1
                    ? resolvedFilter.getInternalIDs().last().getIdAsLong() : null;
            Set<String> allowedProfiles = querySupport.resolveAllowedProfilesForQuery(
                    dataStreams, resolvedFilter.getCQLFilter());
            List<ArchiveGeneration> candidates = querySupport.pruneAndBackfillLegacyResultTimeCandidates(
                    archiveCatalog.candidates(
                            bounds.start(), bounds.end(), oneId, minId, maxId,
                            dataStreams, minResultTime, maxResultTime, allowedProfiles),
                    minResultTime);
            if (!candidates.isEmpty()) {
                Map<UUID, Set<Long>> mutatedByGen = hasMutations
                        ? archiveCatalog.mutatedObservationIdsByGeneration(
                                candidates.stream().map(ArchiveGeneration::id).toList())
                        : Map.of();
                List<ArchiveGeneration> parquetCandidates = candidates;
                long summarizedColdCount = 0L;
                if (fois == null && oneId == null && minId == null && maxId == null &&
                        (resolvedFilter.getResultTime() == null || !resolvedFilter.getResultTime().isLatestTime())) {
                    JsonCqlEvaluator.SummaryCounterSpec summarySpec = JsonCqlEvaluator.summaryCounterSpec(
                            resolvedFilter.getCQLFilter()).orElse(null);
                    JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec =
                            JsonCqlEvaluator.timeContainedSummarySpec(resolvedFilter.getCQLFilter()).orElse(null);
                    if (summarySpec != null || timeContainedSpec != null) {
                        ArchiveCatalog.ColdSummaryPlan summaryPlan = archiveCatalog.summarizeColdCandidates(
                                candidates, resolvedFilter.getPhenomenonTime(),
                                resolvedFilter.getResultTime(),
                                dataStreams, mutatedByGen.keySet(), summarySpec, timeContainedSpec);
                        long mutatedSummaryMatches = summaryPlan.exactMutatedCandidates().isEmpty()
                                ? 0L
                                : countMutatedSummaryBaseMatches(
                                        summaryPlan.exactMutatedCandidates(),
                                        mutatedByGen,
                                        resolvedFilter,
                                        dataStreams,
                                        fois);
                        summarizedColdCount = Math.subtractExact(summaryPlan.summarizedCount(), mutatedSummaryMatches);
                        parquetCandidates = summaryPlan.remainingCandidates();
                    }
                } else if (fois != null && oneId == null && minId == null && maxId == null &&
                        resolvedFilter.getCQLFilter() != null &&
                        (resolvedFilter.getResultTime() == null || !resolvedFilter.getResultTime().isLatestTime())) {
                    String summaryExpr = JsonCqlEvaluator.summaryCounterExpression(
                            resolvedFilter.getCQLFilter()).orElse(null);
                    if (summaryExpr != null) {
                        parquetCandidates = archiveCatalog.pruneZeroMatchSummaryCandidates(
                                candidates, dataStreams, summaryExpr, null);
                    }
                }
                long scannedColdCount = 0L;
                if (!parquetCandidates.isEmpty()) {
                    if (resolvedFilter.getCQLFilter() == null) {
                        long rawCold = archiveReader.count(parquetCandidates, resolvedFilter, dataStreams, fois);
                        long mutatedMatchingCold = 0L;
                        if (!mutatedByGen.isEmpty() && rawCold > 0) {
                            List<ArchiveGeneration> mutatedGens = parquetCandidates.stream()
                                    .filter(generation -> mutatedByGen.containsKey(generation.id()))
                                    .toList();
                            if (!mutatedGens.isEmpty()) {
                                Set<Long> parquetMutatedIds = mutatedGens.stream()
                                        .flatMap(g -> mutatedByGen.getOrDefault(g.id(), Set.of()).stream())
                                        .collect(Collectors.toSet());
                                mutatedMatchingCold = archiveReader.countMatchingIds(
                                        mutatedGens, idScope, parquetMutatedIds, resolvedFilter, dataStreams, fois);
                            }
                        }
                        scannedColdCount = Math.subtractExact(rawCold, mutatedMatchingCold);
                    } else {
                        parquetCandidates = archiveCatalog.pruneOcrCandidates(
                                parquetCandidates, dataStreams, resolvedFilter.getCQLFilter());
                        Set<Long> countStreams = dataStreams;
                        if (!parquetCandidates.isEmpty()) {
                            ArchiveCatalog.SpatialPruneResult spatial =
                                    querySupport.pruneSpatialCandidatesAndStreams(
                                            parquetCandidates, countStreams, resolvedFilter);
                            parquetCandidates = spatial.generations();
                            countStreams = spatial.matchedDataStreams();
                        }
                        if (!parquetCandidates.isEmpty()) {
                            Set<Long> parquetMutatedIds = mutatedByGen.isEmpty()
                                    ? Set.of()
                                    : parquetCandidates.stream()
                                            .flatMap(g -> mutatedByGen.getOrDefault(g.id(), Set.of()).stream())
                                            .collect(Collectors.toSet());
                            Map<UUID, ParquetArchiveReader.GenerationSummary> summariesByGen =
                                    archiveCatalog.generationSummaries(
                                            parquetCandidates.stream().map(ArchiveGeneration::id).toList(),
                                            countStreams);
                            scannedColdCount = archiveReader.countCql(
                                    parquetCandidates, resolvedFilter, countStreams, fois,
                                    parquetMutatedIds, mutatedByGen, summariesByGen);
                        }
                    }
                }
                coldUnmutatedCount = Math.addExact(summarizedColdCount, scannedColdCount);
            }
        }

        long overlayCount = hasMutations
                ? archiveCatalog.countMatchingOverlays(resolvedFilter, dataStreams, fois)
                : 0L;
        long total = Math.addExact(Math.addExact(hotUnownedCount, coldUnmutatedCount), overlayCount);
        if (total < 0)
            throw new IllegalStateException("Negative tiered observation count");
        return total;
    }

    long countMutatedSummaryBaseMatches(
            List<ArchiveGeneration> exactMutatedCandidates,
            Map<UUID, Set<Long>> mutatedByGen,
            ObsFilter resolvedFilter,
            Set<Long> dataStreams,
            Set<Long> fois) {
        long total = 0L;
        for (Long matched : countMutatedSummaryBaseMatchesByGeneration(
                exactMutatedCandidates, mutatedByGen, resolvedFilter, dataStreams, fois).values()) {
            total = Math.addExact(total, matched);
        }
        return total;
    }

    Map<UUID, Long> countMutatedSummaryBaseMatchesByGeneration(
            List<ArchiveGeneration> exactMutatedCandidates,
            Map<UUID, Set<Long>> mutatedByGen,
            ObsFilter resolvedFilter,
            Set<Long> dataStreams,
            Set<Long> fois) {
        if (exactMutatedCandidates == null || exactMutatedCandidates.isEmpty())
            return Map.of();
        Set<Long> immutableStreams = dataStreams == null ? null : Set.copyOf(dataStreams);
        Filter cqlFilter = resolvedFilter.getCQLFilter();
        List<Filter> maskConjuncts = JsonCqlEvaluator.extractSummaryMaskConjuncts(cqlFilter, true);
        boolean canUseSummaryMask = maskConjuncts != null;
        Object filterCacheKey = canUseSummaryMask ? maskConjuncts : cqlFilter;
        Map<UUID, Long> byGeneration = new HashMap<>(exactMutatedCandidates.size());
        List<ArchiveGeneration> misses = new ArrayList<>();
        Map<UUID, MutatedGenSummaryCountKey> missKeys = new HashMap<>();
        Map<UUID, Set<Long>> missTargets = new HashMap<>();
        for (ArchiveGeneration generation : exactMutatedCandidates) {
            Set<Long> genMutated = mutatedByGen.get(generation.id());
            if (genMutated == null || genMutated.isEmpty())
                continue;
            Set<Long> immutableMutated = Set.copyOf(genMutated);
            MutatedGenSummaryCountKey key = new MutatedGenSummaryCountKey(
                    generation.id(), generation.sha256(), immutableMutated, immutableStreams, filterCacheKey);
            Long cached = mutatedGenSummaryCounts.getIfPresent(key);
            if (cached != null) {
                byGeneration.put(generation.id(), cached);
            } else {
                misses.add(generation);
                missKeys.put(generation.id(), key);
                missTargets.put(generation.id(), immutableMutated);
            }
        }
        if (misses.isEmpty())
            return byGeneration;

        List<ArchiveGeneration> parquetFallbackMisses = misses;
        Map<UUID, Set<Long>> parquetFallbackTargets = missTargets;

        if (canUseSummaryMask) {
            List<UUID> missGenIds = misses.stream().map(ArchiveGeneration::id).toList();
            Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> persisted =
                    summaryBackend.loadMutatedBaseSummariesByGeneration(missGenIds);
            List<ArchiveGeneration> unbackedGens = new ArrayList<>();
            Map<UUID, Set<Long>> missingMaskIdsByGen = new HashMap<>();

            boolean needV2Mask = JsonCqlEvaluator.requiresSummaryMaskV2(maskConjuncts);
            for (ArchiveGeneration generation : misses) {
                Set<Long> genMutated = missTargets.get(generation.id());
                Map<Long, ArchiveCatalog.MutatedBaseSummaryRow> rowsById = persisted.get(generation.id());
                boolean allReady = rowsById != null;
                Set<Long> missingIds = null;
                if (rowsById == null) {
                    missingIds = new HashSet<>(genMutated);
                } else {
                    for (Long obsId : genMutated) {
                        ArchiveCatalog.MutatedBaseSummaryRow row = rowsById.get(obsId);
                        if (row == null || row.summaryMask() == null || row.dataStreamId() == null ||
                                !generation.sha256().equals(row.generationSha256()) ||
                                (needV2Mask && (row.summaryMask() & JsonCqlEvaluator.BIT_MASK_V2) == 0)) {
                            allReady = false;
                            if (missingIds == null)
                                missingIds = new HashSet<>();
                            missingIds.add(obsId);
                        }
                    }
                }
                if (allReady) {
                    long matched = countMatchingPersistedBaseMasks(
                            genMutated, rowsById, dataStreams, fois, maskConjuncts);
                    mutatedGenSummaryCounts.put(missKeys.get(generation.id()), matched);
                    byGeneration.put(generation.id(), matched);
                } else {
                    unbackedGens.add(generation);
                    missingMaskIdsByGen.put(generation.id(), missingIds);
                }
            }

            if (unbackedGens.isEmpty())
                return byGeneration;

            summaryBackend.backfillBaseSummariesFromParquet(unbackedGens, missingMaskIdsByGen);
            Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> refreshed =
                    summaryBackend.loadMutatedBaseSummariesByGeneration(
                            unbackedGens.stream().map(ArchiveGeneration::id).toList());
            List<ArchiveGeneration> stillMissing = new ArrayList<>();
            Map<UUID, Set<Long>> stillMissingTargets = new HashMap<>();
            for (ArchiveGeneration generation : unbackedGens) {
                Set<Long> genMutated = missTargets.get(generation.id());
                Map<Long, ArchiveCatalog.MutatedBaseSummaryRow> rowsById = refreshed.get(generation.id());
                boolean allReady = rowsById != null && genMutated.stream().allMatch(obsId -> {
                    ArchiveCatalog.MutatedBaseSummaryRow row = rowsById.get(obsId);
                    return row != null && row.summaryMask() != null && row.dataStreamId() != null &&
                            generation.sha256().equals(row.generationSha256()) &&
                            (!needV2Mask || (row.summaryMask() & JsonCqlEvaluator.BIT_MASK_V2) != 0);
                });
                if (allReady) {
                    long matched = countMatchingPersistedBaseMasks(
                            genMutated, rowsById, dataStreams, fois, maskConjuncts);
                    mutatedGenSummaryCounts.put(missKeys.get(generation.id()), matched);
                    byGeneration.put(generation.id(), matched);
                } else {
                    // An overlay/tombstone referencing a non-existent base ID in the generation
                    // evaluates to 0 base matches; verify via targeted Parquet count once and cache.
                    stillMissing.add(generation);
                    stillMissingTargets.put(generation.id(), genMutated);
                }
            }
            parquetFallbackMisses = stillMissing;
            parquetFallbackTargets = stillMissingTargets;
        }

        if (!parquetFallbackMisses.isEmpty()) {
            Map<UUID, Long> computed = summaryBackend.countMatchingIdsCqlByGeneration(
                    parquetFallbackMisses, parquetFallbackTargets, resolvedFilter, dataStreams, fois);
            for (ArchiveGeneration generation : parquetFallbackMisses) {
                long matched = computed.getOrDefault(generation.id(), 0L);
                mutatedGenSummaryCounts.put(missKeys.get(generation.id()), matched);
                byGeneration.put(generation.id(), matched);
            }
        }
        return byGeneration;
    }

    static long countMatchingPersistedBaseMasks(
            Set<Long> genMutated,
            Map<Long, ArchiveCatalog.MutatedBaseSummaryRow> rowsById,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois,
            List<Filter> maskConjuncts) {
        long matched = 0L;
        for (Long obsId : genMutated) {
            ArchiveCatalog.MutatedBaseSummaryRow row = rowsById.get(obsId);
            if (row == null || row.summaryMask() == null || row.dataStreamId() == null)
                continue;
            if (allowedDataStreams != null && !allowedDataStreams.contains(row.dataStreamId()))
                continue;
            if (allowedFois != null) {
                long foiKey = row.foiId() == null ? 0L : row.foiId();
                if (!allowedFois.contains(foiKey))
                    continue;
            }
            if (JsonCqlEvaluator.tryEvaluateSummaryMaskConjuncts(maskConjuncts, row.summaryMask()).orElse(false)) {
                matched = Math.addExact(matched, 1L);
            }
        }
        return matched;
    }

    private void backfillBaseSummariesFromParquet(
            List<ArchiveGeneration> generations,
            Map<UUID, Set<Long>> missingIdsByGen) {
        if (generations == null || generations.isEmpty())
            return;
        final int batchSize = 32;
        for (int start = 0; start < generations.size(); start += batchSize) {
            if (storeClosed.get())
                return;
            List<ArchiveGeneration> batch = generations.subList(start, Math.min(generations.size(), start + batchSize));
            List<BigId> batchBigIds = batch.stream()
                    .flatMap(g -> missingIdsByGen.getOrDefault(g.id(), Set.of()).stream())
                    .distinct()
                    .sorted()
                    .map(id -> BigId.fromLong(idScope, id))
                    .toList();
            if (batchBigIds.isEmpty())
                continue;
            ObsFilter idFilter = new ObsFilter.Builder().withInternalIDs(batchBigIds).build();
            List<ParquetArchiveReader.ArchivedRow> loaded =
                    archiveReader.read(batch, idFilter, null, null, Long.MAX_VALUE);
            if (loaded.isEmpty())
                continue;
            List<ArchiveCatalog.MutatedBaseSummaryRow> toPersist = new ArrayList<>(loaded.size());
            for (ParquetArchiveReader.ArchivedRow row : loaded) {
                Set<Long> expectedForGen = missingIdsByGen.get(row.generation().id());
                if (expectedForGen == null || !expectedForGen.contains(row.observation().id()))
                    continue;
                int mask = JsonCqlEvaluator.computeSummaryMask(row.observation().resultJson());
                toPersist.add(new ArchiveCatalog.MutatedBaseSummaryRow(
                        row.generation().id(),
                        row.observation().id(),
                        row.generation().sha256(),
                        row.observation().dataStreamId(),
                        row.observation().foiId(),
                        mask));
            }
            if (!toPersist.isEmpty()) {
                archiveCatalog.backfillMutatedBaseSummaries(toPersist);
            }
        }
    }

    private void runBackgroundBaseSummaryBackfill() {
        long totalSqlUpgradeGens = 0L;
        long totalGenSummaryGens = 0L;
        long totalExtendedGens = 0L;
        long totalRows = 0L;
        long totalGens = 0L;
        try {
            if (archiveConfig.rootDirectory != null && !archiveConfig.rootDirectory.isBlank()) {
                Path archiveRoot = Path.of(archiveConfig.rootDirectory);
                while (!storeClosed.get() && !Thread.currentThread().isInterrupted()) {
                    int sqlBatch = archiveCatalog.backfillPendingSchemaUpgradeColumnsBatch(128);
                    if (sqlBatch <= 0) {
                        schemaUpgradeSqlBackfillComplete = true;
                        break;
                    }
                    totalSqlUpgradeGens += sqlBatch;
                }
                if (totalSqlUpgradeGens > 0L) {
                    LOG.info("Completed incremental SQL upgrade backfill on oscar_archive_schema across {} archive generation(s)",
                            totalSqlUpgradeGens);
                }
                while (!storeClosed.get() && !Thread.currentThread().isInterrupted()) {
                    int summaryBatch = archiveCatalog.backfillGenerationSummariesBatch(archiveRoot, 64);
                    if (summaryBatch <= 0) {
                        generationSummaryBackfillComplete = true;
                        break;
                    }
                    totalGenSummaryGens += summaryBatch;
                }
                if (totalGenSummaryGens > 0L) {
                    LOG.info("Backfilled archive generation summaries across {} archive generation(s)",
                            totalGenSummaryGens);
                }
                int consecutiveBusyRetries = 0;
                final int maxBusyRetries = 120;
                while (!storeClosed.get() && !Thread.currentThread().isInterrupted()) {
                    int batch = archiveCatalog.backfillExtendedSummaryCountersBatch(archiveRoot, 64);
                    if (batch < 0) {
                        // DuckDB background slot transiently held (e.g., startup StatisticsOutput scan);
                        // back off and retry instead of abandoning pre-upgrade backfill prematurely.
                        if (++consecutiveBusyRetries > maxBusyRetries) {
                            LOG.warn("Deferring remaining extended summary backfill after {} busy retries (will resume on lifecycle tick)",
                                    maxBusyRetries);
                            break;
                        }
                        try {
                            Thread.sleep(5_000L);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                        continue;
                    }
                    consecutiveBusyRetries = 0;
                    if (batch == 0) {
                        extendedSummaryBackfillComplete = true;
                        break;
                    }
                    totalExtendedGens += batch;
                }
                if (totalExtendedGens > 0L) {
                    LOG.info("Backfilled extended fault/alarm-category summary counters across {} archive generation(s)",
                            totalExtendedGens);
                }
            }
            while (!storeClosed.get() && !Thread.currentThread().isInterrupted()) {
                LinkedHashMap<ArchiveGeneration, Set<Long>> missing =
                        archiveCatalog.findMutatedGenerationsMissingBaseSummary(16);
                if (missing.isEmpty())
                    break;
                List<ArchiveGeneration> gens = new ArrayList<>(missing.keySet());
                Map<UUID, Set<Long>> idsByGen = new HashMap<>(gens.size());
                long expectedBatchRows = 0L;
                for (Map.Entry<ArchiveGeneration, Set<Long>> entry : missing.entrySet()) {
                    idsByGen.put(entry.getKey().id(), entry.getValue());
                    expectedBatchRows += entry.getValue().size();
                }
                backfillBaseSummariesFromParquet(gens, idsByGen);
                LinkedHashMap<ArchiveGeneration, Set<Long>> checkAfter =
                        archiveCatalog.findMutatedGenerationsMissingBaseSummary(1);
                totalGens += gens.size();
                totalRows += expectedBatchRows;
                if (!checkAfter.isEmpty() && checkAfter.keySet().iterator().next().id().equals(gens.get(0).id())) {
                    // Prevent spinning if a synthetic test generation lacks the referenced base ID in Parquet.
                    break;
                }
            }
            if (totalRows > 0L) {
                LOG.info("Backfilled {} mutated cold base summary bitmask(s) across {} archive generation(s)",
                        totalRows, totalGens);
            }
        } catch (Exception e) {
            if (!storeClosed.get()) {
                LOG.debug("Deferred background cold base summary backfill", e);
            }
        }
    }

    String buildUnownedHotCountPredicate(boolean parentTableOnly, boolean hasMutations) {
        return buildUnownedHotCountPredicate(
                tableName, idScope, immutableStageSupplier.get() != null, parentTableOnly, hasMutations);
    }

    static String buildUnownedHotCountPredicate(
            String tableName, int idScope, boolean hasImmutableStage,
            boolean parentTableOnly, boolean hasMutations) {
        String escapedTbl = tableName.replace("'", "''");
        StringBuilder clause = new StringBuilder("(")
                .append(tableName).append(".archivegenerationid IS NULL OR NOT EXISTS (" +
                        "SELECT 1 FROM oscar_archive_generation g WHERE g.id=")
                .append(tableName).append(".archivegenerationid AND g.store_key='")
                .append(escapedTbl).append("' AND g.id_scope=").append(idScope)
                .append(" AND g.state IN ('ACTIVE','SEALED')))");
        if (hasImmutableStage && !parentTableOnly) {
            clause.append(" AND NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner " +
                            "JOIN oscar_archive_generation g ON g.id=owner.generation_id " +
                            "WHERE owner.store_key='").append(escapedTbl)
                    .append("' AND owner.id_scope=").append(idScope)
                    .append(" AND owner.observation_id=").append(tableName).append(".id " +
                            "AND g.store_key=owner.store_key AND g.id_scope=owner.id_scope " +
                            "AND g.state IN ('ACTIVE','SEALED'))");
        }
        if (hasMutations) {
            clause.append(" AND NOT EXISTS (SELECT 1 FROM oscar_obs_overlay overlay_row " +
                            "JOIN oscar_archive_generation g ON g.id=overlay_row.generation_id " +
                            "WHERE overlay_row.observation_id=").append(tableName).append(".id " +
                            "AND overlay_row.store_key='").append(escapedTbl)
                    .append("' AND overlay_row.id_scope=").append(idScope)
                    .append(" AND g.store_key=overlay_row.store_key AND g.id_scope=overlay_row.id_scope " +
                            "AND g.state IN ('ACTIVE','SEALED')) " +
                            "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                            "WHERE tombstone.subject_type='OBSERVATION' " +
                            "AND tombstone.store_key='").append(escapedTbl)
                    .append("' AND tombstone.id_scope=").append(idScope)
                    .append(" AND tombstone.subject_id=").append(tableName).append(".id::text " +
                            "AND tombstone.generation_id IS NOT NULL " +
                            "AND EXISTS (SELECT 1 FROM oscar_archive_generation g " +
                            "WHERE g.id=tombstone.generation_id AND g.store_key=tombstone.store_key " +
                            "AND g.id_scope=tombstone.id_scope AND g.state IN ('ACTIVE','SEALED')))");
        }
        return clause.toString();
    }

    String buildUnmutatedHotCandidatePredicate(String alias) {
        return buildUnmutatedHotCandidatePredicate(tableName, idScope, alias);
    }

    static String buildUnmutatedHotCandidatePredicate(String tableName, int idScope, String alias) {
        String escapedTbl = tableName.replace("'", "''");
        return "NOT EXISTS (SELECT 1 FROM oscar_obs_overlay overlay_row " +
                "JOIN oscar_archive_generation g ON g.id=overlay_row.generation_id " +
                "WHERE overlay_row.observation_id=" + alias + ".id " +
                "AND overlay_row.store_key='" + escapedTbl + "' " +
                "AND overlay_row.id_scope=" + idScope +
                " AND g.store_key=overlay_row.store_key AND g.id_scope=overlay_row.id_scope " +
                "AND g.state IN ('ACTIVE','SEALED')) " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                "WHERE tombstone.subject_type='OBSERVATION' " +
                "AND tombstone.store_key='" + escapedTbl + "' " +
                "AND tombstone.id_scope=" + idScope +
                " AND tombstone.subject_id=" + alias + ".id::text " +
                "AND tombstone.generation_id IS NOT NULL " +
                "AND EXISTS (SELECT 1 FROM oscar_archive_generation g " +
                "WHERE g.id=tombstone.generation_id AND g.store_key=tombstone.store_key " +
                "AND g.id_scope=tombstone.id_scope AND g.state IN ('ACTIVE','SEALED')))";
    }

    String buildUntombstonedHotCandidatePredicate(String alias) {
        return buildUntombstonedHotCandidatePredicate(tableName, idScope, alias);
    }

    static String buildUntombstonedHotCandidatePredicate(String tableName, int idScope, String alias) {
        String escapedTbl = tableName.replace("'", "''");
        return "NOT EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                "WHERE tombstone.subject_type='OBSERVATION' " +
                "AND tombstone.store_key='" + escapedTbl + "' " +
                "AND tombstone.id_scope=" + idScope +
                " AND tombstone.subject_id=" + alias + ".id::text)";
    }

    long countHotRows(ObsFilter filter, boolean parentTableOnly, String extraWhereClause) {
        ParameterizedQuery query = queryBuilder.createParameterizedSelectEntriesCountQuery(
                filter, parentTableOnly, extraWhereClause);
        try (Connection connection = connectionProvider.get()) {
            connection.setReadOnly(true);
            try (PreparedStatement statement = connection.prepareStatement(query.sql())) {
                query.bind(statement);
                try (ResultSet resultSet = statement.executeQuery()) {
                    return resultSet.next() ? resultSet.getLong(1) : 0L;
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("Cannot count hot observations", e);
        }
    }

    static boolean isUnfiltered(ObsFilter filter) {
        return filter.getInternalIDs() == null && filter.getPhenomenonTime() == null &&
                filter.getResultTime() == null && filter.getPhenomenonLocation() == null &&
                filter.getDataStreamFilter() == null && filter.getFoiFilter() == null &&
                filter.getValuePredicate() == null && filter.getCQLFilter() == null &&
                filter.getLimit() == Long.MAX_VALUE;
    }

    long getNumRecords(Supplier<ObsFilter> selectAllFilterSupplier) {
        if (!archiveConfig.enabled)
            return countMatchingEntries(selectAllFilterSupplier.get(), selectAllFilterSupplier);
        return archiveCatalog.countTieredRecords(tableName);
    }
}
