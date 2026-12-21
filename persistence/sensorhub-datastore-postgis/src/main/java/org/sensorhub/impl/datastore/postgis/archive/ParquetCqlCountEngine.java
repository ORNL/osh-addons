package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.BoundType;
import org.geotools.api.filter.Filter;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.GenerationSummary;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.PinnedGenerations;
import org.sensorhub.impl.datastore.postgis.archive.ParquetDuckDbQueryBuilder.ParquetQueryPlan;
import org.sensorhub.impl.datastore.postgis.archive.ParquetObjectAuthorizer.AuthorizedObjects;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Bounded per-generation CQL count cache, zero-match summary pruning, exact
 * DuckDB aggregate pushdown with recursive OOM half-splitting, and targeted ID
 * CQL delta counting for {@link ParquetArchiveReader}.
 */
final class ParquetCqlCountEngine {
    private static final int MAX_CQL_COUNT_CACHE_ENTRIES = 65_536;

    record CqlGenerationCountKey(
            String sha256,
            String streamsKey,
            String foisKey,
            String cqlKey,
            boolean nonNullPhenomenonRequired,
            boolean nonNullResultTimeRequired,
            String excludedIdsDigest) {}

    private final TieredArchiveConfig config;
    private final ParquetObjectAuthorizer authorizer;
    private final Function<Collection<ArchiveGeneration>, PinnedGenerations> pinner;
    private final IntConsumer batchFileCountRecorder;
    private final Cache<CqlGenerationCountKey, Long> cqlGenerationCounts = CacheBuilder.newBuilder()
            .maximumSize(MAX_CQL_COUNT_CACHE_ENTRIES)
            .build();
    private final AtomicLong cqlCountDuckDbSessionOpens = new AtomicLong();
    private final AtomicLong cqlCountCacheHits = new AtomicLong();
    private final AtomicLong cqlCountBaseReuseHits = new AtomicLong();
    private final AtomicLong cqlCountZeroMatchPrunedGenerations = new AtomicLong();
    private final AtomicLong cqlCountScannedGenerations = new AtomicLong();

    ParquetCqlCountEngine(
            TieredArchiveConfig config,
            ParquetObjectAuthorizer authorizer,
            Function<Collection<ArchiveGeneration>, PinnedGenerations> pinner,
            IntConsumer batchFileCountRecorder) {
        this.config = config;
        this.authorizer = authorizer;
        this.pinner = pinner;
        this.batchFileCountRecorder = batchFileCountRecorder;
    }

    boolean isCachedZeroMatch(CqlGenerationCountKey key) {
        return Long.valueOf(0L).equals(cqlGenerationCounts.getIfPresent(key));
    }

    void cacheZeroMatch(CqlGenerationCountKey key) {
        cqlGenerationCounts.put(key, 0L);
    }

    long cqlCountDuckDbSessionOpensForTesting() {
        return cqlCountDuckDbSessionOpens.get();
    }

    long cqlCountCacheHitsForTesting() {
        return cqlCountCacheHits.get();
    }

    long cqlCountBaseReuseHitsForTesting() {
        return cqlCountBaseReuseHits.get();
    }

    long cqlCountZeroMatchPrunedGenerationsForTesting() {
        return cqlCountZeroMatchPrunedGenerations.get();
    }

    long cqlCountScannedGenerationsForTesting() {
        return cqlCountScannedGenerations.get();
    }

    long countCql(List<ArchiveGeneration> generations, ObsFilter filter,
                  Set<Long> allowedDataStreams, Set<Long> allowedFois,
                  Set<Long> excludedIds,
                  Map<UUID, Set<Long>> excludedIdsByGeneration,
                  Map<UUID, GenerationSummary> summariesByGeneration) {
        if (filter.getValuePredicate() != null || filter.getPhenomenonLocation() != null)
            throw new IllegalArgumentException("Value and spatial predicates require full observation decoding");
        if ((filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) ||
                (filter.getResultTime() != null && filter.getResultTime().isLatestTime()))
            throw new IllegalArgumentException("Latest selection requires per-stream reduction");
        if (generations.isEmpty() ||
                (allowedDataStreams != null && allowedDataStreams.isEmpty()) ||
                (allowedFois != null && allowedFois.isEmpty()))
            return 0;

        try (PinnedGenerations ignored = pinner.apply(generations)) {
            Set<Long> exclusions;
            if (excludedIds != null && !excludedIds.isEmpty()) {
                exclusions = excludedIds;
            } else if (excludedIdsByGeneration != null && !excludedIdsByGeneration.isEmpty()) {
                exclusions = generations.stream()
                        .flatMap(g -> excludedIdsByGeneration.getOrDefault(g.id(), Set.of()).stream())
                        .collect(Collectors.toSet());
            } else {
                exclusions = Set.of();
            }
            if (filter.getLimit() == Long.MAX_VALUE) {
                return countCqlUnboundedWithCache(
                        generations, filter, allowedDataStreams, allowedFois,
                        exclusions, excludedIdsByGeneration, summariesByGeneration);
            }

            NavigableSet<Long> allSortedExclusions = exclusions.isEmpty()
                    ? Collections.emptyNavigableSet()
                    : new TreeSet<>(exclusions);

            int remainingCandidateCount = 0;
            for (ArchiveGeneration gen : generations) {
                if (!isGuaranteedZeroMatch(gen, filter.getCQLFilter(), summariesByGeneration)) {
                    remainingCandidateCount++;
                }
            }
            String countOperation = ParquetClusterPlanner.cqlCountOperationName(remainingCandidateCount);

            long total = 0;
            DuckDbResourcePolicy.Session duckSession = null;
            try {
                for (List<ArchiveGeneration> batch : ParquetClusterPlanner.partitionAndBatchForCountCql(generations, filter)) {
                    ParquetDuckDbQueryBuilder.throwIfInterruptedOrCancelled();
                    AuthorizedObjects objects = authorizer.authorize(batch);
                    if (objects.byFilename().isEmpty())
                        continue;
                    Map<String, ArchiveGeneration> unprunedMap = new LinkedHashMap<>(objects.byFilename().size() * 2);
                    for (Map.Entry<String, ArchiveGeneration> entry : objects.byFilename().entrySet()) {
                        ArchiveGeneration gen = entry.getValue();
                        if (isGuaranteedZeroMatch(gen, filter.getCQLFilter(), summariesByGeneration)) {
                            cqlCountZeroMatchPrunedGenerations.incrementAndGet();
                            continue;
                        }
                        unprunedMap.put(entry.getKey(), gen);
                    }
                    if (unprunedMap.isEmpty())
                        continue;
                    AuthorizedObjects activeBatch = unprunedMap.size() == objects.byFilename().size()
                            ? objects
                            : new AuthorizedObjects(unprunedMap, objects.stampsByGenId());
                    JsonCqlEvaluator.ProjectedColumnMode batchMode =
                            ParquetClusterPlanner.resolveProjectedColumnMode(unprunedMap.values());
                    JsonCqlEvaluator.ExactDuckDbPredicate exactPredicate = filter.getCQLFilter() != null
                            ? JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                                    filter.getCQLFilter(), "result_json", batchMode).orElse(null)
                            : null;
                    AuthorizedObjects preStaged = null;
                    if (authorizer.shouldProactivelyStageIntoLocalCache(activeBatch)) {
                        if (duckSession != null && !authorizer.allCachedInLocalCache(activeBatch)) {
                            duckSession.close();
                            duckSession = null;
                        }
                        preStaged = authorizer.stageAuthorizedObjectsLocally(activeBatch, null);
                    }
                    try {
                        if (duckSession == null) {
                            duckSession = DuckDbResourcePolicy.open(config, countOperation);
                            cqlCountDuckDbSessionOpens.incrementAndGet();
                        }
                        cqlCountScannedGenerations.addAndGet(unprunedMap.size());
                        List<Long> batchSortedExclusions = resolveBatchSortedExclusions(
                                unprunedMap.values(), allSortedExclusions, excludedIdsByGeneration);
                        total = Math.addExact(total, countCqlAuthorizedBatch(
                                duckSession, preStaged != null ? preStaged : activeBatch, preStaged != null,
                                unprunedMap.size(), filter,
                                allowedDataStreams, allowedFois, exclusions, batchSortedExclusions,
                                exactPredicate, null, null));
                    } finally {
                        if (preStaged != null)
                            ParquetObjectAuthorizer.cleanupStagedBatchObjects(preStaged);
                    }
                    if (total >= filter.getLimit()) {
                        duckSession.close();
                        duckSession = null;
                        return filter.getLimit();
                    }
                    if (duckSession.shouldYield()) {
                        duckSession.close();
                        duckSession = null;
                    }
                }
                if (duckSession != null) {
                    duckSession.close();
                    duckSession = null;
                }
                return total;
            } catch (IllegalStateException | IllegalArgumentException e) {
                ParquetDuckDbQueryBuilder.closeAndSuppress(duckSession, e);
                throw e;
            } catch (Exception e) {
                ParquetDuckDbQueryBuilder.closeAndSuppress(duckSession, e);
                throw new IllegalStateException("Cannot count CQL matches from " + generations.size() +
                        " archive generation(s)", e);
            } catch (Error err) {
                ParquetDuckDbQueryBuilder.closeAndSuppress(duckSession, err);
                throw err;
            }
        }
    }

    private long countCqlUnboundedWithCache(
            List<ArchiveGeneration> generations,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois,
            Set<Long> exclusions,
            Map<UUID, Set<Long>> excludedIdsByGeneration,
            Map<UUID, GenerationSummary> summariesByGeneration) {
        ParquetDuckDbQueryBuilder.throwIfInterruptedOrCancelled();
        AuthorizedObjects allAuthorized = authorizer.authorize(generations);
        if (allAuthorized.byFilename().isEmpty())
            return 0;

        boolean cacheAllowed = !authorizer.hasDirectReadFaultInjector() &&
                (filter.getInternalIDs() == null || filter.getInternalIDs().isEmpty());
        String cqlKey = cacheAllowed
                ? JsonCqlEvaluator.canonicalCacheKey(filter.getCQLFilter()).orElse(null)
                : null;
        if (cqlKey == null)
            cacheAllowed = false;

        String streamsKey = cacheAllowed ? canonicalIdSetKey(allowedDataStreams) : null;
        String foisKey = cacheAllowed ? canonicalIdSetKey(allowedFois) : null;
        boolean nonNullPhenomenonRequired = filter.getPhenomenonTime() != null;
        boolean nonNullResultTimeRequired = filter.getResultTime() != null;
        NavigableSet<Long> excludedNav = cacheAllowed && excludedIdsByGeneration == null && !exclusions.isEmpty()
                ? new TreeSet<>(exclusions)
                : null;

        Map<UUID, String> filenameByGenId = new HashMap<>(allAuthorized.byFilename().size() * 2);
        for (Map.Entry<String, ArchiveGeneration> entry : allAuthorized.byFilename().entrySet()) {
            filenameByGenId.put(entry.getValue().id(), entry.getKey());
        }

        long total = 0;
        List<ArchiveGeneration> uncached = new ArrayList<>(generations.size());
        Map<UUID, CqlGenerationCountKey> cacheKeyByGenId = cacheAllowed ? new HashMap<>() : Map.of();
        Map<UUID, CqlGenerationCountKey> baseCacheKeyByGenId = cacheAllowed ? new HashMap<>() : Map.of();
        List<ArchiveGeneration> baseReuseGenerations = new ArrayList<>();
        Map<UUID, Long> baseReuseBaseCounts = new HashMap<>();
        Map<UUID, Set<Long>> baseReuseExcludedIds = new HashMap<>();
        Map<UUID, CqlGenerationCountKey> baseReuseExactKeys = new HashMap<>();

        for (ArchiveGeneration generation : generations) {
            if (!filenameByGenId.containsKey(generation.id()))
                continue;
            if (cacheAllowed && isEligibleForCqlCountCache(generation, filter)) {
                CqlGenerationCountKey baseKey = new CqlGenerationCountKey(
                        generation.sha256(), streamsKey, foisKey, cqlKey,
                        nonNullPhenomenonRequired, nonNullResultTimeRequired, "");
                Set<Long> genExcludedIds = resolveGenerationExcludedIds(
                        generation, excludedIdsByGeneration, excludedNav);
                if (genExcludedIds.isEmpty()) {
                    Long cached = cqlGenerationCounts.getIfPresent(baseKey);
                    if (cached != null) {
                        cqlCountCacheHits.incrementAndGet();
                        total = Math.addExact(total, cached);
                        continue;
                    }
                    if (isGuaranteedZeroMatch(generation, filter.getCQLFilter(), summariesByGeneration)) {
                        cqlCountZeroMatchPrunedGenerations.incrementAndGet();
                        cqlGenerationCounts.put(baseKey, 0L);
                        continue;
                    }
                    cacheKeyByGenId.put(generation.id(), baseKey);
                    baseCacheKeyByGenId.put(generation.id(), baseKey);
                    uncached.add(generation);
                    continue;
                }
                String excludedIdsDigest = computeExcludedIdsDigest(genExcludedIds);
                CqlGenerationCountKey exactKey = new CqlGenerationCountKey(
                        generation.sha256(), streamsKey, foisKey, cqlKey,
                        nonNullPhenomenonRequired, nonNullResultTimeRequired, excludedIdsDigest);
                Long exactCached = cqlGenerationCounts.getIfPresent(exactKey);
                if (exactCached != null) {
                    cqlCountCacheHits.incrementAndGet();
                    total = Math.addExact(total, exactCached);
                    continue;
                }
                if (isGuaranteedZeroMatch(generation, filter.getCQLFilter(), summariesByGeneration)) {
                    cqlCountZeroMatchPrunedGenerations.incrementAndGet();
                    cqlGenerationCounts.put(baseKey, 0L);
                    cqlGenerationCounts.put(exactKey, 0L);
                    continue;
                }
                Long baseCached = cqlGenerationCounts.getIfPresent(baseKey);
                if (baseCached != null) {
                    if (baseCached <= 0L) {
                        cqlGenerationCounts.put(exactKey, 0L);
                        cqlCountCacheHits.incrementAndGet();
                        cqlCountBaseReuseHits.incrementAndGet();
                        continue;
                    }
                    long sparseLimit = Math.max(2_000L, generation.rowCount() / 2L);
                    if (genExcludedIds.size() <= sparseLimit) {
                        baseReuseGenerations.add(generation);
                        baseReuseBaseCounts.put(generation.id(), baseCached);
                        baseReuseExcludedIds.put(generation.id(), genExcludedIds);
                        baseReuseExactKeys.put(generation.id(), exactKey);
                        continue;
                    }
                }
                cacheKeyByGenId.put(generation.id(), exactKey);
                baseCacheKeyByGenId.put(generation.id(), baseKey);
                uncached.add(generation);
                continue;
            }
            if (isGuaranteedZeroMatch(generation, filter.getCQLFilter(), summariesByGeneration)) {
                cqlCountZeroMatchPrunedGenerations.incrementAndGet();
                continue;
            }
            uncached.add(generation);
        }

        if (!baseReuseGenerations.isEmpty()) {
            Map<UUID, Long> deltaByGen = countMatchingIdsCqlByGeneration(
                    baseReuseGenerations, baseReuseExcludedIds, filter, allowedDataStreams, allowedFois);
            for (ArchiveGeneration generation : baseReuseGenerations) {
                long baseCount = baseReuseBaseCounts.get(generation.id());
                long excludedMatches = deltaByGen.getOrDefault(generation.id(), 0L);
                long net = Math.max(0L, Math.subtractExact(baseCount, excludedMatches));
                cqlGenerationCounts.put(baseReuseExactKeys.get(generation.id()), net);
                cqlCountCacheHits.incrementAndGet();
                cqlCountBaseReuseHits.incrementAndGet();
                total = Math.addExact(total, net);
            }
        }

        if (uncached.isEmpty())
            return total;

        NavigableSet<Long> allSortedExclusions = excludedNav != null
                ? excludedNav
                : (exclusions.isEmpty() ? Collections.emptyNavigableSet() : new TreeSet<>(exclusions));

        String countOperation = ParquetClusterPlanner.cqlCountOperationName(uncached.size());
        DuckDbResourcePolicy.Session duckSession = null;
        try {
            for (List<ArchiveGeneration> batch : ParquetClusterPlanner.partitionAndBatchForCountCql(uncached, filter)) {
                ParquetDuckDbQueryBuilder.throwIfInterruptedOrCancelled();
                Map<String, ArchiveGeneration> batchMap = new LinkedHashMap<>(batch.size() * 2);
                for (ArchiveGeneration generation : batch) {
                    CqlGenerationCountKey key = cacheKeyByGenId.get(generation.id());
                    if (key != null) {
                        Long concurrentHit = cqlGenerationCounts.getIfPresent(key);
                        if (concurrentHit != null) {
                            cqlCountCacheHits.incrementAndGet();
                            total = Math.addExact(total, concurrentHit);
                            continue;
                        }
                    }
                    String filename = filenameByGenId.get(generation.id());
                    if (filename != null)
                        batchMap.put(filename, generation);
                }
                if (batchMap.isEmpty())
                    continue;
                AuthorizedObjects batchObjects = new AuthorizedObjects(batchMap, allAuthorized.stampsByGenId());
                AuthorizedObjects preStaged = null;
                if (authorizer.shouldProactivelyStageIntoLocalCache(batchObjects)) {
                    if (duckSession != null && !authorizer.allCachedInLocalCache(batchObjects)) {
                        duckSession.close();
                        duckSession = null;
                    }
                    preStaged = authorizer.stageAuthorizedObjectsLocally(batchObjects, null);
                }
                try {
                    if (duckSession == null) {
                        duckSession = DuckDbResourcePolicy.open(config, countOperation);
                        cqlCountDuckDbSessionOpens.incrementAndGet();
                        if (!cacheKeyByGenId.isEmpty()) {
                            Iterator<Map.Entry<String, ArchiveGeneration>> recheck = batchMap.entrySet().iterator();
                            while (recheck.hasNext()) {
                                ArchiveGeneration gen = recheck.next().getValue();
                                CqlGenerationCountKey key = cacheKeyByGenId.get(gen.id());
                                if (key != null) {
                                    Long afterAcquireHit = cqlGenerationCounts.getIfPresent(key);
                                    if (afterAcquireHit != null) {
                                        cqlCountCacheHits.incrementAndGet();
                                        total = Math.addExact(total, afterAcquireHit);
                                        recheck.remove();
                                    }
                                }
                            }
                            if (batchMap.isEmpty())
                                continue;
                        }
                    }
                    JsonCqlEvaluator.ProjectedColumnMode batchMode =
                            ParquetClusterPlanner.resolveProjectedColumnMode(batchMap.values());
                    JsonCqlEvaluator.ExactDuckDbPredicate exactPredicate = filter.getCQLFilter() != null
                            ? JsonCqlEvaluator.tryBuildExactDuckDbPredicate(
                                    filter.getCQLFilter(), "result_json", batchMode).orElse(null)
                            : null;
                    cqlCountScannedGenerations.addAndGet(batchMap.size());
                    Map<UUID, Long> perGenCounts = cacheKeyByGenId.isEmpty() ? null : new HashMap<>(batchMap.size() * 2);
                    Map<UUID, Long> perGenBaseCounts = baseCacheKeyByGenId.isEmpty() ? null : new HashMap<>(batchMap.size() * 2);
                    AuthorizedObjects effectiveBatchObjects = preStaged != null
                            ? ParquetObjectAuthorizer.filterAuthorizedObjectsByGenIds(preStaged, batchMap.values())
                            : new AuthorizedObjects(batchMap, allAuthorized.stampsByGenId());
                    List<Long> batchSortedExclusions = resolveBatchSortedExclusions(
                            batchMap.values(), allSortedExclusions, excludedIdsByGeneration);
                    long batchTotal = countCqlAuthorizedBatch(
                            duckSession, effectiveBatchObjects, preStaged != null, batchMap.size(), filter,
                            allowedDataStreams, allowedFois,
                            exclusions, batchSortedExclusions, exactPredicate, perGenCounts, perGenBaseCounts);
                    total = Math.addExact(total, batchTotal);
                    if (perGenCounts != null) {
                        for (ArchiveGeneration generation : batchMap.values()) {
                            CqlGenerationCountKey key = cacheKeyByGenId.get(generation.id());
                            if (key != null) {
                                cqlGenerationCounts.put(key, perGenCounts.getOrDefault(generation.id(), 0L));
                            }
                        }
                    }
                    if (perGenBaseCounts != null) {
                        for (ArchiveGeneration generation : batchMap.values()) {
                            CqlGenerationCountKey baseKey = baseCacheKeyByGenId.get(generation.id());
                            if (baseKey != null) {
                                cqlGenerationCounts.put(baseKey, perGenBaseCounts.getOrDefault(generation.id(), 0L));
                            }
                        }
                    }
                } finally {
                    if (preStaged != null)
                        ParquetObjectAuthorizer.cleanupStagedBatchObjects(preStaged);
                }
                if (duckSession.shouldYield()) {
                    duckSession.close();
                    duckSession = null;
                }
            }
            if (duckSession != null) {
                duckSession.close();
                duckSession = null;
            }
            return total;
        } catch (IllegalStateException | IllegalArgumentException e) {
            ParquetDuckDbQueryBuilder.closeAndSuppress(duckSession, e);
            throw e;
        } catch (Exception e) {
            ParquetDuckDbQueryBuilder.closeAndSuppress(duckSession, e);
            throw new IllegalStateException("Cannot count CQL matches from " + uncached.size() +
                    " archive generation(s)", e);
        } catch (Error err) {
            ParquetDuckDbQueryBuilder.closeAndSuppress(duckSession, err);
            throw err;
        }
    }

    private long countCqlAuthorizedBatch(
            DuckDbResourcePolicy.Session duckSession,
            AuthorizedObjects objects,
            boolean alreadyStaged,
            int generationCount,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois,
            Set<Long> excludedIds,
            List<Long> batchSortedExclusions,
            JsonCqlEvaluator.ExactDuckDbPredicate exactPredicate,
            Map<UUID, Long> perGenCounts,
            Map<UUID, Long> perGenBaseCounts) {
        boolean useExactAggregate = exactPredicate != null;
        boolean collectBaseCounts = perGenBaseCounts != null;
        Runnable clearPerGenBeforeRetry = () -> {
            if (perGenCounts != null)
                perGenCounts.clear();
            if (perGenBaseCounts != null)
                perGenBaseCounts.clear();
        };
        try {
            return ParquetDuckDbQueryBuilder.executeOnOpenSessionWithStagingFallback(
                    authorizer, duckSession, objects, alreadyStaged, null, clearPerGenBeforeRetry,
                    (session, activeObjects, directRead) -> {
                        batchFileCountRecorder.accept(activeObjects.byFilename().size());
                        if (useExactAggregate) {
                            ParquetQueryPlan plan = ParquetDuckDbQueryBuilder.cqlExactAggregateCountPlan(
                                    activeObjects, filter, allowedDataStreams, allowedFois,
                                    batchSortedExclusions, exactPredicate, collectBaseCounts);
                            return executeExactAggregateCountCqlPlan(
                                    session, plan, activeObjects, filter, batchSortedExclusions,
                                    directRead, perGenCounts, perGenBaseCounts);
                        }
                        ParquetQueryPlan plan = ParquetDuckDbQueryBuilder.cqlCountPlan(
                                activeObjects, filter, allowedDataStreams, allowedFois);
                        return executeCountCqlPlan(
                                session, plan, activeObjects, filter, excludedIds,
                                directRead, perGenCounts, perGenBaseCounts);
                    });
        } catch (Exception e) {
            if (objects.byFilename().size() > 1 && ParquetDuckDbQueryBuilder.isDuckDbOutOfMemoryError(e)) {
                ParquetDuckDbQueryBuilder.throwIfInterruptedOrCancelled();
                List<Map.Entry<String, ArchiveGeneration>> entries = new ArrayList<>(objects.byFilename().entrySet());
                int mid = entries.size() / 2;
                Map<String, ArchiveGeneration> leftMap = new LinkedHashMap<>(mid * 2);
                Map<String, ArchiveGeneration> rightMap = new LinkedHashMap<>((entries.size() - mid) * 2);
                for (int i = 0; i < entries.size(); i++) {
                    Map.Entry<String, ArchiveGeneration> entry = entries.get(i);
                    if (i < mid)
                        leftMap.put(entry.getKey(), entry.getValue());
                    else
                        rightMap.put(entry.getKey(), entry.getValue());
                }
                Map<UUID, Long> leftCounts = perGenCounts != null ? new HashMap<>(mid * 2) : null;
                Map<UUID, Long> rightCounts = perGenCounts != null ? new HashMap<>((entries.size() - mid) * 2) : null;
                Map<UUID, Long> leftBaseCounts = perGenBaseCounts != null ? new HashMap<>(mid * 2) : null;
                Map<UUID, Long> rightBaseCounts = perGenBaseCounts != null ? new HashMap<>((entries.size() - mid) * 2) : null;
                long leftTotal = countCqlAuthorizedBatch(
                        duckSession, new AuthorizedObjects(leftMap, objects.stampsByGenId()), alreadyStaged,
                        leftMap.size(),
                        filter, allowedDataStreams, allowedFois, excludedIds, batchSortedExclusions,
                        exactPredicate, leftCounts, leftBaseCounts);
                long rightTotal = countCqlAuthorizedBatch(
                        duckSession, new AuthorizedObjects(rightMap, objects.stampsByGenId()), alreadyStaged,
                        rightMap.size(),
                        filter, allowedDataStreams, allowedFois, excludedIds, batchSortedExclusions,
                        exactPredicate, rightCounts, rightBaseCounts);
                if (perGenCounts != null) {
                    perGenCounts.clear();
                    perGenCounts.putAll(leftCounts);
                    perGenCounts.putAll(rightCounts);
                }
                if (perGenBaseCounts != null) {
                    perGenBaseCounts.clear();
                    perGenBaseCounts.putAll(leftBaseCounts);
                    perGenBaseCounts.putAll(rightBaseCounts);
                }
                return Math.addExact(leftTotal, rightTotal);
            }
            throw new IllegalStateException("Cannot count CQL matches from " + generationCount +
                    " archive generation(s)", e);
        }
    }

    private long executeExactAggregateCountCqlPlan(
            DuckDbResourcePolicy.Session duckSession,
            ParquetQueryPlan plan,
            AuthorizedObjects objects,
            ObsFilter filter,
            List<Long> batchSortedExclusions,
            boolean directRead,
            Map<UUID, Long> perGenCounts,
            Map<UUID, Long> perGenBaseCounts) throws Exception {
        if (directRead)
            authorizer.maybeInjectDirectReadFault(objects);
        boolean usedTempExclusions = batchSortedExclusions.size() > ParquetDuckDbQueryBuilder.MAX_INLINE_MUTATION_EXCLUSIONS;
        boolean dualCounts = perGenBaseCounts != null && !batchSortedExclusions.isEmpty();
        if (usedTempExclusions) {
            ParquetDuckDbQueryBuilder.populateTempExcludedIds(duckSession.connection(), batchSortedExclusions);
        }
        try {
            long matched = 0;
            try (PreparedStatement statement = ConnectionManager.trackCancellableStatement(
                         duckSession.connection().prepareStatement(plan.sql()), "DuckDB cold CQL aggregate count")) {
                ParquetDuckDbQueryBuilder.bind(statement, plan.parameters());
                try (ResultSet result = statement.executeQuery()) {
                    while (ParquetDuckDbQueryBuilder.nextCancellable(result)) {
                        String filename = result.getString(1);
                        long fileCount = result.getLong(2);
                        long baseCount = dualCounts ? result.getLong(3) : fileCount;
                        ArchiveGeneration generation = null;
                        if (perGenBaseCounts != null && baseCount > 0L) {
                            generation = ParquetObjectAuthorizer.generationForFilename(objects, filename);
                            perGenBaseCounts.merge(generation.id(), baseCount, Math::addExact);
                        }
                        if (fileCount <= 0L)
                            continue;
                        if (perGenCounts != null) {
                            if (generation == null)
                                generation = ParquetObjectAuthorizer.generationForFilename(objects, filename);
                            perGenCounts.merge(generation.id(), fileCount, Math::addExact);
                        }
                        matched = Math.addExact(matched, fileCount);
                        if (filter.getLimit() != Long.MAX_VALUE && matched >= filter.getLimit())
                            return filter.getLimit();
                    }
                }
                return matched;
            }
        } finally {
            if (usedTempExclusions) {
                ParquetDuckDbQueryBuilder.dropTempExcludedIds(duckSession.connection());
            }
        }
    }

    private long executeCountCqlPlan(DuckDbResourcePolicy.Session duckSession,
                                     ParquetQueryPlan plan,
                                     AuthorizedObjects objects,
                                     ObsFilter filter,
                                     Set<Long> excludedIds,
                                     boolean directRead,
                                     Map<UUID, Long> perGenCounts,
                                     Map<UUID, Long> perGenBaseCounts) throws Exception {
        if (directRead)
            authorizer.maybeInjectDirectReadFault(objects);
        Predicate<String> cqlMatcher = JsonCqlEvaluator.compileMatcher(filter.getCQLFilter());
        long matched = 0;
        try (PreparedStatement statement = ConnectionManager.trackCancellableStatement(
                     duckSession.connection().prepareStatement(plan.sql()), "DuckDB cold CQL count")) {
            ParquetDuckDbQueryBuilder.bind(statement, plan.parameters());
            try (ResultSet result = statement.executeQuery()) {
                while (ParquetDuckDbQueryBuilder.nextCancellable(result)) {
                    String filename = result.getString(1);
                    long id = result.getLong(2);
                    boolean excluded = excludedIds.contains(id);
                    if (excluded && perGenBaseCounts == null)
                        continue;
                    if (cqlMatcher.test(result.getString(3))) {
                        ArchiveGeneration generation = (perGenCounts != null || perGenBaseCounts != null)
                                ? ParquetObjectAuthorizer.generationForFilename(objects, filename)
                                : null;
                        if (perGenBaseCounts != null && generation != null) {
                            perGenBaseCounts.merge(generation.id(), 1L, Math::addExact);
                        }
                        if (!excluded) {
                            if (perGenCounts != null && generation != null) {
                                perGenCounts.merge(generation.id(), 1L, Math::addExact);
                            }
                            matched = Math.addExact(matched, 1L);
                            if (filter.getLimit() != Long.MAX_VALUE && matched >= filter.getLimit())
                                return filter.getLimit();
                        }
                    }
                }
            }
            return matched;
        }
    }

    Map<UUID, Long> countMatchingIdsCqlByGeneration(
            List<ArchiveGeneration> generations,
            Map<UUID, Set<Long>> targetIdsByGeneration,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois) {
        if (filter.getValuePredicate() != null || filter.getPhenomenonLocation() != null)
            throw new IllegalArgumentException("Value and spatial predicates require full observation decoding");
        if (generations.isEmpty() || targetIdsByGeneration == null || targetIdsByGeneration.isEmpty() ||
                (allowedDataStreams != null && allowedDataStreams.isEmpty()) ||
                (allowedFois != null && allowedFois.isEmpty()))
            return Map.of();

        try (PinnedGenerations ignored = pinner.apply(generations)) {
            Map<UUID, Long> countsByGen = new HashMap<>();
            for (ArchiveGeneration generation : generations) {
                countsByGen.put(generation.id(), 0L);
            }
            for (List<ArchiveGeneration> batch : ParquetClusterPlanner.partitionAndBatchForCountCql(generations, filter)) {
                ParquetDuckDbQueryBuilder.throwIfInterruptedOrCancelled();
                List<Long> sortedIds = batch.stream()
                        .flatMap(gen -> targetIdsByGeneration.getOrDefault(gen.id(), Set.of()).stream())
                        .distinct()
                        .sorted()
                        .toList();
                if (sortedIds.isEmpty())
                    continue;
                String idCountOperation = ParquetClusterPlanner.cqlIdCountOperationName(generations.size(), sortedIds.size());
                accumulateMatchingIdsCqlBatch(
                        batch, sortedIds, filter, allowedDataStreams, allowedFois, countsByGen, idCountOperation);
            }
            return countsByGen;
        }
    }

    private void accumulateMatchingIdsCqlBatch(
            List<ArchiveGeneration> generations,
            List<Long> sortedTargetIds,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois,
            Map<UUID, Long> countsByGen,
            String operationName) {
        AuthorizedObjects objects = authorizer.authorize(generations);
        if (objects.byFilename().isEmpty())
            return;
        try {
            ParquetDuckDbQueryBuilder.executeWithPreStageAndSession(
                    config, authorizer, objects, operationName, null, null,
                    (duckSession, activeObjects, directRead) -> {
                        executeAccumulateMatchingIdsCql(
                                duckSession, activeObjects, sortedTargetIds, filter,
                                allowedDataStreams, allowedFois, countsByGen, directRead);
                        return null;
                    });
        } catch (IllegalStateException | IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot count targeted CQL matches from " + generations.size() +
                    " archive generation(s)", e);
        }
    }

    private void executeAccumulateMatchingIdsCql(
            DuckDbResourcePolicy.Session duckSession,
            AuthorizedObjects objects,
            List<Long> sortedTargetIds,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois,
            Map<UUID, Long> countsByGen,
            boolean directRead) throws Exception {
        if (directRead)
            authorizer.maybeInjectDirectReadFault(objects);
        Predicate<String> cqlMatcher = filter.getCQLFilter() != null
                ? JsonCqlEvaluator.compileMatcher(filter.getCQLFilter())
                : null;
        Map<UUID, Long> batchCounts = new HashMap<>();
        final int idChunkSize = 2_000;
        for (int offset = 0; offset < sortedTargetIds.size(); offset += idChunkSize) {
            List<Long> chunk = sortedTargetIds.subList(offset, Math.min(sortedTargetIds.size(), offset + idChunkSize));
            batchFileCountRecorder.accept(objects.byFilename().size());
            ParquetQueryPlan plan = ParquetDuckDbQueryBuilder.cqlTargetIdsCountPlan(
                    objects, chunk, filter, allowedDataStreams, allowedFois);
            try (PreparedStatement statement = ConnectionManager.trackCancellableStatement(
                         duckSession.connection().prepareStatement(plan.sql()), "DuckDB cold targeted CQL count")) {
                ParquetDuckDbQueryBuilder.bind(statement, plan.parameters());
                try (ResultSet result = statement.executeQuery()) {
                    while (ParquetDuckDbQueryBuilder.nextCancellable(result)) {
                        String filename = result.getString(1);
                        String resultJson = cqlMatcher != null ? result.getString(2) : null;
                        if (cqlMatcher == null || cqlMatcher.test(resultJson)) {
                            ArchiveGeneration generation = ParquetObjectAuthorizer.generationForFilename(objects, filename);
                            batchCounts.merge(generation.id(), 1L, Math::addExact);
                        }
                    }
                }
            }
        }
        for (Map.Entry<UUID, Long> entry : batchCounts.entrySet()) {
            countsByGen.merge(entry.getKey(), entry.getValue(), Math::addExact);
        }
    }

    static boolean isGuaranteedZeroMatch(
            ArchiveGeneration generation,
            Filter cqlFilter,
            Map<UUID, GenerationSummary> summariesByGeneration) {
        if (generation.rowCount() <= 0L || cqlFilter == Filter.EXCLUDE)
            return true;
        if (cqlFilter == null || summariesByGeneration == null)
            return false;
        GenerationSummary summary = summariesByGeneration.get(generation.id());
        return summary != null && JsonCqlEvaluator.isGuaranteedZeroMatchBySummary(cqlFilter, summary);
    }

    private static Set<Long> resolveGenerationExcludedIds(
            ArchiveGeneration generation,
            Map<UUID, Set<Long>> excludedIdsByGeneration,
            NavigableSet<Long> excludedNav) {
        if (excludedIdsByGeneration != null) {
            Set<Long> genIds = excludedIdsByGeneration.get(generation.id());
            return genIds == null ? Set.of() : genIds;
        }
        if (excludedNav == null || generation.rowCount() <= 0L ||
                generation.minimumId() > generation.maximumId()) {
            return Set.of();
        }
        NavigableSet<Long> slice = excludedNav.subSet(
                generation.minimumId(), true, generation.maximumId(), true);
        return slice.isEmpty() ? Set.of() : slice;
    }

    private static List<Long> resolveBatchSortedExclusions(
            Collection<ArchiveGeneration> batchGenerations,
            NavigableSet<Long> allSortedExclusions,
            Map<UUID, Set<Long>> excludedIdsByGeneration) {
        if (excludedIdsByGeneration != null) {
            NavigableSet<Long> scoped = new TreeSet<>();
            for (ArchiveGeneration gen : batchGenerations) {
                Set<Long> genIds = excludedIdsByGeneration.get(gen.id());
                if (genIds != null && !genIds.isEmpty())
                    scoped.addAll(genIds);
            }
            return scoped.isEmpty() ? List.of() : List.copyOf(scoped);
        }
        if (allSortedExclusions == null || allSortedExclusions.isEmpty())
            return List.of();
        long minId = Long.MAX_VALUE;
        long maxId = Long.MIN_VALUE;
        for (ArchiveGeneration gen : batchGenerations) {
            if (gen.rowCount() <= 0L)
                continue;
            if (gen.minimumId() > gen.maximumId())
                return List.copyOf(allSortedExclusions);
            if (gen.minimumId() < minId)
                minId = gen.minimumId();
            if (gen.maximumId() > maxId)
                maxId = gen.maximumId();
        }
        if (minId > maxId)
            return List.of();
        NavigableSet<Long> slice = allSortedExclusions.subSet(minId, true, maxId, true);
        return slice.isEmpty() ? List.of() : List.copyOf(slice);
    }

    static String computeExcludedIdsDigest(Collection<Long> excludedIds) {
        if (excludedIds == null || excludedIds.isEmpty())
            return "";
        if (excludedIds instanceof NavigableSet<Long> sorted && sorted.comparator() == null)
            return computeSortedExcludedIdsDigest(sorted);
        return computeSortedExcludedIdsDigest(new TreeSet<>(excludedIds));
    }

    static String computeSortedExcludedIdsDigest(NavigableSet<Long> sortedExcludedIds) {
        if (sortedExcludedIds == null || sortedExcludedIds.isEmpty())
            return "";
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[8];
            for (long id : sortedExcludedIds) {
                buf[0] = (byte) (id >>> 56);
                buf[1] = (byte) (id >>> 48);
                buf[2] = (byte) (id >>> 40);
                buf[3] = (byte) (id >>> 32);
                buf[4] = (byte) (id >>> 24);
                buf[5] = (byte) (id >>> 16);
                buf[6] = (byte) (id >>> 8);
                buf[7] = (byte) id;
                digest.update(buf);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    static String canonicalIdSetKey(Set<Long> ids) {
        if (ids == null)
            return "*";
        if (ids.isEmpty())
            return "";
        return ids.stream().sorted().map(String::valueOf).collect(Collectors.joining(","));
    }

    static boolean isEligibleForCqlCountCache(ArchiveGeneration generation, ObsFilter filter) {
        if (!generation.parityVerified() || generation.start() == null || generation.end() == null)
            return false;
        TemporalFilter phenFilter = filter.getPhenomenonTime();
        if (phenFilter != null) {
            if (phenFilter.isLatestTime() || phenFilter.isCurrentTime())
                return false;
            Instant min = phenFilter.getMin();
            if (min != null && !Instant.MIN.equals(min)) {
                boolean lowerClosed = phenFilter.getRange().lowerBoundType() == BoundType.CLOSED;
                if (lowerClosed ? generation.start().isBefore(min) : !generation.start().isAfter(min))
                    return false;
            }
            Instant max = phenFilter.getMax();
            if (max != null && !Instant.MAX.equals(max)) {
                if (generation.end().isAfter(max))
                    return false;
            }
        }
        TemporalFilter resFilter = filter.getResultTime();
        if (resFilter != null) {
            if (resFilter.isLatestTime() || resFilter.isCurrentTime())
                return false;
            Instant minResult = generation.minResultTime();
            Instant maxResult = generation.maxResultTime();
            if (minResult == null || maxResult == null)
                return false;
            Instant min = resFilter.getMin();
            if (min != null && !Instant.MIN.equals(min)) {
                boolean lowerClosed = resFilter.getRange().lowerBoundType() == BoundType.CLOSED;
                if (lowerClosed ? minResult.isBefore(min) : !minResult.isAfter(min))
                    return false;
            }
            Instant max = resFilter.getMax();
            if (max != null && !Instant.MAX.equals(max)) {
                boolean upperClosed = resFilter.getRange().upperBoundType() == BoundType.CLOSED;
                if (upperClosed ? maxResult.isAfter(max) : !maxResult.isBefore(max))
                    return false;
            }
        }
        return true;
    }
}
