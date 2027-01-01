package org.sensorhub.impl.datastore.postgis.archive;

import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Transactional PostgreSQL catalog for immutable archive generations.
 *
 * <p>Object publication is manifest-last and cannot share a transaction with
 * PostgreSQL. The explicit state machine makes every intermediate state
 * recoverable and prevents a partial file from becoming query-visible.</p>
 *
 * <p>Coordinates package-private catalog collaborators ({@link ArchiveCatalogSqlSupport},
 * {@link ArchiveCatalogSchemaMigrator}, {@link ArchiveSchemaCatalog},
 * {@link ArchiveCandidateQueryCatalog}, {@link ArchiveOverlayAndLocatorCatalog},
 * {@link ArchiveGenerationLifecycleCatalog}, {@link ArchiveSpatialAndCqlPlanner},
 * {@link ArchiveSummaryBackfillCatalog}, and {@link ArchiveCompactionCatalog}) while
 * owning cross-instance namespace epochs, conservative activation watermarks, and
 * the advisory lock/retention-hold hierarchy.</p>
 */
public final class ArchiveCatalog {
    public static final int SCHEMA_VERSION = 5;
    public static final String SCHEMA_CHECKSUM =
            "sha256:b37753a17c972d57418545c05a2544068affc7804b8622db3a0f0c4b422c63b5";
    static final long MAX_BACKUP_ARCHIVE_GENERATIONS = 1_000_000L;
    static final long MAX_BACKUP_ARCHIVE_GENERATION_INVENTORY_BYTES = 37_000_000L;
    static final int SUMMARY_GENERATION_BATCH_SIZE = 2_048;
    static final short SCHEMA_SUMMARY_VERSION_COMPACT = 2;
    static final short BACKFILL_FLAG_SQL_UPGRADE = 1;
    static final short BACKFILL_FLAG_GEN_SUMMARY = 2;
    static final short BACKFILL_FLAG_EXTENDED_SUMMARY = 4;
    static final short BACKFILL_FLAGS_ALL =
            BACKFILL_FLAG_SQL_UPGRADE | BACKFILL_FLAG_GEN_SUMMARY | BACKFILL_FLAG_EXTENDED_SUMMARY;
    static final int BACKFILL_SCAN_BATCH_SIZE = 1_000;
    static final long SCHEMA_REINDEX_SMALL_TABLE_BYTES = 256L * 1024L * 1024L;
    static final long SCHEMA_REINDEX_MIN_DEAD_TUPLES = 50_000L;
    static final double SCHEMA_REINDEX_MIN_DEAD_RATIO = 0.10d;
    static final long OVERLAY_REINDEX_MIN_DEAD_TUPLES = 250L;
    static final double OVERLAY_REINDEX_MIN_DEAD_RATIO = 0.20d;
    static final long OVERLAY_REINDEX_MIN_BLOAT_BYTES = 8L * 1024L * 1024L;
    static final long OVERLAY_REINDEX_BYTES_PER_LIVE_ROW = 8_192L;
    static final int OVERLAY_POST_COMPACTION_VACUUM_MIN_DELETED = 50;
    static final int MUTATED_IDS_CACHE_MAX_ENTRIES = 65_536;

    private record NamespaceKey(String storeKey, int idScope) {}

    private static final ConcurrentHashMap<NamespaceKey, AtomicLong> NAMESPACE_GENERATION_EPOCH =
            new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<NamespaceKey, AtomicLong> NAMESPACE_MUTATION_EPOCH =
            new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<NamespaceKey, AtomicReference<Instant>> NAMESPACE_CONSERVATIVE_MAX_WINDOW_END =
            new ConcurrentHashMap<>();

    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final NamespaceKey namespaceKey;
    private final TieredArchiveConfig resourceConfig;

    private final ArchiveCatalogSchemaMigrator schemaMigrator;
    private final ArchiveSchemaCatalog schemaCatalog;
    private final ArchiveCandidateQueryCatalog candidateQueries;
    private final ArchiveOverlayAndLocatorCatalog overlayAndLocator;
    private final ArchiveGenerationLifecycleCatalog generationLifecycle;
    private final ArchiveSpatialAndCqlPlanner spatialAndCqlPlanner;
    private final ArchiveSummaryBackfillCatalog summaryBackfill;
    private final ArchiveCompactionCatalog compactionCatalog;

    /*
     * Lock ordering for every observation mutation is deliberately fixed:
     *
     *  1. shared store mutation lock;
     *  2. observation locks in ascending numeric ID order;
     *  3. the retention-hold table in SHARE mode for a removal;
     *  4. hot observation row, overlay row, then tombstone/generation rows.
     *
     * Archive activation takes the exclusive form of the store lock before it
     * marks hot rows.  It never takes an observation lock.  Consequently it
     * cannot form a store-lock/row-lock cycle with an observation mutation.
     * hashtextextended collisions are conservative (extra serialization), not
     * a correctness failure.
     */
    private String storeMutationLockKey() {
        return "oscar:archive-store:" + storeKey + ':' + idScope;
    }

    private String observationMutationLockPrefix() {
        return "oscar:archive-observation:" + storeKey + ':' + idScope + ':';
    }

    public ArchiveCatalog(SqlConnectionProvider connections, String storeKey, int idScope) {
        this(connections, storeKey, idScope, defaultResourceConfig());
    }

    public ArchiveCatalog(SqlConnectionProvider connections, String storeKey, int idScope,
                          TieredArchiveConfig resourceConfig) {
        this.connections = connections;
        this.storeKey = ArchiveCatalogSqlSupport.safeIdentifier(storeKey);
        this.idScope = idScope;
        this.namespaceKey = new NamespaceKey(this.storeKey, idScope);
        this.resourceConfig = Objects.requireNonNull(resourceConfig, "resourceConfig");

        this.schemaCatalog = new ArchiveSchemaCatalog(
                this.connections, this.storeKey, this.idScope, this.resourceConfig);
        this.candidateQueries = new ArchiveCandidateQueryCatalog(
                this.connections, this.storeKey, this.idScope);
        this.overlayAndLocator = new ArchiveOverlayAndLocatorCatalog(
                this.connections,
                this.storeKey,
                this.idScope,
                this.schemaCatalog,
                this::generationEpoch,
                this::mutationEpoch,
                this::invalidateMutationBreakdownCache,
                this::lockForMutation,
                this::lockActiveRemovalHolds);
        this.generationLifecycle = new ArchiveGenerationLifecycleCatalog(
                this.connections,
                this.storeKey,
                this.idScope,
                this.resourceConfig,
                this::generationEpoch,
                this::advanceConservativeMaxActivatedWindowEnd,
                this::invalidateGenerationCaches,
                this::invalidateMutationBreakdownCache,
                this::lockForActivation);
        this.spatialAndCqlPlanner = new ArchiveSpatialAndCqlPlanner(
                this.connections, this.storeKey, this.idScope, this.overlayAndLocator);
        this.summaryBackfill = new ArchiveSummaryBackfillCatalog(
                this.connections,
                this.storeKey,
                this.idScope,
                this.resourceConfig,
                this.generationLifecycle,
                this.overlayAndLocator,
                this::invalidateMutationBreakdownCache);
        this.compactionCatalog = new ArchiveCompactionCatalog(
                this.connections,
                this.storeKey,
                this.idScope,
                this::advanceConservativeMaxActivatedWindowEnd,
                this::invalidateGenerationCaches,
                this::invalidateMutationBreakdownCache,
                this::lockForActivation);
        this.schemaMigrator = new ArchiveCatalogSchemaMigrator(
                this.connections,
                this.storeKey,
                this.idScope,
                this.resourceConfig,
                () -> {
                    NAMESPACE_CONSERVATIVE_MAX_WINDOW_END.remove(namespaceKey);
                    invalidateGenerationCaches();
                    invalidateMutationBreakdownCache();
                    resetBackfillCursors();
                });
    }

    private long generationEpoch() {
        AtomicLong counter = NAMESPACE_GENERATION_EPOCH.get(namespaceKey);
        return counter == null ? 0L : counter.get();
    }

    private long mutationEpoch() {
        AtomicLong counter = NAMESPACE_MUTATION_EPOCH.get(namespaceKey);
        return counter == null ? 0L : counter.get();
    }

    private void advanceConservativeMaxActivatedWindowEnd(Instant windowEnd) {
        if (windowEnd == null)
            return;
        NAMESPACE_CONSERVATIVE_MAX_WINDOW_END
                .computeIfAbsent(namespaceKey, ignored -> new AtomicReference<>())
                .accumulateAndGet(windowEnd, (cur, next) ->
                        cur == null || next.isAfter(cur) ? next : cur);
    }

    /**
     * Invalidates cached per-stream and global {@code latestWindowEnd} entries
     * across all {@link ArchiveCatalog} instances sharing this store namespace.
     */
    public void invalidateGenerationCaches() {
        NAMESPACE_GENERATION_EPOCH
                .computeIfAbsent(namespaceKey, ignored -> new AtomicLong())
                .incrementAndGet();
        generationLifecycle.clearLocalLatestWindowEndCaches();
        overlayAndLocator.clearLocalMutatedIdsSnapshot();
    }

    /**
     * Invalidates cached {@link #countObservationMutationBreakdown(Set)} and
     * active mutated observation ID snapshot entries across all
     * {@link ArchiveCatalog} instances sharing this store namespace.
     */
    public void invalidateMutationBreakdownCache() {
        NAMESPACE_MUTATION_EPOCH
                .computeIfAbsent(namespaceKey, ignored -> new AtomicLong())
                .incrementAndGet();
        overlayAndLocator.clearLocalMutationCaches();
    }

    void setMutatedIdsCacheMaxEntriesForTesting(int maxEntries) {
        overlayAndLocator.setMutatedIdsCacheMaxEntriesForTesting(maxEntries);
    }

    /**
     * Returns a conservative upper bound on {@code max(window_end)} across all
     * query-visible archive generations, or {@code null} when no generation is
     * active/sealed yet. Advanced eagerly before {@link #activate} commits so
     * concurrent live ingestion never skips reconciliation across an activation
     * boundary.
     */
    public Instant cachedMaxActivatedWindowEnd() {
        Instant loaded = latestWindowEnd().orElse(null);
        AtomicReference<Instant> ref = NAMESPACE_CONSERVATIVE_MAX_WINDOW_END.get(namespaceKey);
        Instant conservative = ref == null ? null : ref.get();
        if (loaded == null)
            return conservative;
        return conservative != null && conservative.isAfter(loaded) ? conservative : loaded;
    }

    private static TieredArchiveConfig defaultResourceConfig() {
        TieredArchiveConfig config = new TieredArchiveConfig();
        config.duckDbTemporaryDirectory = Path.of(
                System.getProperty("java.io.tmpdir"), "oscar-duckdb-test").toString();
        return config;
    }

    public String storeKey() {
        return storeKey;
    }

    public int idScope() {
        return idScope;
    }

    /**
     * Above this distinct observation count, {@link #lockForMutation(Connection, Collection)}
     * escalates directly to {@link #lockForActivation(Connection)} (one exclusive store-level
     * advisory lock) before acquiring the shared store lock. This prevents large batch writes,
     * removals, or swaps from exhausting PostgreSQL's shared lock table
     * ({@code max_locks_per_transaction}, default 64 x max_connections) while avoiding
     * shared-to-exclusive lock-upgrade deadlocks.
     */
    static final int OBSERVATION_LOCK_ESCALATION_THRESHOLD = 1024;

    public void lockForActivation(Connection connection) throws SQLException {
        ArchiveCatalogSqlSupport.requireTransaction(connection);
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            statement.setString(1, storeMutationLockKey());
            statement.execute();
        }
    }

    public void lockForMutation(Connection connection, long observationId) throws SQLException {
        lockForMutation(connection, List.of(observationId));
    }

    public void lockForMutation(Connection connection, Collection<Long> observationIds) throws SQLException {
        ArchiveCatalogSqlSupport.requireTransaction(connection);
        List<Long> ordered = observationIds.stream().distinct().sorted().toList();
        if (ordered.size() > OBSERVATION_LOCK_ESCALATION_THRESHOLD) {
            lockForActivation(connection);
            return;
        }
        try (PreparedStatement storeLock = connection.prepareStatement(
                "SELECT pg_advisory_xact_lock_shared(hashtextextended(?, 0))")) {
            storeLock.setString(1, storeMutationLockKey());
            storeLock.execute();
        }
        if (ordered.isEmpty())
            return;
        java.sql.Array ids = connection.createArrayOf("bigint", ordered.toArray(Long[]::new));
        try (PreparedStatement observationLock = connection.prepareStatement(
                "SELECT count(*) FROM (" +
                        "SELECT pg_advisory_xact_lock(hashtextextended(? || observation_id::text, 0)) " +
                        "FROM unnest(?::bigint[]) WITH ORDINALITY requested(observation_id, ordinal) " +
                        "ORDER BY ordinal) acquired")) {
            // One server round trip acquires every per-ID lock for batches up to
            // OBSERVATION_LOCK_ESCALATION_THRESHOLD. The Java-side sort plus WITH ORDINALITY
            // makes the evaluation order explicit; the volatile lock call cannot be elided
            // from the ordered derived table.
            observationLock.setString(1, observationMutationLockPrefix());
            observationLock.setArray(2, ids);
            try (ResultSet result = observationLock.executeQuery()) {
                if (!result.next() || result.getLong(1) != ordered.size())
                    throw new SQLException("PostgreSQL did not acquire every requested observation lock");
            }
        } finally {
            ids.free();
        }
    }

    /**
     * Serializes a logical removal with retention-hold creation/release and
     * returns the active exact observation and generation holds relevant to a
     * bounded mutation batch. The caller must already own the store/per-ID
     * mutation locks and must keep this transaction open through the mutation.
     */
    public ActiveRemovalHolds lockActiveRemovalHolds(Connection connection,
                                                     Collection<Long> observationIds)
            throws SQLException {
        ArchiveCatalogSqlSupport.requireTransaction(connection);
        try (Statement lock = connection.createStatement()) {
            // CLI hold creation/release uses SHARE ROW EXCLUSIVE. SHARE is
            // compatible across removers but conflicts with that writer lock,
            // making either the hold or the removal win completely.
            lock.execute("LOCK TABLE oscar_retention_hold IN SHARE MODE");
        }

        List<Long> requested = observationIds.stream()
                .distinct()
                .sorted()
                .toList();
        java.sql.Array ids = connection.createArrayOf("bigint", requested.toArray(Long[]::new));
        Set<Long> heldObservations = new java.util.HashSet<>();
        Set<UUID> heldGenerations = new java.util.HashSet<>();
        try (PreparedStatement statement = connection.prepareStatement(
                "WITH requested(id) AS (SELECT DISTINCT unnest(?::bigint[])) " +
                        "SELECT DISTINCT hold.subject_type, hold.subject_id " +
                        "FROM oscar_retention_hold hold WHERE hold.store_key=? AND hold.id_scope=? " +
                        "AND hold.released_at IS NULL AND ((hold.subject_type='OBSERVATION' AND EXISTS (" +
                        "SELECT 1 FROM requested WHERE hold.subject_id=requested.id::text)) OR " +
                        "(hold.subject_type='ARCHIVE_GENERATION' AND EXISTS (" +
                        "SELECT 1 FROM oscar_archive_id_block block " +
                        "JOIN oscar_archive_generation generation ON generation.id=block.generation_id " +
                        "JOIN requested ON requested.id BETWEEN block.min_id AND block.max_id " +
                        "WHERE block.generation_id::text=hold.subject_id " +
                        "AND generation.store_key=hold.store_key AND generation.id_scope=hold.id_scope " +
                        "AND generation.state IN ('ACTIVE','SEALED'))))")) {
            statement.setArray(1, ids);
            statement.setString(2, storeKey);
            statement.setInt(3, idScope);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String subjectType = result.getString(1);
                    String subjectId = result.getString(2);
                    try {
                        if ("OBSERVATION".equals(subjectType))
                            heldObservations.add(Long.parseLong(subjectId));
                        else if ("ARCHIVE_GENERATION".equals(subjectType))
                            heldGenerations.add(UUID.fromString(subjectId));
                    } catch (IllegalArgumentException invalidCatalogValue) {
                        throw new SQLException("Invalid active retention-hold subject", invalidCatalogValue);
                    }
                }
            }
        } finally {
            ids.free();
        }
        return new ActiveRemovalHolds(heldObservations, heldGenerations);
    }

    public record ActiveRemovalHolds(Set<Long> observationIds, Set<UUID> generationIds) {
        public ActiveRemovalHolds {
            observationIds = Set.copyOf(observationIds);
            generationIds = Set.copyOf(generationIds);
        }

        public boolean blocks(long observationId, UUID generationId) {
            return observationIds.contains(observationId) ||
                    (generationId != null && generationIds.contains(generationId));
        }
    }

    public static final class RetentionHoldException extends IllegalStateException {
        public RetentionHoldException(long observationId, UUID generationId) {
            super("Active retention hold blocks removal of observation " + observationId +
                    (generationId == null ? "" : " in archive generation " + generationId));
        }
    }

    public static void requireRemovalAllowed(ActiveRemovalHolds holds,
                                             long observationId, UUID generationId) {
        if (holds == null)
            throw new IllegalArgumentException("A transaction-scoped retention-hold snapshot is required");
        if (holds.blocks(observationId, generationId))
            throw new RetentionHoldException(observationId, generationId);
    }

    // -------------------------------------------------------------------------
    // Public nested types (all 31 preserved verbatim)
    // -------------------------------------------------------------------------

    /** Exact legacy/current job window that can safely be reclaimed. */
    public record RetryableJobWindow(Instant start, Instant end) {
        public RetryableJobWindow {
            if (start == null || end == null || !start.isBefore(end))
                throw new IllegalArgumentException("Retryable archive job window must be non-empty");
        }
    }

    /** Attached staging child relation paired with its half-open UTC phenomenon window. */
    public record AttachedStagePartition(String childTable, Instant windowStart, Instant windowEnd) {}

    public record InitialCandidateBatch(List<ArchiveGeneration> generations, boolean complete) {
    }

    /**
     * Keyset cursor for streaming candidate generations in bounded chunks over
     * {@code oscar_archive_generation_window_idx} (ASC) or
     * {@code oscar_archive_generation_window_end_desc_idx} (DESC) with zero new indexes.
     */
    public record CandidateCursor(Instant windowStart, Instant windowEnd, UUID id) {}

    public record CandidateChunk(
            List<ArchiveGeneration> generations,
            CandidateCursor nextCursor,
            Instant lookaheadBoundary,
            boolean hasMore) {}

    public record SchemaReference(String schemaSha256, String schemaJson) {}

    public record GenerationStreamSchemaRef(
            UUID generationId, long dataStreamId, String schemaSha256, String schemaJson) {}

    public record PointLookupStatus(boolean tombstoned, ArchivedOverlay overlay) {}

    public record OverlayBatchItem(UUID generationId, ArchivedObservation observation,
                                   String schemaJson, String schemaSha256,
                                   Integer baseSummaryMask, Long baseDataStreamId, Long baseFoiId) {
        public OverlayBatchItem(UUID generationId, ArchivedObservation observation,
                                String schemaJson, String schemaSha256) {
            this(generationId, observation, schemaJson, schemaSha256, null, null, null);
        }
    }

    public record MutationCounts(long overlayCount, long tombstoneCount) {
        public long total() {
            if (overlayCount >= Long.MAX_VALUE - tombstoneCount)
                return Long.MAX_VALUE;
            return overlayCount + tombstoneCount;
        }
    }

    public record CandidateSelectionPlan(
            List<ArchiveGeneration> primaryCandidates,
            List<ArchiveGeneration> overflowCandidates,
            long skippedExactRows) {
        public CandidateSelectionPlan(
                List<ArchiveGeneration> primaryCandidates,
                List<ArchiveGeneration> overflowCandidates) {
            this(primaryCandidates, overflowCandidates, 0L);
        }
    }

    public record ColdSummaryPlan(
            long summarizedCount,
            List<ArchiveGeneration> remainingCandidates,
            List<ArchiveGeneration> exactMutatedCandidates) {
        public ColdSummaryPlan(long summarizedCount, List<ArchiveGeneration> remainingCandidates) {
            this(summarizedCount, remainingCandidates, List.of());
        }
    }

    public record LegacyTombstoneTarget(long observationId, UUID generationId) {}

    public record SchemaSnapshot(long dataStreamId, String json) {}
    public record ArchivedOverlay(UUID generationId, String schemaJson, ArchivedObservation observation) {}
    public record MutatedBaseSummaryRow(
            UUID generationId,
            long observationId,
            String generationSha256,
            Long dataStreamId,
            Long foiId,
            Integer summaryMask) {}

    public record CompactionWindowCandidate(
            Instant windowStart,
            Instant windowEnd,
            List<ArchiveGeneration> sourceGenerations) {}

    public record CompactionSchemaCatalog(
            Map<Long, SchemaSnapshot> schemasByStreamId,
            Map<Long, String> outputNameByStreamId,
            Map<UUID, Set<Long>> streamIdsByGeneration) {}

    public record FoldedOverlayCandidate(
            long observationId,
            UUID sourceGenerationId,
            long dataStreamId,
            Long foiId,
            Instant phenomenonTime,
            Instant resultTime,
            String resultJson,
            Instant updatedAt) {}

    public record StreamSummaryCounters(
            long rowCount,
            long gammaAlarmCount,
            long neutronAlarmCount,
            long gammaNeutronAlarmCount,
            long nonAlarmOccupancyCount,
            long gammaTrueCount,
            long neutronTrueCount,
            long anyAlarmCount,
            long unadjudicatedAlarmCount,
            long adjudicatedAlarmCount,
            long unadjudicatedGammaAlarmCount,
            long unadjudicatedNeutronAlarmCount,
            long unadjudicatedGammaNeutronAlarmCount,
            long adjudicatedGammaAlarmCount,
            long adjudicatedNeutronAlarmCount,
            long adjudicatedGammaNeutronAlarmCount,
            long gammaHighFaultCount,
            long gammaLowFaultCount,
            long neutronFaultCount,
            long neutronHighFaultCount,
            long extendedOccupancyFaultCount,
            long tamperTrueCount,
            long rs350GammaAlarmCount,
            long rs350NeutronAlarmCount,
            long alarmCategoryGammaCount,
            long alarmCategoryNeutronCount,
            OcrBloomFilter.Snapshot ocrSnapshot,
            SpatialEnvelopeExtractor.SpatialBounds spatialBounds) {
        public StreamSummaryCounters(
                long rowCount,
                long gammaAlarmCount,
                long neutronAlarmCount,
                long gammaNeutronAlarmCount,
                long nonAlarmOccupancyCount,
                long gammaTrueCount,
                long neutronTrueCount,
                long anyAlarmCount,
                long unadjudicatedAlarmCount,
                long adjudicatedAlarmCount,
                long unadjudicatedGammaAlarmCount,
                long unadjudicatedNeutronAlarmCount,
                long unadjudicatedGammaNeutronAlarmCount,
                long adjudicatedGammaAlarmCount,
                long adjudicatedNeutronAlarmCount,
                long adjudicatedGammaNeutronAlarmCount,
                long gammaHighFaultCount,
                long gammaLowFaultCount,
                long neutronFaultCount,
                long neutronHighFaultCount,
                long extendedOccupancyFaultCount,
                long tamperTrueCount,
                long rs350GammaAlarmCount,
                long rs350NeutronAlarmCount,
                long alarmCategoryGammaCount,
                long alarmCategoryNeutronCount,
                OcrBloomFilter.Snapshot ocrSnapshot) {
            this(rowCount, gammaAlarmCount, neutronAlarmCount, gammaNeutronAlarmCount,
                    nonAlarmOccupancyCount, gammaTrueCount, neutronTrueCount, anyAlarmCount,
                    unadjudicatedAlarmCount, adjudicatedAlarmCount,
                    unadjudicatedGammaAlarmCount, unadjudicatedNeutronAlarmCount, unadjudicatedGammaNeutronAlarmCount,
                    adjudicatedGammaAlarmCount, adjudicatedNeutronAlarmCount, adjudicatedGammaNeutronAlarmCount,
                    gammaHighFaultCount, gammaLowFaultCount, neutronFaultCount, neutronHighFaultCount,
                    extendedOccupancyFaultCount, tamperTrueCount, rs350GammaAlarmCount, rs350NeutronAlarmCount,
                    alarmCategoryGammaCount, alarmCategoryNeutronCount, ocrSnapshot, null);
        }

        /**
         * Returns {@code true} when this stream carries any non-zero alarm, fault,
         * tamper, occupancy, OCR, or WGS-84 spatial signal that warrants a sparse
         * row in {@code oscar_archive_schema} for a {@code RAW_TELEMETRY} generation.
         */
        public boolean hasSparseCatalogSignal() {
            return gammaAlarmCount > 0L
                    || neutronAlarmCount > 0L
                    || gammaNeutronAlarmCount > 0L
                    || nonAlarmOccupancyCount > 0L
                    || gammaTrueCount > 0L
                    || neutronTrueCount > 0L
                    || anyAlarmCount > 0L
                    || unadjudicatedAlarmCount > 0L
                    || adjudicatedAlarmCount > 0L
                    || unadjudicatedGammaAlarmCount > 0L
                    || unadjudicatedNeutronAlarmCount > 0L
                    || unadjudicatedGammaNeutronAlarmCount > 0L
                    || adjudicatedGammaAlarmCount > 0L
                    || adjudicatedNeutronAlarmCount > 0L
                    || adjudicatedGammaNeutronAlarmCount > 0L
                    || gammaHighFaultCount > 0L
                    || gammaLowFaultCount > 0L
                    || neutronFaultCount > 0L
                    || neutronHighFaultCount > 0L
                    || extendedOccupancyFaultCount > 0L
                    || tamperTrueCount > 0L
                    || rs350GammaAlarmCount > 0L
                    || rs350NeutronAlarmCount > 0L
                    || alarmCategoryGammaCount > 0L
                    || alarmCategoryNeutronCount > 0L
                    || (ocrSnapshot != null && ocrSnapshot.hasValues())
                    || spatialBounds != null;
        }
    }

    /**
     * Latest known WGS-84 spatial observation for a datastream from {@code oscar_obs_latest},
     * supporting sub-millisecond situational awareness, mobile detector tracking, and
     * external CoT/TAK tactical feed fan-out without opening cold Parquet files.
     */
    public record LatestSpatialPosition(
            long dataStreamId,
            UUID generationId,
            long observationId,
            Long foiId,
            Instant phenomenonTime,
            Instant resultTime,
            double lat,
            double lon,
            Double alt,
            String resultJson) {}

    /**
     * Kept generations paired with the narrowed set of spatial datastream IDs
     * matching the requested WGS-84 spatial bounds.
     */
    public record SpatialPruneResult(
            List<ArchiveGeneration> generations,
            Set<Long> matchedDataStreams) {}

    public record StreamLatestCandidate(
            long dataStreamId,
            long observationId,
            Long foiId,
            Instant phenomenonTime,
            Instant resultTime,
            String resultJson) {}

    public record EventLocatorCandidate(
            String eventId,
            long observationId) {}

    public record CompactedGenerationActivation(
            ArchiveGeneration generation,
            Path manifestPath,
            long parquetBytes,
            String manifestSha256,
            long manifestBytes,
            Path schemaPath,
            String schemaSha256,
            long schemaBytes,
            List<SchemaSnapshot> schemas,
            Map<Long, StreamSummaryCounters> streamSummaries,
            List<StreamLatestCandidate> latestByStream,
            List<EventLocatorCandidate> eventLocators,
            String parityDetail) {}

    public record CompactedRowOwner(
            UUID targetGenerationId,
            String targetSha256,
            String targetProfile,
            long dataStreamId,
            Long foiId,
            int summaryMask) {}

    @FunctionalInterface
    public interface MissingCompactedRowResolver {
        Map<Long, CompactedRowOwner> resolveMissing(Set<Long> observationIds) throws Exception;
    }

    public record DeletingGenerationRecord(
            UUID generationId,
            UUID jobId,
            String sha256,
            List<Path> objectRelativePaths) {}

    public record TelemetryPressureRetirementResult(int generationsRetired, long queuedBytes) {}


    // -------------------------------------------------------------------------
    // Schema migration, reloptions & table maintenance delegates
    // -------------------------------------------------------------------------

    public void migrate() {
        schemaMigrator.migrate();
    }

    static void requireBackupGenerationInventoryBounds(long count, long bytes) throws SQLException {
        ArchiveCatalogSchemaMigrator.requireBackupGenerationInventoryBounds(count, bytes);
    }

    static void ensureAutovacuumReloptions(Statement statement) throws SQLException {
        ArchiveCatalogSchemaMigrator.ensureAutovacuumReloptions(statement);
    }

    static boolean shouldReindexArchiveSchema(long relationBytes, long deadTuples, long liveTuples) {
        return ArchiveCatalogSchemaMigrator.shouldReindexArchiveSchema(relationBytes, deadTuples, liveTuples);
    }

    static boolean shouldMaintainOverlayTable(long totalBytes, long deadTuples, long liveTuples) {
        return ArchiveCatalogSchemaMigrator.shouldMaintainOverlayTable(totalBytes, deadTuples, liveTuples);
    }

    public record CatalogStatsAuditResult(List<String> analyzedTables, List<String> failedTables) {}

    public List<String> analyzeCatalogTablesWithMissingStats() {
        return schemaMigrator.analyzeCatalogTablesWithMissingStats();
    }

    public CatalogStatsAuditResult auditCatalogTablesWithMissingStats() {
        return schemaMigrator.auditCatalogTablesWithMissingStats();
    }

    public void reindexMutableTables(String observationTable, String dataStreamTable) {
        schemaMigrator.reindexMutableTables(observationTable, dataStreamTable);
    }

    public void compactDrainedParentTable(String observationTable, String dataStreamTable) {
        schemaMigrator.compactDrainedParentTable(observationTable, dataStreamTable);
    }

    void setInlineMigrationMaxGenerationsForTesting(int maxGenerations) {
        schemaMigrator.setInlineMigrationMaxGenerationsForTesting(maxGenerations);
    }

    // -------------------------------------------------------------------------
    // Generation lifecycle, job state machine, stage partitions & watermarks
    // -------------------------------------------------------------------------

    public int reclaimInterruptedExportingJobsOnStartup() {
        return generationLifecycle.reclaimInterruptedExportingJobsOnStartup();
    }

    public Optional<RetryableJobWindow> nextRetryableJobWindow(String profile, Instant cutoff) {
        return generationLifecycle.nextRetryableJobWindow(profile, cutoff);
    }

    public Optional<UUID> claimJob(String profile, Instant start, Instant end) {
        return generationLifecycle.claimJob(profile, start, end);
    }

    public void activate(UUID jobId, ArchiveGeneration generation, Path parquetPath,
                         Path manifestPath, long bytes,
                         String manifestSha256, long manifestBytes, Path schemaPath, long schemaBytes,
                         String schemaSha256, List<SchemaSnapshot> schemas,
                         String observationTable, String dataStreamTable, List<String> outputNames) {
        generationLifecycle.activate(
                jobId, generation, parquetPath, manifestPath, bytes,
                manifestSha256, manifestBytes, schemaPath, schemaBytes, schemaSha256,
                schemas, observationTable, dataStreamTable, outputNames);
    }

    public static List<String> attachedStageChildTables(Connection connection, String observations,
                                                        int idScope) throws SQLException {
        return ArchiveGenerationLifecycleCatalog.attachedStageChildTables(connection, observations, idScope);
    }

    public static List<String> attachedStageChildTablesOverlapping(Connection connection, String observations,
                                                                   int idScope, Instant windowStart,
                                                                   Instant windowEnd) throws SQLException {
        return ArchiveGenerationLifecycleCatalog.attachedStageChildTablesOverlapping(
                connection, observations, idScope, windowStart, windowEnd);
    }

    public static List<AttachedStagePartition> attachedStagePartitionsOverlapping(
            Connection connection, String observations, int idScope,
            Instant windowStart, Instant windowEnd) throws SQLException {
        return ArchiveGenerationLifecycleCatalog.attachedStagePartitionsOverlapping(
                connection, observations, idScope, windowStart, windowEnd);
    }

    public static String stageChildrenFromClause(List<String> attachedChildren, String columns) {
        return ArchiveGenerationLifecycleCatalog.stageChildrenFromClause(attachedChildren, columns);
    }

    public void failJob(UUID jobId, Throwable error) {
        generationLifecycle.failJob(jobId, error);
    }

    public void supersedeEmptyJob(UUID jobId, String detail) {
        generationLifecycle.supersedeEmptyJob(jobId, detail);
    }

    public boolean isGenerationRegistered(UUID generationId) {
        return generationLifecycle.isGenerationRegistered(generationId);
    }

    static boolean shouldRetryJob(String state, boolean stale) {
        return ArchiveGenerationLifecycleCatalog.shouldRetryJob(state, stale);
    }

    static int nextRevision(int previousRevision) {
        return ArchiveGenerationLifecycleCatalog.nextRevision(previousRevision);
    }

    public boolean isGenerationQueryVisible(UUID generationId) {
        return generationLifecycle.isGenerationQueryVisible(generationId);
    }

    public Set<UUID> activeOrSealedGenerationIds(Connection connection, Collection<UUID> generationIds)
            throws SQLException {
        return generationLifecycle.activeOrSealedGenerationIds(connection, generationIds);
    }

    public Map<UUID, ArchiveGeneration> activeOrSealedGenerationsByIds(Collection<UUID> generationIds) {
        return generationLifecycle.activeOrSealedGenerationsByIds(generationIds);
    }

    public Optional<Instant> latestWindowEnd(long dataStreamId) {
        return generationLifecycle.latestWindowEnd(dataStreamId);
    }

    public Optional<Instant> latestWindowEnd(String profile) {
        return generationLifecycle.latestWindowEnd(profile);
    }

    public Optional<Instant> latestWindowEnd() {
        return generationLifecycle.latestWindowEnd();
    }

    public Optional<Long> maximumObservationId() {
        return generationLifecycle.maximumObservationId();
    }

    public void recordVerification(UUID generationId, String type, boolean success,
                                   long expectedRows, long actualRows, String detail) {
        generationLifecycle.recordVerification(generationId, type, success, expectedRows, actualRows, detail);
    }

    public List<ArchiveGeneration> unverifiedGenerations(int limit) {
        return generationLifecycle.unverifiedGenerations(limit);
    }

    public void markSealed(UUID generationId) {
        generationLifecycle.markSealed(generationId);
    }

    public boolean hasObservationHold(long observationId) {
        return generationLifecycle.hasObservationHold(observationId);
    }

    public boolean hasQueryVisibleGenerations() {
        return generationLifecycle.hasQueryVisibleGenerations();
    }

    public long countTieredRecords(String observationTable) {
        return generationLifecycle.countTieredRecords(observationTable);
    }

    // -------------------------------------------------------------------------
    // Candidate generation queries & stream presence filters
    // -------------------------------------------------------------------------

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId) {
        return candidateQueries.candidates(start, end, observationId);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams) {
        return candidateQueries.candidates(start, end, observationId, minObservationId, maxObservationId, dataStreams);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime) {
        return candidateQueries.candidates(
                start, end, observationId, minObservationId, maxObservationId, dataStreams, minResultTime);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime,
                                              Instant maxResultTime) {
        return candidateQueries.candidates(
                start, end, observationId, minObservationId, maxObservationId,
                dataStreams, minResultTime, maxResultTime);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime,
                                              Instant maxResultTime, Set<String> allowedProfiles) {
        return candidateQueries.candidates(
                start, end, observationId, minObservationId, maxObservationId,
                dataStreams, minResultTime, maxResultTime, allowedProfiles);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId)
            throws SQLException {
        return candidateQueries.candidates(connection, start, end, observationId);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams)
            throws SQLException {
        return candidateQueries.candidates(
                connection, start, end, observationId, minObservationId, maxObservationId, dataStreams);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime)
            throws SQLException {
        return candidateQueries.candidates(
                connection, start, end, observationId, minObservationId, maxObservationId,
                dataStreams, minResultTime);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime,
                                               Instant maxResultTime)
            throws SQLException {
        return candidateQueries.candidates(
                connection, start, end, observationId, minObservationId, maxObservationId,
                dataStreams, minResultTime, maxResultTime);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime,
                                               Instant maxResultTime, Set<String> allowedProfiles)
            throws SQLException {
        return candidateQueries.candidates(
                connection, start, end, observationId, minObservationId, maxObservationId,
                dataStreams, minResultTime, maxResultTime, allowedProfiles);
    }

    public List<ArchiveGeneration> candidatesForObservationIds(Collection<Long> observationIds) {
        return candidateQueries.candidatesForObservationIds(observationIds);
    }

    public List<ArchiveGeneration> candidatesForObservationIds(
            Collection<Long> observationIds,
            Instant start,
            Instant end,
            Set<Long> dataStreams,
            Instant minResultTime,
            Instant maxResultTime) {
        return candidateQueries.candidatesForObservationIds(
                observationIds, start, end, dataStreams, minResultTime, maxResultTime);
    }

    public List<ArchiveGeneration> candidatesForObservationIds(
            Connection connection, Collection<Long> observationIds) throws SQLException {
        return candidateQueries.candidatesForObservationIds(connection, observationIds);
    }

    public List<ArchiveGeneration> candidatesForObservationIds(
            Connection connection,
            Collection<Long> observationIds,
            Instant start,
            Instant end,
            Set<Long> dataStreams,
            Instant minResultTime,
            Instant maxResultTime) throws SQLException {
        return candidateQueries.candidatesForObservationIds(
                connection, observationIds, start, end, dataStreams, minResultTime, maxResultTime);
    }

    public List<ArchiveGeneration> candidatesPotentiallyNewerThanResultTime(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime) {
        return candidateQueries.candidatesPotentiallyNewerThanResultTime(start, end, dataStreams, minResultTime);
    }

    public List<ArchiveGeneration> candidatesPotentiallyNewerThanResultTime(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Set<String> allowedProfiles) {
        return candidateQueries.candidatesPotentiallyNewerThanResultTime(
                start, end, dataStreams, minResultTime, allowedProfiles);
    }

    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams,
            boolean descending, int batchLimit) {
        return candidateQueries.candidatesInitialClusters(start, end, dataStreams, descending, batchLimit);
    }

    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            boolean descending, int batchLimit) {
        return candidateQueries.candidatesInitialClusters(
                start, end, dataStreams, minResultTime, descending, batchLimit);
    }

    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, int batchLimit) {
        return candidateQueries.candidatesInitialClusters(
                start, end, dataStreams, minResultTime, maxResultTime, descending, batchLimit);
    }

    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, int batchLimit,
            Set<String> allowedProfiles) {
        return candidateQueries.candidatesInitialClusters(
                start, end, dataStreams, minResultTime, maxResultTime, descending, batchLimit, allowedProfiles);
    }

    public CandidateChunk candidatesNextChunk(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, Set<String> allowedProfiles,
            CandidateCursor cursor, int chunkSize) {
        return candidateQueries.candidatesNextChunk(
                start, end, dataStreams, minResultTime, maxResultTime, descending, allowedProfiles, cursor, chunkSize);
    }

    public Set<Long> filterPresentDataStreams(Instant start, Instant end, Collection<Long> dataStreams) {
        return candidateQueries.filterPresentDataStreams(start, end, dataStreams);
    }

    public Set<Long> dataStreamsWithTelemetryProfiles(Collection<Long> dataStreams) {
        return candidateQueries.dataStreamsWithTelemetryProfiles(dataStreams);
    }

    // -------------------------------------------------------------------------
    // Summary & upgrade backfills
    // -------------------------------------------------------------------------

    public void backfillMaxResultTime(UUID generationId, Instant maxResultTime) {
        summaryBackfill.backfillMaxResultTime(generationId, maxResultTime);
    }

    void setBackfillScanBatchSizeForTesting(int scanBatchSize) {
        summaryBackfill.setBackfillScanBatchSizeForTesting(scanBatchSize);
    }

    void resetBackfillCursors() {
        summaryBackfill.resetBackfillCursors();
    }

    boolean hasActiveBackfillCursorForTesting(short flagBit) {
        return summaryBackfill.hasActiveBackfillCursorForTesting(flagBit);
    }

    public boolean hasAtMostGenerations(int maxGenerations) {
        return summaryBackfill.hasAtMostGenerations(maxGenerations);
    }

    public int backfillPendingSchemaUpgradeColumnsBatch(int maxGenerations) {
        return summaryBackfill.backfillPendingSchemaUpgradeColumnsBatch(maxGenerations);
    }

    public int backfillGenerationSummariesBatch(Path archiveRoot, int maxGenerations) {
        return summaryBackfill.backfillGenerationSummariesBatch(archiveRoot, maxGenerations);
    }

    public int backfillExtendedSummaryCountersBatch(Path archiveRoot, int maxGenerations) {
        return summaryBackfill.backfillExtendedSummaryCountersBatch(archiveRoot, maxGenerations);
    }

    public Map<UUID, Map<Long, MutatedBaseSummaryRow>> loadMutatedBaseSummariesByGeneration(
            Collection<UUID> generationIds) {
        return summaryBackfill.loadMutatedBaseSummariesByGeneration(generationIds);
    }

    public void backfillMutatedBaseSummaries(List<MutatedBaseSummaryRow> rows) {
        summaryBackfill.backfillMutatedBaseSummaries(rows);
    }

    public java.util.LinkedHashMap<ArchiveGeneration, Set<Long>> findMutatedGenerationsMissingBaseSummary(
            int maxGenerations) {
        return summaryBackfill.findMutatedGenerationsMissingBaseSummary(maxGenerations);
    }

    public Map<UUID, ParquetArchiveReader.GenerationSummary> generationSummaries(
            Collection<UUID> generationIds, Set<Long> dataStreams) {
        return summaryBackfill.generationSummaries(generationIds, dataStreams);
    }

    // -------------------------------------------------------------------------
    // Schema blobs & sidecars
    // -------------------------------------------------------------------------

    public Optional<String> schemaJson(UUID generationId, long dataStreamId) {
        return schemaCatalog.schemaJson(generationId, dataStreamId);
    }

    public Optional<String> schemaJson(Connection connection, UUID generationId, long dataStreamId)
            throws SQLException {
        return schemaCatalog.schemaJson(connection, generationId, dataStreamId);
    }

    public Optional<SchemaReference> schemaReference(UUID generationId, long dataStreamId) {
        return schemaCatalog.schemaReference(generationId, dataStreamId);
    }

    public Optional<SchemaReference> schemaReference(Connection connection, UUID generationId, long dataStreamId)
            throws SQLException {
        return schemaCatalog.schemaReference(connection, generationId, dataStreamId);
    }

    public List<GenerationStreamSchemaRef> loadSchemaReferences(
            Collection<UUID> generationIds, Set<Long> dataStreams, Set<String> alreadyDecodedHashes) {
        return schemaCatalog.loadSchemaReferences(generationIds, dataStreams, alreadyDecodedHashes);
    }

    public static String computeSchemaSha256(String schemaJson) {
        return ArchiveCatalogSqlSupport.computeSchemaSha256(schemaJson);
    }

    public void recordPersistedSchemaBlobHashes(Collection<String> hashes) {
        schemaCatalog.recordPersistedSchemaBlobHashes(hashes);
    }

    public void ensureSchemaBlobsPersisted(Connection connection,
                                           Map<String, String> schemaJsonByHash) throws SQLException {
        schemaCatalog.ensureSchemaBlobsPersisted(connection, schemaJsonByHash);
    }

    // -------------------------------------------------------------------------
    // Overlays, tombstones, mutation caches & locators
    // -------------------------------------------------------------------------

    public PointLookupStatus lookupOverlayOrTombstone(long observationId, int scope, String profile) {
        return overlayAndLocator.lookupOverlayOrTombstone(observationId, scope, profile);
    }

    public Optional<ArchivedObservation> overlay(long observationId, int scope, String profile) {
        return overlayAndLocator.overlay(observationId, scope, profile);
    }

    public Optional<ArchivedOverlay> overlayWithGeneration(long observationId, int scope, String profile) {
        return overlayAndLocator.overlayWithGeneration(observationId, scope, profile);
    }

    public Optional<ArchivedOverlay> overlayWithGeneration(Connection connection, long observationId,
                                                            int scope, String profile,
                                                            boolean forUpdate) throws SQLException {
        return overlayAndLocator.overlayWithGeneration(connection, observationId, scope, profile, forUpdate);
    }

    public int migrateLegacyOverlaySchemas(int limit) {
        return overlayAndLocator.migrateLegacyOverlaySchemas(limit);
    }

    public void upsertOverlaysBatch(Connection connection, List<OverlayBatchItem> items) throws SQLException {
        overlayAndLocator.upsertOverlaysBatch(connection, items);
    }

    public void upsertOverlay(UUID generationId, ArchivedObservation observation, String schemaJson) {
        overlayAndLocator.upsertOverlay(generationId, observation, schemaJson);
    }

    public void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson) throws SQLException {
        overlayAndLocator.upsertOverlay(connection, generationId, observation, schemaJson);
    }

    public void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson,
                              String schemaHash) throws SQLException {
        overlayAndLocator.upsertOverlay(connection, generationId, observation, schemaJson, schemaHash);
    }

    public void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson,
                              String schemaHash, Integer baseSummaryMask,
                              Long baseDataStreamId, Long baseFoiId) throws SQLException {
        overlayAndLocator.upsertOverlay(
                connection, generationId, observation, schemaJson, schemaHash,
                baseSummaryMask, baseDataStreamId, baseFoiId);
    }

    public Set<Long> activeTombstonedObservationIds(Connection connection,
                                                    Collection<Long> observationIds) throws SQLException {
        return overlayAndLocator.activeTombstonedObservationIds(connection, observationIds);
    }

    public boolean isTombstoned(long observationId) {
        return overlayAndLocator.isTombstoned(observationId);
    }

    public boolean isTombstoned(Connection connection, long observationId) throws SQLException {
        return overlayAndLocator.isTombstoned(connection, observationId);
    }

    public boolean hasObservationMutations() {
        return overlayAndLocator.hasObservationMutations();
    }

    public long countObservationMutations(Set<Long> dataStreams) {
        return overlayAndLocator.countObservationMutations(dataStreams);
    }

    public MutationCounts countObservationMutationBreakdownCached(Set<Long> dataStreams) {
        return overlayAndLocator.countObservationMutationBreakdownCached(dataStreams);
    }

    public MutationCounts countObservationMutationBreakdown(Set<Long> dataStreams) {
        return overlayAndLocator.countObservationMutationBreakdown(dataStreams);
    }

    public Map<Long, ArchivedOverlay> loadVerifiedColdLatestByDataStream(int scope, Set<Long> dataStreams) {
        return overlayAndLocator.loadVerifiedColdLatestByDataStream(scope, dataStreams);
    }

    public Set<Long> mutatedObservationIds(Collection<Long> observationIds) {
        return overlayAndLocator.mutatedObservationIds(observationIds);
    }

    public Set<Long> tombstonedObservationIds(Collection<Long> observationIds) {
        return overlayAndLocator.tombstonedObservationIds(observationIds);
    }

    public Stream<ArchivedOverlay> streamOverlays(int scope, ObsFilter filter,
                                                   Set<Long> dataStreams, Set<Long> fois) {
        return overlayAndLocator.streamOverlays(scope, filter, dataStreams, fois);
    }

    public Stream<ArchivedOverlay> streamOverlays(int scope, ObsFilter filter,
                                                   Set<Long> dataStreams, Set<Long> fois,
                                                   int initialPageSize) {
        return overlayAndLocator.streamOverlays(scope, filter, dataStreams, fois, initialPageSize);
    }

    public long countMatchingOverlays(ObsFilter filter, Set<Long> dataStreams, Set<Long> fois) {
        return overlayAndLocator.countMatchingOverlays(filter, dataStreams, fois);
    }

    public Map<UUID, Set<Long>> mutatedObservationIdsByGeneration(Collection<UUID> generationIds) {
        return overlayAndLocator.mutatedObservationIdsByGeneration(generationIds);
    }

    public Set<Long> mutatedObservationIdsInGenerations(
            Collection<UUID> generationIds, Set<Long> dataStreams) {
        return overlayAndLocator.mutatedObservationIdsInGenerations(generationIds, dataStreams);
    }

    public List<LegacyTombstoneTarget> loadObservationTombstonesMissingDataStream(int limit) {
        return overlayAndLocator.loadObservationTombstonesMissingDataStream(limit);
    }

    public void updateTombstoneDataStreams(Map<Long, Long> dataStreamByObservationId) {
        overlayAndLocator.updateTombstoneDataStreams(dataStreamByObservationId);
    }

    public int getOpenOverlayCursorCount() {
        return overlayAndLocator.getOpenOverlayCursorCount();
    }

    public long getOverlayRowsRead() {
        return overlayAndLocator.getOverlayRowsRead();
    }

    public void tombstone(long observationId, String reason, String policy) {
        overlayAndLocator.tombstone(observationId, reason, policy);
    }

    public void tombstone(long observationId, UUID generationId, String reason, String policy) {
        overlayAndLocator.tombstone(observationId, generationId, reason, policy);
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, String reason, String policy)
            throws SQLException {
        return overlayAndLocator.tombstoneIfAbsent(connection, observationId, generationId, reason, policy);
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        return overlayAndLocator.tombstoneIfAbsent(connection, observationId, generationId, reason, policy, holds);
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId, String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        return overlayAndLocator.tombstoneIfAbsent(
                connection, observationId, generationId, dataStreamId, reason, policy, holds);
    }

    public static String extractEventId(String resultJson) {
        return ArchiveOverlayAndLocatorCatalog.extractEventId(resultJson);
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId,
                                     Integer unmutatedBaseSummaryMask, Long unmutatedBaseFoiId,
                                     String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        return overlayAndLocator.tombstoneIfAbsent(
                connection, observationId, generationId, dataStreamId,
                unmutatedBaseSummaryMask, unmutatedBaseFoiId, reason, policy, holds);
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId,
                                     Integer unmutatedBaseSummaryMask, Long unmutatedBaseFoiId,
                                     boolean eventIdKnown, String eventId,
                                     String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        return overlayAndLocator.tombstoneIfAbsent(
                connection, observationId, generationId, dataStreamId,
                unmutatedBaseSummaryMask, unmutatedBaseFoiId, eventIdKnown, eventId, reason, policy, holds);
    }

    // -------------------------------------------------------------------------
    // Spatial, OCR & CQL summary planning
    // -------------------------------------------------------------------------

    public List<ArchiveGeneration> pruneZeroMatchSummaryCandidates(
            List<ArchiveGeneration> candidates, Set<Long> dataStreams,
            String summaryExpr, String exactEventId) {
        return spatialAndCqlPlanner.pruneZeroMatchSummaryCandidates(candidates, dataStreams, summaryExpr, exactEventId);
    }

    public CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId) {
        return spatialAndCqlPlanner.selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter, dataStreams,
                descending, readerLimit, hasMutations, summarySpec, exactEventId);
    }

    public CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId) {
        return spatialAndCqlPlanner.selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter, dataStreams,
                descending, callerLimit, readerLimit, hasMutations, summarySpec, exactEventId);
    }

    public CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId,
            java.util.function.BiFunction<List<ArchiveGeneration>, Map<UUID, Set<Long>>, Map<UUID, Long>> exactMutatedMatchResolver) {
        return spatialAndCqlPlanner.selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter, dataStreams,
                descending, callerLimit, readerLimit, hasMutations, summarySpec, exactEventId,
                exactMutatedMatchResolver);
    }

    public CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            String exactEventId,
            java.util.function.BiFunction<List<ArchiveGeneration>, Map<UUID, Set<Long>>, Map<UUID, Long>> exactMutatedMatchResolver,
            long offsetForSkip,
            java.util.function.ToLongBiFunction<Instant, Instant> preClusterPrecedingNonColdCount) {
        return spatialAndCqlPlanner.selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter, dataStreams,
                descending, callerLimit, readerLimit, hasMutations, summarySpec, exactEventId,
                exactMutatedMatchResolver, offsetForSkip, preClusterPrecedingNonColdCount);
    }

    public CandidateSelectionPlan selectSummaryMatchedCandidates(
            List<ArchiveGeneration> candidates,
            TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams,
            boolean descending,
            long callerLimit,
            long readerLimit,
            boolean hasMutations,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec,
            String exactEventId,
            java.util.function.BiFunction<List<ArchiveGeneration>, Map<UUID, Set<Long>>, Map<UUID, Long>> exactMutatedMatchResolver,
            long offsetForSkip,
            java.util.function.ToLongBiFunction<Instant, Instant> preClusterPrecedingNonColdCount) {
        return spatialAndCqlPlanner.selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter, dataStreams,
                descending, callerLimit, readerLimit, hasMutations, summarySpec, timeContainedSpec,
                exactEventId, exactMutatedMatchResolver, offsetForSkip, preClusterPrecedingNonColdCount);
    }

    public ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds, String summaryExpr) {
        return spatialAndCqlPlanner.summarizeColdCandidates(
                candidates, phenomenonTimeFilter, dataStreams, mutatedGenerationIds, summaryExpr);
    }

    public ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec) {
        return spatialAndCqlPlanner.summarizeColdCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter, dataStreams, mutatedGenerationIds, summarySpec);
    }

    public ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec) {
        return spatialAndCqlPlanner.summarizeColdCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter, dataStreams,
                mutatedGenerationIds, summarySpec, timeContainedSpec);
    }

    public List<ArchiveGeneration> pruneOcrCandidates(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreams,
            org.geotools.api.filter.Filter cqlFilter) {
        return spatialAndCqlPlanner.pruneOcrCandidates(candidates, dataStreams, cqlFilter);
    }

    public List<ArchiveGeneration> listGenerationsIntersectingBbox(
            Set<Long> dataStreamIds,
            Instant start,
            Instant end,
            double minLat,
            double maxLat,
            double minLon,
            double maxLon) {
        return spatialAndCqlPlanner.listGenerationsIntersectingBbox(
                dataStreamIds, start, end, minLat, maxLat, minLon, maxLon);
    }

    public List<ArchiveGeneration> pruneDisjointSpatialGenerations(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreamIds,
            double minLat,
            double maxLat,
            double minLon,
            double maxLon) {
        return spatialAndCqlPlanner.pruneDisjointSpatialGenerations(
                candidates, dataStreamIds, minLat, maxLat, minLon, maxLon);
    }

    public SpatialPruneResult pruneDisjointSpatialGenerationsAndStreams(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreamIds,
            Double minLat,
            Double maxLat,
            Double minLon,
            Double maxLon,
            boolean allowAntimeridianWrap) {
        return spatialAndCqlPlanner.pruneDisjointSpatialGenerationsAndStreams(
                candidates, dataStreamIds, minLat, maxLat, minLon, maxLon, allowAntimeridianWrap);
    }

    public List<LatestSpatialPosition> selectLatestSpatialPositions(
            Set<Long> dataStreamIds,
            Double minLat,
            Double maxLat,
            Double minLon,
            Double maxLon) {
        return spatialAndCqlPlanner.selectLatestSpatialPositions(dataStreamIds, minLat, maxLat, minLon, maxLon);
    }

    // -------------------------------------------------------------------------
    // Compaction, defragmentation, deletion & telemetry pressure retirement
    // -------------------------------------------------------------------------

    public List<CompactionWindowCandidate> findEligibleUtcDaysForCompaction(
            Instant now, String observationTable, int maxDays) {
        return compactionCatalog.findEligibleUtcDaysForCompaction(now, observationTable, maxDays);
    }

    public List<CompactionWindowCandidate> findEligibleUtcMonthsForConsolidation(
            Instant now, String observationTable, int maxMonths) {
        return compactionCatalog.findEligibleUtcMonthsForConsolidation(now, observationTable, maxMonths);
    }

    public List<CompactionWindowCandidate> findEligibleDailyGenerationsForDefrag(
            Instant now, String observationTable, int minSettledOverlays, int maxGenerations) {
        return compactionCatalog.findEligibleDailyGenerationsForDefrag(
                now, observationTable, minSettledOverlays, maxGenerations);
    }

    public List<CompactionWindowCandidate> findEligibleMonthlyGenerationsForDefrag(
            Instant now, String observationTable, int minSettledOverlays, int maxGenerations) {
        return compactionCatalog.findEligibleMonthlyGenerationsForDefrag(
                now, observationTable, minSettledOverlays, maxGenerations);
    }

    public CompactionSchemaCatalog loadCompactionSchemas(
            Collection<UUID> sourceGenerationIds, String dataStreamTable) {
        return compactionCatalog.loadCompactionSchemas(sourceGenerationIds, dataStreamTable);
    }

    public Map<Long, SchemaSnapshot> loadDataStreamSchemasByIds(
            Collection<Long> streamIds, String dataStreamTable) {
        return compactionCatalog.loadDataStreamSchemasByIds(streamIds, dataStreamTable);
    }

    public Map<Long, FoldedOverlayCandidate> loadSettledOverlaysForFolding(
            Collection<UUID> sourceGenerationIds,
            Instant settledCutoff,
            Instant windowStart,
            Instant windowEnd) {
        return compactionCatalog.loadSettledOverlaysForFolding(
                sourceGenerationIds, settledCutoff, windowStart, windowEnd);
    }

    public Set<Long> loadReferencedObservationIdsOnGenerations(Collection<UUID> sourceGenerationIds) {
        return compactionCatalog.loadReferencedObservationIdsOnGenerations(sourceGenerationIds);
    }

    public boolean activateCompactionSwap(
            List<UUID> sourceGenerationIds,
            List<CompactedGenerationActivation> targetActivations,
            Map<Long, FoldedOverlayCandidate> foldedOverlays,
            Map<Long, CompactedRowOwner> initialRowOwners,
            MissingCompactedRowResolver missingRowResolver,
            String observationTable,
            Instant now) {
        return compactionCatalog.activateCompactionSwap(
                sourceGenerationIds, targetActivations, foldedOverlays,
                initialRowOwners, missingRowResolver, observationTable, now);
    }

    public List<DeletingGenerationRecord> listDrainableDeletingGenerations(Instant unlinkCutoff) {
        return compactionCatalog.listDrainableDeletingGenerations(unlinkCutoff);
    }

    public boolean finalizeDeletedGeneration(UUID generationId, UUID jobId, Instant now) {
        return compactionCatalog.finalizeDeletedGeneration(generationId, jobId, now);
    }

    public boolean hasActiveExportingJobs() {
        return compactionCatalog.hasActiveExportingJobs();
    }

    public long sumDeletingArchiveBytes() {
        return compactionCatalog.sumDeletingArchiveBytes();
    }

    public long countPendingUncompactedEventGenerations() {
        return compactionCatalog.countPendingUncompactedEventGenerations();
    }

    public TelemetryPressureRetirementResult retireOldestUnheldTelemetryGenerationsForPressure(
            Instant windowEndCutoff, long targetBytes, int maxGenerations, Instant now) {
        return compactionCatalog.retireOldestUnheldTelemetryGenerationsForPressure(
                windowEndCutoff, targetBytes, maxGenerations, now);
    }
}
