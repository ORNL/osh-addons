package org.sensorhub.impl.datastore.postgis.store.obs;

import org.geotools.api.filter.Filter;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IDataStreamInfo;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.datastore.DataStoreException;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.api.datastore.obs.ObsStats;
import org.sensorhub.api.datastore.obs.ObsStatsQuery;
import org.sensorhub.impl.datastore.postgis.IdProviderType;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCompactionManager;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveExporter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveLifecycleManager;
import org.sensorhub.impl.datastore.postgis.archive.ImmutableObservationStageManager;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.ProjectedEventColumns;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.archive.UtcJdbcTime;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore;
import org.sensorhub.impl.datastore.postgis.utils.PostgisUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * PostgreSQL/Parquet observation store preserving the standard OSH IObsStore contract.
 * PostgreSQL remains authoritative for metadata and recent observations; immutable
 * Parquet generations are merged transparently with mutation overlays and tombstones.
 */
public class OscarTieredObsStore extends PostgisBatchObsStoreImpl {
    private static final Logger LOG = LoggerFactory.getLogger(OscarTieredObsStore.class);
    private static final Duration IMMUTABLE_RANGE_THROTTLE_WINDOW = Duration.ofSeconds(55);
    private static final Duration MUTABLE_INDEX_REINDEX_INTERVAL = Duration.ofDays(7);
    private static final Duration CATALOG_STATS_AUDIT_INTERVAL = Duration.ofHours(6);
    private static final Duration CATALOG_STATS_RETRY_COOLDOWN = Duration.ofMinutes(10);

    private final TieredArchiveConfig archiveConfig;
    private final ArchiveCatalog archiveCatalog;
    private final ArchiveExporter archiveExporter;
    private final ArchiveLifecycleManager archiveLifecycle;
    private final ParquetArchiveReader archiveReader;
    private final ArchiveCompactionManager archiveCompaction;
    private volatile ImmutableObservationStageManager immutableStage;

    private final TieredQuerySupport querySupport;
    private final TieredCountStrategy countStrategy;
    private final TieredHotColdMergeCoordinator mergeCoordinator;
    private final TieredOverlayTombstoneResolver overlayTombstoneResolver;
    private final TieredMetadataStatsCoordinator metadataStatsCoordinator;
    private final TieredArchiveWindowSizer archiveWindowSizer;

    private final AtomicBoolean storeClosed = new AtomicBoolean();
    private volatile Runnable urgentCommitHook;
    private final Map<Long, PersistedStreamRange> persistedImmutableRanges = new ConcurrentHashMap<>();
    private final ThreadLocal<PendingWriteContext> activeWriteContext = new ThreadLocal<>();
    private final AtomicLong lastMutableReindexEpochMillis =
            new AtomicLong(System.currentTimeMillis());
    private final AtomicLong lastCatalogStatsAuditEpochMillis = new AtomicLong(0L);

    public OscarTieredObsStore(String url, String dbName, String login, String password, String dataStoreName,
                               int idScope, IdProviderType idProviderType, TieredArchiveConfig archiveConfig) {
        super(url, dbName, login, password, dataStoreName, idScope, idProviderType,
                tieredQueryBuilder(dataStoreName, archiveConfig));
        this.archiveConfig = archiveConfig;
        try {
            if (idProviderType != IdProviderType.SEQUENTIAL)
                throw new IllegalArgumentException(
                        "OSCAR tiered observations require sequential IDs for race-free archive publication");
            archiveConfig.validate();
            try (Connection connection = connectionManager.getConnection()) {
                String[] markerQueries = new String[]{
                        queryBuilder.addArchiveGenerationColumnQuery(),
                        queryBuilder.dropUnarchivedTimeIndexQuery(),
                        queryBuilder.createTieredUnadjudicatedAlarmIndexQuery()};
                PostgisUtils.executeQueries(connection, markerQueries);
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot initialize tiered observation markers", e);
            }
            this.archiveCatalog = new ArchiveCatalog(connectionManager::getConnection, dataStoreName, idScope,
                    archiveConfig);
            this.archiveCatalog.migrate();
            if (archiveConfig.enabled && archiveConfig.rootDirectory != null && !archiveConfig.rootDirectory.isBlank()
                    && this.archiveCatalog.hasAtMostGenerations(64)) {
                Path archiveRoot = Path.of(archiveConfig.rootDirectory);
                this.archiveCatalog.backfillPendingSchemaUpgradeColumnsBatch(64);
                this.archiveCatalog.backfillGenerationSummariesBatch(archiveRoot, 64);
                this.archiveCatalog.backfillExtendedSummaryCountersBatch(archiveRoot, 64);
            }
            this.archiveCatalog.maximumObservationId().ifPresent(archiveMaximum ->
                    lastId.accumulateAndGet(archiveMaximum, Math::max));
            this.archiveExporter = new ArchiveExporter(connectionManager::getConnection, archiveCatalog, archiveConfig,
                    idScope, dataStoreName, dataStoreName + "_datastreams");
            this.archiveLifecycle = new ArchiveLifecycleManager(connectionManager::getConnection, archiveCatalog,
                    archiveConfig, dataStoreName);
            this.archiveReader = new ParquetArchiveReader(Path.of(archiveConfig.rootDirectory), archiveConfig);
            if (archiveConfig.enabled && archiveConfig.rootDirectory != null && !archiveConfig.rootDirectory.isBlank()) {
                try {
                    this.archiveReader.prepareScratchRoot();
                } catch (IOException e) {
                    throw new IllegalStateException("Unable to initialize DuckDB scratch root", e);
                }
                this.archiveCompaction = new ArchiveCompactionManager(
                        archiveCatalog,
                        archiveReader,
                        archiveConfig,
                        idScope,
                        dataStoreName,
                        dataStoreName + "_datastreams",
                        this::invalidateRetiredGenerationCaches);
            } else {
                this.archiveCompaction = null;
            }

            // Wire all collaborators BEFORE drainDeletingGenerations so compaction
            // retirement callbacks never observe partially initialized collaborators.
            Supplier<ImmutableObservationStageManager> stageSupplier = () -> this.immutableStage;
            this.querySupport = new TieredQuerySupport(
                    idScope,
                    archiveConfig,
                    archiveCatalog,
                    archiveReader,
                    () -> this.dataStreamStore,
                    () -> this.foiStore,
                    stageSupplier,
                    super::getDataStreamInfo);
            this.countStrategy = new TieredCountStrategy(
                    getDatastoreName(),
                    idScope,
                    archiveConfig,
                    archiveCatalog,
                    archiveReader,
                    connectionManager::getConnection,
                    queryBuilder,
                    stageSupplier,
                    querySupport,
                    this::selectEntries,
                    storeClosed);
            TieredHotColdMergeCoordinator.HotTierReader hotReader =
                    new TieredHotColdMergeCoordinator.HotTierReader() {
                        @Override
                        public Stream<Entry<BigId, IObsData>> selectEntries(
                                ObsFilter filter, Set<ObsField> fields,
                                boolean parentTableOnly, int initialPageSize) {
                            return OscarTieredObsStore.super.selectEntries(
                                    filter, fields, parentTableOnly, initialPageSize);
                        }

                        @Override
                        public Stream<Entry<BigId, IObsData>> selectLatestPerDataStreamEntries(
                                ObsFilter filter, Set<ObsField> fields,
                                boolean parentTableOnly, int initialPageSize,
                                Function<String, String> candidatePredicateByAlias) {
                            return OscarTieredObsStore.super.selectLatestPerDataStreamEntries(
                                    filter, fields, parentTableOnly, initialPageSize, candidatePredicateByAlias);
                        }

                        @Override
                        public Stream<Entry<BigId, IObsData>> selectEntriesWithCondition(
                                ObsFilter filter, Set<ObsField> fields,
                                boolean parentTableOnly, int initialPageSize,
                                String extraWhereClause) {
                            return OscarTieredObsStore.super.selectEntriesWithCondition(
                                    filter, fields, parentTableOnly, initialPageSize, extraWhereClause);
                        }
                    };
            this.mergeCoordinator = new TieredHotColdMergeCoordinator(
                    idScope,
                    archiveConfig,
                    archiveCatalog,
                    archiveReader,
                    queryBuilder,
                    querySupport,
                    countStrategy,
                    hotReader);
            TieredOverlayTombstoneResolver.MutationHost mutationHost =
                    new TieredOverlayTombstoneResolver.MutationHost() {
                        @Override
                        public IObsData getHot(BigId key) {
                            return OscarTieredObsStore.super.get(key);
                        }

                        @Override
                        public Stream<BigId> selectKeys(ObsFilter filter) {
                            return OscarTieredObsStore.this.selectKeys(filter);
                        }

                        @Override
                        public void commitPending() throws DataStoreException {
                            OscarTieredObsStore.this.commit();
                        }

                        @Override
                        public void flushPendingForIds(Collection<Long> observationIds)
                                throws DataStoreException {
                            OscarTieredObsStore.this.flushPendingForIds(observationIds);
                        }

                        @Override
                        public void beforeRemoveBatchRevalidation(List<BigId> candidateIds) {
                            OscarTieredObsStore.this.beforeRemoveBatchRevalidation(candidateIds);
                        }

                        @Override
                        public void afterRemoveBatchLocked(List<BigId> candidateIds) {
                            OscarTieredObsStore.this.afterRemoveBatchLocked(candidateIds);
                        }

                        @Override
                        public Optional<IObsData> readCold(ObsFilter filter) {
                            return OscarTieredObsStore.this.mergeCoordinator.readCold(filter);
                        }
                    };
            this.overlayTombstoneResolver = new TieredOverlayTombstoneResolver(
                    getDatastoreName(),
                    idScope,
                    archiveConfig,
                    archiveCatalog,
                    archiveReader,
                    connectionManager::getConnection,
                    queryBuilder,
                    stageSupplier,
                    querySupport,
                    mutationHost);
            this.metadataStatsCoordinator = new TieredMetadataStatsCoordinator(
                    getDatastoreName(),
                    idScope,
                    archiveConfig,
                    archiveCatalog,
                    archiveReader,
                    connectionManager::getConnection,
                    queryBuilder,
                    stageSupplier,
                    querySupport,
                    this::selectEntries,
                    this::selectAllFilter);
            this.archiveWindowSizer = new TieredArchiveWindowSizer(
                    connectionManager::getConnection,
                    getDatastoreName(),
                    () -> getDataStreams().getDatastoreName(),
                    idScope,
                    archiveConfig);

            if (this.archiveCompaction != null) {
                // Startup executes synchronously on ModuleRegistry's 60-second datastore
                // load thread. Drain DELETING generations and sweep only today/yesterday
                // and touched parent directories so 10-year (3,652+ date-partition) archive
                // trees never stall boot on cold filesystem caches; the first background
                // lifecycle tick runs the initial full-tree reconciliation sweep instead.
                this.archiveCompaction.drainDeletingGenerations(Instant.now(), false);
            }
            if (archiveConfig.enabled) {
                this.overlayTombstoneResolver.backfillLegacyTombstoneDataStreams(2_000);
                this.immutableStage = new ImmutableObservationStageManager(
                        connectionManager::getConnection, archiveCatalog, archiveConfig,
                        dataStoreName, dataStoreName + "_datastreams", idScope);
                this.immutableStage.initialize();
            } else {
                this.immutableStage = null;
            }
            if (archiveConfig.enabled && archiveConfig.rootDirectory != null && !archiveConfig.rootDirectory.isBlank()) {
                this.countStrategy.startBackgroundBackfill(dataStoreName);
            }
        } catch (RuntimeException | Error failure) {
            storeClosed.set(true);
            try {
                super.close();
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    @Override
    public void close() {
        storeClosed.set(true);
        if (countStrategy != null)
            countStrategy.stopBackgroundBackfill();
        super.close();
    }

    private static QueryBuilderObsStore tieredQueryBuilder(
            String dataStoreName, TieredArchiveConfig archiveConfig) {
        Objects.requireNonNull(archiveConfig, "archiveConfig");
        // Validate before the superclass opens PostgreSQL or creates a table.
        // A mistyped primary-mode configuration must fail without leaving a
        // partially initialized schema with the wrong index profile.
        archiveConfig.validate();
        return new QueryBuilderObsStore(dataStoreName, false);
    }

    public ArchiveCatalog getArchiveCatalog() {
        return archiveCatalog;
    }

    public TieredArchiveConfig getArchiveConfig() {
        return archiveConfig;
    }

    public ParquetArchiveReader getArchiveReader() {
        return archiveReader;
    }

    public ArchiveCompactionManager getArchiveCompactionManager() {
        return archiveCompaction;
    }

    public ArchiveCompactionManager.CompactionCycleSummary runCompactionCycle(Instant now) {
        if (archiveCompaction == null)
            return new ArchiveCompactionManager.CompactionCycleSummary(0, 0, 0, 0);
        return archiveCompaction.runCompactionCycle(now);
    }

    public ArchiveCompactionManager.CompactionHealthSnapshot getCompactionHealthSnapshot() {
        if (archiveCompaction == null)
            return null;
        return archiveCompaction.getHealthSnapshot();
    }

    public int drainDeletingGenerations(Instant now) {
        if (archiveCompaction == null)
            return 0;
        return archiveCompaction.drainDeletingGenerations(now);
    }

    public ArchiveCompactionManager.TelemetryPressureResult enforceTelemetryStoragePressure(Instant now) {
        if (archiveCompaction == null)
            return new ArchiveCompactionManager.TelemetryPressureResult(0, false, 0, 0L);
        return archiveCompaction.enforceTelemetryStoragePressure(now);
    }

    private void invalidateRetiredGenerationCaches(Collection<UUID> retiredGenerationIds) {
        if (retiredGenerationIds == null || retiredGenerationIds.isEmpty())
            return;
        Set<UUID> retiredSet = new HashSet<>(retiredGenerationIds);
        overlayTombstoneResolver.invalidateRetiredGenerations(retiredSet);
        countStrategy.invalidateRetiredGenerations(retiredSet);
        mergeCoordinator.invalidateRetiredGenerations();
        querySupport.invalidateRetiredGenerations(retiredSet);
    }

    public boolean isParquetPrimary() {
        return archiveConfig.enabled;
    }

    void evictDataStreamCaches(long dataStreamId) {
        querySupport.evictDataStreamCaches(dataStreamId);
        mergeCoordinator.evictDataStreamCaches(dataStreamId);
    }

    void clearDataStreamCaches() {
        querySupport.clearDataStreamCaches();
        mergeCoordinator.clearDataStreamCaches();
    }

    /**
     * Registers an optional non-blocking coalesced commit wakeup invoked outside
     * {@code pendingLock} when an alarming occupancy observation is queued.
     */
    public void setUrgentCommitHook(Runnable urgentCommitHook) {
        this.urgentCommitHook = urgentCommitHook;
    }

    @Override
    public BigId add(IObsData obs) {
        if (obs != null && querySupport.isLiveOnlyDataStream(obs.getDataStreamID()))
            return null;
        return super.add(obs);
    }

    @Override
    protected void afterObservationQueued(PreparedObservation snapshot) {
        Runnable hook = this.urgentCommitHook;
        if (hook == null || snapshot == null || storeClosed.get())
            return;
        if (!querySupport.isOccupancyDataStream(snapshot.dataStreamId))
            return;
        if (ProjectedEventColumns.hasAlarmFlag(snapshot.resultJson)) {
            try {
                hook.run();
            } catch (RuntimeException e) {
                LOG.warn("Urgent alarm batch-commit wakeup failed; periodic batch commit will flush", e);
            }
        }
    }

    /**
     * Pins metadata already loaded by a coordinated datastream removal. Hot
     * observation decoding can then proceed while that metadata store's sole
     * connection remains occupied by the outer hold-barrier transaction.
     */
    <T> T withPinnedDataStreamSchema(long dataStreamId, IDataStreamInfo schema,
                                     Supplier<T> operation) {
        return querySupport.withPinnedDataStreamSchema(dataStreamId, schema, operation);
    }

    @Override
    protected IDataStreamInfo getDataStreamInfo(BigId dataStreamId) {
        return querySupport.getDataStreamInfo(dataStreamId);
    }

    /** Visible to health checks and cursor-lifecycle regression tests. */
    public int getOpenArchiveCursorCount() {
        return archiveReader.getOpenCursorCount();
    }

    public void maintainArchiveLifecycle() {
        archiveLifecycle.maintain();
        ImmutableObservationStageManager stage = this.immutableStage;
        if (stage != null)
            stage.retireVerifiedPartitions();
        if (archiveCompaction != null) {
            Instant lifecycleNow = Instant.now();
            archiveCompaction.enforceTelemetryStoragePressure(lifecycleNow);
            archiveCompaction.drainDeletingGenerations(lifecycleNow);
        }
        countStrategy.maintainLifecycleBackfills(Path.of(archiveConfig.rootDirectory));
        archiveCatalog.migrateLegacyOverlaySchemas(250);
        overlayTombstoneResolver.backfillLegacyTombstoneDataStreams(500);
        long now = System.currentTimeMillis();
        long previousStatsAudit = lastCatalogStatsAuditEpochMillis.get();
        if ((previousStatsAudit == 0L || now - previousStatsAudit >= CATALOG_STATS_AUDIT_INTERVAL.toMillis()) &&
                lastCatalogStatsAuditEpochMillis.compareAndSet(previousStatsAudit, now)) {
            boolean needsRetryCooldown = false;
            try {
                ArchiveCatalog.CatalogStatsAuditResult auditResult =
                        archiveCatalog.auditCatalogTablesWithMissingStats();
                if (!auditResult.analyzedTables().isEmpty()) {
                    LOG.info("Refreshed missing PostgreSQL planner statistics via non-blocking ANALYZE on {}",
                            auditResult.analyzedTables());
                }
                if (!auditResult.failedTables().isEmpty()) {
                    LOG.warn("Best-effort catalog statistics audit had per-table failures on {}; retrying after cooldown",
                            auditResult.failedTables());
                    needsRetryCooldown = true;
                }
            } catch (RuntimeException statsErr) {
                LOG.warn("Best-effort catalog statistics audit failed; retrying after cooldown", statsErr);
                needsRetryCooldown = true;
            }
            if (needsRetryCooldown) {
                long retryMarker = Math.max(1L,
                        now - CATALOG_STATS_AUDIT_INTERVAL.toMillis() + CATALOG_STATS_RETRY_COOLDOWN.toMillis());
                lastCatalogStatsAuditEpochMillis.compareAndSet(now, retryMarker);
            }
        }
        long previous = lastMutableReindexEpochMillis.get();
        if (now - previous >= MUTABLE_INDEX_REINDEX_INTERVAL.toMillis() &&
                lastMutableReindexEpochMillis.compareAndSet(previous, now)) {
            reindexMutableHotTables();
        }
    }

    public int migrateLegacyOverlaySchemas(int limit) {
        return archiveCatalog.migrateLegacyOverlaySchemas(limit);
    }

    /**
     * Rebuilds B-tree indexes online on the mutable observation parent table
     * and companion datastream metadata table to prevent multi-year index bloat.
     */
    public boolean stageLegacyAllowlistedRowsBatch() {
        ImmutableObservationStageManager stage = this.immutableStage;
        return stage != null && stage.stageLegacyAllowlistedRowsBatch();
    }

    public void reindexMutableHotTables() {
        archiveCatalog.reindexMutableTables(getDatastoreName(), getDataStreams().getDatastoreName());
    }

    public void compactDrainedMutableHotTables() {
        archiveCatalog.compactDrainedParentTable(getDatastoreName(), getDataStreams().getDatastoreName());
    }

    /** Physical short-lived stage state exposed for health and regression probes. */
    public List<ImmutableObservationStageManager.PartitionState> getImmutableStagePartitions() {
        ImmutableObservationStageManager stage = this.immutableStage;
        return stage == null ? List.of() : stage.listPartitions();
    }

    /** Oldest database receipt still present in the disposable raw stage. */
    public Optional<Instant> getOldestImmutableStageReceipt() {
        ImmutableObservationStageManager stage = this.immutableStage;
        return stage == null ? Optional.empty() : stage.oldestReceivedAt();
    }

    public Optional<ArchiveGeneration> archiveWindow(Instant start, Instant end, String profile) {
        if (archiveCompaction != null && start != null)
            archiveCompaction.markDirtyDate(start);
        return archiveExporter.exportWindow(start, end, profile);
    }

    /**
     * Natural-key corrections must never rewrite a base row that belongs to a
     * query-visible immutable archive generation. The guarded PostgreSQL
     * upsert leaves that row untouched; {@link #reconcileProtectedObservations}
     * records the logical replacement in the generation-owned overlay within
     * the same database transaction.
     */
    @Override
    protected String preparedObservationUpsertQuery() {
        return queryBuilder.insertTieredObsPreparedQuery();
    }

    @Override
    protected void beforeObservationWrite(Connection connection,
                                          Collection<PreparedObservation> observations)
            throws Exception {
        if (archiveConfig.enabled) {
            archiveCatalog.lockForMutation(connection, observations.stream()
                    .map(observation -> observation.id)
                    .toList());
        }
        ImmutableObservationStageManager stage = this.immutableStage;
        if (stage != null) {
            List<ImmutableObservationStageManager.Route> routes = new ArrayList<>(observations.size());
            Map<Long, Boolean> immutableByDataStream = new HashMap<>();
            Map<Long, DataStreamRange> immutableRanges = new HashMap<>();
            for (PreparedObservation observation : observations) {
                Boolean immutable = immutableByDataStream.get(observation.dataStreamId);
                if (immutable == null) {
                    immutable = querySupport.isImmutableDataStreamStrict(observation.dataStreamId);
                    immutableByDataStream.put(observation.dataStreamId, immutable);
                }
                routes.add(new ImmutableObservationStageManager.Route(
                        observation.dataStreamId, observation.phenomenonTime, immutable));
                if (immutable)
                    immutableRanges.computeIfAbsent(observation.dataStreamId,
                                    ignored -> new DataStreamRange())
                            .include(observation.phenomenonTime, observation.resultTime);
            }
            ImmutableObservationStageManager.PreparedWriteBatch stageBatch =
                    stage.prepareWriteBatch(connection, routes);
            Map<Long, DataStreamRange> appliedRangeUpdates =
                    updateImmutableDataStreamRanges(connection, immutableRanges);
            activeWriteContext.set(new PendingWriteContext(
                    stageBatch, immutableByDataStream, appliedRangeUpdates));
        } else if (archiveConfig.enabled) {
            activeWriteContext.set(new PendingWriteContext(null, Map.of(), Map.of()));
        }
    }

    @Override
    protected void executeObservationUpsertBatch(Connection connection,
                                                 Collection<PreparedObservation> observations,
                                                 boolean singleRow) throws SQLException {
        if (observations.isEmpty())
            return;
        PendingWriteContext ctx = activeWriteContext.get();
        ImmutableObservationStageManager stage = this.immutableStage;
        if (stage == null || ctx == null || ctx.stageBatch == null) {
            super.executeObservationUpsertBatch(connection, observations, singleRow);
            return;
        }
        Map<String, List<PreparedObservation>> byChildTable = null;
        List<PreparedObservation> parentObservations = null;
        for (PreparedObservation observation : observations) {
            Boolean immutable = ctx.immutableByDataStream.get(observation.dataStreamId);
            String childTable = Boolean.TRUE.equals(immutable)
                    ? ctx.stageBatch.childTableFor(observation.phenomenonTime)
                    : null;
            if (childTable != null) {
                if (byChildTable == null)
                    byChildTable = new LinkedHashMap<>();
                byChildTable.computeIfAbsent(childTable, ignored -> new ArrayList<>())
                        .add(observation);
            } else {
                if (parentObservations == null)
                    parentObservations = new ArrayList<>();
                parentObservations.add(observation);
            }
        }
        if (byChildTable != null) {
            for (Map.Entry<String, List<PreparedObservation>> entry : byChildTable.entrySet()) {
                String sql = stage.directChildUpsertQuery(entry.getKey());
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    if (singleRow) {
                        for (PreparedObservation observation : entry.getValue()) {
                            bindPreparedObservation(statement, observation);
                            statement.executeUpdate();
                        }
                    } else {
                        for (PreparedObservation observation : entry.getValue()) {
                            bindPreparedObservation(statement, observation);
                            statement.addBatch();
                        }
                        statement.executeBatch();
                    }
                }
            }
        }
        if (parentObservations != null) {
            super.executeObservationUpsertBatch(connection, parentObservations, singleRow);
        }
    }

    @Override
    protected void afterObservationWriteCommitted() {
        PendingWriteContext ctx = activeWriteContext.get();
        if (ctx == null)
            return;
        if (ctx.stageBatch != null) {
            ctx.stageBatch.confirmCommitted();
        }
        if (ctx.appliedRangeUpdates != null && !ctx.appliedRangeUpdates.isEmpty()) {
            for (Map.Entry<Long, DataStreamRange> entry : ctx.appliedRangeUpdates.entrySet()) {
                persistedImmutableRanges.compute(entry.getKey(), (id, existing) ->
                        existing == null
                                ? new PersistedStreamRange(
                                        entry.getValue().minimumPhenomenon,
                                        entry.getValue().maximumPhenomenon,
                                        entry.getValue().minimumResult,
                                        entry.getValue().maximumResult)
                                : existing.merge(entry.getValue()));
            }
        }
        if (ctx.appliedOverlayCorrections) {
            archiveCatalog.invalidateMutationBreakdownCache();
        }
    }

    @Override
    protected void clearPreparedObservationWriteState() {
        activeWriteContext.remove();
    }

    private Map<Long, DataStreamRange> updateImmutableDataStreamRanges(
            Connection connection,
            Map<Long, DataStreamRange> ranges) throws SQLException {
        if (ranges.isEmpty())
            return Map.of();
        List<Map.Entry<Long, DataStreamRange>> toUpdate = null;
        for (Map.Entry<Long, DataStreamRange> entry : ranges.entrySet()) {
            PersistedStreamRange cached = persistedImmutableRanges.get(entry.getKey());
            if (cached == null || cached.needsUpdate(entry.getValue())) {
                if (toUpdate == null)
                    toUpdate = new ArrayList<>(ranges.size());
                toUpdate.add(entry);
            }
        }
        if (toUpdate == null || toUpdate.isEmpty())
            return Map.of();

        String sql = "UPDATE " + getDataStreams().getDatastoreName() + " SET " +
                "min_phenomenon_time=LEAST(COALESCE(min_phenomenon_time,?),?)," +
                "max_phenomenon_time=GREATEST(COALESCE(max_phenomenon_time,?),?)," +
                "min_result_time=CASE WHEN ?::timestamp IS NULL THEN min_result_time ELSE " +
                "LEAST(COALESCE(min_result_time,?::timestamp),?::timestamp) END," +
                "max_result_time=CASE WHEN ?::timestamp IS NULL THEN max_result_time ELSE " +
                "GREATEST(COALESCE(max_result_time,?::timestamp),?::timestamp) END " +
                "WHERE id=? AND (" +
                "min_phenomenon_time IS NULL OR ? < min_phenomenon_time OR " +
                "max_phenomenon_time IS NULL OR ? >= max_phenomenon_time + interval '60 seconds' OR " +
                "(?::timestamp IS NOT NULL AND (min_result_time IS NULL OR ?::timestamp < min_result_time)) OR " +
                "(?::timestamp IS NOT NULL AND (max_result_time IS NULL OR ?::timestamp >= max_result_time + interval '60 seconds'))" +
                ")";
        int[] counts;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            for (Map.Entry<Long, DataStreamRange> entry : toUpdate) {
                DataStreamRange range = entry.getValue();
                UtcJdbcTime.setInstant(statement, 1, range.minimumPhenomenon);
                UtcJdbcTime.setInstant(statement, 2, range.minimumPhenomenon);
                UtcJdbcTime.setInstant(statement, 3, range.maximumPhenomenon);
                UtcJdbcTime.setInstant(statement, 4, range.maximumPhenomenon);
                bindNullableInstant(statement, 5, range.minimumResult);
                bindNullableInstant(statement, 6, range.minimumResult);
                bindNullableInstant(statement, 7, range.minimumResult);
                bindNullableInstant(statement, 8, range.maximumResult);
                bindNullableInstant(statement, 9, range.maximumResult);
                bindNullableInstant(statement, 10, range.maximumResult);
                statement.setLong(11, entry.getKey());
                UtcJdbcTime.setInstant(statement, 12, range.minimumPhenomenon);
                UtcJdbcTime.setInstant(statement, 13, range.maximumPhenomenon);
                bindNullableInstant(statement, 14, range.minimumResult);
                bindNullableInstant(statement, 15, range.minimumResult);
                bindNullableInstant(statement, 16, range.maximumResult);
                bindNullableInstant(statement, 17, range.maximumResult);
                statement.addBatch();
            }
            counts = statement.executeBatch();
        }
        Map<Long, DataStreamRange> applied = null;
        for (int i = 0; i < toUpdate.size(); i++) {
            int updated = i < counts.length ? counts[i] : 0;
            if (updated > 0 || updated == Statement.SUCCESS_NO_INFO) {
                if (applied == null)
                    applied = new HashMap<>(toUpdate.size() * 2);
                Map.Entry<Long, DataStreamRange> entry = toUpdate.get(i);
                applied.put(entry.getKey(), entry.getValue());
            }
        }
        return applied == null ? Map.of() : applied;
    }

    private record PersistedStreamRange(
            Instant minPhenomenon,
            Instant maxPhenomenon,
            Instant minResult,
            Instant maxResult) {
        boolean needsUpdate(DataStreamRange candidate) {
            if (minPhenomenon == null || candidate.minimumPhenomenon.isBefore(minPhenomenon))
                return true;
            if (maxPhenomenon == null ||
                    !candidate.maximumPhenomenon.isBefore(maxPhenomenon.plus(IMMUTABLE_RANGE_THROTTLE_WINDOW)))
                return true;
            if (candidate.minimumResult != null &&
                    (minResult == null || candidate.minimumResult.isBefore(minResult)))
                return true;
            if (candidate.maximumResult != null &&
                    (maxResult == null ||
                            !candidate.maximumResult.isBefore(maxResult.plus(IMMUTABLE_RANGE_THROTTLE_WINDOW))))
                return true;
            return false;
        }

        PersistedStreamRange merge(DataStreamRange applied) {
            Instant nextMinPhen = minPhenomenon == null || applied.minimumPhenomenon.isBefore(minPhenomenon)
                    ? applied.minimumPhenomenon : minPhenomenon;
            Instant nextMaxPhen = maxPhenomenon == null || applied.maximumPhenomenon.isAfter(maxPhenomenon)
                    ? applied.maximumPhenomenon : maxPhenomenon;
            Instant nextMinRes = minResult;
            if (applied.minimumResult != null && (nextMinRes == null || applied.minimumResult.isBefore(nextMinRes))) {
                nextMinRes = applied.minimumResult;
            }
            Instant nextMaxRes = maxResult;
            if (applied.maximumResult != null && (nextMaxRes == null || applied.maximumResult.isAfter(nextMaxRes))) {
                nextMaxRes = applied.maximumResult;
            }
            return new PersistedStreamRange(nextMinPhen, nextMaxPhen, nextMinRes, nextMaxRes);
        }
    }

    private static final class PendingWriteContext {
        final ImmutableObservationStageManager.PreparedWriteBatch stageBatch;
        final Map<Long, Boolean> immutableByDataStream;
        final Map<Long, DataStreamRange> appliedRangeUpdates;
        boolean appliedOverlayCorrections;

        PendingWriteContext(ImmutableObservationStageManager.PreparedWriteBatch stageBatch,
                            Map<Long, Boolean> immutableByDataStream,
                            Map<Long, DataStreamRange> appliedRangeUpdates) {
            this.stageBatch = stageBatch;
            this.immutableByDataStream = immutableByDataStream;
            this.appliedRangeUpdates = appliedRangeUpdates;
        }
    }

    private static void bindNullableInstant(PreparedStatement statement, int index,
                                            Instant value) throws SQLException {
        if (value == null)
            statement.setNull(index, Types.TIMESTAMP);
        else
            UtcJdbcTime.setInstant(statement, index, value);
    }

    private static final class DataStreamRange {
        private Instant minimumPhenomenon;
        private Instant maximumPhenomenon;
        private Instant minimumResult;
        private Instant maximumResult;

        void include(Instant phenomenon, Instant result) {
            if (phenomenon == null)
                throw new IllegalArgumentException(
                        "Immutable detector observations require a phenomenon time");
            minimumPhenomenon = minimumPhenomenon == null || phenomenon.isBefore(minimumPhenomenon)
                    ? phenomenon : minimumPhenomenon;
            maximumPhenomenon = maximumPhenomenon == null || phenomenon.isAfter(maximumPhenomenon)
                    ? phenomenon : maximumPhenomenon;
            if (result != null) {
                minimumResult = minimumResult == null || result.isBefore(minimumResult)
                        ? result : minimumResult;
                maximumResult = maximumResult == null || result.isAfter(maximumResult)
                        ? result : maximumResult;
            }
        }
    }

    @Override
    protected Instant getStoredPhenomenonTimeHighWater(long dataStreamId) {
        Instant hot = super.getStoredPhenomenonTimeHighWater(dataStreamId);
        if (!archiveConfig.enabled)
            return hot;
        Instant cold = archiveCatalog.latestWindowEnd(dataStreamId).orElse(null);
        if (hot == null)
            return cold;
        return cold == null || hot.isAfter(cold) ? hot : cold;
    }

    @Override
    protected Long findStoredObservationId(PreparedObservation observation) {
        Long hot = super.findStoredObservationId(observation);
        if (hot != null || !archiveConfig.enabled)
            return hot;
        return overlayTombstoneResolver.findArchivedNaturalKey(observation)
                .map(match -> match.observation().id())
                .orElse(null);
    }

    @Override
    protected Set<Long> reconcileProtectedObservations(Connection connection,
                                                        Collection<PreparedObservation> observations)
            throws Exception {
        TieredOverlayTombstoneResolver.ReconcileResult result =
                overlayTombstoneResolver.reconcileProtectedObservations(
                        connection, observations, isCurrentBatchMayContainStoredReplay());
        if (result.appliedOverlayCorrections()) {
            PendingWriteContext ctx = activeWriteContext.get();
            if (ctx != null)
                ctx.appliedOverlayCorrections = true;
        }
        return result.protectedHotIds();
    }

    /** Returns the oldest unarchived eligible row, including late arrivals. */
    public Optional<Instant> nextArchiveWindowStart(Instant cutoff, String profile) {
        return archiveWindowSizer.nextArchiveWindowStart(cutoff, profile);
    }

    /** Reclaims an exact failed/stale window before normal full-hour work. */
    public Optional<ArchiveCatalog.RetryableJobWindow> nextRetryableArchiveWindow(
            Instant cutoff, String profile) {
        return archiveCatalog.nextRetryableJobWindow(profile, cutoff);
    }

    /** Marks interrupted in-flight {@code EXPORTING} jobs as {@code FAILED} on module startup. */
    public int reclaimInterruptedExportingJobsOnStartup() {
        return archiveCatalog.reclaimInterruptedExportingJobsOnStartup();
    }

    /**
     * Measures at most {@code rowCap + 1} candidates using the same uncompressed-byte
     * accounting as {@link ArchiveExporter}.
     */
    public ArchiveCandidateFootprint measureArchiveCandidates(Instant start, Instant end, long rowCap) {
        return archiveWindowSizer.measureArchiveCandidates(start, end, rowCap);
    }

    /** Selects the largest deterministic prefix that satisfies both generation caps. */
    public Instant selectArchiveWindowEnd(Instant start, Instant proposedEnd) {
        return archiveWindowSizer.selectArchiveWindowEnd(start, proposedEnd);
    }

    /** Deterministic UTC window bisection, clamped to the documented one-second minimum. */
    public static Instant bisectArchiveWindowEnd(Instant start, Instant end) {
        return TieredArchiveWindowSizer.bisectArchiveWindowEnd(start, end);
    }

    /** Counts at most cap+1 rows for compatibility with existing diagnostics. */
    public long countArchiveCandidates(Instant start, Instant end, long cap) {
        return archiveWindowSizer.countArchiveCandidates(start, end, cap);
    }

    public record ArchiveCandidateFootprint(long rowCount, long estimatedUncompressedBytes,
                                            Instant earliestPhenomenonTime) {
        public ArchiveCandidateFootprint {
            if (rowCount < 0 || estimatedUncompressedBytes < 0)
                throw new IllegalArgumentException("Archive candidate footprint must not be negative");
            if ((rowCount == 0) != (earliestPhenomenonTime == null))
                throw new IllegalArgumentException(
                        "Archive candidate time must be present exactly when rows are present");
        }
    }

    @Override
    public Stream<Entry<BigId, IObsData>> selectEntries(ObsFilter filter, Set<ObsField> fields) {
        return mergeCoordinator.selectEntries(filter, fields);
    }

    @Override
    public Stream<Entry<BigId, IObsData>> selectEntries(
            ObsFilter filter, Set<ObsField> fields, long offset) {
        return mergeCoordinator.selectEntries(filter, fields, offset, this::selectEntries);
    }

    public long getDecodedArchivedResultCountForTesting() {
        return querySupport.getDecodedArchivedResultCountForTesting();
    }

    public long getColdCandidateChunksFetchedForTesting() {
        return mergeCoordinator.getColdCandidateChunksFetchedForTesting();
    }

    public void resetColdCandidateChunksFetchedForTesting() {
        mergeCoordinator.resetColdCandidateChunksFetchedForTesting();
    }

    public void setColdChunkLimitsForTesting(int initialLimit, int subsequentLimit) {
        mergeCoordinator.setColdChunkLimitsForTesting(initialLimit, subsequentLimit);
    }

    public Set<String> resolveAllowedProfilesForDataStreams(Set<Long> dataStreams) {
        return querySupport.resolveAllowedProfilesForDataStreams(dataStreams);
    }

    public Set<String> resolveAllowedProfilesForQuery(Set<Long> dataStreams, Filter cqlFilter) {
        return querySupport.resolveAllowedProfilesForQuery(dataStreams, cqlFilter);
    }

    static Instant minResultTimeBound(ObsFilter filter) {
        return TieredQuerySupport.minResultTimeBound(filter);
    }

    static Instant maxResultTimeBound(ObsFilter filter) {
        return TieredQuerySupport.maxResultTimeBound(filter);
    }

    /**
     * Defers opening a resource-backed stream (such as a cold DuckDB Parquet
     * cursor or JDBC overlay cursor) until terminal iteration actually begins,
     * while propagating explicit {@link Stream#close()} if opened.
     */
    static <T> Stream<T> lazyStream(Supplier<Stream<T>> supplier) {
        return TieredStreamCombinators.lazyStream(supplier);
    }

    /** Closes the upstream stream as soon as its externally visible limit is reached. */
    static <T> Stream<T> limitAndClose(Stream<T> source, long limit) {
        return TieredStreamCombinators.limitAndClose(source, limit);
    }

    static <T> Stream<T> mergeSortedForTest(
            Stream<T> preferred, Stream<T> other, Comparator<? super T> comparator) {
        return TieredStreamCombinators.mergeSorted(preferred, other, comparator);
    }

    @Override
    public Stream<ObsStats> getStatistics(ObsStatsQuery query) {
        return metadataStatsCoordinator.getStatistics(query);
    }

    @Override
    public IObsData get(Object key) {
        if (!(key instanceof BigId id))
            return super.get(key);
        return overlayTombstoneResolver.get(id);
    }

    @Override
    public IObsData put(BigId key, IObsData observation) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(observation, "observation");
        if (!archiveConfig.enabled)
            return super.put(key, observation);
        return overlayTombstoneResolver.put(key, observation);
    }

    @Override
    public void putAll(Map<? extends BigId, ? extends IObsData> map) {
        Objects.requireNonNull(map, "map");
        if (map.isEmpty())
            return;
        if (!archiveConfig.enabled) {
            super.putAll(map);
            return;
        }
        overlayTombstoneResolver.putAll(map);
    }

    @Override
    public IObsData remove(Object key) {
        if (!(key instanceof BigId id))
            return super.remove(key);
        return overlayTombstoneResolver.remove(id);
    }

    /**
     * The inherited table-wide DELETE bypasses observation/generation holds.
     * Callers that need a logical purge must use {@link #removeEntries(ObsFilter)};
     * that path revalidates every bounded batch under the mutation and hold locks
     * and deliberately leaves protected rows queryable.
     */
    @Override
    public void clear() {
        throw new UnsupportedOperationException(
                "Tiered observation stores cannot be cleared directly; use hold-aware removeEntries");
    }

    /**
     * Dropping only the hot table would bypass retention holds and strand the
     * archive catalog. Physical teardown is therefore not a datastore API for
     * a tiered store; deployment removal must use the audited storage tooling.
     */
    @Override
    public void drop() {
        throw new UnsupportedOperationException(
                "Tiered observation stores cannot be dropped through the datastore API");
    }

    @Override
    public void backup(OutputStream output) {
        throw new UnsupportedOperationException(
                "Tiered observation stores require the coordinated OSCAR storage backup");
    }

    @Override
    public void restore(InputStream input) {
        throw new UnsupportedOperationException(
                "Tiered observation stores require the coordinated OSCAR storage restore");
    }

    @Override
    public long removeEntries(ObsFilter filter) {
        return overlayTombstoneResolver.removeEntries(filter);
    }

    /** Visible only to deterministic concurrency tests. */
    protected void beforeRemoveBatchRevalidation(List<BigId> candidateIds) {
        // no-op
    }

    /** Invoked after mutation locks are held, for deterministic race tests. */
    protected void afterRemoveBatchLocked(List<BigId> candidateIds) {
        // no-op
    }

    @Override
    public long countMatchingEntries(ObsFilter filter) {
        return countStrategy.countMatchingEntries(filter, this::selectAllFilter);
    }

    @Override
    public long getNumRecords() {
        return countStrategy.getNumRecords(this::selectAllFilter);
    }
}
