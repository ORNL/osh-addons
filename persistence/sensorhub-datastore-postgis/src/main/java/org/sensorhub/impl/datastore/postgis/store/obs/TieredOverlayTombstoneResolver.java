package org.sensorhub.impl.datastore.postgis.store.obs;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.gson.JsonParser;
import org.postgresql.util.PGobject;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.IDataStreamInfo;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.datastore.DataStoreException;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveGeneration;
import org.sensorhub.impl.datastore.postgis.archive.ArchivedObservation;
import org.sensorhub.impl.datastore.postgis.archive.ImmutableObservationStageManager;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.archive.UtcJdbcTime;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;
import org.sensorhub.impl.datastore.postgis.utils.SerializerUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Coordinates point lookups, coalesced cold point reads, coalesced overlay/live
 * mutations, natural-key replay reconciliation, hold-aware removals, row
 * locking, and legacy tombstone datastream backfill for {@link OscarTieredObsStore}.
 *
 * <p>Preserves the global PostgreSQL lock ordering:
 * {@code lockForMutation -> lockActiveRemovalHolds -> FOR UPDATE OF observation -> FOR UPDATE OF overlay_row}.
 */
final class TieredOverlayTombstoneResolver {
    private static final Logger LOG = LoggerFactory.getLogger(TieredOverlayTombstoneResolver.class);
    private static final int REMOVE_BATCH_SIZE = 512;
    static final int POINT_READ_COALESCER_BATCH = 64;
    static final int OVERLAY_WRITE_COALESCER_BATCH = 64;

    interface MutationHost {
        IObsData getHot(BigId key);

        Stream<BigId> selectKeys(ObsFilter filter);

        void commitPending() throws DataStoreException;

        void flushPendingForIds(Collection<Long> observationIds) throws DataStoreException;

        void beforeRemoveBatchRevalidation(List<BigId> candidateIds);

        void afterRemoveBatchLocked(List<BigId> candidateIds);

        Optional<IObsData> readCold(ObsFilter filter);
    }

    record ReconcileResult(Set<Long> protectedHotIds, boolean appliedOverlayCorrections) {}

    record ArchivedNaturalMatch(ArchiveGeneration generation, ArchivedObservation observation) {}

    record PendingColdRead(
            List<Long> ids,
            CompletableFuture<Map<Long, ParquetArchiveReader.ArchivedRow>> future) {}

    record PendingPut(
            BigId key, IObsData observation, CompletableFuture<IObsData> future) {}

    private record ProtectedCorrection(UUID generationId, PostgisObsStoreImpl.PreparedObservation observation) {}

    private record PreparedPut(
            BigId key, long id, IObsData observation, TieredQuerySupport.OverlayPayload payload) {}

    private record ArchiveOwner(UUID generationId, long dataStreamId) {}

    private record LockedLogicalObservation(UUID generationId, String resultJson,
                                            Instant phenomenonTime, Instant resultTime,
                                            long dataStreamId, Long foiId,
                                            IObsData observation,
                                            boolean fromOverlay) {
        LockedLogicalObservation(UUID generationId, String resultJson,
                                 Instant phenomenonTime, Instant resultTime,
                                 long dataStreamId, Long foiId,
                                 IObsData observation) {
            this(generationId, resultJson, phenomenonTime, resultTime, dataStreamId, foiId, observation, false);
        }
    }

    private record LockedHotRow(long observationId, long dataStreamId, Long foiId,
                                Instant phenomenonTime, Instant resultTime,
                                String resultJson, UUID generationId) {}

    private record RemovalBatchResult(long removed, Set<Long> heldObservationIds) {}

    private final String tableName;
    private final int idScope;
    private final TieredArchiveConfig archiveConfig;
    private final ArchiveCatalog archiveCatalog;
    private final ParquetArchiveReader archiveReader;
    private final Supplier<Connection> connectionProvider;
    private final QueryBuilderObsStore queryBuilder;
    private final Supplier<ImmutableObservationStageManager> immutableStageSupplier;
    private final TieredQuerySupport querySupport;
    private final MutationHost host;

    private final Cache<Long, ParquetArchiveReader.ArchivedRow> recentColdBaseById = CacheBuilder.newBuilder()
            .maximumSize(4096)
            .expireAfterWrite(2, TimeUnit.MINUTES)
            .build();
    private final ColdPointReadCoalescer coldPointReadCoalescer;
    private final OverlayWriteCoalescer overlayWriteCoalescer;

    TieredOverlayTombstoneResolver(
            String tableName,
            int idScope,
            TieredArchiveConfig archiveConfig,
            ArchiveCatalog archiveCatalog,
            ParquetArchiveReader archiveReader,
            Supplier<Connection> connectionProvider,
            QueryBuilderObsStore queryBuilder,
            Supplier<ImmutableObservationStageManager> immutableStageSupplier,
            TieredQuerySupport querySupport,
            MutationHost host) {
        this.tableName = tableName;
        this.idScope = idScope;
        this.archiveConfig = archiveConfig;
        this.archiveCatalog = archiveCatalog;
        this.archiveReader = archiveReader;
        this.connectionProvider = connectionProvider;
        this.queryBuilder = queryBuilder;
        this.immutableStageSupplier = immutableStageSupplier;
        this.querySupport = querySupport;
        this.host = host;
        this.coldPointReadCoalescer = new ColdPointReadCoalescer(
                this::lookupVisibleCachedColdBase,
                this::readColdPointBatchDirect);
        this.overlayWriteCoalescer = new OverlayWriteCoalescer(
                this::putSingleDirect,
                this::putBatchDirect);
    }

    void invalidateRetiredGenerations(Set<UUID> retiredSet) {
        recentColdBaseById.asMap().entrySet().removeIf(
                entry -> entry.getValue() != null && retiredSet.contains(entry.getValue().generation().id()));
    }

    ReconcileResult reconcileProtectedObservations(
            Connection connection,
            Collection<PostgisObsStoreImpl.PreparedObservation> observations,
            boolean currentBatchMayContainStoredReplay) throws Exception {
        if (!archiveConfig.enabled || observations.isEmpty())
            return new ReconcileResult(Set.of(), false);

        Map<Long, PostgisObsStoreImpl.PreparedObservation> expectedById = new HashMap<>();
        Instant minImmutablePhenomenonTime = null;
        boolean allImmutableHavePhenomenonTime = true;
        for (PostgisObsStoreImpl.PreparedObservation observation : observations) {
            if (querySupport.isImmutableDataStream(observation.dataStreamId)) {
                expectedById.put(observation.id, observation);
                if (observation.phenomenonTime == null) {
                    allImmutableHavePhenomenonTime = false;
                } else if (minImmutablePhenomenonTime == null ||
                        observation.phenomenonTime.isBefore(minImmutablePhenomenonTime)) {
                    minImmutablePhenomenonTime = observation.phenomenonTime;
                }
            }
        }
        if (expectedById.isEmpty())
            return new ReconcileResult(Set.of(), false);

        // Fast path for strictly-new live ingestion: when every observation in
        // this batch strictly advanced its datastream's high-water mark (no
        // potential stored replay) and its phenomenonTime is strictly after the
        // conservative maximum window_end across all activated/sealed archive
        // generations, no row in this batch can collide with an archived row.
        if (!currentBatchMayContainStoredReplay &&
                allImmutableHavePhenomenonTime &&
                minImmutablePhenomenonTime != null) {
            Instant maxActivated = archiveCatalog.cachedMaxActivatedWindowEnd();
            if (maxActivated != null && minImmutablePhenomenonTime.isAfter(maxActivated)) {
                return new ReconcileResult(Set.of(), false);
            }
        }

        List<ProtectedCorrection> corrections = new ArrayList<>();
        Set<Long> protectedHotIds = new HashSet<>();
        String sql = "SELECT observation.id, generation.id, " +
                "COALESCE(overlay_row.result_json, observation.result)::text " +
                "FROM oscar_obs_stage_owner owner " +
                "JOIN oscar_obs_stage_partition stage ON stage.store_key=owner.store_key " +
                "AND stage.id_scope=owner.id_scope AND stage.child_table=owner.child_table " +
                "JOIN oscar_archive_generation generation ON generation.id=owner.generation_id " +
                "AND generation.store_key=owner.store_key AND generation.id_scope=owner.id_scope " +
                "JOIN " + tableName + " observation ON observation.id=owner.observation_id " +
                "AND observation.tableoid=to_regclass(stage.child_table) " +
                "LEFT JOIN oscar_obs_overlay overlay_row " +
                "ON overlay_row.store_key=owner.store_key AND overlay_row.id_scope=owner.id_scope " +
                "AND overlay_row.observation_id=owner.observation_id " +
                "AND overlay_row.generation_id=generation.id " +
                "WHERE owner.store_key=? AND owner.id_scope=? " +
                "AND owner.observation_id=ANY(?) AND generation.state IN ('ACTIVE','SEALED')";
        Array idArray = connection.createArrayOf("bigint",
                expectedById.keySet().toArray(Long[]::new));
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tableName);
            statement.setInt(2, idScope);
            statement.setArray(3, idArray);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    PostgisObsStoreImpl.PreparedObservation expected = expectedById.get(result.getLong(1));
                    if (expected != null) {
                        protectedHotIds.add(expected.id);
                        if (!jsonEquals(expected.resultJson, result.getString(3))) {
                            corrections.add(new ProtectedCorrection(
                                    result.getObject(2, UUID.class), expected));
                        }
                    }
                }
            }
        } finally {
            idArray.free();
        }

        // After grace deletion PostgreSQL no longer contains the stable row,
        // so the upsert temporarily inserts it. Resolve the exact immutable
        // Parquet identity, remove that uncommitted duplicate, and apply only
        // a logical correction as an overlay. Exact replay leaves no hot row
        // and creates no overlay.
        Set<Long> candidateDataStreams = new HashSet<>();
        Instant minCandidatePhenomenon = null;
        Instant maxCandidatePhenomenon = null;
        for (PostgisObsStoreImpl.PreparedObservation expected : expectedById.values()) {
            if (protectedHotIds.contains(expected.id) || expected.phenomenonTime == null)
                continue;
            candidateDataStreams.add(expected.dataStreamId);
            if (minCandidatePhenomenon == null || expected.phenomenonTime.isBefore(minCandidatePhenomenon))
                minCandidatePhenomenon = expected.phenomenonTime;
            if (maxCandidatePhenomenon == null || expected.phenomenonTime.isAfter(maxCandidatePhenomenon))
                maxCandidatePhenomenon = expected.phenomenonTime;
        }
        if (!candidateDataStreams.isEmpty() && minCandidatePhenomenon != null) {
            Instant batchEnd;
            try {
                batchEnd = maxCandidatePhenomenon.plus(1, ChronoUnit.MICROS);
            } catch (RuntimeException overflow) {
                batchEnd = TieredQuerySupport.MAX_ARCHIVE_TIME;
            }
            if (!archiveCatalog.candidates(
                    connection, minCandidatePhenomenon, batchEnd, null, null, null, candidateDataStreams).isEmpty()) {
                for (PostgisObsStoreImpl.PreparedObservation expected : expectedById.values()) {
                    if (protectedHotIds.contains(expected.id))
                        continue;
                    Optional<ArchivedNaturalMatch> archived = findArchivedNaturalKey(connection, expected);
                    if (archived.isEmpty())
                        continue;
                    ArchivedNaturalMatch match = archived.get();
                    if (match.observation().id() != expected.id)
                        throw new IllegalStateException("Archived observation identity resolved after add returned a different ID");
                    protectedHotIds.add(expected.id);
                    deleteTemporaryReplayRow(connection, expected.id);
                    String logicalResult = archiveCatalog.overlayWithGeneration(
                                    connection, expected.id, idScope, "OVERLAY", true)
                            .map(overlay -> overlay.observation().resultJson())
                            .orElse(match.observation().resultJson());
                    if (!jsonEquals(expected.resultJson, logicalResult))
                        corrections.add(new ProtectedCorrection(match.generation().id(), expected));
                }
            }
        }

        Map<Long, String> schemaByDataStream = new HashMap<>();
        for (ProtectedCorrection correction : corrections) {
            PostgisObsStoreImpl.PreparedObservation observation = correction.observation();
            String schemaJson = schemaByDataStream.get(observation.dataStreamId);
            if (schemaJson == null) {
                // PostgisDataStreamStoreImpl owns a distinct ConnectionManager;
                // this lookup therefore cannot recursively borrow the
                // observation connection held by this transaction. A linked
                // non-PostgreSQL store likewise does not use this pool.
                IDataStreamInfo schema = querySupport.getDataStreamInfo(
                        BigId.fromLong(idScope, observation.dataStreamId));
                if (schema == null)
                    throw new IllegalStateException(
                            "Cannot correct archived observation without a live datastream schema");
                schemaJson = SerializerUtils.writeIDataStreamInfoToJson(schema);
                schemaByDataStream.put(observation.dataStreamId, schemaJson);
            }
            archiveCatalog.upsertOverlay(connection, correction.generationId(),
                    new ArchivedObservation(idScope, observation.id, idScope,
                            observation.dataStreamId,
                            observation.foiId == null ? null : idScope, observation.foiId,
                            observation.phenomenonTime, observation.resultTime,
                            observation.resultJson, "OVERLAY"), schemaJson);
        }
        return new ReconcileResult(protectedHotIds, !corrections.isEmpty());
    }

    Optional<ArchivedNaturalMatch> findArchivedNaturalKey(
            PostgisObsStoreImpl.PreparedObservation observation) {
        try {
            return findArchivedNaturalKey(null, observation);
        } catch (Exception error) {
            throw new IllegalStateException("Cannot resolve archived observation identity", error);
        }
    }

    private Optional<ArchivedNaturalMatch> findArchivedNaturalKey(
            Connection transaction, PostgisObsStoreImpl.PreparedObservation observation) throws Exception {
        if (observation.phenomenonTime == null)
            return Optional.empty();
        Instant end;
        try {
            end = observation.phenomenonTime.plus(1, ChronoUnit.MICROS);
        } catch (RuntimeException overflow) {
            end = TieredQuerySupport.MAX_ARCHIVE_TIME;
        }
        Set<Long> dataStreams = Set.of(observation.dataStreamId);
        List<ArchiveGeneration> candidates = transaction == null
                ? archiveCatalog.candidates(observation.phenomenonTime, end, null, null, null, dataStreams)
                : archiveCatalog.candidates(transaction, observation.phenomenonTime, end, null, null, null, dataStreams);
        if (candidates.isEmpty())
            return Optional.empty();
        ObsFilter.Builder filter = new ObsFilter.Builder().withPhenomenonTime(
                new TemporalFilter.Builder().withSingleValue(observation.phenomenonTime).build());
        if (observation.resultTime != null) {
            filter.withResultTime(new TemporalFilter.Builder()
                    .withSingleValue(observation.resultTime).build());
        }
        Set<Long> fois = Set.of(observation.foiId == null ? 0L : observation.foiId);
        try (Stream<ParquetArchiveReader.ArchivedRow> rows = archiveReader.stream(
                candidates, filter.build(), dataStreams, fois, Long.MAX_VALUE)) {
            return rows.filter(row -> {
                        ArchivedObservation archived = row.observation();
                        return archived.dataStreamId() == observation.dataStreamId &&
                                Objects.equals(archived.foiId(), observation.foiId) &&
                                Objects.equals(archived.phenomenonTime(), observation.phenomenonTime) &&
                                Objects.equals(archived.resultTime(), observation.resultTime) &&
                                !isArchiveTombstoned(transaction, archived.id());
                    })
                    .map(row -> new ArchivedNaturalMatch(row.generation(), row.observation()))
                    .findFirst();
        }
    }

    private boolean isArchiveTombstoned(Connection transaction, long observationId) {
        try {
            return transaction == null
                    ? archiveCatalog.isTombstoned(observationId)
                    : archiveCatalog.isTombstoned(transaction, observationId);
        } catch (Exception error) {
            throw new IllegalStateException(
                    "Cannot inspect archive tombstone for observation " + observationId, error);
        }
    }

    private static boolean jsonEquals(String left, String right) {
        return JsonParser.parseString(left).equals(JsonParser.parseString(right));
    }

    IObsData get(BigId id) {
        long observationId = id.getIdAsLong();
        if (!archiveConfig.enabled) {
            if (archiveCatalog.isTombstoned(observationId))
                return null;
            return host.getHot(id);
        }
        ArchiveCatalog.PointLookupStatus pointStatus =
                archiveCatalog.lookupOverlayOrTombstone(observationId, idScope, "OVERLAY");
        if (pointStatus.tombstoned())
            return null;
        if (pointStatus.overlay() != null) {
            ArchiveCatalog.ArchivedOverlay overlay = pointStatus.overlay();
            return querySupport.toObservation(overlay.generationId(), overlay.schemaJson(), overlay.observation());
        }
        IObsData hot = host.getHot(id);
        if (hot != null)
            return hot;
        return getColdByPointId(observationId);
    }

    private IObsData getColdByPointId(long observationId) {
        ParquetArchiveReader.ArchivedRow cachedEntry = recentColdBaseById.getIfPresent(observationId);
        if (cachedEntry != null) {
            if (!archiveCatalog.isGenerationQueryVisible(cachedEntry.generation().id())) {
                recentColdBaseById.invalidate(observationId);
            } else {
                ParquetArchiveReader.ArchivedRow cached = getVerifiedCachedColdBase(observationId);
                if (cached != null) {
                    return querySupport.toObservation(cached.generation().id(), null, cached.observation());
                }
            }
        }
        if (ConnectionManager.hasActiveCancellableOperation()) {
            ObsFilter filter = new ObsFilter.Builder()
                    .withInternalIDs(BigId.fromLong(idScope, observationId))
                    .build();
            return host.readCold(filter).orElse(null);
        }
        ParquetArchiveReader.ArchivedRow loaded = coldPointReadCoalescer.readOne(observationId);
        if (loaded == null)
            return null;
        return querySupport.toObservation(loaded.generation().id(), null, loaded.observation());
    }

    private ParquetArchiveReader.ArchivedRow lookupVisibleCachedColdBase(long observationId) {
        ParquetArchiveReader.ArchivedRow cached = getVerifiedCachedColdBase(observationId);
        if (cached != null && archiveCatalog.isGenerationQueryVisible(cached.generation().id()))
            return cached;
        return null;
    }

    private ParquetArchiveReader.ArchivedRow getVerifiedCachedColdBase(long observationId) {
        ParquetArchiveReader.ArchivedRow cached = recentColdBaseById.getIfPresent(observationId);
        if (cached == null)
            return null;
        try {
            archiveReader.verifyGenerationObject(cached.generation());
            return cached;
        } catch (RuntimeException error) {
            recentColdBaseById.invalidate(observationId);
            throw error;
        }
    }

    IObsData put(BigId key, IObsData observation) {
        if (ConnectionManager.hasActiveCancellableOperation())
            return putSingleDirect(key, observation);
        return overlayWriteCoalescer.submit(key, observation);
    }

    void putAll(Map<? extends BigId, ? extends IObsData> map) {
        List<PendingPut> all = new ArrayList<>(map.size());
        for (Map.Entry<? extends BigId, ? extends IObsData> entry : map.entrySet()) {
            BigId key = Objects.requireNonNull(entry.getKey(), "key");
            IObsData obs = Objects.requireNonNull(entry.getValue(), "observation");
            all.add(new PendingPut(key, obs, new CompletableFuture<>()));
        }
        for (int offset = 0; offset < all.size(); offset += OVERLAY_WRITE_COALESCER_BATCH) {
            List<PendingPut> slice = all.subList(
                    offset, Math.min(all.size(), offset + OVERLAY_WRITE_COALESCER_BATCH));
            if (slice.size() == 1) {
                putSingleDirect(slice.get(0).key(), slice.get(0).observation());
            } else {
                putBatchDirect(slice);
            }
        }
    }

    private IObsData putSingleDirect(BigId key, IObsData observation) {
        long id = key.getIdAsLong();
        flushPendingIdsForMutation(List.of(id), "update");

        TieredQuerySupport.OverlayPayload overlay = querySupport.prepareOverlay(key, observation);
        ParquetArchiveReader.ArchivedRow preResolvedCold = resolveColdBasesOutsideTransaction(List.of(id)).get(id);
        try (Connection connection = connectionProvider.get()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                archiveCatalog.lockForMutation(connection, id);
                archiveCatalog.ensureSchemaBlobsPersisted(
                        connection, Map.of(overlay.schemaSha256(), overlay.schemaJson()));
                Optional<LockedLogicalObservation> locked =
                        resolveSingleLockedObservation(connection, id, preResolvedCold);
                if (locked.isEmpty())
                    throw new UnsupportedOperationException(
                            "Put can only be used to update existing entries");

                LockedLogicalObservation previous = locked.get();
                if (previous.generationId() != null) {
                    // The grace-period hot row is the immutable parity source.
                    // Logical updates live only in the generation-owned sparse
                    // overlay until lifecycle deletion removes that hot base.
                    Integer baseMask = previous.fromOverlay()
                            ? null
                            : JsonCqlEvaluator.computeSummaryMask(previous.resultJson());
                    Long baseDs = previous.fromOverlay() ? null : previous.dataStreamId();
                    Long baseFoi = previous.fromOverlay() ? null : previous.foiId();
                    archiveCatalog.upsertOverlay(connection, previous.generationId(),
                            overlay.observation(), overlay.schemaJson(), overlay.schemaSha256(),
                            baseMask, baseDs, baseFoi);
                } else {
                    updateLiveObservation(connection, key, observation,
                            overlay.observation().resultJson());
                }
                connection.commit();
                if (previous.generationId() != null)
                    archiveCatalog.invalidateMutationBreakdownCache();
                archiveCatalog.recordPersistedSchemaBlobHashes(List.of(overlay.schemaSha256()));
                recentColdBaseById.invalidate(id);
                return previous.observation();
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (UnsupportedOperationException error) {
            throw error;
        } catch (Exception error) {
            throw new IllegalStateException("Cannot atomically update tiered observation " + key, error);
        }
    }

    private Optional<LockedLogicalObservation> resolveSingleLockedObservation(
            Connection connection, long observationId,
            ParquetArchiveReader.ArchivedRow preResolvedCold) throws Exception {
        if (archiveCatalog.isTombstoned(connection, observationId))
            return Optional.empty();
        Optional<LockedLogicalObservation> hot =
                lockHotLogicalObservation(connection, observationId);
        if (hot.isPresent())
            return hot;
        Optional<LockedLogicalObservation> overlay =
                lockColdOverlay(connection, observationId);
        if (overlay.isPresent())
            return overlay;
        if (preResolvedCold != null) {
            Set<UUID> visible = archiveCatalog.activeOrSealedGenerationIds(
                    connection, List.of(preResolvedCold.generation().id()));
            if (visible.contains(preResolvedCold.generation().id())) {
                ArchivedObservation archived = preResolvedCold.observation();
                return Optional.of(new LockedLogicalObservation(
                        preResolvedCold.generation().id(), archived.resultJson(),
                        archived.phenomenonTime(), archived.resultTime(),
                        archived.dataStreamId(), archived.foiId(),
                        querySupport.toObservation(connection, preResolvedCold.generation().id(), null, archived)));
            }
            recentColdBaseById.invalidate(observationId);
        }
        return loadLockedColdParquetObservation(connection, observationId);
    }

    private List<IObsData> putBatchDirect(List<PendingPut> batch) {
        List<Long> sortedIds = batch.stream()
                .map(item -> item.key().getIdAsLong())
                .distinct()
                .sorted()
                .toList();
        flushPendingIdsForMutation(sortedIds, "update");

        List<PreparedPut> prepared = new ArrayList<>(batch.size());
        Map<String, String> schemaJsonByHash = new HashMap<>();
        for (PendingPut item : batch) {
            TieredQuerySupport.OverlayPayload payload =
                    querySupport.prepareOverlay(item.key(), item.observation());
            prepared.add(new PreparedPut(item.key(), item.key().getIdAsLong(), item.observation(), payload));
            schemaJsonByHash.putIfAbsent(payload.schemaSha256(), payload.schemaJson());
        }

        Map<Long, ParquetArchiveReader.ArchivedRow> preResolvedColdById =
                resolveColdBasesOutsideTransaction(sortedIds);
        List<BigId> sortedBigIds = sortedIds.stream()
                .map(id -> BigId.fromLong(idScope, id))
                .toList();

        try (Connection connection = connectionProvider.get()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                archiveCatalog.lockForMutation(connection, sortedIds);
                archiveCatalog.ensureSchemaBlobsPersisted(connection, schemaJsonByHash);
                Set<Long> tombstoned = archiveCatalog.activeTombstonedObservationIds(connection, sortedIds);
                if (!tombstoned.isEmpty()) {
                    throw new UnsupportedOperationException(
                            "Put can only be used to update existing entries");
                }

                Map<Long, LockedLogicalObservation> hotById = lockHotLogicalObservations(
                        connection, sortedBigIds, false, true, false);
                Map<Long, LockedLogicalObservation> overlayById = lockOverlaysBatch(connection, sortedIds);

                Set<UUID> candidateGenIds = new HashSet<>();
                for (Long id : sortedIds) {
                    if (!hotById.containsKey(id) && !overlayById.containsKey(id)) {
                        ParquetArchiveReader.ArchivedRow coldRow = preResolvedColdById.get(id);
                        if (coldRow != null)
                            candidateGenIds.add(coldRow.generation().id());
                    }
                }
                Set<UUID> visibleColdGens = candidateGenIds.isEmpty()
                        ? Set.of()
                        : archiveCatalog.activeOrSealedGenerationIds(connection, candidateGenIds);

                Map<Long, LockedLogicalObservation> initialById = new HashMap<>(sortedIds.size());
                for (Long id : sortedIds) {
                    LockedLogicalObservation hot = hotById.get(id);
                    if (hot != null) {
                        if (hot.generationId() != null) {
                            LockedLogicalObservation ov = overlayById.get(id);
                            if (ov != null && hot.generationId().equals(ov.generationId())) {
                                initialById.put(id, ov);
                                continue;
                            }
                        }
                        initialById.put(id, hot);
                        continue;
                    }
                    LockedLogicalObservation ov = overlayById.get(id);
                    if (ov != null) {
                        initialById.put(id, ov);
                        continue;
                    }
                    ParquetArchiveReader.ArchivedRow coldRow = preResolvedColdById.get(id);
                    if (coldRow != null && visibleColdGens.contains(coldRow.generation().id())) {
                        ArchivedObservation archived = coldRow.observation();
                        initialById.put(id, new LockedLogicalObservation(
                                coldRow.generation().id(), archived.resultJson(),
                                archived.phenomenonTime(), archived.resultTime(),
                                archived.dataStreamId(), archived.foiId(),
                                querySupport.toObservation(connection, coldRow.generation().id(), null, archived)));
                        continue;
                    }
                    if (coldRow != null)
                        recentColdBaseById.invalidate(id);
                    Optional<LockedLogicalObservation> fallback =
                            loadLockedColdParquetObservation(connection, id);
                    if (fallback.isEmpty()) {
                        throw new UnsupportedOperationException(
                                "Put can only be used to update existing entries");
                    }
                    initialById.put(id, fallback.get());
                }

                Map<Long, IObsData> runningPreviousById = new HashMap<>(sortedIds.size());
                for (Map.Entry<Long, LockedLogicalObservation> entry : initialById.entrySet())
                    runningPreviousById.put(entry.getKey(), entry.getValue().observation());

                List<IObsData> returnValues = new ArrayList<>(prepared.size());
                Map<Long, PreparedPut> finalWriteById = new LinkedHashMap<>(sortedIds.size());
                for (PreparedPut item : prepared) {
                    returnValues.add(runningPreviousById.put(item.id(), item.observation()));
                    finalWriteById.put(item.id(), item);
                }

                List<ArchiveCatalog.OverlayBatchItem> overlayBatchItems = new ArrayList<>(finalWriteById.size());
                for (Long id : sortedIds) {
                    PreparedPut finalItem = finalWriteById.get(id);
                    if (finalItem == null)
                        continue;
                    LockedLogicalObservation baseLocked = initialById.get(id);
                    if (baseLocked.generationId() != null) {
                        Integer baseMask = baseLocked.fromOverlay()
                                ? null
                                : JsonCqlEvaluator.computeSummaryMask(baseLocked.resultJson());
                        Long baseDs = baseLocked.fromOverlay() ? null : baseLocked.dataStreamId();
                        Long baseFoi = baseLocked.fromOverlay() ? null : baseLocked.foiId();
                        overlayBatchItems.add(new ArchiveCatalog.OverlayBatchItem(
                                baseLocked.generationId(),
                                finalItem.payload().observation(),
                                finalItem.payload().schemaJson(),
                                finalItem.payload().schemaSha256(),
                                baseMask,
                                baseDs,
                                baseFoi));
                    } else {
                        updateLiveObservation(connection, finalItem.key(), finalItem.observation(),
                                finalItem.payload().observation().resultJson());
                    }
                }
                if (!overlayBatchItems.isEmpty())
                    archiveCatalog.upsertOverlaysBatch(connection, overlayBatchItems);

                connection.commit();
                if (!overlayBatchItems.isEmpty())
                    archiveCatalog.invalidateMutationBreakdownCache();
                archiveCatalog.recordPersistedSchemaBlobHashes(schemaJsonByHash.keySet());
                recentColdBaseById.invalidateAll(sortedIds);
                return returnValues;
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (UnsupportedOperationException error) {
            throw error;
        } catch (Exception error) {
            throw new IllegalStateException("Cannot atomically update tiered observation batch", error);
        }
    }

    private Map<Long, ParquetArchiveReader.ArchivedRow> resolveColdBasesOutsideTransaction(
            List<Long> sortedIds) {
        if (sortedIds.isEmpty())
            return Map.of();
        Map<Long, ParquetArchiveReader.ArchivedRow> resolved = new HashMap<>(sortedIds.size());
        List<Long> uncachedCandidateIds = new ArrayList<>();
        for (Long id : sortedIds) {
            ParquetArchiveReader.ArchivedRow cached = getVerifiedCachedColdBase(id);
            if (cached != null)
                resolved.put(id, cached);
            else
                uncachedCandidateIds.add(id);
        }
        if (uncachedCandidateIds.isEmpty())
            return resolved;

        // Probe only IDs that have neither a hot base row nor an existing overlay
        // so live/already-overlaid updates never touch DuckDB.
        Set<Long> hotOrOverlayIds = findExistingHotOrOverlayIds(uncachedCandidateIds);
        List<Long> coldMissIds = new ArrayList<>();
        for (Long id : uncachedCandidateIds) {
            if (!hotOrOverlayIds.contains(id))
                coldMissIds.add(id);
        }
        if (coldMissIds.isEmpty())
            return resolved;

        if (ConnectionManager.hasActiveCancellableOperation()) {
            resolved.putAll(readColdPointBatchDirect(coldMissIds));
        } else {
            resolved.putAll(coldPointReadCoalescer.readMany(coldMissIds));
        }
        return resolved;
    }

    private Set<Long> findExistingHotOrOverlayIds(List<Long> observationIds) {
        if (observationIds.isEmpty())
            return Set.of();
        String sql = "WITH requested(id) AS (SELECT unnest(?::bigint[])) " +
                "SELECT r.id FROM requested r WHERE " +
                "EXISTS (SELECT 1 FROM " + tableName + " o WHERE o.id=r.id) " +
                "OR EXISTS (SELECT 1 FROM oscar_obs_overlay ov " +
                "JOIN oscar_archive_generation g ON g.id=ov.generation_id " +
                "WHERE ov.store_key=? AND ov.id_scope=? AND ov.observation_id=r.id " +
                "AND g.store_key=ov.store_key AND g.id_scope=ov.id_scope " +
                "AND g.state IN ('ACTIVE','SEALED'))";
        Set<Long> present = new HashSet<>();
        try (Connection connection = connectionProvider.get()) {
            connection.setReadOnly(true);
            Array ids = connection.createArrayOf("bigint", observationIds.toArray(Long[]::new));
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setArray(1, ids);
                statement.setString(2, tableName);
                statement.setInt(3, idScope);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next())
                        present.add(result.getLong(1));
                }
            } finally {
                ids.free();
            }
            return present;
        } catch (SQLException error) {
            throw new IllegalStateException("Cannot inspect hot/overlay presence before update", error);
        }
    }

    private Map<Long, ParquetArchiveReader.ArchivedRow> readColdPointBatchDirect(
            Collection<Long> observationIds) {
        if (observationIds == null || observationIds.isEmpty())
            return Map.of();
        List<Long> distinctIds = observationIds.stream().distinct().sorted().toList();
        List<ArchiveGeneration> generations = archiveCatalog.candidatesForObservationIds(distinctIds);
        if (generations.isEmpty())
            return Map.of();
        ObsFilter filter = new ObsFilter.Builder()
                .withInternalIDs(distinctIds.stream()
                        .map(id -> BigId.fromLong(idScope, id))
                        .toList())
                .build();
        List<ParquetArchiveReader.ArchivedRow> rows =
                archiveReader.read(generations, filter, null, null, Long.MAX_VALUE);
        if (rows.isEmpty())
            return Map.of();
        Map<Long, ParquetArchiveReader.ArchivedRow> byId = new HashMap<>(rows.size());
        for (ParquetArchiveReader.ArchivedRow row : rows) {
            long id = row.observation().id();
            byId.put(id, row);
            recentColdBaseById.put(id, row);
        }
        return byId;
    }

    private void updateLiveObservation(Connection connection, BigId key, IObsData observation,
                                       String resultJson) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(
                queryBuilder.updateByIdQuery() + " AND " +
                        unownedLivePredicate(tableName))) {
            statement.setLong(1, observation.getDataStreamID().getIdAsLong());
            if (observation.hasFoi())
                statement.setLong(2, observation.getFoiID().getIdAsLong());
            else
                statement.setNull(2, Types.BIGINT);
            if (observation.getPhenomenonTime() == null)
                statement.setNull(3, Types.TIMESTAMP);
            else
                UtcJdbcTime.setInstant(statement, 3, observation.getPhenomenonTime());
            if (observation.getResultTime() == null)
                statement.setNull(4, Types.TIMESTAMP);
            else
                UtcJdbcTime.setInstant(statement, 4, observation.getResultTime());
            PGobject json = new PGobject();
            json.setType("json");
            json.setValue(resultJson);
            statement.setObject(5, json);
            statement.setLong(6, key.getIdAsLong());
            if (statement.executeUpdate() != 1)
                throw new IllegalStateException(
                        "Live observation became archive-owned during update: " + key);
        }
    }

    private Optional<ArchiveOwner> findArchiveOwner(Connection connection,
                                                    long observationId) throws Exception {
        List<ArchiveGeneration> candidates = archiveCatalog.candidates(
                connection, TieredQuerySupport.MIN_ARCHIVE_TIME, TieredQuerySupport.MAX_ARCHIVE_TIME,
                observationId);
        if (candidates.isEmpty())
            return Optional.empty();
        ObsFilter filter = new ObsFilter.Builder()
                .withInternalIDs(BigId.fromLong(idScope, observationId)).build();
        ArchiveOwner[] owner = {null};
        archiveReader.forEachMetadata(candidates, filter, null, null, 1,
                row -> owner[0] = new ArchiveOwner(row.generation().id(), row.dataStreamId()));
        return Optional.ofNullable(owner[0]);
    }

    IObsData remove(BigId id) {
        flushPendingIdsForMutation(List.of(id.getIdAsLong()), "remove");
        try (Connection connection = connectionProvider.get()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                long observationId = id.getIdAsLong();
                archiveCatalog.lockForMutation(connection, observationId);
                ArchiveCatalog.ActiveRemovalHolds holds = archiveCatalog.lockActiveRemovalHolds(
                        connection, List.of(observationId));
                Optional<LockedLogicalObservation> locked = archiveConfig.enabled
                        ? loadLockedLogicalObservation(connection, observationId)
                        : lockHotLogicalObservation(connection, observationId, false);
                if (locked.isEmpty()) {
                    connection.commit();
                    recentColdBaseById.invalidate(observationId);
                    return null;
                }

                LockedLogicalObservation previous = locked.get();
                ArchiveCatalog.requireRemovalAllowed(
                        holds, observationId, previous.generationId());
                if (previous.generationId() != null) {
                    // Keep the immutable hot base through parity and grace
                    // deletion; the exact-generation tombstone is the logical
                    // deletion.
                    Integer baseMask = previous.fromOverlay()
                            ? null
                            : JsonCqlEvaluator.computeSummaryMask(previous.resultJson());
                    Long baseFoi = previous.fromOverlay() ? null : previous.foiId();
                    String eventId = ArchiveCatalog.extractEventId(previous.resultJson());
                    boolean eventIdKnown = (eventId != null)
                            || (!previous.fromOverlay() && previous.resultJson() != null);
                    archiveCatalog.tombstoneIfAbsent(connection, observationId,
                            previous.generationId(), previous.dataStreamId(),
                            baseMask, baseFoi,
                            eventIdKnown, eventId,
                            "Removed through IObsStore",
                            "USER_OR_SYSTEM_DELETE", holds);
                    if (!archiveConfig.enabled) {
                        if (deleteDisabledModeOwnedHotRow(connection, observationId, previous.generationId()) != 1)
                            throw new IllegalStateException(
                                    "Visible hot archive row changed during disabled-mode removal: " + id);
                    }
                } else {
                    try (PreparedStatement delete = connection.prepareStatement(
                            "DELETE FROM " + tableName +
                                    " WHERE id=? AND " +
                                    unownedLivePredicate(tableName))) {
                        delete.setLong(1, observationId);
                        if (delete.executeUpdate() != 1)
                            throw new IllegalStateException(
                                    "Live observation became archive-owned during removal: " + id);
                    }
                }
                connection.commit();
                if (previous.generationId() != null)
                    archiveCatalog.invalidateMutationBreakdownCache();
                recentColdBaseById.invalidate(observationId);
                return previous.observation();
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (ArchiveCatalog.RetentionHoldException error) {
            throw error;
        } catch (Exception error) {
            throw new IllegalStateException("Cannot atomically remove tiered observation " + id, error);
        }
    }

    private void flushPendingForMutation(String operation) {
        try {
            host.commitPending();
        } catch (DataStoreException error) {
            throw new IllegalStateException(
                    "Cannot flush observations before tiered " + operation, error);
        }
    }

    private void flushPendingIdsForMutation(Collection<Long> observationIds, String operation) {
        try {
            host.flushPendingForIds(observationIds);
        } catch (DataStoreException error) {
            throw new IllegalStateException(
                    "Cannot flush observations before tiered " + operation, error);
        }
    }

    long removeEntries(ObsFilter filter) {
        if ((filter.getPhenomenonTime() != null && filter.getPhenomenonTime().isLatestTime()) ||
                (filter.getResultTime() != null && filter.getResultTime().isLatestTime())) {
            throw new UnsupportedOperationException("Latest-time filters do not support REMOVE operations");
        }
        if (filter.getLimit() == 0)
            return 0;

        if (filter.getLimit() == Long.MAX_VALUE &&
                filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty()) {
            flushPendingForMutation("removeEntries");
            List<BigId> explicitIds = filter.getInternalIDs().stream()
                    .filter(Objects::nonNull)
                    .filter(id -> id.getScope() == idScope)
                    .sorted(Comparator.comparingLong(BigId::getIdAsLong))
                    .distinct()
                    .toList();
            long removed = 0;
            for (int offset = 0; offset < explicitIds.size(); offset += REMOVE_BATCH_SIZE) {
                List<BigId> page = explicitIds.subList(
                        offset, Math.min(explicitIds.size(), offset + REMOVE_BATCH_SIZE));
                host.beforeRemoveBatchRevalidation(List.copyOf(page));
                RemovalBatchResult result = removeRevalidatedBatch(filter, page, page.size());
                removed = Math.addExact(removed, result.removed());
            }
            return removed;
        }

        long removed = 0;
        List<Long> previousStalledBatch = null;
        while (removed < filter.getLimit()) {
            long remaining = filter.getLimit() == Long.MAX_VALUE
                    ? REMOVE_BATCH_SIZE : filter.getLimit() - removed;
            long batchLimit = Math.min(REMOVE_BATCH_SIZE, remaining);
            ObsFilter candidateFilter = ObsFilter.Builder.from(filter)
                    .withLimit(batchLimit)
                    .build();
            List<BigId> selected;
            try (Stream<BigId> stream = host.selectKeys(candidateFilter)) {
                selected = stream.toList();
            }
            if (selected.isEmpty())
                break;

            // Test subclasses use this hook to reproduce a mutation in the
            // former select-then-delete race window. Production does nothing.
            host.beforeRemoveBatchRevalidation(List.copyOf(selected));
            RemovalBatchResult result = removeRevalidatedBatch(filter, selected, batchLimit);
            long batchRemoved = result.removed();
            removed = Math.addExact(removed, batchRemoved);

            // Once a hold appears in a leading page, repeatedly growing the
            // SELECT prefix makes a large held generation quadratic and keeps
            // every held ID boxed in heap. Snapshot the remaining logical
            // candidates once into a bounded private scratch file instead.
            // Revalidation still happens in fixed transactions, so holds
            // created or released after the snapshot retain their exact
            // mutation semantics.
            if (!result.heldObservationIds().isEmpty() && removed < filter.getLimit())
                return removeFromCandidateSnapshot(filter, removed);

            // A short page whose every logical row was removed proves that
            // the selection was exhausted at this operation's linearization
            // point. Avoid a redundant post-tombstone tier merge (and another
            // full archive scan) merely to rediscover an empty result.
            if (batchRemoved == selected.size() && selected.size() < batchLimit)
                break;

            List<Long> batchIds = selected.stream()
                    .map(BigId::getIdAsLong)
                    .distinct()
                    .sorted()
                    .toList();
            if (batchRemoved == 0 && batchIds.equals(previousStalledBatch)) {
                throw new IllegalStateException(
                        "Tiered observation removal made no progress after predicate revalidation");
            }
            previousStalledBatch = batchRemoved == 0 ? batchIds : null;
        }
        return removed;
    }

    /**
     * Makes a single O(n) pass over candidates after a hold blocks normal
     * page-and-delete progress. The binary scratch representation is one long
     * per candidate, is bounded by the configured DuckDB scratch allowance,
     * and is deleted on every success or failure path. No observation or
     * archive cursor remains open while mutation transactions are acquired.
     */
    private long removeFromCandidateSnapshot(ObsFilter filter, long alreadyRemoved) {
        ObsFilter unbounded = ObsFilter.Builder.from(filter)
                .withLimit(Long.MAX_VALUE)
                .build();
        try (RemovalCandidateSpool spool = RemovalCandidateSpool.create(archiveConfig)) {
            try (Stream<BigId> stream = host.selectKeys(unbounded)) {
                Iterator<BigId> candidates = stream.iterator();
                while (candidates.hasNext())
                    spool.append(candidates.next().getIdAsLong());
            }
            spool.finishWriting();

            long removed = alreadyRemoved;
            while (removed < filter.getLimit()) {
                long remaining = filter.getLimit() == Long.MAX_VALUE
                        ? REMOVE_BATCH_SIZE : filter.getLimit() - removed;
                // Candidate progress must not shrink with the remaining delete
                // allowance. Otherwise a limit of one behind a large held
                // prefix degenerates into one transaction per protected row.
                // Revalidate fixed pages, but stop mutation exactly at the
                // caller's remaining logical limit.
                List<BigId> candidates = spool.readBatch(REMOVE_BATCH_SIZE, idScope);
                if (candidates.isEmpty())
                    break;
                host.beforeRemoveBatchRevalidation(List.copyOf(candidates));
                RemovalBatchResult result = removeRevalidatedBatch(filter, candidates, remaining);
                removed = Math.addExact(removed, result.removed());
            }
            return removed;
        } catch (IOException error) {
            throw new IllegalStateException(
                    "Cannot create or clean up the bounded removal candidate snapshot", error);
        }
    }

    private RemovalBatchResult removeRevalidatedBatch(ObsFilter filter, List<BigId> candidates,
                                                       long maximumRemovals) {
        if (maximumRemovals <= 0)
            return new RemovalBatchResult(0, Set.of());
        List<BigId> ordered = candidates.stream()
                .distinct()
                .sorted(Comparator.comparingLong(BigId::getIdAsLong))
                .toList();
        try (Connection connection = connectionProvider.get()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                archiveCatalog.lockForMutation(connection, ordered.stream()
                        .map(BigId::getIdAsLong)
                        .toList());
                host.afterRemoveBatchLocked(ordered);
                ArchiveCatalog.ActiveRemovalHolds holds = archiveCatalog.lockActiveRemovalHolds(
                        connection, ordered.stream().map(BigId::getIdAsLong).toList());
                // Resolve relational predicates again after the observation
                // locks instead of trusting the earlier candidate page. The
                // PostgreSQL datastream and FOI stores own independent pools,
                // so these lookups cannot recursively borrow this observation
                // connection. Their metadata transactions remain independent;
                // archive/observation mutation atomicity is provided by the
                // store and per-ID locks above, not by a cross-store snapshot.
                Set<Long> dataStreams = querySupport.resolveDataStreams(filter.getDataStreamFilter());
                Set<Long> fois = querySupport.resolveFois(filter.getFoiFilter());
                boolean parentTableOnly = querySupport.isAllMutableOnlyDataStreams(dataStreams);
                Map<Long, LockedLogicalObservation> hotById = lockHotLogicalObservations(
                        connection, ordered, archiveConfig.enabled,
                        filter.getValuePredicate() != null || filter.getPhenomenonLocation() != null,
                        parentTableOnly);
                long removed = 0;
                List<Long> liveDeletes = new ArrayList<>();
                Set<Long> heldObservationIds = new HashSet<>();
                for (BigId key : ordered) {
                    if (removed + liveDeletes.size() >= maximumRemovals)
                        break;
                    long id = key.getIdAsLong();
                    LockedLogicalObservation current = hotById.get(id);
                    if (current != null) {
                        if (!matchesLockedObservation(filter, dataStreams, fois, id, current)) {
                            continue;
                        }
                        if (holds.blocks(id, current.generationId())) {
                            heldObservationIds.add(id);
                            continue;
                        }
                        if (current.generationId() != null) {
                            Integer baseMask = current.fromOverlay()
                                    ? null
                                    : JsonCqlEvaluator.computeSummaryMask(current.resultJson());
                            Long baseFoi = current.fromOverlay() ? null : current.foiId();
                            String eventId = ArchiveCatalog.extractEventId(current.resultJson());
                            boolean eventIdKnown = (eventId != null)
                                    || (!current.fromOverlay() && current.resultJson() != null);
                            boolean tombstoned = archiveCatalog.tombstoneIfAbsent(connection, id,
                                    current.generationId(), current.dataStreamId(),
                                    baseMask, baseFoi,
                                    eventIdKnown, eventId,
                                    "Removed through IObsStore filter",
                                    "USER_OR_SYSTEM_DELETE", holds);
                            if (!archiveConfig.enabled) {
                                if (deleteDisabledModeOwnedHotRow(connection, id, current.generationId()) == 1)
                                    removed = Math.addExact(removed, 1L);
                            } else if (tombstoned) {
                                removed = Math.addExact(removed, 1L);
                            }
                        } else {
                            liveDeletes.add(id);
                        }
                        continue;
                    }

                    // Disabled mode is deliberately hot-only. A row that was
                    // not visible in the selected hot tier must not be
                    // resolved or tombstoned through an overlay/Parquet base.
                    if (!archiveConfig.enabled || parentTableOnly)
                        continue;

                    // Once hot rows have aged out, an overlay is the only
                    // mutable representation. Lock and recheck it just like a
                    // hot row. An unmodified Parquet base is immutable, so its
                    // original candidate match remains valid.
                    Optional<LockedLogicalObservation> overlay = lockColdOverlay(connection, id);
                    if (overlay.isPresent()) {
                        LockedLogicalObservation overlayCurrent = overlay.get();
                        if (!matchesLockedObservation(filter, dataStreams, fois, id, overlayCurrent)) {
                            continue;
                        }
                        if (holds.blocks(id, overlayCurrent.generationId())) {
                            heldObservationIds.add(id);
                            continue;
                        }
                        String overlayEventId = ArchiveCatalog.extractEventId(overlayCurrent.resultJson());
                        if (archiveCatalog.tombstoneIfAbsent(connection, id,
                                overlayCurrent.generationId(), overlayCurrent.dataStreamId(),
                                null, null,
                                overlayEventId != null, overlayEventId,
                                "Removed through IObsStore filter",
                                "USER_OR_SYSTEM_DELETE", holds)) {
                            removed = Math.addExact(removed, 1L);
                        }
                        continue;
                    }

                    Optional<ArchiveOwner> owner = findArchiveOwner(connection, id);
                    if (owner.isPresent() && holds.blocks(id, owner.get().generationId())) {
                        heldObservationIds.add(id);
                    } else if (owner.isPresent() && archiveCatalog.tombstoneIfAbsent(
                            connection, id, owner.get().generationId(), owner.get().dataStreamId(),
                            "Removed through IObsStore filter",
                            "USER_OR_SYSTEM_DELETE", holds)) {
                        removed = Math.addExact(removed, 1L);
                    }
                }
                if (!liveDeletes.isEmpty()) {
                    long deleted = deleteLockedLiveRows(connection, liveDeletes, parentTableOnly);
                    if (deleted != liveDeletes.size()) {
                        throw new IllegalStateException(
                                "Live observation ownership changed while its rows were locked");
                    }
                    removed = Math.addExact(removed, deleted);
                }
                connection.commit();
                if (removed > 0L)
                    archiveCatalog.invalidateMutationBreakdownCache();
                recentColdBaseById.invalidateAll(
                        ordered.stream().map(BigId::getIdAsLong).toList());
                return new RemovalBatchResult(removed, Set.copyOf(heldObservationIds));
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (Exception error) {
            throw new IllegalStateException("Cannot atomically remove tiered observations", error);
        }
    }

    private boolean matchesLockedObservation(ObsFilter filter, Set<Long> dataStreams,
                                             Set<Long> fois, long id,
                                             LockedLogicalObservation locked) {
        if (!TieredQuerySupport.matchesTemporal(filter.getPhenomenonTime(), locked.phenomenonTime()) ||
                !TieredQuerySupport.matchesTemporal(filter.getResultTime(), locked.resultTime()))
            return false;
        if (filter.getInternalIDs() != null &&
                !filter.getInternalIDs().contains(BigId.fromLong(idScope, id)))
            return false;
        if (dataStreams != null && !dataStreams.contains(locked.dataStreamId()))
            return false;
        long foi = locked.foiId() == null ? 0L : locked.foiId();
        if (fois != null && !fois.contains(foi))
            return false;
        if (!JsonCqlEvaluator.matches(filter.getCQLFilter(), locked.resultJson()))
            return false;
        if (filter.getPhenomenonLocation() != null || filter.getValuePredicate() != null) {
            if (locked.observation() == null)
                throw new IllegalStateException(
                        "A decoded observation is required for Java-side predicate revalidation");
            if (!filter.testPhenomenonLocation(locked.observation()) ||
                    !filter.testValuePredicate(locked.observation()))
                return false;
        }
        return true;
    }

    /**
     * Locks and decodes a complete candidate page in one PostgreSQL round
     * trip. Generation-owned overlays remain sparse, so only those exceptional
     * rows need an additional overlay lookup.
     */
    private Map<Long, LockedLogicalObservation> lockHotLogicalObservations(
            Connection connection, List<BigId> candidates, boolean resolveOverlay,
            boolean decodeObservation, boolean parentTableOnly) throws Exception {
        List<Long> ids = candidates.stream()
                .map(BigId::getIdAsLong)
                .distinct()
                .sorted()
                .toList();
        if (ids.isEmpty())
            return Map.of();

        List<LockedHotRow> rows = new ArrayList<>(ids.size());
        Array sqlIds = connection.createArrayOf("bigint", ids.toArray(Long[]::new));
        String lockSql = (immutableStageSupplier.get() != null && !parentTableOnly)
                ? "SELECT observation.id,observation.datastreamid,observation.foiid," +
                "observation.phenomenontime,observation.resulttime,observation.result::text," +
                "COALESCE(owner.generation_id,observation.archivegenerationid) FROM " +
                tableName + " observation " +
                "LEFT JOIN oscar_obs_stage_partition stage ON stage.store_key='" +
                tableName + "' AND stage.id_scope=" + idScope +
                " AND observation.tableoid=to_regclass(stage.child_table) " +
                "LEFT JOIN oscar_obs_stage_owner owner ON owner.store_key='" +
                tableName + "' AND owner.id_scope=" + idScope +
                " AND owner.child_table=stage.child_table AND owner.observation_id=observation.id " +
                "WHERE observation.id=ANY (?::bigint[]) ORDER BY observation.id FOR UPDATE OF observation"
                : "SELECT observation.id,observation.datastreamid,observation.foiid," +
                "observation.phenomenontime,observation.resulttime,observation.result::text," +
                "observation.archivegenerationid FROM " +
                (parentTableOnly ? "ONLY " : "") + tableName + " observation " +
                "WHERE observation.id=ANY (?::bigint[]) ORDER BY observation.id FOR UPDATE OF observation";
        try (PreparedStatement statement = connection.prepareStatement(lockSql)) {
            statement.setArray(1, sqlIds);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    rows.add(new LockedHotRow(
                            result.getLong(1), result.getLong(2), result.getObject(3, Long.class),
                            UtcJdbcTime.getInstant(result, 4), UtcJdbcTime.getInstant(result, 5),
                            result.getString(6), result.getObject(7, UUID.class)));
                }
            }
        } finally {
            sqlIds.free();
        }

        Map<Long, LockedLogicalObservation> locked = new HashMap<>(rows.size());
        for (LockedHotRow row : rows) {
            if (resolveOverlay && row.generationId() != null) {
                Optional<LockedLogicalObservation> overlay =
                        lockOverlay(connection, row.observationId(), row.generationId());
                if (overlay.isPresent()) {
                    locked.put(row.observationId(), overlay.get());
                    continue;
                }
            }

            ArchivedObservation archived = new ArchivedObservation(
                    idScope, row.observationId(), idScope, row.dataStreamId(),
                    row.foiId() == null ? null : idScope, row.foiId(),
                    row.phenomenonTime(), row.resultTime(), row.resultJson(), "HOT");
            IObsData observation = null;
            if (decodeObservation) {
                observation = row.generationId() == null
                        ? querySupport.decodeLiveObservation(archived)
                        : querySupport.toObservation(connection, row.generationId(), null, archived);
            }
            locked.put(row.observationId(), new LockedLogicalObservation(
                    row.generationId(), row.resultJson(), row.phenomenonTime(),
                    row.resultTime(), row.dataStreamId(), row.foiId(), observation));
        }
        return locked;
    }

    /** Deletes already locked live rows with one guarded, auditable statement. */
    private long deleteLockedLiveRows(Connection connection, List<Long> observationIds,
                                      boolean parentTableOnly)
            throws SQLException {
        Array ids = connection.createArrayOf("bigint", observationIds.toArray(Long[]::new));
        long deleted = 0;
        String deleteSql = parentTableOnly
                ? "DELETE FROM ONLY " + tableName +
                " WHERE id=ANY (?::bigint[]) AND archivegenerationid IS NULL RETURNING id"
                : "DELETE FROM " + tableName +
                " WHERE id=ANY (?::bigint[]) AND " +
                unownedLivePredicate(tableName) + " RETURNING id";
        try (PreparedStatement statement = connection.prepareStatement(deleteSql)) {
            statement.setArray(1, ids);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next())
                    deleted++;
            }
        } finally {
            ids.free();
        }
        return deleted;
    }

    /**
     * Guards in-place changes to live rows. Primary mode records exact archive
     * ownership in the compact staging sidecar rather than rewriting each raw
     * observation tuple with an archive marker.
     */
    private String unownedLivePredicate(String observationReference) {
        String marker = observationReference + ".archivegenerationid IS NULL";
        if (immutableStageSupplier.get() == null)
            return marker;
        String store = tableName.replace("'", "''");
        return marker + " AND NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner " +
                "WHERE owner.store_key='" + store + "' AND owner.id_scope=" + idScope +
                " AND owner.observation_id=" + observationReference + ".id)";
    }

    private int deleteDisabledModeOwnedHotRow(Connection connection, long observationId,
                                              UUID generationId) throws SQLException {
        if (immutableStageSupplier.get() == null) {
            try (PreparedStatement delete = connection.prepareStatement(
                    "DELETE FROM " + tableName +
                            " WHERE id=? AND archivegenerationid=?")) {
                delete.setLong(1, observationId);
                delete.setObject(2, generationId);
                return delete.executeUpdate();
            }
        }
        int deleted;
        try (PreparedStatement delete = connection.prepareStatement(
                "DELETE FROM " + tableName + " WHERE id=? AND (" +
                        "archivegenerationid=? OR EXISTS (" +
                        "SELECT 1 FROM oscar_obs_stage_owner owner " +
                        "WHERE owner.store_key=? AND owner.id_scope=? " +
                        "AND owner.observation_id=? AND owner.generation_id=?))")) {
            delete.setLong(1, observationId);
            delete.setObject(2, generationId);
            delete.setString(3, tableName);
            delete.setInt(4, idScope);
            delete.setLong(5, observationId);
            delete.setObject(6, generationId);
            deleted = delete.executeUpdate();
        }
        if (deleted > 0) {
            try (PreparedStatement deleteOwner = connection.prepareStatement(
                    "DELETE FROM oscar_obs_stage_owner " +
                            "WHERE store_key=? AND id_scope=? AND observation_id=? AND generation_id=?")) {
                deleteOwner.setString(1, tableName);
                deleteOwner.setInt(2, idScope);
                deleteOwner.setLong(3, observationId);
                deleteOwner.setObject(4, generationId);
                deleteOwner.executeUpdate();
            }
        }
        return deleted;
    }

    /**
     * Removes only the transient row created by replaying an observation whose
     * authoritative owner is already in a detached staging child. Global ID
     * ownership must continue to protect the old child, so this exceptional
     * cleanup is deliberately scoped to an attached child with no owner for
     * that same physical child. Every other mutation path uses the global
     * ownership predicate above.
     */
    private void deleteTemporaryReplayRow(Connection connection, long observationId)
            throws SQLException {
        String sql = "DELETE FROM " + tableName + " observation " +
                "USING oscar_obs_stage_partition stage " +
                "WHERE observation.id=? AND stage.store_key=? AND stage.id_scope=? " +
                "AND stage.state='ATTACHED' " +
                "AND observation.tableoid=to_regclass(stage.child_table) " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner " +
                "WHERE owner.store_key=stage.store_key AND owner.id_scope=stage.id_scope " +
                "AND owner.child_table=stage.child_table " +
                "AND owner.observation_id=observation.id)";
        try (PreparedStatement delete = connection.prepareStatement(sql)) {
            delete.setLong(1, observationId);
            delete.setString(2, tableName);
            delete.setInt(3, idScope);
            int deleted = delete.executeUpdate();
            if (deleted != 1)
                throw new IllegalStateException(
                        "Expected exactly one transient attached replay row for observation " +
                                observationId + ", deleted " + deleted);
        }
    }

    private Optional<LockedLogicalObservation> lockHotLogicalObservation(
            Connection connection, long observationId) throws Exception {
        return lockHotLogicalObservation(connection, observationId, true);
    }

    private Optional<LockedLogicalObservation> lockHotLogicalObservation(
            Connection connection, long observationId, boolean resolveOverlay) throws Exception {
        String lockSql = immutableStageSupplier.get() != null
                ? "SELECT observation.datastreamid,observation.foiid,observation.phenomenontime," +
                "observation.resulttime,observation.result::text," +
                "COALESCE(owner.generation_id,observation.archivegenerationid) FROM " +
                tableName + " observation " +
                "LEFT JOIN oscar_obs_stage_partition stage ON stage.store_key='" +
                tableName + "' AND stage.id_scope=" + idScope +
                " AND observation.tableoid=to_regclass(stage.child_table) " +
                "LEFT JOIN oscar_obs_stage_owner owner ON owner.store_key='" +
                tableName + "' AND owner.id_scope=" + idScope +
                " AND owner.child_table=stage.child_table AND owner.observation_id=observation.id " +
                "WHERE observation.id=? FOR UPDATE OF observation"
                : "SELECT observation.datastreamid,observation.foiid,observation.phenomenontime," +
                "observation.resulttime,observation.result::text,observation.archivegenerationid " +
                "FROM " + tableName + " observation WHERE observation.id=? " +
                "FOR UPDATE OF observation";
        try (PreparedStatement statement = connection.prepareStatement(lockSql)) {
            statement.setLong(1, observationId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    return Optional.empty();
                long dataStreamId = result.getLong(1);
                Long foiId = result.getObject(2, Long.class);
                Instant phenomenonTime = UtcJdbcTime.getInstant(result, 3);
                Instant resultTime = UtcJdbcTime.getInstant(result, 4);
                String resultJson = result.getString(5);
                UUID generationId = result.getObject(6, UUID.class);

                if (resolveOverlay && generationId != null) {
                    Optional<LockedLogicalObservation> overlay =
                            lockOverlay(connection, observationId, generationId);
                    if (overlay.isPresent())
                        return overlay;
                }

                ArchivedObservation archived = new ArchivedObservation(
                        idScope, observationId, idScope, dataStreamId,
                        foiId == null ? null : idScope, foiId,
                        phenomenonTime, resultTime, resultJson, "HOT");
                IObsData observation = generationId == null
                        ? querySupport.decodeLiveObservation(archived)
                        : querySupport.toObservation(connection, generationId, null, archived);
                return Optional.of(new LockedLogicalObservation(
                        generationId, resultJson, phenomenonTime, resultTime,
                        dataStreamId, foiId, observation));
            }
        }
    }

    private Optional<LockedLogicalObservation> lockColdOverlay(
            Connection connection, long observationId) throws Exception {
        return lockOverlay(connection, observationId, null);
    }

    private Optional<LockedLogicalObservation> lockOverlay(
            Connection connection, long observationId, UUID expectedGeneration) throws Exception {
        String generationClause = expectedGeneration == null ? "" : " AND overlay_row.generation_id=?";
        String sql = "SELECT overlay_row.generation_id, overlay_row.datastream_id, overlay_row.foi_id, " +
                "overlay_row.phenomenon_time, overlay_row.result_time, overlay_row.result_json::text, " +
                "COALESCE(overlay_row.schema_json, overlay_schema_blob.schema_json)::text " +
                "FROM oscar_obs_overlay overlay_row " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "LEFT JOIN oscar_archive_schema_blob overlay_schema_blob " +
                "ON overlay_schema_blob.schema_sha256=overlay_row.schema_sha256 " +
                "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? AND overlay_row.observation_id=? " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')" + generationClause +
                " FOR UPDATE OF overlay_row";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tableName);
            statement.setInt(2, idScope);
            statement.setLong(3, observationId);
            if (expectedGeneration != null)
                statement.setObject(4, expectedGeneration);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    return Optional.empty();
                UUID generationId = result.getObject(1, UUID.class);
                long dataStreamId = result.getLong(2);
                Long foiId = result.getObject(3, Long.class);
                Instant phenomenonTime = UtcJdbcTime.getInstant(result, 4);
                Instant resultTime = UtcJdbcTime.getInstant(result, 5);
                String resultJson = result.getString(6);
                String schemaJson = result.getString(7);
                ArchivedObservation archived = new ArchivedObservation(
                        idScope, observationId, idScope, dataStreamId,
                        foiId == null ? null : idScope, foiId,
                        phenomenonTime, resultTime, resultJson, "OVERLAY");
                return Optional.of(new LockedLogicalObservation(
                        generationId, resultJson, phenomenonTime, resultTime,
                        dataStreamId, foiId,
                        querySupport.toObservation(connection, generationId, schemaJson, archived),
                        true));
            }
        }
    }

    private Map<Long, LockedLogicalObservation> lockOverlaysBatch(
            Connection connection, List<Long> sortedIds) throws Exception {
        if (sortedIds.isEmpty())
            return Map.of();
        String sql = "SELECT overlay_row.observation_id, overlay_row.generation_id, " +
                "overlay_row.datastream_id, overlay_row.foi_id, overlay_row.phenomenon_time, " +
                "overlay_row.result_time, overlay_row.result_json::text, " +
                "COALESCE(overlay_row.schema_json, overlay_schema_blob.schema_json)::text " +
                "FROM oscar_obs_overlay overlay_row " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "LEFT JOIN oscar_archive_schema_blob overlay_schema_blob " +
                "ON overlay_schema_blob.schema_sha256=overlay_row.schema_sha256 " +
                "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? " +
                "AND overlay_row.observation_id=ANY (?::bigint[]) " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED') " +
                "ORDER BY overlay_row.observation_id ASC FOR UPDATE OF overlay_row";
        Map<Long, LockedLogicalObservation> locked = new HashMap<>();
        Array ids = connection.createArrayOf("bigint", sortedIds.toArray(Long[]::new));
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tableName);
            statement.setInt(2, idScope);
            statement.setArray(3, ids);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    long obsId = result.getLong(1);
                    UUID generationId = result.getObject(2, UUID.class);
                    long dataStreamId = result.getLong(3);
                    Long foiId = result.getObject(4, Long.class);
                    Instant phenomenonTime = UtcJdbcTime.getInstant(result, 5);
                    Instant resultTime = UtcJdbcTime.getInstant(result, 6);
                    String resultJson = result.getString(7);
                    String schemaJson = result.getString(8);
                    ArchivedObservation archived = new ArchivedObservation(
                            idScope, obsId, idScope, dataStreamId,
                            foiId == null ? null : idScope, foiId,
                            phenomenonTime, resultTime, resultJson, "OVERLAY");
                    locked.put(obsId, new LockedLogicalObservation(
                            generationId, resultJson, phenomenonTime, resultTime,
                            dataStreamId, foiId,
                            querySupport.toObservation(connection, generationId, schemaJson, archived),
                            true));
                }
            }
        } finally {
            ids.free();
        }
        return locked;
    }

    private Optional<LockedLogicalObservation> loadLockedLogicalObservation(
            Connection connection, long observationId) throws Exception {
        if (archiveCatalog.isTombstoned(connection, observationId))
            return Optional.empty();

        Optional<LockedLogicalObservation> hot =
                lockHotLogicalObservation(connection, observationId);
        if (hot.isPresent())
            return hot;

        Optional<LockedLogicalObservation> overlay =
                lockColdOverlay(connection, observationId);
        if (overlay.isPresent())
            return overlay;

        return loadLockedColdParquetObservation(connection, observationId);
    }

    private Optional<LockedLogicalObservation> loadLockedColdParquetObservation(
            Connection connection, long observationId) throws Exception {
        List<ArchiveGeneration> generations = archiveCatalog.candidates(
                connection, TieredQuerySupport.MIN_ARCHIVE_TIME, TieredQuerySupport.MAX_ARCHIVE_TIME,
                observationId);
        if (generations.isEmpty())
            return Optional.empty();
        ObsFilter filter = new ObsFilter.Builder()
                .withInternalIDs(BigId.fromLong(idScope, observationId))
                .build();
        List<ParquetArchiveReader.ArchivedRow> rows =
                archiveReader.read(generations, filter, null, null, 1);
        if (rows.isEmpty())
            return Optional.empty();
        ParquetArchiveReader.ArchivedRow row = rows.get(0);
        ArchivedObservation archived = row.observation();
        return Optional.of(new LockedLogicalObservation(
                row.generation().id(), archived.resultJson(),
                archived.phenomenonTime(), archived.resultTime(),
                archived.dataStreamId(), archived.foiId(),
                querySupport.toObservation(connection, row.generation().id(), null, archived)));
    }

    void backfillLegacyTombstoneDataStreams(int limit) {
        if (!archiveConfig.enabled || limit <= 0)
            return;
        List<ArchiveCatalog.LegacyTombstoneTarget> missing =
                archiveCatalog.loadObservationTombstonesMissingDataStream(limit);
        if (missing.isEmpty())
            return;
        Map<Long, Long> resolved = new HashMap<>(missing.size());
        Long[] allIds = missing.stream()
                .map(ArchiveCatalog.LegacyTombstoneTarget::observationId)
                .distinct()
                .toArray(Long[]::new);
        String hotSql = "SELECT id, datastreamid FROM " + tableName +
                " WHERE id = ANY(?::bigint[])";
        try (Connection connection = connectionProvider.get()) {
            connection.setReadOnly(true);
            Array idArray = connection.createArrayOf("bigint", allIds);
            try (PreparedStatement statement = connection.prepareStatement(hotSql)) {
                statement.setArray(1, idArray);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        resolved.put(result.getLong(1), result.getLong(2));
                    }
                }
            } finally {
                idArray.free();
            }
        } catch (SQLException e) {
            LOG.warn("Unable to inspect hot tier while backfilling legacy tombstone datastreams", e);
        }

        Map<UUID, List<Long>> coldIdsByGen = new HashMap<>();
        for (ArchiveCatalog.LegacyTombstoneTarget target : missing) {
            if (!resolved.containsKey(target.observationId()) && target.generationId() != null) {
                coldIdsByGen.computeIfAbsent(target.generationId(), ignored -> new ArrayList<>())
                        .add(target.observationId());
            }
        }
        if (!coldIdsByGen.isEmpty()) {
            Map<UUID, ArchiveGeneration> generations =
                    archiveCatalog.activeOrSealedGenerationsByIds(coldIdsByGen.keySet());
            for (Map.Entry<UUID, List<Long>> entry : coldIdsByGen.entrySet()) {
                ArchiveGeneration generation = generations.get(entry.getKey());
                if (generation == null)
                    continue;
                List<BigId> bigIds = entry.getValue().stream()
                        .map(id -> BigId.fromLong(idScope, id))
                        .toList();
                ObsFilter filter = new ObsFilter.Builder().withInternalIDs(bigIds).build();
                try {
                    archiveReader.forEachMetadata(
                            List.of(generation), filter, null, null, bigIds.size(),
                            row -> resolved.put(row.id(), row.dataStreamId()));
                } catch (RuntimeException e) {
                    LOG.debug("Skipping cold legacy tombstone datastream backfill for generation {}",
                            generation.id(), e);
                }
            }
        }
        if (!resolved.isEmpty()) {
            archiveCatalog.updateTombstoneDataStreams(resolved);
        }
    }

    static final class ColdPointReadCoalescer {
        private static final int MAX_WORKERS = 2;
        private static final long DEFAULT_COALESCE_WAIT_NS = TimeUnit.MILLISECONDS.toNanos(4);

        private final Function<Long, ParquetArchiveReader.ArchivedRow> cacheLookup;
        private final Function<Collection<Long>, Map<Long, ParquetArchiveReader.ArchivedRow>> batchLoader;
        private final long coalesceWaitNs;
        private final int maxBatchSize;
        private final Object lock = new Object();
        private final ArrayDeque<PendingColdRead> queue = new ArrayDeque<>();
        private int activeWorkers;

        ColdPointReadCoalescer(
                Function<Long, ParquetArchiveReader.ArchivedRow> cacheLookup,
                Function<Collection<Long>, Map<Long, ParquetArchiveReader.ArchivedRow>> batchLoader) {
            this(cacheLookup, batchLoader, DEFAULT_COALESCE_WAIT_NS, POINT_READ_COALESCER_BATCH);
        }

        ColdPointReadCoalescer(
                Function<Long, ParquetArchiveReader.ArchivedRow> cacheLookup,
                Function<Collection<Long>, Map<Long, ParquetArchiveReader.ArchivedRow>> batchLoader,
                long coalesceWaitNs,
                int maxBatchSize) {
            this.cacheLookup = cacheLookup;
            this.batchLoader = batchLoader;
            this.coalesceWaitNs = coalesceWaitNs;
            this.maxBatchSize = maxBatchSize;
        }

        ParquetArchiveReader.ArchivedRow readOne(long observationId) {
            return readMany(List.of(observationId)).get(observationId);
        }

        Map<Long, ParquetArchiveReader.ArchivedRow> readMany(Collection<Long> observationIds) {
            if (observationIds == null || observationIds.isEmpty())
                return Map.of();
            CompletableFuture<Map<Long, ParquetArchiveReader.ArchivedRow>> future = new CompletableFuture<>();
            List<Long> ids = observationIds.stream().distinct().toList();
            PendingColdRead request = new PendingColdRead(ids, future);
            boolean becomeWorker = false;
            synchronized (lock) {
                queue.addLast(request);
                if (activeWorkers < MAX_WORKERS) {
                    activeWorkers++;
                    becomeWorker = true;
                } else {
                    lock.notifyAll();
                }
            }
            if (becomeWorker)
                runWorkerLoop(future);
            return TieredStreamCombinators.awaitFuture(future, "Interrupted while reading archived observation");
        }

        private void runWorkerLoop(CompletableFuture<?> ownFuture) {
            boolean registered = true;
            boolean interruptedDuringCoalesce = false;
            try {
                while (true) {
                    List<PendingColdRead> drained = new ArrayList<>();
                    Set<Long> distinctIds = new HashSet<>();
                    synchronized (lock) {
                        if (!queue.isEmpty() && queue.size() < 4 && !ownFuture.isDone() && coalesceWaitNs > 0L) {
                            long deadline = System.nanoTime() + coalesceWaitNs;
                            while (queue.size() < 8) {
                                long remainingNs = deadline - System.nanoTime();
                                if (remainingNs <= 0L)
                                    break;
                                long ms = remainingNs / 1_000_000L;
                                int ns = (int) (remainingNs % 1_000_000L);
                                try {
                                    lock.wait(ms, ns);
                                } catch (InterruptedException interrupted) {
                                    interruptedDuringCoalesce = true;
                                    break;
                                }
                            }
                        }
                        while (!queue.isEmpty()) {
                            PendingColdRead next = queue.peekFirst();
                            if (!drained.isEmpty() &&
                                    distinctIds.size() + next.ids().size() > maxBatchSize) {
                                break;
                            }
                            queue.removeFirst();
                            drained.add(next);
                            distinctIds.addAll(next.ids());
                            if (distinctIds.size() >= maxBatchSize)
                                break;
                        }
                        if (drained.isEmpty()) {
                            activeWorkers--;
                            registered = false;
                            return;
                        }
                    }
                    try {
                        Map<Long, ParquetArchiveReader.ArchivedRow> resolved = new HashMap<>();
                        List<Long> stillMissing = new ArrayList<>();
                        for (Long id : distinctIds) {
                            ParquetArchiveReader.ArchivedRow cached = cacheLookup.apply(id);
                            if (cached != null)
                                resolved.put(id, cached);
                            else
                                stillMissing.add(id);
                        }
                        if (!stillMissing.isEmpty())
                            resolved.putAll(batchLoader.apply(stillMissing));
                        for (PendingColdRead item : drained) {
                            Map<Long, ParquetArchiveReader.ArchivedRow> sub = new HashMap<>();
                            for (Long id : item.ids()) {
                                ParquetArchiveReader.ArchivedRow row = resolved.get(id);
                                if (row != null)
                                    sub.put(id, row);
                            }
                            item.future().complete(sub);
                        }
                    } catch (Throwable failure) {
                        for (PendingColdRead item : drained)
                            item.future().completeExceptionally(failure);
                    }
                    if (ownFuture.isDone()) {
                        synchronized (lock) {
                            if (queue.isEmpty()) {
                                activeWorkers--;
                                registered = false;
                                return;
                            }
                        }
                    }
                }
            } finally {
                if (registered) {
                    synchronized (lock) {
                        activeWorkers--;
                    }
                }
                if (interruptedDuringCoalesce) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    static final class OverlayWriteCoalescer {
        private final BiFunction<BigId, IObsData, IObsData> singleWriter;
        private final Function<List<PendingPut>, List<IObsData>> batchWriter;
        private final int maxBatchSize;
        private final Object lock = new Object();
        private final ArrayDeque<PendingPut> queue = new ArrayDeque<>();
        private boolean workerActive;

        OverlayWriteCoalescer(
                BiFunction<BigId, IObsData, IObsData> singleWriter,
                Function<List<PendingPut>, List<IObsData>> batchWriter) {
            this(singleWriter, batchWriter, OVERLAY_WRITE_COALESCER_BATCH);
        }

        OverlayWriteCoalescer(
                BiFunction<BigId, IObsData, IObsData> singleWriter,
                Function<List<PendingPut>, List<IObsData>> batchWriter,
                int maxBatchSize) {
            this.singleWriter = singleWriter;
            this.batchWriter = batchWriter;
            this.maxBatchSize = maxBatchSize;
        }

        IObsData submit(BigId key, IObsData observation) {
            CompletableFuture<IObsData> future = new CompletableFuture<>();
            PendingPut request = new PendingPut(key, observation, future);
            boolean becomeWorker = false;
            synchronized (lock) {
                queue.addLast(request);
                if (!workerActive) {
                    workerActive = true;
                    becomeWorker = true;
                }
            }
            if (becomeWorker)
                runWorkerLoop();
            return TieredStreamCombinators.awaitFuture(
                    future, "Interrupted while updating tiered observation " + key);
        }

        private void runWorkerLoop() {
            boolean registered = true;
            try {
                while (true) {
                    List<PendingPut> batch = new ArrayList<>();
                    synchronized (lock) {
                        while (!queue.isEmpty() && batch.size() < maxBatchSize) {
                            batch.add(queue.removeFirst());
                        }
                        if (batch.isEmpty()) {
                            workerActive = false;
                            registered = false;
                            return;
                        }
                    }
                    if (batch.size() == 1) {
                        PendingPut single = batch.get(0);
                        try {
                            single.future().complete(singleWriter.apply(single.key(), single.observation()));
                        } catch (Throwable failure) {
                            single.future().completeExceptionally(failure);
                        }
                        continue;
                    }
                    try {
                        List<IObsData> results = batchWriter.apply(batch);
                        for (int i = 0; i < batch.size(); i++)
                            batch.get(i).future().complete(results.get(i));
                    } catch (Throwable batchFailure) {
                        // Isolate per-caller validation or missing-key failures so a
                        // bad update cannot fail unrelated concurrent callers.
                        for (PendingPut item : batch) {
                            try {
                                item.future().complete(singleWriter.apply(item.key(), item.observation()));
                            } catch (Throwable individualFailure) {
                                item.future().completeExceptionally(individualFailure);
                            }
                        }
                    }
                }
            } finally {
                if (registered) {
                    synchronized (lock) {
                        workerActive = false;
                    }
                }
            }
        }
    }
}
