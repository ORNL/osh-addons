package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.collect.BoundType;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Observation overlay/tombstone lookups, batch upserts, keyset-paginated
 * overlay streaming, mutation breakdown and mutated-ID snapshot caches, and
 * latest/event-locator cleanup for {@link ArchiveCatalog}.
 */
final class ArchiveOverlayAndLocatorCatalog {
    private static final long MUTATION_BREAKDOWN_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final int MUTATION_BREAKDOWN_CACHE_MAX_ENTRIES = 128;
    private static final long MUTATED_IDS_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final Set<Long> ALL_STREAMS_CACHE_KEY = Set.of();

    private record CachedMutationCounts(ArchiveCatalog.MutationCounts counts, long epoch, long expiresAtNanos) {}
    private record CachedMutatedIdsSnapshot(
            Map<UUID, Set<Long>> byGeneration,
            boolean overflow,
            long mutationEpoch,
            long generationEpoch,
            long expiresAtNanos) {}

    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final ArchiveSchemaCatalog schemaCatalog;
    private final LongSupplier generationEpoch;
    private final LongSupplier mutationEpoch;
    private final Runnable invalidateMutationBreakdownCache;
    private final ArchiveCatalogSqlSupport.ObservationMutationLocker lockForMutation;
    private final ArchiveCatalogSqlSupport.RemovalHoldLocker lockActiveRemovalHolds;

    private final AtomicInteger openOverlayCursors = new AtomicInteger();
    private final AtomicLong overlayRowsRead = new AtomicLong();
    private final ConcurrentHashMap<Set<Long>, CachedMutationCounts> mutationBreakdownCache = new ConcurrentHashMap<>();
    private volatile CachedMutatedIdsSnapshot mutatedIdsSnapshotCache;
    private volatile int mutatedIdsCacheMaxEntries = ArchiveCatalog.MUTATED_IDS_CACHE_MAX_ENTRIES;

    ArchiveOverlayAndLocatorCatalog(
            SqlConnectionProvider connections,
            String storeKey,
            int idScope,
            ArchiveSchemaCatalog schemaCatalog,
            LongSupplier generationEpoch,
            LongSupplier mutationEpoch,
            Runnable invalidateMutationBreakdownCache,
            ArchiveCatalogSqlSupport.ObservationMutationLocker lockForMutation,
            ArchiveCatalogSqlSupport.RemovalHoldLocker lockActiveRemovalHolds) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
        this.schemaCatalog = schemaCatalog;
        this.generationEpoch = generationEpoch;
        this.mutationEpoch = mutationEpoch;
        this.invalidateMutationBreakdownCache = invalidateMutationBreakdownCache;
        this.lockForMutation = lockForMutation;
        this.lockActiveRemovalHolds = lockActiveRemovalHolds;
    }

    void clearLocalMutatedIdsSnapshot() {
        mutatedIdsSnapshotCache = null;
    }

    void clearLocalMutationCaches() {
        mutationBreakdownCache.clear();
        mutatedIdsSnapshotCache = null;
    }

    void setMutatedIdsCacheMaxEntriesForTesting(int maxEntries) {
        this.mutatedIdsCacheMaxEntries = Math.max(1, maxEntries);
        this.mutatedIdsSnapshotCache = null;
    }

    /**
     * Checks both active/sealed observation tombstone status and overlay state
     * in a single PostgreSQL round trip, preserving tombstone precedence.
     */
    ArchiveCatalog.PointLookupStatus lookupOverlayOrTombstone(long observationId, int scope, String profile) {
        String sql = "SELECT (" +
                "SELECT EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.subject_id=? " +
                "AND tombstone.generation_id IS NOT NULL " +
                "AND EXISTS (SELECT 1 FROM oscar_archive_generation generation " +
                "WHERE generation.id=tombstone.generation_id AND generation.store_key=tombstone.store_key " +
                "AND generation.id_scope=tombstone.id_scope AND generation.state IN ('ACTIVE','SEALED')))" +
                ") AS is_tombstoned, " +
                "overlay_info.generation_id, overlay_info.datastream_id, overlay_info.foi_id, " +
                "overlay_info.phenomenon_time, overlay_info.result_time, " +
                "overlay_info.result_json_text, overlay_info.schema_json_text " +
                "FROM (SELECT 1) AS probe " +
                "LEFT JOIN LATERAL (" +
                "SELECT overlay_row.generation_id, overlay_row.datastream_id, overlay_row.foi_id, " +
                "overlay_row.phenomenon_time, overlay_row.result_time, " +
                "overlay_row.result_json::text AS result_json_text, " +
                "COALESCE(overlay_row.schema_json, overlay_schema_blob.schema_json)::text AS schema_json_text " +
                "FROM oscar_obs_overlay overlay_row " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "LEFT JOIN oscar_archive_schema_blob overlay_schema_blob " +
                "ON overlay_schema_blob.schema_sha256=overlay_row.schema_sha256 " +
                "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? AND overlay_row.observation_id=? " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')" +
                ") overlay_info ON true";
        try (Connection connection = connections.open();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            connection.setReadOnly(true);
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, Long.toString(observationId));
            statement.setString(4, storeKey);
            statement.setInt(5, idScope);
            statement.setLong(6, observationId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    return new ArchiveCatalog.PointLookupStatus(false, null);
                if (result.getBoolean(1))
                    return new ArchiveCatalog.PointLookupStatus(true, null);
                UUID generationId = result.getObject(2, UUID.class);
                if (generationId == null)
                    return new ArchiveCatalog.PointLookupStatus(false, null);
                Long foi = result.getObject(4, Long.class);
                Instant phenomenon = UtcJdbcTime.getInstant(result, 5);
                Instant resultTime = UtcJdbcTime.getInstant(result, 6);
                ArchivedObservation observation = new ArchivedObservation(
                        scope, observationId, scope, result.getLong(3),
                        foi == null ? null : scope, foi, phenomenon,
                        resultTime, result.getString(7), profile);
                return new ArchiveCatalog.PointLookupStatus(false,
                        new ArchiveCatalog.ArchivedOverlay(generationId, result.getString(8), observation));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archive overlay/tombstone state", e);
        }
    }

    Optional<ArchivedObservation> overlay(long observationId, int scope, String profile) {
        return overlayWithGeneration(observationId, scope, profile).map(ArchiveCatalog.ArchivedOverlay::observation);
    }

    Optional<ArchiveCatalog.ArchivedOverlay> overlayWithGeneration(long observationId, int scope, String profile) {
        try (Connection connection = connections.open()) {
            return overlayWithGeneration(connection, observationId, scope, profile, false);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read archive overlay", e);
        }
    }

    Optional<ArchiveCatalog.ArchivedOverlay> overlayWithGeneration(Connection connection, long observationId,
                                                            int scope, String profile,
                                                            boolean forUpdate) throws SQLException {
        String sql =
                "SELECT overlay_row.generation_id, overlay_row.datastream_id, overlay_row.foi_id, " +
                        "overlay_row.phenomenon_time, overlay_row.result_time, overlay_row.result_json::text, " +
                        "COALESCE(overlay_row.schema_json, overlay_schema_blob.schema_json)::text " +
                        "FROM oscar_obs_overlay overlay_row JOIN oscar_archive_generation generation " +
                        "ON generation.id=overlay_row.generation_id " +
                        "LEFT JOIN oscar_archive_schema_blob overlay_schema_blob " +
                        "ON overlay_schema_blob.schema_sha256=overlay_row.schema_sha256 " +
                        "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? AND overlay_row.observation_id=? " +
                        "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                        "AND generation.state IN ('ACTIVE','SEALED')" +
                        (forUpdate ? " FOR UPDATE OF overlay_row" : "");
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setLong(3, observationId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    return Optional.empty();
                UUID generationId = result.getObject(1, UUID.class);
                Long foi = result.getObject(3, Long.class);
                Instant phenomenon = UtcJdbcTime.getInstant(result, 4);
                Instant resultTime = UtcJdbcTime.getInstant(result, 5);
                ArchivedObservation observation = new ArchivedObservation(
                        scope, observationId, scope, result.getLong(2),
                        foi == null ? null : scope, foi, phenomenon,
                        resultTime == null ? null : resultTime, result.getString(6), profile);
                return Optional.of(new ArchiveCatalog.ArchivedOverlay(generationId, result.getString(7), observation));
            }
        }
    }

    /**
     * Convert a bounded page of legacy inline schemas without rewriting archive
     * files or blocking startup on an unbounded table migration. Each page is
     * independently atomic and safe to retry after a crash.
     */
    int migrateLegacyOverlaySchemas(int limit) {
        if (limit <= 0 || limit > 250)
            throw new IllegalArgumentException("Overlay schema migration limit must be in 1..250");
        record LegacySchema(long observationId, String json, String hash) {}
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                List<LegacySchema> rows = new ArrayList<>();
                try (PreparedStatement select = connection.prepareStatement(
                        "SELECT observation_id, schema_json::text FROM oscar_obs_overlay " +
                        "WHERE store_key=? AND id_scope=? AND schema_json IS NOT NULL " +
                        "ORDER BY observation_id LIMIT ?")) {
                    select.setString(1, storeKey);
                    select.setInt(2, idScope);
                    select.setInt(3, limit);
                    try (ResultSet result = select.executeQuery()) {
                        while (result.next()) {
                            String json = result.getString(2);
                            rows.add(new LegacySchema(result.getLong(1), json, ArchiveCatalogSqlSupport.sha256Hex(json)));
                        }
                    }
                }
                if (!rows.isEmpty()) {
                    try (PreparedStatement blob = connection.prepareStatement(
                            "INSERT INTO oscar_archive_schema_blob(schema_sha256,schema_json) " +
                            "VALUES (?, ?::jsonb) ON CONFLICT (schema_sha256) DO NOTHING");
                         PreparedStatement update = connection.prepareStatement(
                            "UPDATE oscar_obs_overlay SET schema_sha256=?, schema_json=NULL " +
                            "WHERE store_key=? AND id_scope=? AND observation_id=? AND schema_json=?::jsonb")) {
                        // Insert blobs before locking overlay rows, matching upsert's
                        // lock order. The conditional update preserves a concurrent
                        // adjudication's newer schema. Duplicate workers may overlap.
                        // Different stores can migrate concurrently. Acquire
                        // unique blob keys in the same order to avoid cycles.
                        for (LegacySchema row : rows.stream()
                                .sorted(Comparator.comparing(LegacySchema::hash)).toList()) {
                            blob.setString(1, row.hash());
                            blob.setString(2, row.json());
                            blob.addBatch();
                        }
                        blob.executeBatch();
                        for (LegacySchema row : rows) {
                            update.setString(1, row.hash());
                            update.setString(2, storeKey);
                            update.setInt(3, idScope);
                            update.setLong(4, row.observationId());
                            update.setString(5, row.json());
                            update.addBatch();
                        }
                        int changed = 0;
                        for (int count : update.executeBatch())
                            if (count > 0 || count == Statement.SUCCESS_NO_INFO)
                                changed++;
                        connection.commit();
                        return changed;
                    }
                }
                connection.commit();
                return 0;
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (SQLException error) {
            throw new IllegalStateException("Cannot migrate legacy overlay schemas", error);
        }
    }

    /**
     * Batch-upserts generation-owned overlays and updates {@code oscar_obs_latest}
     * within a caller-owned transaction after {@link #ensureSchemaBlobsPersisted}
     * and {@link #lockForMutation(Connection, Collection)} have completed.
     */
    void upsertOverlaysBatch(Connection connection, List<ArchiveCatalog.OverlayBatchItem> items) throws SQLException {
        if (items == null || items.isEmpty())
            return;
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO oscar_obs_overlay(store_key, id_scope, observation_id, generation_id, datastream_id, foi_id, " +
                        "phenomenon_time, result_time, result_json, schema_sha256, " +
                        "base_summary_mask, base_datastream_id, base_foi_id, base_generation_sha256) " +
                        "SELECT ?, ?, ?, generation.id, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?, " +
                        "CASE WHEN ?::integer IS NOT NULL THEN generation.sha256 ELSE NULL END " +
                        "FROM oscar_archive_generation generation WHERE generation.id=? " +
                        "AND generation.store_key=? AND generation.id_scope=? " +
                        "AND generation.state IN ('ACTIVE','SEALED') " +
                        "ON CONFLICT (store_key, id_scope, observation_id) DO UPDATE SET " +
                        "generation_id=EXCLUDED.generation_id, datastream_id=EXCLUDED.datastream_id, " +
                        "foi_id=EXCLUDED.foi_id, phenomenon_time=EXCLUDED.phenomenon_time, " +
                        "result_time=EXCLUDED.result_time, result_json=EXCLUDED.result_json, " +
                        "schema_json=NULL, schema_sha256=EXCLUDED.schema_sha256, " +
                        "base_summary_mask=COALESCE(oscar_obs_overlay.base_summary_mask, EXCLUDED.base_summary_mask), " +
                        "base_datastream_id=COALESCE(oscar_obs_overlay.base_datastream_id, EXCLUDED.base_datastream_id), " +
                        "base_foi_id=CASE WHEN oscar_obs_overlay.base_summary_mask IS NOT NULL " +
                        "THEN oscar_obs_overlay.base_foi_id ELSE EXCLUDED.base_foi_id END, " +
                        "base_generation_sha256=COALESCE(oscar_obs_overlay.base_generation_sha256, EXCLUDED.base_generation_sha256), " +
                        "updated_at=now()")) {
            for (ArchiveCatalog.OverlayBatchItem item : items) {
                ArchivedObservation observation = item.observation();
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setLong(3, observation.id());
                statement.setLong(4, observation.dataStreamId());
                if (observation.foiId() == null)
                    statement.setNull(5, java.sql.Types.BIGINT);
                else
                    statement.setLong(5, observation.foiId());
                if (observation.phenomenonTime() == null)
                    statement.setNull(6, java.sql.Types.TIMESTAMP_WITH_TIMEZONE);
                else
                    UtcJdbcTime.setInstant(statement, 6, observation.phenomenonTime());
                if (observation.resultTime() == null)
                    statement.setNull(7, java.sql.Types.TIMESTAMP_WITH_TIMEZONE);
                else
                    UtcJdbcTime.setInstant(statement, 7, observation.resultTime());
                statement.setString(8, observation.resultJson());
                statement.setString(9, item.schemaSha256());
                if (item.baseSummaryMask() == null) {
                    statement.setNull(10, java.sql.Types.INTEGER);
                    statement.setNull(11, java.sql.Types.BIGINT);
                    statement.setNull(12, java.sql.Types.BIGINT);
                    statement.setNull(13, java.sql.Types.INTEGER);
                } else {
                    statement.setInt(10, item.baseSummaryMask());
                    if (item.baseDataStreamId() == null)
                        statement.setLong(11, observation.dataStreamId());
                    else
                        statement.setLong(11, item.baseDataStreamId());
                    if (item.baseFoiId() == null)
                        statement.setNull(12, java.sql.Types.BIGINT);
                    else
                        statement.setLong(12, item.baseFoiId());
                    statement.setInt(13, item.baseSummaryMask());
                }
                statement.setObject(14, item.generationId());
                statement.setString(15, storeKey);
                statement.setInt(16, idScope);
                statement.addBatch();
            }
            int[] counts = statement.executeBatch();
            for (int i = 0; i < counts.length; i++) {
                if (counts[i] != 1 && counts[i] != Statement.SUCCESS_NO_INFO) {
                    throw new IllegalArgumentException(
                            "Archive generation does not belong to this observation store: " +
                                    items.get(i).generationId());
                }
            }
        }
        try (PreparedStatement latestUpdate = connection.prepareStatement(
                "UPDATE oscar_obs_latest SET generation_id=?, foi_id=?, phenomenon_time=?, " +
                        "result_time=?, result_json=?::jsonb, schema_json=NULL, schema_sha256=?, " +
                        "latest_lat=?, latest_lon=?, latest_alt=?, updated_at=now() " +
                        "WHERE store_key=? AND id_scope=? AND datastream_id=? AND observation_id=?")) {
            for (ArchiveCatalog.OverlayBatchItem item : items) {
                ArchivedObservation observation = item.observation();
                SpatialEnvelopeExtractor.SpatialPoint point = SpatialEnvelopeExtractor.extractPoint(observation.resultJson());
                latestUpdate.setObject(1, item.generationId());
                if (observation.foiId() == null)
                    latestUpdate.setNull(2, java.sql.Types.BIGINT);
                else
                    latestUpdate.setLong(2, observation.foiId());
                if (observation.phenomenonTime() == null)
                    latestUpdate.setNull(3, java.sql.Types.TIMESTAMP_WITH_TIMEZONE);
                else
                    UtcJdbcTime.setInstant(latestUpdate, 3, observation.phenomenonTime());
                if (observation.resultTime() == null)
                    latestUpdate.setNull(4, java.sql.Types.TIMESTAMP_WITH_TIMEZONE);
                else
                    UtcJdbcTime.setInstant(latestUpdate, 4, observation.resultTime());
                latestUpdate.setString(5, observation.resultJson());
                latestUpdate.setString(6, item.schemaSha256());
                ArchiveCatalogSqlSupport.setNullableDouble(latestUpdate, 7, point != null ? point.lat() : null);
                ArchiveCatalogSqlSupport.setNullableDouble(latestUpdate, 8, point != null ? point.lon() : null);
                ArchiveCatalogSqlSupport.setNullableDouble(latestUpdate, 9, point != null ? point.alt() : null);
                latestUpdate.setString(10, storeKey);
                latestUpdate.setInt(11, idScope);
                latestUpdate.setLong(12, observation.dataStreamId());
                latestUpdate.setLong(13, observation.id());
                latestUpdate.addBatch();
            }
            latestUpdate.executeBatch();
        }
        invalidateMutationBreakdownCache.run();
    }

    void upsertOverlay(UUID generationId, ArchivedObservation observation, String schemaJson) {
        if (schemaJson == null || schemaJson.isBlank())
            throw new IllegalArgumentException("Archived observation overlays require an immutable schema snapshot");
        String schemaHash = ArchiveCatalogSqlSupport.sha256Hex(schemaJson);
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                lockForMutation.lock(connection, observation.id());
                upsertOverlay(connection, generationId, observation, schemaJson, schemaHash);
                connection.commit();
                invalidateMutationBreakdownCache.run();
                schemaCatalog.recordPersistedSchemaBlobHashes(List.of(schemaHash));
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot update archived observation overlay", e);
        }
    }

    /**
     * Transaction-scoped overlay upsert used when ingestion discovers that a
     * natural-key correction targets an immutable generation-owned hot row.
     * The caller owns commit/rollback and connection lifecycle and must have
     * acquired {@link #lockForMutation(Connection, Collection)} for this ID.
     */
    void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson) throws SQLException {
        if (schemaJson == null || schemaJson.isBlank())
            throw new IllegalArgumentException("Archived observation overlays require an immutable schema snapshot");
        upsertOverlay(connection, generationId, observation, schemaJson, ArchiveCatalogSqlSupport.sha256Hex(schemaJson));
    }

    void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson,
                              String schemaHash) throws SQLException {
        upsertOverlay(connection, generationId, observation, schemaJson, schemaHash, null, null, null);
    }

    void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson,
                              String schemaHash, Integer baseSummaryMask,
                              Long baseDataStreamId, Long baseFoiId) throws SQLException {
        if (schemaJson == null || schemaJson.isBlank())
            throw new IllegalArgumentException("Archived observation overlays require an immutable schema snapshot");
        if (schemaHash == null || schemaHash.isBlank())
            schemaHash = ArchiveCatalogSqlSupport.sha256Hex(schemaJson);
        if (!schemaCatalog.isSchemaBlobPersisted(schemaHash)) {
            try (PreparedStatement blob = connection.prepareStatement(
                    "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) VALUES (?, ?::jsonb) " +
                            "ON CONFLICT (schema_sha256) DO NOTHING")) {
                blob.setString(1, schemaHash);
                blob.setString(2, schemaJson);
                blob.executeUpdate();
            }
        }
        upsertOverlaysBatch(connection, List.of(
                new ArchiveCatalog.OverlayBatchItem(generationId, observation, schemaJson, schemaHash,
                        baseSummaryMask, baseDataStreamId, baseFoiId)));
    }

    Set<Long> activeTombstonedObservationIds(Connection connection,
                                                    Collection<Long> observationIds) throws SQLException {
        if (observationIds == null || observationIds.isEmpty())
            return Set.of();
        String sql = "WITH requested(id) AS (SELECT DISTINCT unnest(?::bigint[])) " +
                "SELECT r.id FROM requested r WHERE EXISTS (" +
                "SELECT 1 FROM oscar_tombstone tombstone " +
                "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.subject_id=r.id::text " +
                "AND tombstone.generation_id IS NOT NULL " +
                "AND EXISTS (SELECT 1 FROM oscar_archive_generation generation " +
                "WHERE generation.id=tombstone.generation_id AND generation.store_key=tombstone.store_key " +
                "AND generation.id_scope=tombstone.id_scope AND generation.state IN ('ACTIVE','SEALED')))";
        Set<Long> tombstoned = new HashSet<>();
        java.sql.Array ids = connection.createArrayOf("bigint", observationIds.toArray(Long[]::new));
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setArray(1, ids);
            statement.setString(2, storeKey);
            statement.setInt(3, idScope);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next())
                    tombstoned.add(result.getLong(1));
            }
        } finally {
            ids.free();
        }
        return tombstoned;
    }

    boolean isTombstoned(long observationId) {
        try (Connection connection = connections.open()) {
            return isTombstoned(connection, observationId);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read archive tombstone", e);
        }
    }

    boolean isTombstoned(Connection connection, long observationId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT 1 FROM oscar_tombstone tombstone " +
                        "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                        "AND subject_type='OBSERVATION' AND subject_id=? AND generation_id IS NOT NULL " +
                        "AND EXISTS (SELECT 1 FROM oscar_archive_generation generation " +
                        "WHERE generation.id=tombstone.generation_id AND generation.store_key=tombstone.store_key " +
                        "AND generation.id_scope=tombstone.id_scope AND generation.state IN ('ACTIVE','SEALED'))")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, Long.toString(observationId));
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        }
    }

    boolean hasObservationMutations() {
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                     "SELECT EXISTS (SELECT 1 FROM oscar_obs_overlay overlay_row " +
                             "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                             "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? " +
                             "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                             "AND generation.state IN ('ACTIVE','SEALED')) OR " +
                             "EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                             "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                             "AND subject_type='OBSERVATION' AND generation_id IS NOT NULL AND EXISTS (" +
                             "SELECT 1 FROM oscar_archive_generation generation " +
                             "WHERE generation.id=tombstone.generation_id AND generation.store_key=tombstone.store_key " +
                             "AND generation.id_scope=tombstone.id_scope AND generation.state IN ('ACTIVE','SEALED')))")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archive mutations", e);
        }
    }

    /**
     * Returns the number of active/sealed overlays and observation tombstones
     * affecting the requested {@code dataStreams} (or all streams when {@code null}).
     */
    long countObservationMutations(Set<Long> dataStreams) {
        return countObservationMutationBreakdown(dataStreams).total();
    }

    /**
     * Returns separate active/sealed overlay and observation tombstone counts
     * affecting the requested {@code dataStreams} (or all streams when {@code null}).
     */
    /**
     * Returns separate active/sealed overlay and observation tombstone counts
     * affecting the requested {@code dataStreams} (or all streams when {@code null})
     * with a short 2-second TTL cache invalidated immediately across all
     * {@link ArchiveCatalog} instances in the same store namespace whenever an
     * overlay, tombstone, activation, compaction, or deletion commits.
     */
    ArchiveCatalog.MutationCounts countObservationMutationBreakdownCached(Set<Long> dataStreams) {
        if (dataStreams != null && dataStreams.isEmpty())
            return new ArchiveCatalog.MutationCounts(0L, 0L);
        Set<Long> cacheKey = dataStreams == null ? ALL_STREAMS_CACHE_KEY : Set.copyOf(dataStreams);
        long epochBefore = mutationEpoch.getAsLong();
        long nowNanos = System.nanoTime();
        CachedMutationCounts cached = mutationBreakdownCache.get(cacheKey);
        if (cached != null && cached.epoch() == epochBefore && nowNanos < cached.expiresAtNanos()) {
            return cached.counts();
        }
        ArchiveCatalog.MutationCounts counts = countObservationMutationBreakdown(dataStreams);
        if (mutationEpoch.getAsLong() == epochBefore) {
            if (mutationBreakdownCache.size() >= MUTATION_BREAKDOWN_CACHE_MAX_ENTRIES) {
                mutationBreakdownCache.clear();
            }
            mutationBreakdownCache.put(
                    cacheKey,
                    new CachedMutationCounts(
                            counts,
                            epochBefore,
                            System.nanoTime() + MUTATION_BREAKDOWN_CACHE_TTL_NANOS));
        }
        return counts;
    }

    /**
     * Returns separate active/sealed overlay and observation tombstone counts
     * affecting the requested {@code dataStreams} (or all streams when {@code null}).
     */
    ArchiveCatalog.MutationCounts countObservationMutationBreakdown(Set<Long> dataStreams) {
        if (dataStreams != null && dataStreams.isEmpty())
            return new ArchiveCatalog.MutationCounts(0L, 0L);
        boolean filterStreams = dataStreams != null;
        String sql = "SELECT (" +
                "SELECT count(*)::bigint FROM oscar_obs_overlay overlay_row " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')" +
                (filterStreams ? " AND overlay_row.datastream_id=ANY (?::bigint[])" : "") +
                "), (" +
                "SELECT count(*)::bigint FROM oscar_tombstone tombstone " +
                "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.generation_id IS NOT NULL " +
                "AND EXISTS (SELECT 1 FROM oscar_archive_generation generation " +
                "WHERE generation.id=tombstone.generation_id AND generation.store_key=tombstone.store_key " +
                "AND generation.id_scope=tombstone.id_scope AND generation.state IN ('ACTIVE','SEALED'))" +
                (filterStreams
                        ? " AND (tombstone.datastream_id=ANY (?::bigint[]) OR " +
                        "(tombstone.datastream_id IS NULL AND EXISTS (SELECT 1 FROM oscar_archive_generation tg " +
                        "WHERE tg.id=tombstone.generation_id AND (" +
                        "  (tg.telemetry_stream_set_id IS NOT NULL AND tg.telemetry_stream_set_id = ANY (" +
                        "      ARRAY(SELECT ss.id FROM oscar_archive_stream_set ss WHERE ss.datastream_ids && ?::bigint[]))) " +
                        "  OR (tg.telemetry_stream_set_id IS NULL AND EXISTS (SELECT 1 FROM oscar_archive_schema s " +
                        "      WHERE s.generation_id=tg.id AND s.datastream_id=ANY (?::bigint[])))))))"
                        : "") +
                ")";
        try (Connection connection = connections.open()) {
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int p = 1;
                statement.setString(p++, storeKey);
                statement.setInt(p++, idScope);
                if (streamArray != null)
                    statement.setArray(p++, streamArray);
                statement.setString(p++, storeKey);
                statement.setInt(p++, idScope);
                if (streamArray != null) {
                    statement.setArray(p++, streamArray);
                    statement.setArray(p++, streamArray);
                    statement.setArray(p, streamArray);
                }
                try (ResultSet result = statement.executeQuery()) {
                    return result.next()
                            ? new ArchiveCatalog.MutationCounts(result.getLong(1), result.getLong(2))
                            : new ArchiveCatalog.MutationCounts(0L, 0L);
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot count archive mutations", e);
        }
    }

    /**
     * Loads verified latest cold observations from {@code oscar_obs_latest} for
     * streams that have no hot row in the current staging window and whose
     * latest entry belongs to the newest active/sealed generation for that stream.
     */
    Map<Long, ArchiveCatalog.ArchivedOverlay> loadVerifiedColdLatestByDataStream(int scope, Set<Long> dataStreams) {
        if (dataStreams == null || dataStreams.isEmpty())
            return Map.of();
        String sql = "SELECT latest.datastream_id, " +
                "COALESCE(overlay_row.generation_id, latest.generation_id), " +
                "latest.observation_id, " +
                "COALESCE(overlay_row.foi_id, latest.foi_id), " +
                "COALESCE(overlay_row.phenomenon_time, latest.phenomenon_time), " +
                "COALESCE(overlay_row.result_time, latest.result_time), " +
                "COALESCE(overlay_row.result_json, latest.result_json)::text, " +
                "COALESCE(overlay_row.schema_json, overlay_schema_blob.schema_json, " +
                "latest.schema_json, latest_schema_blob.schema_json)::text, " +
                "CASE WHEN overlay_row.observation_id IS NOT NULL THEN 'OVERLAY' ELSE latest.profile END " +
                "FROM oscar_obs_latest latest " +
                "JOIN oscar_archive_generation g ON g.id=latest.generation_id " +
                "LEFT JOIN oscar_archive_stream_catalog sc " +
                "ON sc.store_key=latest.store_key AND sc.id_scope=latest.id_scope " +
                "AND sc.datastream_id=latest.datastream_id " +
                "LEFT JOIN oscar_obs_overlay overlay_row " +
                "ON overlay_row.store_key=latest.store_key AND overlay_row.id_scope=latest.id_scope " +
                "AND overlay_row.observation_id=latest.observation_id " +
                "LEFT JOIN oscar_archive_schema_blob overlay_schema_blob " +
                "ON overlay_schema_blob.schema_sha256=overlay_row.schema_sha256 " +
                "LEFT JOIN oscar_archive_schema_blob latest_schema_blob " +
                "ON latest_schema_blob.schema_sha256=latest.schema_sha256 " +
                "WHERE latest.store_key=? AND latest.id_scope=? " +
                "AND latest.datastream_id=ANY (?::bigint[]) " +
                "AND g.store_key=latest.store_key AND g.id_scope=latest.id_scope " +
                "AND g.state IN ('ACTIVE','SEALED') " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                "JOIN oscar_archive_generation tg ON tg.id=tombstone.generation_id " +
                "WHERE tombstone.store_key=latest.store_key AND tombstone.id_scope=latest.id_scope " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.subject_id=latest.observation_id::text " +
                "AND tg.store_key=tombstone.store_key AND tg.id_scope=tombstone.id_scope " +
                "AND tg.state IN ('ACTIVE','SEALED')) " +
                "AND (overlay_row.observation_id IS NULL OR (" +
                "(latest.phenomenon_time IS NULL OR (overlay_row.phenomenon_time IS NOT NULL " +
                "AND overlay_row.phenomenon_time >= latest.phenomenon_time)) " +
                "AND (latest.result_time IS NULL OR (overlay_row.result_time IS NOT NULL " +
                "AND overlay_row.result_time >= latest.result_time)))) " +
                "AND NOT (" +
                "  (sc.datastream_id IS NULL OR sc.max_window_end IS NULL OR sc.max_window_end > g.window_end) " +
                "  AND (" +
                "    ((sc.datastream_id IS NULL OR sc.has_telemetry_profile = true) " +
                "      AND EXISTS (SELECT 1 FROM oscar_archive_generation g2 " +
                "        WHERE g2.store_key=latest.store_key AND g2.id_scope=latest.id_scope " +
                "          AND g2.state IN ('ACTIVE','SEALED') " +
                "          AND g2.telemetry_stream_set_id IS NOT NULL " +
                "          AND g2.window_end > g.window_end " +
                "          AND (sc.max_window_end IS NULL OR g2.window_end <= sc.max_window_end) " +
                "          AND EXISTS (SELECT 1 FROM oscar_archive_stream_set ss2 " +
                "            WHERE ss2.id = g2.telemetry_stream_set_id " +
                "              AND latest.datastream_id = ANY (ss2.datastream_ids)))) " +
                "    OR EXISTS (SELECT 1 FROM oscar_archive_schema s2 " +
                "      JOIN oscar_archive_generation g2 ON g2.id=s2.generation_id " +
                "      WHERE s2.datastream_id=latest.datastream_id " +
                "        AND g2.store_key=latest.store_key AND g2.id_scope=latest.id_scope " +
                "        AND g2.state IN ('ACTIVE','SEALED') " +
                "        AND g2.telemetry_stream_set_id IS NULL " +
                "        AND g2.window_end > g.window_end)" +
                "  ))";
        Map<Long, ArchiveCatalog.ArchivedOverlay> byStream = new HashMap<>();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            java.sql.Array streamArray = connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new));
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setArray(3, streamArray);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        long dsId = result.getLong(1);
                        UUID genId = result.getObject(2, UUID.class);
                        long obsId = result.getLong(3);
                        Long foiId = result.getObject(4, Long.class);
                        Instant phenomenonTime = UtcJdbcTime.getInstant(result, 5);
                        Instant resultTime = UtcJdbcTime.getInstant(result, 6);
                        String resultJson = result.getString(7);
                        String schemaJson = result.getString(8);
                        String profile = result.getString(9);
                        ArchivedObservation obs = new ArchivedObservation(
                                scope, obsId, scope, dsId,
                                foiId == null ? null : scope, foiId,
                                phenomenonTime, resultTime, resultJson, profile);
                        byStream.put(dsId, new ArchiveCatalog.ArchivedOverlay(genId, schemaJson, obs));
                    }
                }
            } finally {
                streamArray.free();
            }
            return byStream;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read latest cold observation index", e);
        }
    }

    /**
     * Resolves mutation membership for one bounded page of observation IDs.
     * This avoids retaining every historical tombstone and overlay in heap for
     * each query while preserving exact suppression of cold/hot base rows.
     */
    Set<Long> mutatedObservationIds(Collection<Long> observationIds) {
        if (observationIds == null || observationIds.isEmpty())
            return Set.of();
        String sql = "WITH requested(id) AS (SELECT unnest(?::bigint[])) SELECT requested.id " +
                "FROM requested WHERE EXISTS (SELECT 1 FROM oscar_obs_overlay overlay_row " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "WHERE overlay_row.observation_id=requested.id " +
                "AND overlay_row.store_key=? AND overlay_row.id_scope=? " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')) OR EXISTS (" +
                "SELECT 1 FROM oscar_tombstone tombstone WHERE tombstone.subject_type='OBSERVATION' " +
                "AND tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_id=requested.id::text AND tombstone.generation_id IS NOT NULL AND EXISTS (" +
                "SELECT 1 FROM oscar_archive_generation generation WHERE generation.id=tombstone.generation_id " +
                "AND generation.store_key=tombstone.store_key AND generation.id_scope=tombstone.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')))";
        Set<Long> mutated = new HashSet<>();
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setArray(1, connection.createArrayOf("bigint", observationIds.toArray()));
            statement.setString(2, storeKey);
            statement.setInt(3, idScope);
            statement.setString(4, storeKey);
            statement.setInt(5, idScope);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next())
                    mutated.add(result.getLong(1));
            }
            return mutated;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot resolve observation mutations", e);
        }
    }

    /** Returns exact logical-deletion membership for one bounded hot-row page. */
    Set<Long> tombstonedObservationIds(Collection<Long> observationIds) {
        if (observationIds == null || observationIds.isEmpty())
            return Set.of();
        String sql = "WITH requested(id) AS (SELECT unnest(?::bigint[])) SELECT requested.id " +
                "FROM requested WHERE EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                "WHERE tombstone.subject_type='OBSERVATION' AND tombstone.store_key=? " +
                "AND tombstone.id_scope=? AND tombstone.subject_id=requested.id::text)";
        Set<Long> tombstoned = new HashSet<>();
        try (Connection connection = connections.open()) {
            java.sql.Array ids = connection.createArrayOf("bigint", observationIds.toArray());
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setArray(1, ids);
                statement.setString(2, storeKey);
                statement.setInt(3, idScope);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next())
                        tombstoned.add(result.getLong(1));
                }
            } finally {
                ids.free();
            }
            return tombstoned;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot resolve observation tombstones", e);
        }
    }

    /**
     * Streams only query-relevant overlays in the same global order used by
     * hot and Parquet observations. Structured predicates are pushed into
     * PostgreSQL; payload predicates remain in the tiered store after decode.
     * Tombstoned observations are excluded even if they were overlaid prior to
     * deletion.
     */
    Stream<ArchiveCatalog.ArchivedOverlay> streamOverlays(int scope, ObsFilter filter,
                                                   Set<Long> dataStreams, Set<Long> fois) {
        return streamOverlays(scope, filter, dataStreams, fois, 1_000);
    }

    /**
     * A small first page avoids materializing hundreds of unused overlays for
     * short, unfiltered reads. Later pages grow to the usual bounded size.
     */
    Stream<ArchiveCatalog.ArchivedOverlay> streamOverlays(int scope, ObsFilter filter,
                                                   Set<Long> dataStreams, Set<Long> fois,
                                                   int initialPageSize) {
        if (initialPageSize < 1 || initialPageSize > 1_000)
            throw new IllegalArgumentException("Overlay initial page size must be in 1..1000");
        if (dataStreams != null && dataStreams.isEmpty())
            return Stream.empty();
        if (fois != null && fois.isEmpty())
            return Stream.empty();

        List<QueryParameter> parameters = new ArrayList<>();
        String baseSql = buildOverlayQuerySql(
                "overlay_row.generation_id, overlay_row.observation_id, overlay_row.datastream_id, " +
                        "overlay_row.foi_id, overlay_row.phenomenon_time, overlay_row.result_time, " +
                        "overlay_row.result_json, overlay_row.schema_json, overlay_row.schema_sha256",
                filter, dataStreams, fois, parameters);
        boolean descending = filter.getPhenomenonTime() != null &&
                filter.getPhenomenonTime().descendingOrder();
        // Do not retain a PostgreSQL connection while the tier merge invokes
        // the hot iterator or a base-row mutation lookup: those callbacks use
        // the same bounded pool and a retained cursor can deadlock at pool size
        // one (or when every pool connection is serving a concurrent merge).
        // Keyset pages keep memory bounded without OFFSET's quadratic rescans.
        OverlayCursor cursor = new OverlayCursor(scope, baseSql,
                List.copyOf(parameters), descending, initialPageSize);
        openOverlayCursors.incrementAndGet();
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(cursor,
                        Spliterator.ORDERED | Spliterator.NONNULL), false)
                .onClose(cursor::close);
    }

    /**
     * Counts non-tombstoned active/sealed overlays matching {@code filter}
     * without SWE {@code DataBlock} decoding.
     */
    long countMatchingOverlays(ObsFilter filter, Set<Long> dataStreams, Set<Long> fois) {
        if (dataStreams != null && dataStreams.isEmpty())
            return 0L;
        if (fois != null && fois.isEmpty())
            return 0L;

        List<QueryParameter> parameters = new ArrayList<>();
        boolean hasCql = filter.getCQLFilter() != null;
        String sql = buildOverlayQuerySql(
                hasCql ? "overlay_row.result_json::text" : "count(*)::bigint",
                filter, dataStreams, fois, parameters);
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setReadOnly(true);
            if (hasCql)
                connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int parameter = 1;
                for (QueryParameter qp : parameters)
                    qp.bind(connection, statement, parameter++);
                if (hasCql)
                    statement.setFetchSize(1_000);
                try (ResultSet result = statement.executeQuery()) {
                    if (!hasCql)
                        return result.next() ? result.getLong(1) : 0L;
                    java.util.function.Predicate<String> cqlMatcher =
                            JsonCqlEvaluator.compileMatcher(filter.getCQLFilter());
                    long matched = 0L;
                    while (result.next()) {
                        if (cqlMatcher.test(result.getString(1)))
                            matched = Math.addExact(matched, 1L);
                    }
                    return matched;
                }
            } finally {
                if (hasCql) {
                    connection.rollback();
                    connection.setAutoCommit(oldAutoCommit);
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot count observation overlays", e);
        }
    }

    /**
     * Returns an immutable snapshot of all active/sealed mutated (overlaid or
     * tombstoned) observation IDs grouped by generation for this store namespace,
     * cached for a short 2-second TTL and invalidated immediately across all
     * {@link ArchiveCatalog} instances whenever any overlay, tombstone, or
     * generation mutation commits. Returns {@code null} when active mutated rows
     * exceed {@link #mutatedIdsCacheMaxEntries} so callers fall back seamlessly
     * to batched SQL.
     */
    Map<UUID, Set<Long>> getOrLoadMutatedIdsSnapshot() {
        long mutEpochBefore = mutationEpoch.getAsLong();
        long genEpochBefore = generationEpoch.getAsLong();
        long nowNanos = System.nanoTime();
        CachedMutatedIdsSnapshot cached = mutatedIdsSnapshotCache;
        if (cached != null
                && cached.mutationEpoch() == mutEpochBefore
                && cached.generationEpoch() == genEpochBefore
                && nowNanos < cached.expiresAtNanos()) {
            return cached.overflow() ? null : cached.byGeneration();
        }
        int maxEntries = mutatedIdsCacheMaxEntries;
        String sql = "SELECT generation_id, observation_id FROM (" +
                "SELECT overlay_row.generation_id, overlay_row.observation_id " +
                "FROM oscar_obs_overlay overlay_row " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED') " +
                "UNION " +
                "SELECT tombstone.generation_id, tombstone.subject_id::bigint AS observation_id " +
                "FROM oscar_tombstone tombstone " +
                "JOIN oscar_archive_generation generation ON generation.id=tombstone.generation_id " +
                "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.subject_id ~ '^[0-9]+$' " +
                "AND generation.store_key=tombstone.store_key AND generation.id_scope=tombstone.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')" +
                ") mutated LIMIT ?";
        Map<UUID, Set<Long>> loaded = new HashMap<>();
        int count = 0;
        boolean overflow = false;
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setString(3, storeKey);
                statement.setInt(4, idScope);
                statement.setInt(5, maxEntries + 1);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        count++;
                        if (count > maxEntries) {
                            overflow = true;
                            break;
                        }
                        UUID genId = result.getObject(1, UUID.class);
                        long obsId = result.getLong(2);
                        loaded.computeIfAbsent(genId, ignored -> new HashSet<>()).add(obsId);
                    }
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load active mutated observation IDs snapshot", e);
        }
        Map<UUID, Set<Long>> immutable;
        if (overflow) {
            immutable = Map.of();
        } else if (loaded.isEmpty()) {
            immutable = Map.of();
        } else {
            Map<UUID, Set<Long>> frozen = new HashMap<>(loaded.size());
            for (Map.Entry<UUID, Set<Long>> entry : loaded.entrySet()) {
                frozen.put(entry.getKey(), Set.copyOf(entry.getValue()));
            }
            immutable = Map.copyOf(frozen);
        }
        if (mutationEpoch.getAsLong() == mutEpochBefore && generationEpoch.getAsLong() == genEpochBefore) {
            mutatedIdsSnapshotCache = new CachedMutatedIdsSnapshot(
                    immutable,
                    overflow,
                    mutEpochBefore,
                    genEpochBefore,
                    System.nanoTime() + MUTATED_IDS_CACHE_TTL_NANOS);
        }
        return overflow ? null : immutable;
    }

    /**
     * Returns mutated (overlaid or tombstoned) observation IDs grouped by
     * owning generation for the given candidate generation set.
     */
    Map<UUID, Set<Long>> mutatedObservationIdsByGeneration(Collection<UUID> generationIds) {
        if (generationIds == null || generationIds.isEmpty())
            return Map.of();
        Map<UUID, Set<Long>> snapshot = getOrLoadMutatedIdsSnapshot();
        if (snapshot != null) {
            if (snapshot.isEmpty())
                return Map.of();
            Map<UUID, Set<Long>> filtered = new HashMap<>();
            for (UUID genId : generationIds) {
                Set<Long> ids = snapshot.get(genId);
                if (ids != null) {
                    filtered.put(genId, ids);
                }
            }
            return filtered;
        }
        String sql = "WITH target_gen(id) AS (SELECT unnest(?::uuid[])) " +
                "SELECT overlay_row.generation_id, overlay_row.observation_id " +
                "FROM oscar_obs_overlay overlay_row " +
                "JOIN target_gen tg ON tg.id=overlay_row.generation_id " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED') " +
                "UNION " +
                "SELECT tombstone.generation_id, tombstone.subject_id::bigint " +
                "FROM oscar_tombstone tombstone " +
                "JOIN target_gen tg ON tg.id=tombstone.generation_id " +
                "JOIN oscar_archive_generation generation ON generation.id=tombstone.generation_id " +
                "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.subject_id ~ '^[0-9]+$' " +
                "AND generation.store_key=tombstone.store_key AND generation.id_scope=tombstone.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')";
        Map<UUID, Set<Long>> byGeneration = new HashMap<>();
        List<UUID> idList = generationIds instanceof List<UUID> list ? list : new ArrayList<>(generationIds);
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(2, storeKey);
                statement.setInt(3, idScope);
                statement.setString(4, storeKey);
                statement.setInt(5, idScope);
                for (int offset = 0; offset < idList.size(); offset += ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + ArchiveCatalog.SUMMARY_GENERATION_BATCH_SIZE, idList.size());
                    UUID[] batchIds = idList.subList(offset, end).toArray(UUID[]::new);
                    java.sql.Array genArray = connection.createArrayOf("uuid", batchIds);
                    try {
                        statement.setArray(1, genArray);
                        try (ResultSet result = statement.executeQuery()) {
                            while (result.next()) {
                                UUID genId = result.getObject(1, UUID.class);
                                long obsId = result.getLong(2);
                                byGeneration.computeIfAbsent(genId, ignored -> new HashSet<>()).add(obsId);
                            }
                        }
                    } finally {
                        genArray.free();
                    }
                }
            }
            return byGeneration;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot resolve mutated observation IDs by generation", e);
        }
    }

    /**
     * Returns mutated (overlaid or tombstoned) observation IDs within
     * {@code generationIds} that may belong to {@code dataStreams} (or all
     * streams when {@code null}). Legacy tombstones with {@code datastream_id IS NULL}
     * are conservatively included so exact exclusion holds before/without backfill.
     */
    Set<Long> mutatedObservationIdsInGenerations(
            Collection<UUID> generationIds, Set<Long> dataStreams) {
        if (generationIds == null || generationIds.isEmpty() ||
                (dataStreams != null && dataStreams.isEmpty()))
            return Set.of();
        if (dataStreams == null) {
            Map<UUID, Set<Long>> byGen = mutatedObservationIdsByGeneration(generationIds);
            if (byGen.isEmpty())
                return Set.of();
            Set<Long> flattened = new HashSet<>();
            for (Set<Long> ids : byGen.values()) {
                flattened.addAll(ids);
            }
            return flattened;
        }
        Collection<UUID> effectiveGenerationIds = generationIds;
        Map<UUID, Set<Long>> snapshot = getOrLoadMutatedIdsSnapshot();
        if (snapshot != null) {
            if (snapshot.isEmpty())
                return Set.of();
            List<UUID> pruned = new ArrayList<>();
            for (UUID genId : generationIds) {
                if (snapshot.containsKey(genId)) {
                    pruned.add(genId);
                }
            }
            if (pruned.isEmpty())
                return Set.of();
            effectiveGenerationIds = pruned;
        }
        boolean filterStreams = true;
        String sql = "WITH target_gen(id) AS (SELECT unnest(?::uuid[])) " +
                "SELECT overlay_row.observation_id " +
                "FROM oscar_obs_overlay overlay_row " +
                "JOIN target_gen tg ON tg.id=overlay_row.generation_id " +
                "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? " +
                "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')" +
                (filterStreams ? " AND overlay_row.datastream_id=ANY (?::bigint[])" : "") +
                " UNION " +
                "SELECT tombstone.subject_id::bigint " +
                "FROM oscar_tombstone tombstone " +
                "JOIN target_gen tg ON tg.id=tombstone.generation_id " +
                "JOIN oscar_archive_generation generation ON generation.id=tombstone.generation_id " +
                "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.subject_id ~ '^[0-9]+$' " +
                "AND generation.store_key=tombstone.store_key AND generation.id_scope=tombstone.id_scope " +
                "AND generation.state IN ('ACTIVE','SEALED')" +
                (filterStreams ? " AND (tombstone.datastream_id IS NULL OR tombstone.datastream_id=ANY (?::bigint[]))" : "");
        Set<Long> mutated = new HashSet<>();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", effectiveGenerationIds.toArray());
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int p = 1;
                statement.setArray(p++, genArray);
                statement.setString(p++, storeKey);
                statement.setInt(p++, idScope);
                if (streamArray != null)
                    statement.setArray(p++, streamArray);
                statement.setString(p++, storeKey);
                statement.setInt(p++, idScope);
                if (streamArray != null)
                    statement.setArray(p, streamArray);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next())
                        mutated.add(result.getLong(1));
                }
            } finally {
                genArray.free();
                if (streamArray != null)
                    streamArray.free();
            }
            return mutated;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot resolve mutated observation IDs in generations", e);
        }
    }

    List<ArchiveCatalog.LegacyTombstoneTarget> loadObservationTombstonesMissingDataStream(int limit) {
        if (limit <= 0)
            return List.of();
        String sql = "SELECT tombstone.subject_id::bigint, tombstone.generation_id " +
                "FROM oscar_tombstone tombstone " +
                "JOIN oscar_archive_generation g ON g.id=tombstone.generation_id " +
                "WHERE tombstone.store_key=? AND tombstone.id_scope=? " +
                "AND tombstone.subject_type='OBSERVATION' AND tombstone.datastream_id IS NULL " +
                "AND tombstone.subject_id ~ '^[0-9]+$' " +
                "AND g.store_key=tombstone.store_key AND g.id_scope=tombstone.id_scope " +
                "AND g.state IN ('ACTIVE','SEALED') " +
                "ORDER BY tombstone.deleted_at DESC LIMIT ?";
        List<ArchiveCatalog.LegacyTombstoneTarget> targets = new ArrayList<>();
        try (Connection connection = connections.open();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            connection.setReadOnly(true);
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setInt(3, limit);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    targets.add(new ArchiveCatalog.LegacyTombstoneTarget(
                            result.getLong(1), result.getObject(2, UUID.class)));
                }
            }
            return targets;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect legacy observation tombstones", e);
        }
    }

    void updateTombstoneDataStreams(Map<Long, Long> dataStreamByObservationId) {
        if (dataStreamByObservationId == null || dataStreamByObservationId.isEmpty())
            return;
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try (PreparedStatement update = connection.prepareStatement(
                    "UPDATE oscar_tombstone SET datastream_id=? " +
                            "WHERE store_key=? AND id_scope=? AND subject_type='OBSERVATION' " +
                            "AND subject_id=? AND datastream_id IS NULL")) {
                for (Map.Entry<Long, Long> entry : dataStreamByObservationId.entrySet()) {
                    if (entry.getKey() == null || entry.getValue() == null)
                        continue;
                    update.setLong(1, entry.getValue());
                    update.setString(2, storeKey);
                    update.setInt(3, idScope);
                    update.setString(4, Long.toString(entry.getKey()));
                    update.addBatch();
                }
                update.executeBatch();
                connection.commit();
                invalidateMutationBreakdownCache.run();
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot backfill observation tombstone datastream IDs", e);
        }
    }

    private String buildOverlayQuerySql(String projection, ObsFilter filter,
                                        Set<Long> dataStreams, Set<Long> fois,
                                        List<QueryParameter> parameters) {
        StringBuilder sql = new StringBuilder("SELECT ").append(projection)
                .append(" FROM oscar_obs_overlay overlay_row " +
                        "JOIN oscar_archive_generation generation ON generation.id=overlay_row.generation_id " +
                        (projection.contains("overlay_schema_blob") ?
                                "LEFT JOIN oscar_archive_schema_blob overlay_schema_blob " +
                                "ON overlay_schema_blob.schema_sha256=overlay_row.schema_sha256 " : "") +
                        "WHERE overlay_row.store_key=? AND overlay_row.id_scope=? " +
                        "AND generation.store_key=overlay_row.store_key AND generation.id_scope=overlay_row.id_scope " +
                        "AND generation.state IN ('ACTIVE','SEALED') " +
                        "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone tombstone " +
                        "WHERE tombstone.store_key=overlay_row.store_key " +
                        "AND tombstone.id_scope=overlay_row.id_scope " +
                        "AND tombstone.subject_type='OBSERVATION' " +
                        "AND tombstone.subject_id=overlay_row.observation_id::text " +
                        "AND tombstone.generation_id IS NOT NULL " +
                        "AND EXISTS (SELECT 1 FROM oscar_archive_generation tg " +
                        "WHERE tg.id=tombstone.generation_id AND tg.store_key=tombstone.store_key " +
                        "AND tg.id_scope=tombstone.id_scope AND tg.state IN ('ACTIVE','SEALED')))");
        parameters.add(new StringParameter(storeKey));
        parameters.add(new IntegerParameter(idScope));

        if (filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty()) {
            List<Long> ids = filter.getInternalIDs().stream().map(BigId::getIdAsLong).toList();
            appendLongArray(sql, "overlay_row.observation_id", ids, parameters);
        }
        if (dataStreams != null)
            appendLongArray(sql, "overlay_row.datastream_id", dataStreams, parameters);
        if (fois != null) {
            Set<Long> explicit = new HashSet<>(fois);
            boolean includeNull = explicit.remove(0L);
            if (includeNull) {
                sql.append(" AND (overlay_row.foi_id IS NULL");
                if (!explicit.isEmpty()) {
                    sql.append(" OR overlay_row.foi_id=ANY (?::bigint[])");
                    parameters.add(new LongArrayParameter(explicit.toArray()));
                }
                sql.append(')');
            } else {
                appendLongArray(sql, "overlay_row.foi_id", explicit, parameters);
            }
        }
        appendTime(sql, "overlay_row.phenomenon_time", filter.getPhenomenonTime(), parameters);
        appendTime(sql, "overlay_row.result_time", filter.getResultTime(), parameters);
        // Apply only a conservative predicate: mutation membership remains
        // independent of this query and exact CQL evaluation follows on survivors.
        JsonCqlEvaluator.appendPostgresOverlayPrefilter(
                filter.getCQLFilter(), "overlay_row.result_json", sql);
        return sql.toString();
    }

    int getOpenOverlayCursorCount() {
        return openOverlayCursors.get();
    }

    long getOverlayRowsRead() {
        return overlayRowsRead.get();
    }

    private static void appendLongArray(StringBuilder sql, String column, Collection<Long> values,
                                        List<QueryParameter> parameters) {
        if (values.isEmpty()) {
            sql.append(" AND false");
            return;
        }
        sql.append(" AND ").append(column).append("=ANY (?::bigint[])");
        parameters.add(new LongArrayParameter(values.toArray()));
    }

    private static void appendTime(StringBuilder sql, String column, TemporalFilter filter,
                                   List<QueryParameter> parameters) {
        if (filter == null || filter.isLatestTime())
            return;
        Instant minimum = filter.getMin();
        Instant maximum = filter.getMax();
        if (minimum != null && !Instant.MIN.equals(minimum)) {
            String operator = filter.getRange().lowerBoundType() == BoundType.CLOSED ? ">=" : ">";
            sql.append(" AND ").append(column).append(operator).append('?');
            parameters.add(new InstantParameter(minimum));
        }
        if (maximum != null && !Instant.MAX.equals(maximum)) {
            String operator = filter.getRange().upperBoundType() == BoundType.CLOSED ? "<=" : "<";
            sql.append(" AND ").append(column).append(operator).append('?');
            parameters.add(new InstantParameter(maximum));
        }
    }

    private interface QueryParameter {
        void bind(Connection connection, PreparedStatement statement, int index) throws SQLException;
    }

    private record LongArrayParameter(Object[] values) implements QueryParameter {
        @Override
        public void bind(Connection connection, PreparedStatement statement, int index) throws SQLException {
            statement.setArray(index, connection.createArrayOf("bigint", values));
        }
    }

    private record InstantParameter(Instant value) implements QueryParameter {
        @Override
        public void bind(Connection connection, PreparedStatement statement, int index) throws SQLException {
            UtcJdbcTime.setInstant(statement, index, value);
        }
    }

    private record StringParameter(String value) implements QueryParameter {
        @Override
        public void bind(Connection connection, PreparedStatement statement, int index) throws SQLException {
            statement.setString(index, value);
        }
    }

    private record IntegerParameter(int value) implements QueryParameter {
        @Override
        public void bind(Connection connection, PreparedStatement statement, int index) throws SQLException {
            statement.setInt(index, value);
        }
    }

    private final class OverlayCursor implements Iterator<ArchiveCatalog.ArchivedOverlay>, AutoCloseable {
        private static final int PAGE_SIZE = 1_000;

        private final int scope;
        private final String baseSql;
        private final List<QueryParameter> baseParameters;
        private final boolean descending;
        private final ArrayDeque<ArchiveCatalog.ArchivedOverlay> ready = new ArrayDeque<>();
        private final AtomicBoolean closed = new AtomicBoolean();
        private int nextPageSize;
        private Instant lastPhenomenonTime;
        private long lastObservationId;
        private boolean hasContinuation;
        private boolean exhausted;

        OverlayCursor(int scope, String baseSql, List<QueryParameter> baseParameters,
                      boolean descending, int initialPageSize) {
            this.scope = scope;
            this.baseSql = baseSql;
            this.baseParameters = baseParameters;
            this.descending = descending;
            this.nextPageSize = initialPageSize;
        }

        @Override
        public boolean hasNext() {
            if (!ready.isEmpty())
                return true;
            if (closed.get())
                return false;
            try {
                if (!exhausted)
                    fetchPage();
                if (ready.isEmpty()) {
                    close();
                    return false;
                }
                return true;
            } catch (Exception error) {
                close();
                throw new IllegalStateException("Cannot decode observation overlay", error);
            }
        }

        @Override
        public ArchiveCatalog.ArchivedOverlay next() {
            if (!hasNext())
                throw new NoSuchElementException();
            return ready.removeFirst();
        }

        private void fetchPage() throws SQLException {
            // Limit the ordered candidate rows before converting payloads and
            // resolving shared schema JSON. The outer order preserves the cursor
            // contract even if the join chooses a different physical order.
            StringBuilder sql = new StringBuilder(
                    "SELECT page.generation_id, page.observation_id, page.datastream_id, " +
                    "page.foi_id, page.phenomenon_time, page.result_time, " +
                    "page.result_json::text, COALESCE(page.schema_json, overlay_schema_blob.schema_json)::text " +
                    "FROM (").append(baseSql);
            if (hasContinuation) {
                if (lastPhenomenonTime == null) {
                    sql.append(" AND ((overlay_row.phenomenon_time IS NULL " +
                            "AND overlay_row.observation_id>?) " +
                            "OR overlay_row.phenomenon_time IS NOT NULL)");
                } else {
                    sql.append(" AND overlay_row.phenomenon_time IS NOT NULL AND (")
                            .append("overlay_row.phenomenon_time")
                            .append(descending ? "<?" : ">?")
                            .append(" OR (overlay_row.phenomenon_time=? " +
                                    "AND overlay_row.observation_id>?))");
                }
            }
            sql.append(" ORDER BY overlay_row.phenomenon_time ")
                    .append(descending ? "DESC" : "ASC")
                    .append(" NULLS FIRST, overlay_row.observation_id ASC LIMIT ?) page ")
                    .append("LEFT JOIN oscar_archive_schema_blob overlay_schema_blob ")
                    .append("ON overlay_schema_blob.schema_sha256=page.schema_sha256 ")
                    .append("ORDER BY page.phenomenon_time ")
                    .append(descending ? "DESC" : "ASC")
                    .append(" NULLS FIRST, page.observation_id ASC");

            int fetched = 0;
            int pageSize = nextPageSize;
            try (Connection connection = connections.open();
                 PreparedStatement statement = connection.prepareStatement(sql.toString())) {
                connection.setReadOnly(true);
                int parameter = 1;
                for (QueryParameter baseParameter : baseParameters)
                    baseParameter.bind(connection, statement, parameter++);
                if (hasContinuation) {
                    if (lastPhenomenonTime == null) {
                        statement.setLong(parameter++, lastObservationId);
                    } else {
                        UtcJdbcTime.setInstant(statement, parameter++, lastPhenomenonTime);
                        UtcJdbcTime.setInstant(statement, parameter++, lastPhenomenonTime);
                        statement.setLong(parameter++, lastObservationId);
                    }
                }
                statement.setInt(parameter, pageSize);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        UUID generationId = result.getObject(1, UUID.class);
                        long id = result.getLong(2);
                        Long foi = result.getObject(4, Long.class);
                        Instant phenomenonTime = UtcJdbcTime.getInstant(result, 5);
                        ready.addLast(new ArchiveCatalog.ArchivedOverlay(generationId, result.getString(8),
                                new ArchivedObservation(scope, id, scope, result.getLong(3),
                                        foi == null ? null : scope, foi, phenomenonTime,
                                        UtcJdbcTime.getInstant(result, 6), result.getString(7), "OVERLAY")));
                        lastPhenomenonTime = phenomenonTime;
                        lastObservationId = id;
                        fetched++;
                    }
                }
            }
            overlayRowsRead.addAndGet(fetched);
            hasContinuation = fetched > 0;
            exhausted = fetched < pageSize;
            if (!exhausted)
                nextPageSize = Math.min(PAGE_SIZE, pageSize * 2);
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true))
                return;
            openOverlayCursors.decrementAndGet();
            ready.clear();
        }
    }

    void tombstone(long observationId, String reason, String policy) {
        throw new IllegalArgumentException("Archived observation tombstones require an exact generation ID");
    }

    void tombstone(long observationId, UUID generationId, String reason, String policy) {
        if (generationId == null)
            throw new IllegalArgumentException("Archived observation tombstones require an exact generation ID");
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                lockForMutation.lock(connection, observationId);
                ArchiveCatalog.ActiveRemovalHolds holds = lockActiveRemovalHolds.lock(
                        connection, List.of(observationId));
                ArchiveCatalog.requireRemovalAllowed(holds, observationId, generationId);
                try (PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO oscar_tombstone(store_key, id_scope, subject_type, subject_id, generation_id, reason, policy) " +
                                "SELECT ?, ?, 'OBSERVATION', ?, generation.id, ?, ? " +
                                "FROM oscar_archive_generation generation WHERE generation.id=? " +
                                "AND generation.store_key=? AND generation.id_scope=? " +
                                "AND generation.state IN ('ACTIVE','SEALED') " +
                                "ON CONFLICT (subject_type, store_key, id_scope, subject_id) DO UPDATE SET " +
                                "generation_id=EXCLUDED.generation_id, reason=EXCLUDED.reason, policy=EXCLUDED.policy, " +
                                "deleted_at=now()")) {
                    statement.setString(1, storeKey);
                    statement.setInt(2, idScope);
                    statement.setString(3, Long.toString(observationId));
                    statement.setString(4, reason);
                    statement.setString(5, policy);
                    statement.setObject(6, generationId);
                    statement.setString(7, storeKey);
                    statement.setInt(8, idScope);
                    if (statement.executeUpdate() != 1)
                        throw new IllegalArgumentException("Archive generation does not belong to this observation store: " + generationId);
                }
                deleteFromLatestIfPresent(connection, observationId);
                connection.commit();
                invalidateMutationBreakdownCache.run();
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot tombstone archived observation", e);
        }
    }

    /**
     * Creates an observation tombstone on a caller-owned transaction and
     * reports whether this call performed the logical visible-to-deleted
     * transition.  A concurrent or repeated deletion returns {@code false}
     * instead of being double-counted. The caller must have acquired
     * {@link #lockForMutation(Connection, Collection)} for this ID.
     */
    boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, String reason, String policy)
            throws SQLException {
        ArchiveCatalog.ActiveRemovalHolds holds = lockActiveRemovalHolds.lock(connection, List.of(observationId));
        return tombstoneIfAbsent(connection, observationId, generationId, reason, policy, holds);
    }

    /**
     * Batch form using the caller's transaction-scoped hold snapshot. The
     * snapshot must have been acquired after the same transaction took all
     * relevant mutation locks.
     */
    boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, String reason, String policy,
                                     ArchiveCatalog.ActiveRemovalHolds holds)
            throws SQLException {
        return tombstoneIfAbsent(connection, observationId, generationId, null, reason, policy, holds);
    }

    boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId, String reason, String policy,
                                     ArchiveCatalog.ActiveRemovalHolds holds)
            throws SQLException {
        return tombstoneIfAbsent(connection, observationId, generationId, dataStreamId,
                null, null, reason, policy, holds);
    }

    /**
     * Extracts the public {@code eventId} string stored in
     * {@code oscar_event_locator.public_id} from an observation result JSON
     * document, or {@code null} when the observation does not carry one.
     */
    static String extractEventId(String resultJson) {
        return ProjectedEventColumns.extract(resultJson).eventId();
    }

    boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId,
                                     Integer unmutatedBaseSummaryMask, Long unmutatedBaseFoiId,
                                     String reason, String policy,
                                     ArchiveCatalog.ActiveRemovalHolds holds)
            throws SQLException {
        return tombstoneIfAbsent(connection, observationId, generationId, dataStreamId,
                unmutatedBaseSummaryMask, unmutatedBaseFoiId, false, null, reason, policy, holds);
    }

    boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId,
                                     Integer unmutatedBaseSummaryMask, Long unmutatedBaseFoiId,
                                     boolean eventIdKnown, String eventId,
                                     String reason, String policy,
                                     ArchiveCatalog.ActiveRemovalHolds holds)
            throws SQLException {
        if (connection == null)
            throw new IllegalArgumentException("A transaction connection is required");
        if (generationId == null)
            throw new IllegalArgumentException("Archived observation tombstones require an exact generation ID");
        ArchiveCatalogSqlSupport.requireTransaction(connection);
        ArchiveCatalog.requireRemovalAllowed(holds, observationId, generationId);
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO oscar_tombstone(store_key, id_scope, subject_type, subject_id, generation_id, datastream_id, " +
                        "base_summary_mask, base_foi_id, base_generation_sha256, reason, policy) " +
                        "SELECT ?, ?, 'OBSERVATION', ?, generation.id, " +
                        "COALESCE((SELECT ov.base_datastream_id FROM oscar_obs_overlay ov " +
                        "WHERE ov.store_key=generation.store_key AND ov.id_scope=generation.id_scope " +
                        "AND ov.observation_id=? AND ov.generation_id=generation.id), ?), " +
                        "CASE WHEN EXISTS (SELECT 1 FROM oscar_obs_overlay ov " +
                        "WHERE ov.store_key=generation.store_key AND ov.id_scope=generation.id_scope " +
                        "AND ov.observation_id=? AND ov.generation_id=generation.id) " +
                        "THEN (SELECT ov.base_summary_mask FROM oscar_obs_overlay ov " +
                        "WHERE ov.store_key=generation.store_key AND ov.id_scope=generation.id_scope " +
                        "AND ov.observation_id=? AND ov.generation_id=generation.id) " +
                        "ELSE ? END, " +
                        "CASE WHEN EXISTS (SELECT 1 FROM oscar_obs_overlay ov " +
                        "WHERE ov.store_key=generation.store_key AND ov.id_scope=generation.id_scope " +
                        "AND ov.observation_id=? AND ov.generation_id=generation.id) " +
                        "THEN (SELECT ov.base_foi_id FROM oscar_obs_overlay ov " +
                        "WHERE ov.store_key=generation.store_key AND ov.id_scope=generation.id_scope " +
                        "AND ov.observation_id=? AND ov.generation_id=generation.id) " +
                        "ELSE ? END, " +
                        "CASE WHEN EXISTS (SELECT 1 FROM oscar_obs_overlay ov " +
                        "WHERE ov.store_key=generation.store_key AND ov.id_scope=generation.id_scope " +
                        "AND ov.observation_id=? AND ov.generation_id=generation.id) " +
                        "THEN (SELECT ov.base_generation_sha256 FROM oscar_obs_overlay ov " +
                        "WHERE ov.store_key=generation.store_key AND ov.id_scope=generation.id_scope " +
                        "AND ov.observation_id=? AND ov.generation_id=generation.id) " +
                        "WHEN ?::integer IS NOT NULL THEN generation.sha256 ELSE NULL END, " +
                        "?, ? " +
                        "FROM oscar_archive_generation generation WHERE generation.id=? " +
                        "AND generation.store_key=? AND generation.id_scope=? " +
                        "AND generation.state IN ('ACTIVE','SEALED') " +
                        "ON CONFLICT (subject_type, store_key, id_scope, subject_id) DO NOTHING")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, Long.toString(observationId));
            statement.setLong(4, observationId);
            if (dataStreamId == null)
                statement.setNull(5, Types.BIGINT);
            else
                statement.setLong(5, dataStreamId);
            statement.setLong(6, observationId);
            statement.setLong(7, observationId);
            if (unmutatedBaseSummaryMask == null)
                statement.setNull(8, Types.INTEGER);
            else
                statement.setInt(8, unmutatedBaseSummaryMask);
            statement.setLong(9, observationId);
            statement.setLong(10, observationId);
            if (unmutatedBaseFoiId == null)
                statement.setNull(11, Types.BIGINT);
            else
                statement.setLong(11, unmutatedBaseFoiId);
            statement.setLong(12, observationId);
            statement.setLong(13, observationId);
            if (unmutatedBaseSummaryMask == null)
                statement.setNull(14, Types.INTEGER);
            else
                statement.setInt(14, unmutatedBaseSummaryMask);
            statement.setString(15, reason);
            statement.setString(16, policy);
            statement.setObject(17, generationId);
            statement.setString(18, storeKey);
            statement.setInt(19, idScope);
            int inserted = statement.executeUpdate();
            if (inserted == 1) {
                deleteFromLatestIfPresent(connection, observationId, dataStreamId, eventIdKnown, eventId);
                invalidateMutationBreakdownCache.run();
                return true;
            }
        }

        // Zero rows is valid only for an already deleted observation.  Do not
        // silently convert a stale/cross-store generation reference into a
        // successful removal.
        try (PreparedStatement existing = connection.prepareStatement(
                "SELECT generation_id FROM oscar_tombstone WHERE store_key=? AND id_scope=? " +
                        "AND subject_type='OBSERVATION' AND subject_id=?")) {
            existing.setString(1, storeKey);
            existing.setInt(2, idScope);
            existing.setString(3, Long.toString(observationId));
            try (ResultSet result = existing.executeQuery()) {
                if (result.next())
                    return false;
            }
        }
        throw new IllegalArgumentException(
                "Archive generation is not query-visible for this observation store: " + generationId);
    }

    private void deleteFromLatestIfPresent(Connection connection, long observationId) throws SQLException {
        deleteFromLatestIfPresent(connection, observationId, null, false, null);
    }

    private void deleteFromLatestIfPresent(Connection connection, long observationId,
                                           Long dataStreamId, boolean eventIdKnown, String eventId)
            throws SQLException {
        if (dataStreamId != null) {
            try (PreparedStatement delete = connection.prepareStatement(
                    "DELETE FROM oscar_obs_latest WHERE store_key=? AND id_scope=? AND datastream_id=? AND observation_id=?")) {
                delete.setString(1, storeKey);
                delete.setInt(2, idScope);
                delete.setLong(3, dataStreamId);
                delete.setLong(4, observationId);
                delete.executeUpdate();
            }
        } else {
            try (PreparedStatement delete = connection.prepareStatement(
                    "DELETE FROM oscar_obs_latest WHERE store_key=? AND id_scope=? AND observation_id=?")) {
                delete.setString(1, storeKey);
                delete.setInt(2, idScope);
                delete.setLong(3, observationId);
                delete.executeUpdate();
            }
        }
        if (eventId != null && !eventId.isBlank()) {
            try (PreparedStatement deleteLocator = connection.prepareStatement(
                    "DELETE FROM oscar_event_locator WHERE store_key=? AND id_scope=? AND public_id=? AND observation_id=?")) {
                deleteLocator.setString(1, storeKey);
                deleteLocator.setInt(2, idScope);
                deleteLocator.setString(3, eventId);
                deleteLocator.setLong(4, observationId);
                deleteLocator.executeUpdate();
            }
        } else if (!eventIdKnown) {
            try (PreparedStatement deleteLocator = connection.prepareStatement(
                    "DELETE FROM oscar_event_locator WHERE store_key=? AND id_scope=? AND observation_id=?")) {
                deleteLocator.setString(1, storeKey);
                deleteLocator.setInt(2, idScope);
                deleteLocator.setLong(3, observationId);
                deleteLocator.executeUpdate();
            }
        }
    }
}
