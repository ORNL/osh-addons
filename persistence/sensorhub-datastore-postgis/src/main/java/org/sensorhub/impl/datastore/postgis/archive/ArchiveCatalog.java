package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.collect.BoundType;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import java.util.zip.GZIPInputStream;

/**
 * Transactional PostgreSQL catalog for immutable archive generations.
 *
 * <p>Object publication is manifest-last and cannot share a transaction with
 * PostgreSQL.  The explicit state machine makes every intermediate state
 * recoverable and prevents a partial file from becoming query-visible.</p>
 */
public final class ArchiveCatalog {
    public static final int SCHEMA_VERSION = 5;
    public static final String SCHEMA_CHECKSUM =
            "sha256:b37753a17c972d57418545c05a2544068affc7804b8622db3a0f0c4b422c63b5";
    private static final int PREVIOUS_SCHEMA_VERSION = 4;
    private static final String PREVIOUS_SCHEMA_CHECKSUM =
            "sha256:7aa2b6dd22cbed4499eb9fb16966323bbf90d14bff4d35e03a1670868fb2f8e8";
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
    private static final long MIGRATION_LOCK = 0x4f5343415253544fL;
    private static final long LATEST_WINDOW_END_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(15);
    private static final int LATEST_WINDOW_END_CACHE_MAX_ENTRIES = 16_384;
    private static final long MUTATION_BREAKDOWN_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final int MUTATION_BREAKDOWN_CACHE_MAX_ENTRIES = 128;
    private static final long MUTATED_IDS_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(2);
    static final int MUTATED_IDS_CACHE_MAX_ENTRIES = 65_536;
    private static final Set<Long> ALL_STREAMS_CACHE_KEY = Set.of();

    private record NamespaceKey(String storeKey, int idScope) {}
    private record CachedWindowEnd(Optional<Instant> value, long epoch, long expiresAtNanos) {}
    private record CachedMutationCounts(MutationCounts counts, long epoch, long expiresAtNanos) {}
    private record CachedMutatedIdsSnapshot(
            Map<UUID, Set<Long>> byGeneration,
            boolean overflow,
            long mutationEpoch,
            long generationEpoch,
            long expiresAtNanos) {}
    private record BackfillCursor(Instant windowEnd, UUID id) {}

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
    private final AtomicInteger openOverlayCursors = new AtomicInteger();
    private final AtomicLong overlayRowsRead = new AtomicLong();
    private final Set<String> persistedSchemaBlobHashes = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<Long, CachedWindowEnd> latestWindowEndByStreamCache = new ConcurrentHashMap<>();
    private volatile CachedWindowEnd globalLatestWindowEndCache;
    private final Object sqlUpgradeBackfillLock = new Object();
    private final Object genSummaryBackfillLock = new Object();
    private final Object extendedSummaryBackfillLock = new Object();
    private volatile BackfillCursor sqlUpgradeCursor;
    private volatile BackfillCursor genSummaryCursor;
    private volatile BackfillCursor extendedSummaryCursor;
    private volatile int backfillScanBatchSize = BACKFILL_SCAN_BATCH_SIZE;
    private final ConcurrentHashMap<Set<Long>, CachedMutationCounts> mutationBreakdownCache = new ConcurrentHashMap<>();
    private volatile CachedMutatedIdsSnapshot mutatedIdsSnapshotCache;
    private volatile int mutatedIdsCacheMaxEntries = MUTATED_IDS_CACHE_MAX_ENTRIES;
    private static final int SIDECAR_SCHEMA_CACHE_MAX_GENERATIONS = 64;
    private final Map<UUID, Map<Long, SchemaReference>> sidecarSchemasCache = Collections.synchronizedMap(
            new LinkedHashMap<>(SIDECAR_SCHEMA_CACHE_MAX_GENERATIONS, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<UUID, Map<Long, SchemaReference>> eldest) {
                    return size() > SIDECAR_SCHEMA_CACHE_MAX_GENERATIONS;
                }
            });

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
        this.storeKey = safeIdentifier(storeKey);
        this.idScope = idScope;
        this.namespaceKey = new NamespaceKey(this.storeKey, idScope);
        this.resourceConfig = java.util.Objects.requireNonNull(resourceConfig, "resourceConfig");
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
        latestWindowEndByStreamCache.clear();
        globalLatestWindowEndCache = null;
        mutatedIdsSnapshotCache = null;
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
        mutationBreakdownCache.clear();
        mutatedIdsSnapshotCache = null;
    }

    void setMutatedIdsCacheMaxEntriesForTesting(int maxEntries) {
        this.mutatedIdsCacheMaxEntries = Math.max(1, maxEntries);
        this.mutatedIdsSnapshotCache = null;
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
        requireTransaction(connection);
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
        requireTransaction(connection);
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
        requireTransaction(connection);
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

    private static void requireTransaction(Connection connection) throws SQLException {
        if (connection == null || connection.getAutoCommit())
            throw new IllegalArgumentException("Archive mutation locks require a caller-owned transaction");
    }

    public void migrate() {
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            int migratedSchemaRows = 0;
            connection.setAutoCommit(false);
            try (Statement statement = connection.createStatement()) {
                statement.execute("SELECT pg_advisory_xact_lock(" + MIGRATION_LOCK + ")");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_storage_schema_version (" +
                        "version integer PRIMARY KEY, checksum text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())");
                int recordedMaxVersion = 0;
                try (ResultSet result = statement.executeQuery(
                        "SELECT max(version) FROM oscar_storage_schema_version")) {
                    if (result.next()) {
                        int newest = result.getInt(1);
                        if (!result.wasNull()) {
                            if (newest > SCHEMA_VERSION)
                                throw new IllegalStateException(
                                        "Storage schema version " + newest +
                                                " is newer than supported version " + SCHEMA_VERSION);
                            recordedMaxVersion = newest;
                        }
                    }
                }
                boolean upgradingToV5 = recordedMaxVersion < SCHEMA_VERSION;
                requireRecordedSchemaChecksum(connection, PREVIOUS_SCHEMA_VERSION,
                        PREVIOUS_SCHEMA_CHECKSUM);
                requireRecordedSchemaChecksum(connection, SCHEMA_VERSION, SCHEMA_CHECKSUM);
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_job (" +
                        "id uuid PRIMARY KEY, store_key text NOT NULL, id_scope integer NOT NULL, " +
                        "profile text NOT NULL, window_start timestamptz NOT NULL, " +
                        "window_end timestamptz NOT NULL, revision integer NOT NULL DEFAULT 1, state text NOT NULL, attempt integer NOT NULL DEFAULT 1, " +
                        "error text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now())");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_generation (" +
                        "id uuid PRIMARY KEY, job_id uuid NOT NULL REFERENCES oscar_archive_job(id), " +
                        "store_key text NOT NULL, id_scope integer NOT NULL, profile text NOT NULL, " +
                        "window_start timestamptz NOT NULL, window_end timestamptz NOT NULL, state text NOT NULL, " +
                        "object_path text NOT NULL, manifest_path text NOT NULL, sha256 text NOT NULL, row_count bigint NOT NULL, " +
                        "min_id bigint NOT NULL, max_id bigint NOT NULL, parity_verified boolean NOT NULL DEFAULT false, " +
                        "activated_at timestamptz NOT NULL DEFAULT now(), sealed_at timestamptz, " +
                        "max_result_time timestamptz, min_result_time timestamptz)");
                statement.execute("ALTER TABLE oscar_archive_job ADD COLUMN IF NOT EXISTS revision integer NOT NULL DEFAULT 1");
                statement.execute("ALTER TABLE oscar_archive_job ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                statement.execute("ALTER TABLE oscar_archive_job ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_archive_job ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_archive_job ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_stream_set (" +
                        "id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, " +
                        "stream_set_sha256 text NOT NULL UNIQUE, " +
                        "datastream_ids bigint[] NOT NULL, " +
                        "schema_sha256s text[] NOT NULL, " +
                        "CHECK (cardinality(datastream_ids) > 0 AND cardinality(datastream_ids) = cardinality(schema_sha256s)))");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS max_result_time timestamptz");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS min_result_time timestamptz");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS summary_backfill_flags smallint NOT NULL DEFAULT 0");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS telemetry_stream_set_id integer REFERENCES oscar_archive_stream_set(id)");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS telemetry_summary_complete boolean NOT NULL DEFAULT false");
                // ModuleRegistry.loadAllModules enforces a 60-second datastore startup timeout.
                // On real multi-day/multi-year deployments (> 64 generations), defer multi-million-row
                // oscar_archive_schema backfills to bounded newest-first committed batches on
                // OscarTieredObsStore's background backfill thread so upgrades never timeout or crash-loop.
                int inlineLimit = inlineMigrationMaxGenerations;
                boolean tinyArchiveForInlineBackfill;
                try (PreparedStatement genCountProbe = connection.prepareStatement(
                        "SELECT count(*) <= ? FROM (SELECT 1 FROM oscar_archive_generation LIMIT ?) t")) {
                    genCountProbe.setInt(1, inlineLimit);
                    genCountProbe.setInt(2, inlineLimit + 1);
                    try (ResultSet rs = genCountProbe.executeQuery()) {
                        rs.next();
                        tinyArchiveForInlineBackfill = rs.getBoolean(1);
                    }
                }
                if (upgradingToV5 || tinyArchiveForInlineBackfill) {
                    statement.execute("UPDATE oscar_archive_generation SET min_result_time = LEAST(window_start, max_result_time) " +
                            "WHERE min_result_time IS NULL AND max_result_time IS NOT NULL");
                }
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_archive_generation ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_archive_generation ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_archive_job DROP CONSTRAINT IF EXISTS oscar_archive_job_profile_window_start_window_end_key");
                    statement.execute("ALTER TABLE oscar_archive_job DROP CONSTRAINT IF EXISTS oscar_archive_job_profile_window_start_window_end_revision_key");
                    statement.execute("ALTER TABLE oscar_archive_generation DROP CONSTRAINT IF EXISTS oscar_archive_generation_profile_window_start_window_end_key");
                    statement.execute("DROP INDEX IF EXISTS oscar_archive_job_window_revision_idx");
                }
                statement.execute("CREATE UNIQUE INDEX IF NOT EXISTS oscar_archive_job_window_revision_idx ON oscar_archive_job " +
                        "(store_key, id_scope, profile, window_start, window_end, revision)");
                if (upgradingToV5) {
                    statement.execute("DROP INDEX IF EXISTS oscar_archive_generation_time_idx");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_time_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, profile, window_start, window_end) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_window_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, window_start, window_end) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_window_end_desc_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, window_end DESC, id) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_result_time_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, max_result_time) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_min_result_time_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, min_result_time) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_stream_catalog (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, datastream_id bigint NOT NULL, " +
                        "min_window_start timestamptz, max_window_end timestamptz, " +
                        "has_telemetry_profile boolean NOT NULL DEFAULT false, " +
                        "PRIMARY KEY (store_key, id_scope, datastream_id))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_object (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "relative_path text NOT NULL, kind text NOT NULL, sha256 text NOT NULL, bytes bigint NOT NULL, " +
                        "state text NOT NULL DEFAULT 'ACTIVE', PRIMARY KEY(generation_id, relative_path))");
                // An immutable object may belong to exactly one generation.
                // This also prevents a future catalog bug from making one
                // generation's purge delete another generation's object.
                statement.execute("CREATE UNIQUE INDEX IF NOT EXISTS oscar_archive_object_relative_path_idx " +
                        "ON oscar_archive_object(relative_path)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_id_block (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "min_id bigint NOT NULL, max_id bigint NOT NULL, PRIMARY KEY(generation_id, min_id))");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_id_lookup_idx ON oscar_archive_id_block (min_id, max_id)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_schema_blob (" +
                        "schema_sha256 text PRIMARY KEY, schema_json jsonb NOT NULL)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_schema (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "datastream_id bigint NOT NULL, schema_json jsonb, " +
                        "schema_sha256 text REFERENCES oscar_archive_schema_blob(schema_sha256), " +
                        "PRIMARY KEY(generation_id, datastream_id))");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS " +
                        "schema_sha256 text REFERENCES oscar_archive_schema_blob(schema_sha256)");
                if (upgradingToV5 || isColumnNotNull(connection, "oscar_archive_schema", "schema_json")) {
                    statement.execute("ALTER TABLE oscar_archive_schema ALTER COLUMN schema_json DROP NOT NULL");
                }
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS summary_populated boolean NOT NULL DEFAULT false");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS summary_version smallint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS row_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS non_alarm_occupancy_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_true_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_true_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS any_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_gamma_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_gamma_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_high_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_low_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_high_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS extended_occupancy_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS tamper_true_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS rs350_gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS rs350_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS alarm_category_gamma_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS alarm_category_neutron_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS ocr_bloom bytea");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS ocr_min_norm text");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS ocr_max_norm text");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS min_lat double precision");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS max_lat double precision");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS min_lon double precision");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS max_lon double precision");
                if (tinyArchiveForInlineBackfill) {
                    statement.execute("UPDATE oscar_archive_schema SET " +
                            "unadjudicated_gamma_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "unadjudicated_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "unadjudicated_gamma_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "adjudicated_gamma_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "adjudicated_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "adjudicated_gamma_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END " +
                            "WHERE summary_populated AND COALESCE(summary_version, 0) < 2 AND (" +
                            "  COALESCE(any_alarm_count, 0) = 0 OR " +
                            "  COALESCE(unadjudicated_alarm_count, 0) = 0 OR " +
                            "  COALESCE(adjudicated_alarm_count, 0) = 0 OR " +
                            "  (COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0) OR " +
                            "  (COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0) OR " +
                            "  (COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0)" +
                            ") AND (" +
                            "  unadjudicated_gamma_alarm_count IS NULL OR " +
                            "  unadjudicated_neutron_alarm_count IS NULL OR " +
                            "  unadjudicated_gamma_neutron_alarm_count IS NULL" +
                            ")");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_schema_datastream_idx " +
                        "ON oscar_archive_schema (datastream_id, generation_id)");
                statement.execute("CREATE OR REPLACE FUNCTION oscar_reset_gen_backfill_flags_fn() RETURNS trigger AS $$ " +
                        "BEGIN " +
                        "  UPDATE oscar_archive_generation SET summary_backfill_flags = 0 " +
                        "  WHERE id = NEW.generation_id AND summary_backfill_flags <> 0; " +
                        "  RETURN NEW; " +
                        "END; $$ LANGUAGE plpgsql");
                statement.execute("DO $$ BEGIN IF NOT EXISTS (" +
                        "SELECT 1 FROM pg_trigger WHERE tgrelid = 'oscar_archive_schema'::regclass " +
                        "AND tgname = 'oscar_archive_schema_backfill_reset_trg') THEN " +
                        "CREATE TRIGGER oscar_archive_schema_backfill_reset_trg " +
                        "AFTER UPDATE OF summary_version, summary_populated ON oscar_archive_schema " +
                        "FOR EACH ROW WHEN (COALESCE(NEW.summary_version, 0) < 2 " +
                        "AND (NEW.summary_version IS DISTINCT FROM OLD.summary_version " +
                        "OR (OLD.summary_populated AND NOT NEW.summary_populated))) " +
                        "EXECUTE FUNCTION oscar_reset_gen_backfill_flags_fn(); " +
                        "END IF; END $$");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_obs_latest (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, datastream_id bigint NOT NULL, " +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "observation_id bigint NOT NULL, foi_id bigint, " +
                        "phenomenon_time timestamptz, result_time timestamptz, " +
                        "result_json jsonb NOT NULL, schema_json jsonb, " +
                        "schema_sha256 text REFERENCES oscar_archive_schema_blob(schema_sha256), profile text NOT NULL, " +
                        "latest_lat double precision, latest_lon double precision, latest_alt double precision, " +
                        "updated_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(store_key, id_scope, datastream_id))");
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS schema_sha256 text " +
                        "REFERENCES oscar_archive_schema_blob(schema_sha256)");
                if (isColumnNotNull(connection, "oscar_obs_latest", "schema_json")) {
                    statement.execute("ALTER TABLE oscar_obs_latest ALTER COLUMN schema_json DROP NOT NULL");
                }
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS latest_lat double precision");
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS latest_lon double precision");
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS latest_alt double precision");
                if (tinyArchiveForInlineBackfill) {
                    statement.execute("INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) " +
                            "SELECT DISTINCT encode(sha256(convert_to(schema_json::text, 'UTF8')), 'hex'), schema_json " +
                            "FROM oscar_archive_schema WHERE schema_json IS NOT NULL " +
                            "ON CONFLICT (schema_sha256) DO NOTHING");
                    migratedSchemaRows = statement.executeUpdate("UPDATE oscar_archive_schema " +
                            "SET schema_sha256=encode(sha256(convert_to(schema_json::text, 'UTF8')), 'hex'), " +
                            "schema_json=NULL WHERE schema_json IS NOT NULL");
                    // Schema-driven zero-fill for newly added extended fault / RS-350 alarmCategoryCode
                    // summary columns so datastreams whose SWE schema cannot emit those fields become
                    // immediately summary-ready without scanning Parquet files.
                    statement.execute("UPDATE oscar_archive_schema " +
                            "SET neutron_high_fault_count = 0 " +
                            "WHERE summary_populated AND COALESCE(summary_version, 0) < 2 AND neutron_high_fault_count IS NULL AND (" +
                            "  COALESCE(row_count, 0) = 0 OR schema_sha256 IN (" +
                            "    SELECT schema_sha256 FROM oscar_archive_schema_blob " +
                            "    WHERE position('alarmState' in schema_json::text) = 0 " +
                            "       OR ((position('Fault - Gamma High' in schema_json::text) > 0 " +
                            "            OR position('Fault - Extended Occupancy' in schema_json::text) > 0) " +
                            "           AND position('Fault - Neutron High' in schema_json::text) = 0)" +
                            "  )" +
                            ")");
                    statement.execute("UPDATE oscar_archive_schema " +
                            "SET alarm_category_gamma_count = COALESCE(alarm_category_gamma_count, 0), " +
                            "    alarm_category_neutron_count = COALESCE(alarm_category_neutron_count, 0) " +
                            "WHERE summary_populated AND COALESCE(summary_version, 0) < 2 " +
                            "  AND (alarm_category_gamma_count IS NULL OR alarm_category_neutron_count IS NULL) " +
                            "  AND (" +
                            "    COALESCE(row_count, 0) = 0 OR schema_sha256 IN (" +
                            "      SELECT schema_sha256 FROM oscar_archive_schema_blob " +
                            "      WHERE position('alarmCategoryCode' in schema_json::text) = 0" +
                            "    )" +
                            "  )");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_event_locator (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, public_id text NOT NULL, " +
                        "observation_id bigint NOT NULL, generation_id uuid REFERENCES oscar_archive_generation(id), " +
                        "state text NOT NULL DEFAULT 'ACTIVE', updated_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(store_key, id_scope, public_id))");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_event_locator ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_event_locator ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_event_locator ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_event_locator ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='oscar_event_locator'::regclass " +
                            "AND conname='oscar_event_locator_pkey' AND pg_get_constraintdef(oid) NOT LIKE '%store_key%') THEN " +
                            "ALTER TABLE oscar_event_locator DROP CONSTRAINT oscar_event_locator_pkey; " +
                            "ALTER TABLE oscar_event_locator ADD CONSTRAINT oscar_event_locator_pkey " +
                            "PRIMARY KEY(store_key, id_scope, public_id); END IF; END $$");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_obs_overlay (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, observation_id bigint NOT NULL, generation_id uuid NOT NULL " +
                        "REFERENCES oscar_archive_generation(id), datastream_id bigint NOT NULL, foi_id bigint, " +
                        "phenomenon_time timestamptz, result_time timestamptz, result_json jsonb NOT NULL, " +
                        "schema_json jsonb NOT NULL, " +
                        "updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(store_key, id_scope, observation_id))");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS generation_id uuid " +
                        "REFERENCES oscar_archive_generation(id)");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS schema_json jsonb");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS schema_sha256 text " +
                        "REFERENCES oscar_archive_schema_blob(schema_sha256)");
                if (upgradingToV5 || isColumnNotNull(connection, "oscar_obs_overlay", "schema_json")) {
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN schema_json DROP NOT NULL");
                }
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_summary_mask integer");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_datastream_id bigint");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_foi_id bigint");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_generation_sha256 text");
                // Once the validated constraint is installed, invalid schema-less
                // rows cannot be inserted. Avoid a history-sized repair scan on
                // every restart for a site with years of adjudication overlays.
                boolean needsOverlaySchemaRepair;
                try (ResultSet constraint = statement.executeQuery(
                        "SELECT EXISTS (SELECT 1 FROM pg_constraint " +
                        "WHERE conrelid='oscar_obs_overlay'::regclass " +
                        "AND conname='oscar_obs_overlay_schema_present_chk' AND convalidated)")) {
                    constraint.next();
                    needsOverlaySchemaRepair = !constraint.getBoolean(1);
                }
                if (needsOverlaySchemaRepair) {
                    statement.execute("UPDATE oscar_obs_overlay overlay_row " +
                            "SET schema_json=COALESCE(schema_row.schema_json, blob.schema_json) " +
                            "FROM oscar_archive_schema schema_row " +
                            "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256=schema_row.schema_sha256 " +
                            "WHERE overlay_row.schema_json IS NULL AND overlay_row.schema_sha256 IS NULL " +
                            "AND overlay_row.generation_id=schema_row.generation_id " +
                            "AND overlay_row.datastream_id=schema_row.datastream_id");
                }
                // A pre-v4 overlay has no exact generation owner. Coarse ID
                // ranges are not ownership, so retain it for an operator-led
                // migration without allowing it to become query-visible.
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_obs_overlay_legacy_unowned (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, observation_id bigint NOT NULL, " +
                        "datastream_id bigint NOT NULL, foi_id bigint, phenomenon_time timestamptz, " +
                        "result_time timestamptz, result_json jsonb NOT NULL, schema_json jsonb, updated_at timestamptz, " +
                        "quarantined_at timestamptz NOT NULL DEFAULT now())");
                statement.execute("ALTER TABLE oscar_obs_overlay_legacy_unowned " +
                        "ADD COLUMN IF NOT EXISTS schema_json jsonb");
                if (needsOverlaySchemaRepair) {
                    statement.execute("INSERT INTO oscar_obs_overlay_legacy_unowned(" +
                            "store_key,id_scope,observation_id,datastream_id,foi_id,phenomenon_time,result_time,result_json,schema_json,updated_at) " +
                            "SELECT store_key,id_scope,observation_id,datastream_id,foi_id,phenomenon_time,result_time,result_json,schema_json,updated_at " +
                            "FROM oscar_obs_overlay WHERE generation_id IS NULL OR (schema_json IS NULL AND schema_sha256 IS NULL)");
                    statement.execute("DELETE FROM oscar_obs_overlay WHERE generation_id IS NULL OR (schema_json IS NULL AND schema_sha256 IS NULL)");
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN generation_id SET NOT NULL");
                    statement.execute("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint " +
                            "WHERE conrelid='oscar_obs_overlay'::regclass AND conname='oscar_obs_overlay_schema_present_chk') THEN " +
                            "ALTER TABLE oscar_obs_overlay ADD CONSTRAINT oscar_obs_overlay_schema_present_chk " +
                            "CHECK (schema_json IS NOT NULL OR schema_sha256 IS NOT NULL); END IF; END $$");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_legacy_schema_idx " +
                        "ON oscar_obs_overlay(store_key, id_scope, observation_id) WHERE schema_json IS NOT NULL");
                if (upgradingToV5) {
                    statement.execute("DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='oscar_obs_overlay'::regclass " +
                            "AND conname='oscar_obs_overlay_pkey' AND pg_get_constraintdef(oid)='PRIMARY KEY (observation_id)') THEN " +
                            "ALTER TABLE oscar_obs_overlay DROP CONSTRAINT oscar_obs_overlay_pkey; " +
                            "ALTER TABLE oscar_obs_overlay ADD CONSTRAINT oscar_obs_overlay_pkey " +
                            "PRIMARY KEY(store_key, id_scope, observation_id); END IF; END $$");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_stream_result_idx " +
                        "ON oscar_obs_overlay(store_key, id_scope, datastream_id, result_time DESC)");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_generation_idx " +
                        "ON oscar_obs_overlay(generation_id)");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_query_idx " +
                        "ON oscar_obs_overlay(generation_id, phenomenon_time, observation_id)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_retention_hold (" +
                        "id uuid PRIMARY KEY, store_key text NOT NULL, id_scope integer NOT NULL, " +
                        "subject_type text NOT NULL, subject_id text NOT NULL, reason text NOT NULL, " +
                        "created_by text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), " +
                        "released_at timestamptz, released_by text, " +
                        "resolution_mode text NOT NULL)");
                statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS released_by text");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS resolution_mode text " +
                            "NOT NULL DEFAULT 'LEGACY_UNKNOWN'");
                    statement.execute("UPDATE oscar_retention_hold SET resolution_mode='GENERATION_EXACT' " +
                            "WHERE subject_type='ARCHIVE_GENERATION' AND resolution_mode='LEGACY_UNKNOWN'");
                    statement.execute("ALTER TABLE oscar_retention_hold ALTER COLUMN resolution_mode DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_retention_hold DROP CONSTRAINT IF EXISTS " +
                            "oscar_retention_hold_resolution_check");
                    statement.execute("ALTER TABLE oscar_retention_hold ADD CONSTRAINT " +
                            "oscar_retention_hold_resolution_check CHECK " +
                            "((subject_type='ARCHIVE_GENERATION' AND resolution_mode='GENERATION_EXACT') OR " +
                            "(subject_type='OBSERVATION' AND resolution_mode IN " +
                            "('HOT_EXACT','COLD_RANGE_CONSERVATIVE','LEGACY_UNKNOWN'))) ");
                    statement.execute("ALTER TABLE oscar_retention_hold ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_retention_hold ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("DROP INDEX IF EXISTS oscar_retention_hold_active_idx");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_retention_hold_active_idx ON oscar_retention_hold " +
                        "(store_key, id_scope, subject_type, subject_id) WHERE released_at IS NULL");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_tombstone (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, subject_type text NOT NULL, " +
                        "subject_id text NOT NULL, deleted_at timestamptz NOT NULL DEFAULT now(), " +
                        "reason text NOT NULL, policy text NOT NULL, generation_id uuid " +
                        "REFERENCES oscar_archive_generation(id), PRIMARY KEY(subject_type, store_key, id_scope, subject_id))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_tombstone_legacy_unowned (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, subject_type text NOT NULL, " +
                        "subject_id text NOT NULL, deleted_at timestamptz NOT NULL, reason text NOT NULL, " +
                        "policy text NOT NULL, quarantined_at timestamptz NOT NULL DEFAULT now())");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS datastream_id bigint");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS base_summary_mask integer");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS base_foi_id bigint");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS base_generation_sha256 text");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_tombstone ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_tombstone ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='oscar_tombstone'::regclass " +
                            "AND conname='oscar_tombstone_pkey' AND pg_get_constraintdef(oid)='PRIMARY KEY (subject_type, subject_id)') THEN " +
                            "ALTER TABLE oscar_tombstone DROP CONSTRAINT oscar_tombstone_pkey; " +
                            "ALTER TABLE oscar_tombstone ADD CONSTRAINT oscar_tombstone_pkey " +
                            "PRIMARY KEY(subject_type, store_key, id_scope, subject_id); END IF; END $$");
                    statement.execute("INSERT INTO oscar_tombstone_legacy_unowned(" +
                            "store_key,id_scope,subject_type,subject_id,deleted_at,reason,policy) " +
                            "SELECT store_key,id_scope,subject_type,subject_id,deleted_at,reason,policy " +
                            "FROM oscar_tombstone WHERE subject_type='OBSERVATION' AND generation_id IS NULL");
                    statement.execute("DELETE FROM oscar_tombstone " +
                            "WHERE subject_type='OBSERVATION' AND generation_id IS NULL");
                    statement.execute("ALTER TABLE oscar_tombstone DROP CONSTRAINT IF EXISTS oscar_tombstone_observation_owner_check");
                    statement.execute("ALTER TABLE oscar_tombstone ADD CONSTRAINT oscar_tombstone_observation_owner_check " +
                            "CHECK (subject_type <> 'OBSERVATION' OR generation_id IS NOT NULL)");
                    statement.execute("UPDATE oscar_tombstone tombstone SET datastream_id=overlay_row.datastream_id " +
                            "FROM oscar_obs_overlay overlay_row " +
                            "WHERE tombstone.datastream_id IS NULL AND tombstone.subject_type='OBSERVATION' " +
                            "AND tombstone.store_key=overlay_row.store_key AND tombstone.id_scope=overlay_row.id_scope " +
                            "AND tombstone.subject_id=overlay_row.observation_id::text");
                    statement.execute("UPDATE oscar_tombstone tombstone SET " +
                            "base_summary_mask=overlay_row.base_summary_mask, " +
                            "base_foi_id=overlay_row.base_foi_id, " +
                            "base_generation_sha256=overlay_row.base_generation_sha256 " +
                            "FROM oscar_obs_overlay overlay_row " +
                            "WHERE tombstone.base_summary_mask IS NULL AND overlay_row.base_summary_mask IS NOT NULL " +
                            "AND tombstone.subject_type='OBSERVATION' " +
                            "AND tombstone.store_key=overlay_row.store_key AND tombstone.id_scope=overlay_row.id_scope " +
                            "AND tombstone.subject_id=overlay_row.observation_id::text");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_tombstone_generation_idx " +
                        "ON oscar_tombstone(generation_id) WHERE subject_type='OBSERVATION'");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_tombstone_datastream_idx " +
                        "ON oscar_tombstone(store_key, id_scope, datastream_id) " +
                        "WHERE subject_type='OBSERVATION' AND generation_id IS NOT NULL");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_media_manifest (" +
                        "event_id text NOT NULL, camera_uid text NOT NULL, lane_uid text NOT NULL, manifest_path text NOT NULL, " +
                        "state text NOT NULL, source_sha256 text, policy_version integer NOT NULL, legal_hold boolean NOT NULL DEFAULT false, " +
                        "updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(event_id, camera_uid))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_media_asset (" +
                        "event_id text NOT NULL, camera_uid text NOT NULL, ordinal integer NOT NULL, asset_path text NOT NULL, " +
                        "mime_type text NOT NULL, sha256 text NOT NULL, bytes bigint NOT NULL, state text NOT NULL, " +
                        "PRIMARY KEY(event_id, camera_uid, ordinal), FOREIGN KEY(event_id, camera_uid) " +
                        "REFERENCES oscar_media_manifest(event_id, camera_uid) ON DELETE CASCADE)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_backup_epoch (" +
                        "id uuid PRIMARY KEY, state text NOT NULL, postgres_lsn pg_lsn, " +
                        "archive_generation_count bigint NOT NULL, " +
                        "archive_generation_inventory_sha256 text NOT NULL, " +
                        "archive_generation_inventory_bytes bigint NOT NULL, " +
                        "manifest_path text, sha256 text, created_at timestamptz NOT NULL DEFAULT now(), verified_at timestamptz)");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD COLUMN IF NOT EXISTS " +
                            "archive_generation_count bigint");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD COLUMN IF NOT EXISTS " +
                            "archive_generation_inventory_sha256 text");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD COLUMN IF NOT EXISTS " +
                            "archive_generation_inventory_bytes bigint");
                    migrateLegacyBackupGenerationInventory(connection);
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP COLUMN IF EXISTS archive_generation_ids");
                    statement.execute("ALTER TABLE oscar_backup_epoch ALTER COLUMN archive_generation_count SET NOT NULL");
                    statement.execute("ALTER TABLE oscar_backup_epoch ALTER COLUMN " +
                            "archive_generation_inventory_sha256 SET NOT NULL");
                    statement.execute("ALTER TABLE oscar_backup_epoch ALTER COLUMN " +
                            "archive_generation_inventory_bytes SET NOT NULL");
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP CONSTRAINT IF EXISTS " +
                            "oscar_backup_epoch_archive_generation_count_check");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD CONSTRAINT " +
                            "oscar_backup_epoch_archive_generation_count_check CHECK " +
                            "(archive_generation_count BETWEEN 0 AND 1000000)");
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP CONSTRAINT IF EXISTS " +
                            "oscar_backup_epoch_archive_generation_inventory_sha256_check");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD CONSTRAINT " +
                            "oscar_backup_epoch_archive_generation_inventory_sha256_check CHECK " +
                            "(archive_generation_inventory_sha256 ~ '^[0-9a-f]{64}$')");
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP CONSTRAINT IF EXISTS " +
                            "oscar_backup_epoch_archive_generation_inventory_bytes_check");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD CONSTRAINT " +
                            "oscar_backup_epoch_archive_generation_inventory_bytes_check CHECK " +
                            "(archive_generation_inventory_bytes BETWEEN 0 AND 37000000 " +
                            "AND archive_generation_inventory_bytes = archive_generation_count * 37)");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_verification (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "verification_type text NOT NULL, status text NOT NULL, expected_rows bigint, actual_rows bigint, " +
                        "detail text, verified_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(generation_id, verification_type, verified_at))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_deletion_plan (" +
                        "id uuid PRIMARY KEY, store_key text NOT NULL, id_scope integer NOT NULL, " +
                        "subject_type text NOT NULL, subject_id text NOT NULL, state text NOT NULL, " +
                        "estimated_rows bigint NOT NULL, estimated_bytes bigint NOT NULL, hold_count bigint NOT NULL, " +
                        "confirmation_hash text NOT NULL, requested_by text NOT NULL, confirmed_by text, " +
                        "created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL, confirmed_at timestamptz)");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_deletion_plan ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_deletion_plan ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_deletion_plan ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_deletion_plan ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_deletion_plan_scope_idx ON oscar_deletion_plan " +
                        "(store_key, id_scope, state, created_at)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_deletion_plan_item (" +
                        "plan_id uuid NOT NULL REFERENCES oscar_deletion_plan(id) ON DELETE CASCADE, " +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id), " +
                        "state text NOT NULL DEFAULT 'PLANNED', detail text, updated_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(plan_id, generation_id))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_deletion_ledger (" +
                        "id bigserial PRIMARY KEY, plan_id uuid NOT NULL REFERENCES oscar_deletion_plan(id), " +
                        "store_key text NOT NULL, id_scope integer NOT NULL, subject_type text NOT NULL, " +
                        "subject_id text NOT NULL, object_path text, outcome text NOT NULL, " +
                        "detail text, recorded_at timestamptz NOT NULL DEFAULT now())");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_deletion_ledger ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_deletion_ledger ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_deletion_ledger ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_deletion_ledger ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_deletion_ledger_scope_idx ON oscar_deletion_ledger " +
                        "(store_key, id_scope, recorded_at)");

                // Pre-v4 catalogs supported only one observation store. The
                // first tiered store opened after upgrade adopts that legacy
                // namespace; subsequent stores start clean and isolated.
                if (upgradingToV5) {
                    String namespace = "store_key='" + storeKey + "', id_scope=" + idScope;
                    statement.execute("UPDATE oscar_archive_job SET " + namespace +
                            " WHERE store_key='legacy' AND id_scope=-1");
                    statement.execute("UPDATE oscar_archive_generation generation SET " + namespace +
                            " FROM oscar_archive_job job WHERE generation.job_id=job.id " +
                            "AND generation.store_key='legacy' AND generation.id_scope=-1 " +
                            "AND job.store_key='" + storeKey + "' AND job.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_obs_overlay overlay_row SET " + namespace +
                            " FROM oscar_archive_generation generation WHERE overlay_row.generation_id=generation.id " +
                            "AND overlay_row.store_key='legacy' AND overlay_row.id_scope=-1 " +
                            "AND generation.store_key='" + storeKey + "' AND generation.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_tombstone tombstone SET " + namespace +
                            " FROM oscar_archive_generation generation WHERE tombstone.generation_id=generation.id " +
                            "AND tombstone.store_key='legacy' AND tombstone.id_scope=-1 " +
                            "AND generation.store_key='" + storeKey + "' AND generation.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_event_locator locator SET " + namespace +
                            " FROM oscar_archive_generation generation WHERE locator.generation_id=generation.id " +
                            "AND locator.store_key='legacy' AND locator.id_scope=-1 " +
                            "AND generation.store_key='" + storeKey + "' AND generation.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_retention_hold SET " + namespace +
                            " WHERE store_key='legacy' AND id_scope=-1");
                    statement.execute("UPDATE oscar_deletion_plan SET " + namespace +
                            " WHERE store_key='legacy' AND id_scope=-1");
                    statement.execute("UPDATE oscar_deletion_ledger ledger SET " + namespace +
                            " FROM oscar_deletion_plan plan WHERE ledger.plan_id=plan.id " +
                            "AND ledger.store_key='legacy' AND ledger.id_scope=-1 " +
                            "AND plan.store_key='" + storeKey + "' AND plan.id_scope=" + idScope);
                }

                // One-time population of O(datastreams) oscar_archive_stream_catalog for existing
                // upgraded archives so O(1) stream-presence, telemetry-profile, and latest-window
                // lookups work immediately across both legacy and sparse RAW_TELEMETRY generations.
                try (PreparedStatement checkStreamCatalog = connection.prepareStatement(
                        "SELECT EXISTS (SELECT 1 FROM oscar_archive_stream_catalog WHERE store_key = ? AND id_scope = ? LIMIT 1), " +
                                "EXISTS (SELECT 1 FROM oscar_archive_generation WHERE store_key = ? AND id_scope = ? AND state IN ('ACTIVE','SEALED') LIMIT 1)")) {
                    checkStreamCatalog.setString(1, storeKey);
                    checkStreamCatalog.setInt(2, idScope);
                    checkStreamCatalog.setString(3, storeKey);
                    checkStreamCatalog.setInt(4, idScope);
                    try (ResultSet rs = checkStreamCatalog.executeQuery()) {
                        if (rs.next() && !rs.getBoolean(1) && rs.getBoolean(2)) {
                            try (PreparedStatement backfill = connection.prepareStatement(
                                    "INSERT INTO oscar_archive_stream_catalog(" +
                                            "store_key, id_scope, datastream_id, min_window_start, max_window_end, has_telemetry_profile) " +
                                            "SELECT ?, ?, resolved.datastream_id, MIN(g.window_start), MAX(g.window_end), " +
                                            "BOOL_OR(g.profile IN ('" + TieredArchiveConfig.PROFILE_RAW_TELEMETRY + "','" +
                                            TieredArchiveConfig.PROFILE_DAILY_TELEMETRY + "')) " +
                                            "FROM oscar_archive_generation g " +
                                            "JOIN LATERAL (" +
                                            "  SELECT unnest(ss.datastream_ids) AS datastream_id " +
                                            "  FROM oscar_archive_stream_set ss " +
                                            "  WHERE g.telemetry_stream_set_id IS NOT NULL AND ss.id = g.telemetry_stream_set_id " +
                                            "  UNION ALL " +
                                            "  SELECT s.datastream_id AS datastream_id " +
                                            "  FROM oscar_archive_schema s " +
                                            "  WHERE g.telemetry_stream_set_id IS NULL AND s.generation_id = g.id" +
                                            ") resolved ON true " +
                                            "WHERE g.store_key = ? AND g.id_scope = ? AND g.state IN ('ACTIVE','SEALED') " +
                                            "GROUP BY resolved.datastream_id " +
                                            "ON CONFLICT (store_key, id_scope, datastream_id) DO UPDATE SET " +
                                            "min_window_start = LEAST(oscar_archive_stream_catalog.min_window_start, EXCLUDED.min_window_start), " +
                                            "max_window_end = GREATEST(oscar_archive_stream_catalog.max_window_end, EXCLUDED.max_window_end), " +
                                            "has_telemetry_profile = oscar_archive_stream_catalog.has_telemetry_profile OR EXCLUDED.has_telemetry_profile")) {
                                backfill.setString(1, storeKey);
                                backfill.setInt(2, idScope);
                                backfill.setString(3, storeKey);
                                backfill.setInt(4, idScope);
                                backfill.executeUpdate();
                            }
                        }
                    }
                }

                ensureAutovacuumReloptions(statement);

                if (upgradingToV5) {
                    try (PreparedStatement insert = connection.prepareStatement(
                            "INSERT INTO oscar_storage_schema_version(version, checksum) VALUES (?, ?) ON CONFLICT (version) DO NOTHING")) {
                        insert.setInt(1, SCHEMA_VERSION);
                        insert.setString(2, SCHEMA_CHECKSUM);
                        insert.executeUpdate();
                    }
                }
                connection.commit();
                NAMESPACE_CONSERVATIVE_MAX_WINDOW_END.remove(namespaceKey);
                invalidateGenerationCaches();
                invalidateMutationBreakdownCache();
                resetBackfillCursors();
            } catch (Exception e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
            if (migratedSchemaRows > 0) {
                boolean wasAutoCommit = connection.getAutoCommit();
                connection.setAutoCommit(true);
                try (Statement vacuum = connection.createStatement()) {
                    vacuum.execute("VACUUM FULL oscar_archive_schema");
                } finally {
                    connection.setAutoCommit(wasAutoCommit);
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot migrate OSCAR archive catalog", e);
        }
    }

    private static boolean isColumnNotNull(Connection connection, String tableName,
                                           String columnName) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT attnotnull FROM pg_attribute " +
                        "WHERE attrelid = to_regclass(?) AND attname = ? AND NOT attisdropped")) {
            statement.setString(1, tableName);
            statement.setString(2, columnName);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    /** A missing row denotes a fresh/direct upgrade; a recorded migration must be authentic. */
    private static void requireRecordedSchemaChecksum(Connection connection, int version,
                                                       String expectedChecksum)
            throws SQLException {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT checksum FROM oscar_storage_schema_version WHERE version=?")) {
            select.setInt(1, version);
            try (ResultSet result = select.executeQuery()) {
                if (result.next() && !expectedChecksum.equals(result.getString(1)))
                    throw new IllegalStateException(
                            "Storage schema migration checksum mismatch for version " + version);
            }
        }
    }

    /**
     * Converts the bounded v4 UUID-array receipt into the canonical inventory
     * summary used by v5. The canonical bytes are sorted lowercase UUIDs, each
     * terminated by a single LF, exactly matching archive-generation-ids.txt.
     */
    private static void migrateLegacyBackupGenerationInventory(Connection connection)
            throws SQLException {
        if (!columnExists(connection, "oscar_backup_epoch", "archive_generation_ids"))
            return;
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT id, archive_generation_ids FROM oscar_backup_epoch");
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE oscar_backup_epoch SET archive_generation_count=?, " +
                             "archive_generation_inventory_sha256=?, " +
                             "archive_generation_inventory_bytes=? WHERE id=?");
             ResultSet rows = select.executeQuery()) {
            while (rows.next()) {
                java.sql.Array legacyIds = rows.getArray(2);
                if (legacyIds == null)
                    throw new SQLException("Legacy backup epoch has no archive generation inventory");
                BackupGenerationInventory inventory;
                try {
                    inventory = summarizeBackupGenerationInventory(legacyIds);
                } finally {
                    legacyIds.free();
                }
                update.setLong(1, inventory.count());
                update.setString(2, inventory.sha256());
                update.setLong(3, inventory.bytes());
                update.setObject(4, rows.getObject(1, UUID.class));
                if (update.executeUpdate() != 1)
                    throw new SQLException("Legacy backup epoch disappeared during schema migration");
            }
        }
    }

    private static BackupGenerationInventory summarizeBackupGenerationInventory(
            java.sql.Array legacyIds) throws SQLException {
        Object rawArray = legacyIds.getArray();
        if (!(rawArray instanceof Object[] values))
            throw new SQLException("Unsupported legacy archive generation inventory representation");
        requireBackupGenerationInventoryBounds(values.length, Math.multiplyExact(37L, values.length));
        List<String> canonicalIds = new ArrayList<>(values.length);
        for (Object value : values) {
            if (value == null)
                throw new SQLException("Legacy archive generation inventory contains null");
            try {
                UUID id = UUID.fromString(value.toString());
                if (id.version() < 1 || id.version() > 5 || id.variant() != 2)
                    throw new IllegalArgumentException("noncanonical UUID version or variant");
                canonicalIds.add(id.toString());
            } catch (IllegalArgumentException invalidUuid) {
                throw new SQLException(
                        "Legacy archive generation inventory contains a noncanonical UUID", invalidUuid);
            }
        }
        canonicalIds.sort(String::compareTo);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            long bytes = 0L;
            String previous = null;
            for (String id : canonicalIds) {
                if (id.equals(previous))
                    throw new SQLException("Legacy archive generation inventory contains a duplicate UUID");
                previous = id;
                byte[] line = (id + '\n').getBytes(StandardCharsets.UTF_8);
                digest.update(line);
                bytes = Math.addExact(bytes, line.length);
            }
            requireBackupGenerationInventoryBounds(canonicalIds.size(), bytes);
            return new BackupGenerationInventory(
                    canonicalIds.size(), HexFormat.of().formatHex(digest.digest()), bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        } catch (ArithmeticException overflow) {
            throw new SQLException("Legacy archive generation inventory is too large", overflow);
        }
    }

    static void requireBackupGenerationInventoryBounds(long count, long bytes) throws SQLException {
        if (count < 0 || count > MAX_BACKUP_ARCHIVE_GENERATIONS)
            throw new SQLException(
                    "Legacy archive generation inventory exceeds the 1,000,000-entry migration limit");
        if (bytes < 0 || bytes > MAX_BACKUP_ARCHIVE_GENERATION_INVENTORY_BYTES)
            throw new SQLException(
                    "Legacy archive generation inventory exceeds the 37,000,000-byte migration limit");
        final long canonicalBytes;
        try {
            canonicalBytes = Math.multiplyExact(count, 37L);
        } catch (ArithmeticException overflow) {
            throw new SQLException("Legacy archive generation inventory is too large", overflow);
        }
        if (bytes != canonicalBytes)
            throw new SQLException(
                    "Legacy archive generation inventory is not in canonical UUID-line form");
    }

    private static boolean columnExists(Connection connection, String table, String column)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM pg_attribute " +
                        "WHERE attrelid=?::regclass AND attname=? AND NOT attisdropped)")) {
            statement.setString(1, table);
            statement.setString(2, column);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    throw new SQLException("PostgreSQL did not return a column-presence result");
                return result.getBoolean(1);
            }
        }
    }

    private record BackupGenerationInventory(long count, String sha256, long bytes) {
    }

    /** Exact legacy/current job window that can safely be reclaimed. */
    public record RetryableJobWindow(Instant start, Instant end) {
        public RetryableJobWindow {
            if (start == null || end == null || !start.isBefore(end))
                throw new IllegalArgumentException("Retryable archive job window must be non-empty");
        }
    }

    private int staleExportingTimeoutMinutes() {
        return Math.max(20, resourceConfig.maximumCycleMinutes * 2);
    }

    /**
     * Marks in-flight {@code EXPORTING} jobs for this store as {@code FAILED}
     * during single-owner module startup so a container restart or upgrade does
     * not leave an interrupted window waiting for the stale-export timeout
     * (which would otherwise breach the 1-hour Parquet-primary staging SLO).
     */
    public int reclaimInterruptedExportingJobsOnStartup() {
        String sql = "UPDATE oscar_archive_job job " +
                "SET state='FAILED', error='Interrupted by process restart before activation', updated_at=now() " +
                "WHERE job.store_key=? AND job.id_scope=? AND job.state='EXPORTING' " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_archive_generation gen " +
                "WHERE gen.job_id=job.id AND gen.store_key=job.store_key AND gen.id_scope=job.id_scope)";
        try (Connection connection = connections.open();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            return statement.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot reclaim interrupted archive jobs on startup", e);
        }
    }

    /**
     * Returns the oldest latest-revision FAILED job, or EXPORTING job stale
     * beyond {@link #staleExportingTimeoutMinutes()}, that is wholly before the
     * current retention cutoff.
     *
     * <p>This exact-window lookup preserves upgrade recovery for sub-hour jobs
     * created by the former time-bisection scheduler.  Reclaiming those jobs
     * before normal full-hour work clears their durable failure state instead
     * of leaving an obsolete FAILED row after the same observations are
     * archived by a differently shaped window.</p>
     */
    public Optional<RetryableJobWindow> nextRetryableJobWindow(String profile, Instant cutoff) {
        if (profile == null || profile.isBlank())
            throw new IllegalArgumentException("Archive profile is required");
        if (cutoff == null)
            throw new IllegalArgumentException("Archive cutoff is required");
        String sql = "SELECT job.window_start, job.window_end FROM oscar_archive_job job " +
                "WHERE job.store_key=? AND job.id_scope=? AND job.profile=? AND job.window_end<=? " +
                "AND (job.state='FAILED' OR (job.state='EXPORTING' " +
                "AND job.updated_at < now() - (? * interval '1 minute'))) " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_archive_job newer " +
                "WHERE newer.store_key=job.store_key AND newer.id_scope=job.id_scope " +
                "AND newer.profile=job.profile AND newer.window_start=job.window_start " +
                "AND newer.window_end=job.window_end AND newer.revision>job.revision) " +
                "ORDER BY job.window_start, job.window_end LIMIT 1";
        try (Connection connection = connections.open();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, profile);
            UtcJdbcTime.setInstant(statement, 4, cutoff);
            statement.setInt(5, staleExportingTimeoutMinutes());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    return Optional.empty();
                return Optional.of(new RetryableJobWindow(
                        UtcJdbcTime.getInstant(result, 1),
                        UtcJdbcTime.getInstant(result, 2)));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect retryable archive jobs", e);
        }
    }

    public Optional<UUID> claimJob(String profile, Instant start, Instant end) {
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                String lockKey = storeKey + '|' + idScope + '|' + profile + '|' + start + '|' + end;
                try (PreparedStatement lock = connection.prepareStatement(
                        "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                    lock.setString(1, lockKey);
                    lock.execute();
                }

                UUID previousId = null;
                String previousState = null;
                int revision = 0;
                boolean stale = false;
                try (PreparedStatement latest = connection.prepareStatement(
                        "SELECT id, revision, state, updated_at < now() - (? * interval '1 minute') stale " +
                                "FROM oscar_archive_job WHERE store_key=? AND id_scope=? " +
                                "AND profile=? AND window_start=? AND window_end=? " +
                                "ORDER BY revision DESC LIMIT 1")) {
                    latest.setInt(1, staleExportingTimeoutMinutes());
                    latest.setString(2, storeKey);
                    latest.setInt(3, idScope);
                    latest.setString(4, profile);
                    UtcJdbcTime.setInstant(latest, 5, start);
                    UtcJdbcTime.setInstant(latest, 6, end);
                    try (ResultSet result = latest.executeQuery()) {
                        if (result.next()) {
                            previousId = result.getObject(1, UUID.class);
                            revision = result.getInt(2);
                            previousState = result.getString(3);
                            stale = result.getBoolean(4);
                        }
                    }
                }

                if ("EXPORTING".equals(previousState) && !stale) {
                    connection.rollback();
                    return Optional.empty();
                }
                if (shouldRetryJob(previousState, stale)) {
                    try (PreparedStatement retry = connection.prepareStatement(
                            "UPDATE oscar_archive_job SET state='EXPORTING', error=NULL, attempt=attempt+1, updated_at=now() " +
                                    "WHERE id=? AND store_key=? AND id_scope=?")) {
                        retry.setObject(1, previousId);
                        retry.setString(2, storeKey);
                        retry.setInt(3, idScope);
                        retry.executeUpdate();
                    }
                    connection.commit();
                    return Optional.of(previousId);
                }

                UUID id = UUID.randomUUID();
                try (PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO oscar_archive_job(id, store_key, id_scope, profile, window_start, window_end, revision, state) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, 'EXPORTING')")) {
                    insert.setObject(1, id);
                    insert.setString(2, storeKey);
                    insert.setInt(3, idScope);
                    insert.setString(4, profile);
                    UtcJdbcTime.setInstant(insert, 5, start);
                    UtcJdbcTime.setInstant(insert, 6, end);
                    insert.setInt(7, nextRevision(revision));
                    insert.executeUpdate();
                }
                connection.commit();
                return Optional.of(id);
            } catch (Exception e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot claim archive window", e);
        }
    }

    public void activate(UUID jobId, ArchiveGeneration generation, Path parquetPath,
                         Path manifestPath, long bytes,
                         String manifestSha256, long manifestBytes, Path schemaPath, long schemaBytes,
                         String schemaSha256, List<SchemaSnapshot> schemas,
                         String observationTable, String dataStreamTable, List<String> outputNames) {
        try {
            // Stream Parquet summaries and SHA-256 row digests before borrowing
            // a PostgreSQL connection so activation never holds an idle
            // transaction or writes PostgreSQL temp tables during DuckDB I/O.
            StagedExportSummary staged = stageExportedRows(parquetPath, generation, true);
            Instant maxResultTime = staged.maxResultTime();
            Instant minResultTime = staged.minResultTime();
            try (Connection connection = connections.open()) {
                boolean oldAutoCommit = connection.getAutoCommit();
                connection.setAutoCommit(false);
                try {
                    String observations = safeIdentifier(observationTable);
                    safeIdentifier(dataStreamTable);
                    // Acquire the exclusive store lock only for the activation
                    // transaction's critical section so ordinary ingestion is
                    // not blocked by Parquet decoding.  Exact SHA-256 row
                    // predicates below still reject every mutation that
                    // committed before this lock was granted.
                    lockForActivation(connection);
                    int marked = markParquetPrimaryStageOwners(
                            connection, observations, generation, staged.activationRows());
                    if (marked != generation.rowCount())
                        throw new IllegalStateException("Archive snapshot changed before activation: expected " +
                                generation.rowCount() + " exact rows but marked " + marked);
                    boolean isRawTelemetry = TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(generation.profile());
                    Integer telemetryStreamSetId = isRawTelemetry
                            ? resolveOrCreateStreamSetId(connection, schemas)
                            : null;
                    try (PreparedStatement statement = connection.prepareStatement(
                            "INSERT INTO oscar_archive_generation(id, job_id, store_key, id_scope, profile, window_start, window_end, state, " +
                                    "object_path, manifest_path, sha256, row_count, min_id, max_id, max_result_time, min_result_time, " +
                                    "summary_backfill_flags, telemetry_stream_set_id, telemetry_summary_complete) " +
                                    "VALUES (?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?, ?, ?, ?, " + BACKFILL_FLAGS_ALL + ", ?, ?)")) {
                        statement.setObject(1, generation.id());
                        statement.setObject(2, jobId);
                        statement.setString(3, storeKey);
                        statement.setInt(4, idScope);
                        statement.setString(5, generation.profile());
                        UtcJdbcTime.setInstant(statement, 6, generation.start());
                        UtcJdbcTime.setInstant(statement, 7, generation.end());
                        statement.setString(8, generation.objectPath().toString());
                        statement.setString(9, manifestPath.toString());
                        statement.setString(10, generation.sha256());
                        statement.setLong(11, generation.rowCount());
                        statement.setLong(12, generation.minimumId());
                        statement.setLong(13, generation.maximumId());
                        if (maxResultTime == null)
                            statement.setNull(14, Types.TIMESTAMP_WITH_TIMEZONE);
                        else
                            UtcJdbcTime.setInstant(statement, 14, maxResultTime);
                        if (minResultTime == null)
                            statement.setNull(15, Types.TIMESTAMP_WITH_TIMEZONE);
                        else
                            UtcJdbcTime.setInstant(statement, 15, minResultTime);
                        if (telemetryStreamSetId == null)
                            statement.setNull(16, Types.INTEGER);
                        else
                            statement.setInt(16, telemetryStreamSetId);
                        statement.setBoolean(17, isRawTelemetry);
                        statement.executeUpdate();
                    }
                    try (PreparedStatement statement = connection.prepareStatement(
                            "INSERT INTO oscar_archive_object(generation_id, relative_path, kind, sha256, bytes) VALUES (?, ?, ?, ?, ?)")) {
                        statement.setObject(1, generation.id());
                        statement.setString(2, generation.objectPath().toString());
                        statement.setString(3, "OBSERVATIONS_PARQUET");
                        statement.setString(4, generation.sha256());
                        statement.setLong(5, bytes);
                        statement.executeUpdate();
                        statement.setObject(1, generation.id());
                        statement.setString(2, manifestPath.toString());
                        statement.setString(3, "GENERATION_MANIFEST");
                        statement.setString(4, manifestSha256);
                        statement.setLong(5, manifestBytes);
                        statement.executeUpdate();
                        statement.setObject(1, generation.id());
                        statement.setString(2, schemaPath.toString());
                        statement.setString(3, "DATASTREAM_SCHEMAS");
                        statement.setString(4, schemaSha256);
                        statement.setLong(5, schemaBytes);
                        statement.executeUpdate();
                    }
                    try (PreparedStatement statement = connection.prepareStatement(
                            "INSERT INTO oscar_archive_id_block(generation_id, min_id, max_id) VALUES (?, ?, ?)")) {
                        statement.setObject(1, generation.id());
                        statement.setLong(2, generation.minimumId());
                        statement.setLong(3, generation.maximumId());
                        statement.executeUpdate();
                    }
                    insertGenerationSchemasWithSummariesAndLatest(
                            connection, generation, schemas, staged);
                    try (PreparedStatement statement = connection.prepareStatement(
                            "UPDATE oscar_archive_job SET state='ACTIVE', updated_at=now() " +
                                    "WHERE id=? AND store_key=? AND id_scope=?")) {
                        statement.setObject(1, jobId);
                        statement.setString(2, storeKey);
                        statement.setInt(3, idScope);
                        statement.executeUpdate();
                    }
                    advanceConservativeMaxActivatedWindowEnd(generation.end());
                    connection.commit();
                    invalidateGenerationCaches();
                    invalidateMutationBreakdownCache();
                } catch (Exception e) {
                    connection.rollback();
                    throw e;
                } finally {
                    connection.setAutoCommit(oldAutoCommit);
                }
                try (Statement analyze = connection.createStatement()) {
                    analyze.execute("ANALYZE oscar_obs_stage_owner");
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot activate archive generation", e);
        }
    }

    private static final int ACTIVATION_BATCH_SIZE = 5_000;

    @FunctionalInterface
    private interface ActivationBatchExecutor {
        int execute(java.sql.Array obsIds, java.sql.Array dsIds, java.sql.Array foiIds,
                    java.sql.Array phenTimes, java.sql.Array resTimes, java.sql.Array sha256s)
                throws SQLException;
    }

    /**
     * Streams bounded {@code UNNEST} batches from {@link ActivationRowBuffer}
     * with guaranteed JDBC {@link java.sql.Array} cleanup so both
     * {@code PARQUET_PRIMARY} and legacy {@code HOT_RETENTION} activate
     * generations with zero PostgreSQL temporary tables or temp-disk spills.
     */
    private static int executeActivationBatches(Connection connection, ActivationRowBuffer rows,
                                                ActivationBatchExecutor executor) throws SQLException {
        if (rows == null || rows.size() == 0)
            return 0;
        int total = 0;
        for (int offset = 0; offset < rows.size(); offset += ACTIVATION_BATCH_SIZE) {
            int len = Math.min(ACTIVATION_BATCH_SIZE, rows.size() - offset);
            Long[] obsBatch = new Long[len];
            Long[] dsBatch = new Long[len];
            Long[] foiBatch = new Long[len];
            String[] phenBatch = new String[len];
            String[] resBatch = new String[len];
            String[] shaBatch = new String[len];
            rows.fillBatch(offset, len, obsBatch, dsBatch, foiBatch, phenBatch, resBatch, shaBatch);
            java.sql.Array obsArr = null;
            java.sql.Array dsArr = null;
            java.sql.Array foiArr = null;
            java.sql.Array phenArr = null;
            java.sql.Array resArr = null;
            java.sql.Array shaArr = null;
            try {
                obsArr = connection.createArrayOf("bigint", obsBatch);
                dsArr = connection.createArrayOf("bigint", dsBatch);
                foiArr = connection.createArrayOf("bigint", foiBatch);
                phenArr = connection.createArrayOf("text", phenBatch);
                resArr = connection.createArrayOf("text", resBatch);
                shaArr = connection.createArrayOf("text", shaBatch);
                total = Math.addExact(total, executor.execute(obsArr, dsArr, foiArr, phenArr, resArr, shaArr));
            } finally {
                freeQuietly(obsArr);
                freeQuietly(dsArr);
                freeQuietly(foiArr);
                freeQuietly(phenArr);
                freeQuietly(resArr);
                freeQuietly(shaArr);
            }
        }
        return total;
    }

    /**
     * Marks staged rows in each attached child partition directly via bounded
     * {@code UNNEST} batches with cryptographic SHA-256 payload verification,
     * preserving exact {@code READ COMMITTED} optimistic concurrency protection
     * against concurrent row mutations with zero PostgreSQL temporary tables.
     */
    private int markParquetPrimaryStageOwners(Connection connection, String observations,
                                              ArchiveGeneration generation,
                                              ActivationRowBuffer rows) throws SQLException {
        if (rows == null || rows.size() == 0)
            return 0;
        List<String> attachedChildren = attachedStageChildTablesOverlapping(
                connection, observations, idScope, generation.start(), generation.end());
        int marked = 0;
        for (String child : attachedChildren) {
            if (marked >= generation.rowCount())
                break;
            String ownSql = "INSERT INTO oscar_obs_stage_owner(" +
                    "store_key,id_scope,child_table,observation_id,generation_id) " +
                    "SELECT ?,?,?,o.id,? FROM ONLY " + child + " o " +
                    "JOIN UNNEST(?::bigint[], ?::bigint[], ?::bigint[], ?::text[], ?::text[], ?::text[]) " +
                    "AS exported(observation_id, datastream_id, foi_id, phenomenon_time, result_time, result_sha256) " +
                    "ON o.id=exported.observation_id " +
                    "WHERE o.datastreamid=exported.datastream_id " +
                    "AND o.foiid IS NOT DISTINCT FROM exported.foi_id " +
                    "AND o.phenomenontime IS NOT DISTINCT FROM exported.phenomenon_time::timestamp " +
                    "AND o.resulttime IS NOT DISTINCT FROM exported.result_time::timestamp " +
                    "AND (CASE WHEN o.result IS NULL THEN NULL ELSE encode(sha256(convert_to(o.result::text, 'UTF8')), 'hex') END) " +
                    "IS NOT DISTINCT FROM exported.result_sha256 " +
                    "AND o.phenomenontime>=? AND o.phenomenontime<? " +
                    "ON CONFLICT(store_key,id_scope,observation_id) DO NOTHING";
            try (PreparedStatement own = connection.prepareStatement(ownSql)) {
                marked = Math.addExact(marked, executeActivationBatches(
                        connection, rows, (obsArr, dsArr, foiArr, phenArr, resArr, shaArr) -> {
                            own.setString(1, observations);
                            own.setInt(2, idScope);
                            own.setString(3, child);
                            own.setObject(4, generation.id());
                            own.setArray(5, obsArr);
                            own.setArray(6, dsArr);
                            own.setArray(7, foiArr);
                            own.setArray(8, phenArr);
                            own.setArray(9, resArr);
                            own.setArray(10, shaArr);
                            UtcJdbcTime.setInstant(own, 11, generation.start());
                            UtcJdbcTime.setInstant(own, 12, generation.end());
                            return own.executeUpdate();
                        }));
            }
        }
        return marked;
    }

    private static void freeQuietly(java.sql.Array array) {
        if (array != null) {
            try {
                array.free();
            } catch (SQLException ignored) {
            }
        }
    }

    /**
     * Compact flat-array buffer holding exported row identities and UTF-8 SHA-256
     * result digests for zero-temp-table {@code PARQUET_PRIMARY} activation.
     */
    private static final class ActivationRowBuffer {
        private static final HexFormat HEX = HexFormat.of();
        private long[] obsIds;
        private long[] dsIds;
        private long[] foiIds;
        private boolean[] hasFoi;
        private long[] phenSec;
        private int[] phenNano;
        private boolean[] hasPhen;
        private long[] resSec;
        private int[] resNano;
        private boolean[] hasRes;
        private byte[] sha256Flat;
        private boolean[] hasResult;
        private int size;

        ActivationRowBuffer(int initialCapacity) {
            int cap = Math.max(16, initialCapacity);
            this.obsIds = new long[cap];
            this.dsIds = new long[cap];
            this.foiIds = new long[cap];
            this.hasFoi = new boolean[cap];
            this.phenSec = new long[cap];
            this.phenNano = new int[cap];
            this.hasPhen = new boolean[cap];
            this.resSec = new long[cap];
            this.resNano = new int[cap];
            this.hasRes = new boolean[cap];
            this.sha256Flat = new byte[cap * 32];
            this.hasResult = new boolean[cap];
        }

        void add(long obsId, long dsId, Long foiId, Instant phen, Instant res,
                 String resultJson, MessageDigest sha256) {
            if (size == obsIds.length) {
                int next = obsIds.length + (obsIds.length >>> 1) + 16;
                obsIds = Arrays.copyOf(obsIds, next);
                dsIds = Arrays.copyOf(dsIds, next);
                foiIds = Arrays.copyOf(foiIds, next);
                hasFoi = Arrays.copyOf(hasFoi, next);
                phenSec = Arrays.copyOf(phenSec, next);
                phenNano = Arrays.copyOf(phenNano, next);
                hasPhen = Arrays.copyOf(hasPhen, next);
                resSec = Arrays.copyOf(resSec, next);
                resNano = Arrays.copyOf(resNano, next);
                hasRes = Arrays.copyOf(hasRes, next);
                sha256Flat = Arrays.copyOf(sha256Flat, next * 32);
                hasResult = Arrays.copyOf(hasResult, next);
            }
            int idx = size++;
            obsIds[idx] = obsId;
            dsIds[idx] = dsId;
            if (foiId != null) {
                hasFoi[idx] = true;
                foiIds[idx] = foiId;
            }
            if (phen != null) {
                hasPhen[idx] = true;
                phenSec[idx] = phen.getEpochSecond();
                phenNano[idx] = phen.getNano();
            }
            if (res != null) {
                hasRes[idx] = true;
                resSec[idx] = res.getEpochSecond();
                resNano[idx] = res.getNano();
            }
            if (resultJson != null) {
                hasResult[idx] = true;
                sha256.reset();
                byte[] digest = sha256.digest(resultJson.getBytes(StandardCharsets.UTF_8));
                System.arraycopy(digest, 0, sha256Flat, idx * 32, 32);
            }
        }

        int size() {
            return size;
        }

        void fillBatch(int offset, int len,
                       Long[] obsOut, Long[] dsOut, Long[] foiOut,
                       String[] phenOut, String[] resOut, String[] shaOut) {
            for (int i = 0; i < len; i++) {
                int idx = offset + i;
                obsOut[i] = obsIds[idx];
                dsOut[i] = dsIds[idx];
                foiOut[i] = hasFoi[idx] ? foiIds[idx] : null;
                phenOut[i] = hasPhen[idx]
                        ? DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(
                                LocalDateTime.ofInstant(
                                        Instant.ofEpochSecond(phenSec[idx], phenNano[idx]),
                                        ZoneOffset.UTC))
                        : null;
                resOut[i] = hasRes[idx]
                        ? DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(
                                LocalDateTime.ofInstant(
                                        Instant.ofEpochSecond(resSec[idx], resNano[idx]),
                                        ZoneOffset.UTC))
                        : null;
                shaOut[i] = hasResult[idx]
                        ? HEX.formatHex(sha256Flat, idx * 32, (idx + 1) * 32)
                        : null;
            }
        }
    }

    /** Attached staging child relation paired with its half-open UTC phenomenon window. */
    public record AttachedStagePartition(String childTable, Instant windowStart, Instant windowEnd) {}

    /**
     * Lists attached immutable staging partitions so stage-only queries can scan
     * {@code ONLY child} relations directly instead of scanning the mutable parent
     * observation table.
     */
    public static List<String> attachedStageChildTables(Connection connection, String observations,
                                                        int idScope) throws SQLException {
        return attachedStageChildTablesOverlapping(connection, observations, idScope, null, null);
    }

    /**
     * Lists attached immutable staging partitions whose {@code [window_start, window_end)}
     * interval overlaps {@code [windowStart, windowEnd)}. Null bounds leave the
     * corresponding side unbounded; an empty interval ({@code windowStart >= windowEnd})
     * returns an empty list without querying PostgreSQL.
     */
    public static List<String> attachedStageChildTablesOverlapping(Connection connection, String observations,
                                                                   int idScope, Instant windowStart,
                                                                   Instant windowEnd) throws SQLException {
        List<AttachedStagePartition> partitions = attachedStagePartitionsOverlapping(
                connection, observations, idScope, windowStart, windowEnd);
        List<String> children = new ArrayList<>(partitions.size());
        for (AttachedStagePartition partition : partitions)
            children.add(partition.childTable());
        return children;
    }

    /**
     * Lists attached immutable staging partitions overlapping {@code [windowStart, windowEnd)}
     * in chronological {@code window_start ASC, child_table ASC} order, including their
     * cataloged window bounds so callers can short-circuit partition scans cleanly.
     */
    public static List<AttachedStagePartition> attachedStagePartitionsOverlapping(
            Connection connection, String observations, int idScope,
            Instant windowStart, Instant windowEnd) throws SQLException {
        String store = safeIdentifier(observations);
        if (windowStart != null && windowEnd != null && !windowStart.isBefore(windowEnd))
            return List.of();
        StringBuilder sql = new StringBuilder(
                "SELECT child_table, window_start, window_end FROM oscar_obs_stage_partition " +
                        "WHERE store_key=? AND id_scope=? AND state='ATTACHED' " +
                        "AND to_regclass(child_table) IS NOT NULL ");
        if (windowEnd != null)
            sql.append("AND window_start < ? ");
        if (windowStart != null)
            sql.append("AND window_end > ? ");
        sql.append("ORDER BY window_start, child_table");
        List<AttachedStagePartition> children = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            int param = 1;
            statement.setString(param++, store);
            statement.setInt(param++, idScope);
            if (windowEnd != null)
                UtcJdbcTime.setInstant(statement, param++, windowEnd);
            if (windowStart != null)
                UtcJdbcTime.setInstant(statement, param++, windowStart);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    children.add(new AttachedStagePartition(
                            safeIdentifier(result.getString(1)),
                            UtcJdbcTime.getInstant(result, 2),
                            UtcJdbcTime.getInstant(result, 3)));
                }
            }
        }
        return children;
    }

    /**
     * Builds a {@code FROM}-clause relation over attached stage child partitions
     * aliased as {@code o}, avoiding a parent inheritance scan across mutable
     * base-table rows.
     */
    public static String stageChildrenFromClause(List<String> attachedChildren, String columns) {
        if (attachedChildren.isEmpty())
            throw new IllegalArgumentException("At least one attached stage child is required");
        if (attachedChildren.size() == 1)
            return "ONLY " + safeIdentifier(attachedChildren.get(0)) + " o";
        StringBuilder union = new StringBuilder("(");
        for (int i = 0; i < attachedChildren.size(); i++) {
            if (i > 0)
                union.append(" UNION ALL ");
            union.append("SELECT ").append(columns)
                    .append(" FROM ONLY ").append(safeIdentifier(attachedChildren.get(i)));
        }
        return union.append(") o").toString();
    }

    private record StagedExportSummary(
            Instant minResultTime,
            Instant maxResultTime,
            Map<Long, StreamSummaryCounters> streamSummaries,
            List<StreamLatestCandidate> latestByStream,
            List<EventLocatorCandidate> eventLocators,
            ActivationRowBuffer activationRows) {}

    /**
     * Streams the immutable export from DuckDB in a single pass, computing all
     * 26 per-stream summary counters, OCR Bloom sketches, event-UUID locators,
     * latest-observation candidates, and optional WGS-84 spatial envelopes in
     * memory without holding a PostgreSQL connection or creating temporary
     * tables. When {@code collectActivationRows} is {@code true}, populates an
     * in-memory {@link ActivationRowBuffer} with UTF-8 SHA-256 result digests so
     * activation verifies exact row immutability via bounded {@code UNNEST}
     * batches across both {@code PARQUET_PRIMARY} and legacy
     * {@code HOT_RETENTION} stores.
     */
    private StagedExportSummary stageExportedRows(Path parquetPath,
                                                  ArchiveGeneration generation,
                                                  boolean collectActivationRows) throws Exception {
        ActivationRowBuffer activationRows = collectActivationRows
                ? new ActivationRowBuffer((int) Math.min(Math.max(16L, generation.rowCount()), 1_048_576L))
                : null;
        MessageDigest rowDigest = collectActivationRows ? MessageDigest.getInstance("SHA-256") : null;

        long count = 0;
        long minimumId = Long.MAX_VALUE;
        long maximumId = Long.MIN_VALUE;
        Instant maxResultTime = generation.maxResultTime();
        Instant minResultTime = generation.minResultTime();
        boolean trackOcr = !TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(generation.profile());
        Map<Long, ArchiveStreamStatsAccumulator> accumulators = new HashMap<>();
        Map<Long, StreamLatestCandidate> latestByStream = new HashMap<>();
        Map<String, Long> eventLocatorMap = new HashMap<>();
        try (DuckDbResourcePolicy.Session duckSession = DuckDbResourcePolicy.open(
                resourceConfig, "activation-stage")) {
            Path localParquet = ArchiveExporter.stageIfNeeded(
                    parquetPath, duckSession.operationDirectory(), "activation-stage.parquet");
            String parquet = localParquet.toAbsolutePath().normalize().toString().replace("'", "''");
            String select = "SELECT id_scope, id_value, datastream_scope, datastream_id, foi_scope, foi_id, " +
                    "phenomenon_time, result_time, result_json, archive_version, profile " +
                    "FROM read_parquet('" + parquet + "')";
            try (Statement read = duckSession.connection().createStatement();
                 ResultSet rows = read.executeQuery(select)) {
                while (rows.next()) {
                    int exportedIdScope = rows.getInt(1);
                    long observationId = rows.getLong(2);
                    int exportedDataStreamScope = rows.getInt(3);
                    long dataStreamId = rows.getLong(4);
                    Integer foiScope = rows.getObject(5, Integer.class);
                    Long foiId = rows.getObject(6, Long.class);
                    int archiveVersion = rows.getInt(10);
                    String profile = rows.getString(11);
                    int expectedArchiveVersion = TieredArchiveConfig.isV2ArchiveProfile(generation.profile()) ? 2 : 1;
                    if (exportedIdScope != idScope || exportedDataStreamScope != idScope ||
                            (foiId == null ? foiScope != null : foiScope == null || foiScope != idScope) ||
                            archiveVersion != expectedArchiveVersion || !generation.profile().equals(profile))
                        throw new IllegalStateException("Archive activation ledger metadata does not match its generation");

                    Instant phenomenonTime = UtcJdbcTime.getDuckDbInstant(rows, 7);
                    Instant resultTime = UtcJdbcTime.getDuckDbInstant(rows, 8);
                    Instant candidateResultTime = resultTime != null ? resultTime : phenomenonTime;
                    if (candidateResultTime != null) {
                        if (maxResultTime == null || candidateResultTime.isAfter(maxResultTime))
                            maxResultTime = candidateResultTime;
                        if (minResultTime == null || candidateResultTime.isBefore(minResultTime))
                            minResultTime = candidateResultTime;
                    }
                    String resultJson = rows.getString(9);

                    ArchiveStreamStatsAccumulator acc = accumulators.computeIfAbsent(
                            dataStreamId, ignored -> new ArchiveStreamStatsAccumulator());
                    acc.observeRow(observationId, resultJson, eventLocatorMap, trackOcr);
                    if (resultJson != null) {
                        latestByStream.merge(
                                dataStreamId,
                                new StreamLatestCandidate(
                                        dataStreamId,
                                        observationId,
                                        foiId,
                                        phenomenonTime,
                                        resultTime,
                                        resultJson),
                                ArchiveStreamStatsAccumulator::pickNewerLatest);
                    }

                    if (activationRows != null) {
                        activationRows.add(
                                observationId, dataStreamId, foiId, phenomenonTime, resultTime,
                                resultJson, rowDigest);
                    }

                    count++;
                    minimumId = Math.min(minimumId, observationId);
                    maximumId = Math.max(maximumId, observationId);
                }
            }
        }
        if (count != generation.rowCount() || minimumId != generation.minimumId() ||
                maximumId != generation.maximumId())
            throw new IllegalStateException("Archive activation ledger count/range does not match its generation");
        Map<Long, StreamSummaryCounters> summaries = new HashMap<>(accumulators.size() * 2);
        for (Map.Entry<Long, ArchiveStreamStatsAccumulator> entry : accumulators.entrySet()) {
            summaries.put(entry.getKey(), entry.getValue().finish());
        }
        List<EventLocatorCandidate> locators = eventLocatorMap.entrySet().stream()
                .map(e -> new EventLocatorCandidate(e.getKey(), e.getValue()))
                .toList();
        return new StagedExportSummary(
                minResultTime,
                maxResultTime,
                summaries,
                new ArrayList<>(latestByStream.values()),
                locators,
                activationRows);
    }

    private static void setNullableDouble(PreparedStatement stmt, int idx, Double value) throws SQLException {
        if (value == null || !Double.isFinite(value))
            stmt.setNull(idx, Types.DOUBLE);
        else
            stmt.setDouble(idx, value);
    }

    /**
     * Inserts {@code oscar_archive_schema} rows for a newly activated generation
     * directly from streaming export accumulators with compact sparse-zero
     * {@code summary_version = 2} counters, OCR Bloom sketches, and optional
     * WGS-84 spatial bounds — creating zero MVCC dead tuples and zero
     * PostgreSQL temporary-table scans or sorts.
     */
    private void insertGenerationSchemasWithSummariesAndLatest(
            Connection connection,
            ArchiveGeneration generation,
            List<SchemaSnapshot> schemas,
            StagedExportSummary staged) throws SQLException {
        boolean isRawTelemetry = TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(generation.profile());
        try (PreparedStatement blobStatement = connection.prepareStatement(
                "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) " +
                        "VALUES (?, ?::jsonb) ON CONFLICT (schema_sha256) DO NOTHING");
             PreparedStatement schemaStmt = connection.prepareStatement(
                "INSERT INTO oscar_archive_schema(" +
                        "generation_id, datastream_id, schema_sha256, summary_populated, summary_version, row_count, " +
                        "gamma_alarm_count, neutron_alarm_count, gamma_neutron_alarm_count, non_alarm_occupancy_count, " +
                        "gamma_true_count, neutron_true_count, any_alarm_count, " +
                        "unadjudicated_alarm_count, adjudicated_alarm_count, " +
                        "unadjudicated_gamma_alarm_count, unadjudicated_neutron_alarm_count, unadjudicated_gamma_neutron_alarm_count, " +
                        "adjudicated_gamma_alarm_count, adjudicated_neutron_alarm_count, adjudicated_gamma_neutron_alarm_count, " +
                        "gamma_high_fault_count, gamma_low_fault_count, neutron_fault_count, neutron_high_fault_count, extended_occupancy_fault_count, " +
                        "tamper_true_count, rs350_gamma_alarm_count, rs350_neutron_alarm_count, " +
                        "alarm_category_gamma_count, alarm_category_neutron_count, " +
                        "ocr_bloom, ocr_min_norm, ocr_max_norm, min_lat, max_lat, min_lon, max_lon) " +
                        "VALUES (?, ?, ?, true, " + SCHEMA_SUMMARY_VERSION_COMPACT + "::smallint, " +
                        "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            Set<String> insertedBlobs = new HashSet<>();
            Map<Long, String> schemaHashByDs = new HashMap<>(schemas.size() * 2);
            List<Long> allStreamIds = new ArrayList<>(schemas.size());
            int schemaRowsQueued = 0;
            for (SchemaSnapshot schema : schemas) {
                allStreamIds.add(schema.dataStreamId());
                String schemaHash = sha256Hex(schema.json());
                schemaHashByDs.put(schema.dataStreamId(), schemaHash);
                if (insertedBlobs.add(schemaHash)) {
                    blobStatement.setString(1, schemaHash);
                    blobStatement.setString(2, schema.json());
                    blobStatement.addBatch();
                }
                StreamSummaryCounters stats = staged.streamSummaries().get(schema.dataStreamId());
                // For write-once RAW_TELEMETRY generations, omit all-zero non-spatial stream rows
                // from oscar_archive_schema (their datastream membership + schema_sha256 map are
                // deduplicated in oscar_archive_stream_set via the 4-byte telemetry_stream_set_id FK
                // and oscar_archive_stream_catalog, with generation-<uuid>.schemas.json.gz on disk
                // as an immutable recovery sidecar). Any stream carrying a fault/alarm/tamper counter
                // or WGS-84 spatial bounds still gets a sparse row.
                if (isRawTelemetry && (stats == null || !stats.hasSparseCatalogSignal())) {
                    continue;
                }
                bindSchemaSummaryInsert(schemaStmt, generation.id(), schema.dataStreamId(), schemaHash,
                        stats, isRawTelemetry, true);
                schemaStmt.addBatch();
                schemaRowsQueued++;
            }
            blobStatement.executeBatch();
            if (schemaRowsQueued > 0) {
                schemaStmt.executeBatch();
            }
            boolean isTelemetryProfile = isRawTelemetry
                    || TieredArchiveConfig.PROFILE_DAILY_TELEMETRY.equals(generation.profile());
            upsertArchiveStreamCatalog(
                    connection, allStreamIds, generation.start(), generation.end(), isTelemetryProfile);
            upsertStreamingLocatorsAndLatest(connection, generation, schemaHashByDs,
                    staged.latestByStream(), staged.eventLocators());
        }
    }

    private Integer resolveOrCreateStreamSetId(
            Connection connection,
            List<SchemaSnapshot> schemas) throws SQLException {
        if (schemas == null || schemas.isEmpty())
            return null;
        java.util.TreeMap<Long, String> sorted = new java.util.TreeMap<>();
        for (SchemaSnapshot schema : schemas) {
            if (schema == null || schema.json() == null)
                continue;
            sorted.putIfAbsent(schema.dataStreamId(), sha256Hex(schema.json()));
        }
        if (sorted.isEmpty())
            return null;
        Long[] dsIds = new Long[sorted.size()];
        String[] schemaShas = new String[sorted.size()];
        StringBuilder canonical = new StringBuilder(sorted.size() * 76);
        int idx = 0;
        for (Map.Entry<Long, String> entry : sorted.entrySet()) {
            dsIds[idx] = entry.getKey();
            schemaShas[idx] = entry.getValue();
            canonical.append(entry.getKey()).append(':').append(entry.getValue()).append('\n');
            idx++;
        }
        String setHash = sha256Hex(canonical.toString());
        try (PreparedStatement lookup = connection.prepareStatement(
                "SELECT id FROM oscar_archive_stream_set WHERE stream_set_sha256 = ?")) {
            lookup.setString(1, setHash);
            try (ResultSet rs = lookup.executeQuery()) {
                if (rs.next())
                    return rs.getInt(1);
            }
        }
        java.sql.Array dsArr = connection.createArrayOf("bigint", dsIds);
        java.sql.Array shaArr = connection.createArrayOf("text", schemaShas);
        try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO oscar_archive_stream_set(stream_set_sha256, datastream_ids, schema_sha256s) " +
                        "VALUES (?, ?::bigint[], ?::text[]) " +
                        "ON CONFLICT (stream_set_sha256) DO NOTHING RETURNING id")) {
            insert.setString(1, setHash);
            insert.setArray(2, dsArr);
            insert.setArray(3, shaArr);
            try (ResultSet rs = insert.executeQuery()) {
                if (rs.next())
                    return rs.getInt(1);
            }
        } finally {
            freeQuietly(dsArr);
            freeQuietly(shaArr);
        }
        try (PreparedStatement lookup = connection.prepareStatement(
                "SELECT id FROM oscar_archive_stream_set WHERE stream_set_sha256 = ?")) {
            lookup.setString(1, setHash);
            try (ResultSet rs = lookup.executeQuery()) {
                if (rs.next())
                    return rs.getInt(1);
            }
        }
        throw new IllegalStateException("Cannot resolve oscar_archive_stream_set id for hash " + setHash);
    }

    private void upsertArchiveStreamCatalog(
            Connection connection,
            Collection<Long> dataStreamIds,
            Instant windowStart,
            Instant windowEnd,
            boolean isTelemetryProfile) throws SQLException {
        if (dataStreamIds == null || dataStreamIds.isEmpty())
            return;
        Long[] distinctIds = dataStreamIds.stream().distinct().sorted().toArray(Long[]::new);
        java.sql.Array dsArray = connection.createArrayOf("bigint", distinctIds);
        try (PreparedStatement stmt = connection.prepareStatement(
                "INSERT INTO oscar_archive_stream_catalog(" +
                        "store_key, id_scope, datastream_id, min_window_start, max_window_end, has_telemetry_profile) " +
                        "SELECT ?, ?, u.ds_id, ?, ?, ? FROM unnest(?::bigint[]) AS u(ds_id) " +
                        "ON CONFLICT (store_key, id_scope, datastream_id) DO UPDATE SET " +
                        "min_window_start = LEAST(oscar_archive_stream_catalog.min_window_start, EXCLUDED.min_window_start), " +
                        "max_window_end = GREATEST(oscar_archive_stream_catalog.max_window_end, EXCLUDED.max_window_end), " +
                        "has_telemetry_profile = oscar_archive_stream_catalog.has_telemetry_profile OR EXCLUDED.has_telemetry_profile")) {
            stmt.setString(1, storeKey);
            stmt.setInt(2, idScope);
            UtcJdbcTime.setInstant(stmt, 3, windowStart);
            UtcJdbcTime.setInstant(stmt, 4, windowEnd);
            stmt.setBoolean(5, isTelemetryProfile);
            stmt.setArray(6, dsArray);
            stmt.executeUpdate();
        } finally {
            freeQuietly(dsArray);
        }
    }

    private static void bindSchemaSummaryInsert(
            PreparedStatement schemaStmt,
            UUID generationId,
            long dataStreamId,
            String schemaHash,
            StreamSummaryCounters stats,
            boolean omitOcrBloom,
            boolean useEmptyOcrSentinel) throws SQLException {
        int p = 1;
        schemaStmt.setObject(p++, generationId);
        schemaStmt.setLong(p++, dataStreamId);
        schemaStmt.setString(p++, schemaHash);
        schemaStmt.setLong(p++, stats != null ? stats.rowCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.gammaAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.neutronAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.gammaNeutronAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.nonAlarmOccupancyCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.gammaTrueCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.neutronTrueCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.anyAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.unadjudicatedAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.adjudicatedAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.unadjudicatedGammaAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.unadjudicatedNeutronAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.unadjudicatedGammaNeutronAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.adjudicatedGammaAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.adjudicatedNeutronAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.adjudicatedGammaNeutronAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.gammaHighFaultCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.gammaLowFaultCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.neutronFaultCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.neutronHighFaultCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.extendedOccupancyFaultCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.tamperTrueCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.rs350GammaAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.rs350NeutronAlarmCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.alarmCategoryGammaCount() : 0L);
        setNullablePositiveLong(schemaStmt, p++, stats != null ? stats.alarmCategoryNeutronCount() : 0L);
        OcrBloomFilter.Snapshot ocr = (!omitOcrBloom && stats != null) ? stats.ocrSnapshot() : null;
        if (ocr != null) {
            schemaStmt.setBytes(p++, ocr.bloomBytes());
            if (ocr.minNorm() == null)
                schemaStmt.setNull(p++, Types.VARCHAR);
            else
                schemaStmt.setString(p++, ocr.minNorm());
            if (ocr.maxNorm() == null)
                schemaStmt.setNull(p++, Types.VARCHAR);
            else
                schemaStmt.setString(p++, ocr.maxNorm());
        } else {
            if (useEmptyOcrSentinel && !omitOcrBloom)
                schemaStmt.setBytes(p++, OcrBloomFilter.EMPTY_INDEXED_SENTINEL);
            else
                schemaStmt.setNull(p++, Types.BINARY);
            schemaStmt.setNull(p++, Types.VARCHAR);
            schemaStmt.setNull(p++, Types.VARCHAR);
        }
        SpatialEnvelopeExtractor.SpatialBounds bounds = stats != null ? stats.spatialBounds() : null;
        setNullableDouble(schemaStmt, p++, bounds != null ? bounds.minLat() : null);
        setNullableDouble(schemaStmt, p++, bounds != null ? bounds.maxLat() : null);
        setNullableDouble(schemaStmt, p++, bounds != null ? bounds.minLon() : null);
        setNullableDouble(schemaStmt, p, bounds != null ? bounds.maxLon() : null);
    }

    private void populateGenerationSummariesAndLatest(
            Connection connection,
            ArchiveGeneration generation,
            StagedExportSummary staged) throws SQLException {
        boolean isRawTelemetry = TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(generation.profile());
        Map<Long, String> schemaHashByDs = new HashMap<>();
        Map<String, String> missingBlobs = new HashMap<>();
        try (PreparedStatement loadSchemas = connection.prepareStatement(
                "SELECT s.datastream_id, s.schema_sha256, s.schema_json::text " +
                        "FROM oscar_archive_schema s " +
                        "WHERE s.generation_id = ?")) {
            loadSchemas.setObject(1, generation.id());
            try (ResultSet rs = loadSchemas.executeQuery()) {
                while (rs.next()) {
                    long dsId = rs.getLong(1);
                    String sha = rs.getString(2);
                    if (sha != null && !sha.isBlank()) {
                        schemaHashByDs.put(dsId, sha);
                    } else {
                        String json = rs.getString(3);
                        if (json != null && !json.isBlank()) {
                            String computedSha = sha256Hex(json);
                            schemaHashByDs.put(dsId, computedSha);
                            missingBlobs.putIfAbsent(computedSha, json);
                        }
                    }
                }
            }
        }
        if (!missingBlobs.isEmpty()) {
            try (PreparedStatement blobStmt = connection.prepareStatement(
                    "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) " +
                            "VALUES (?, ?::jsonb) ON CONFLICT (schema_sha256) DO NOTHING")) {
                for (Map.Entry<String, String> entry : missingBlobs.entrySet()) {
                    blobStmt.setString(1, entry.getKey());
                    blobStmt.setString(2, entry.getValue());
                    blobStmt.addBatch();
                }
                blobStmt.executeBatch();
            }
        }
        String updateSummarySql = "UPDATE oscar_archive_schema SET " +
                "summary_populated = true, " +
                "summary_version = " + SCHEMA_SUMMARY_VERSION_COMPACT + "::smallint, " +
                "row_count = ?, " +
                "gamma_alarm_count = ?, neutron_alarm_count = ?, gamma_neutron_alarm_count = ?, non_alarm_occupancy_count = ?, " +
                "gamma_true_count = ?, neutron_true_count = ?, any_alarm_count = ?, " +
                "unadjudicated_alarm_count = ?, adjudicated_alarm_count = ?, " +
                "unadjudicated_gamma_alarm_count = ?, unadjudicated_neutron_alarm_count = ?, unadjudicated_gamma_neutron_alarm_count = ?, " +
                "adjudicated_gamma_alarm_count = ?, adjudicated_neutron_alarm_count = ?, adjudicated_gamma_neutron_alarm_count = ?, " +
                "gamma_high_fault_count = ?, gamma_low_fault_count = ?, neutron_fault_count = ?, neutron_high_fault_count = ?, extended_occupancy_fault_count = ?, " +
                "tamper_true_count = ?, rs350_gamma_alarm_count = ?, rs350_neutron_alarm_count = ?, " +
                "alarm_category_gamma_count = ?, alarm_category_neutron_count = ?, " +
                "ocr_bloom = ?, ocr_min_norm = ?, ocr_max_norm = ?, " +
                "min_lat = ?, max_lat = ?, min_lon = ?, max_lon = ? " +
                "WHERE generation_id = ? AND datastream_id = ?";
        try (PreparedStatement updateStmt = connection.prepareStatement(updateSummarySql)) {
            for (Map.Entry<Long, StreamSummaryCounters> entry : staged.streamSummaries().entrySet()) {
                StreamSummaryCounters stats = entry.getValue();
                int p = 1;
                updateStmt.setLong(p++, stats.rowCount());
                setNullablePositiveLong(updateStmt, p++, stats.gammaAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.neutronAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.gammaNeutronAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.nonAlarmOccupancyCount());
                setNullablePositiveLong(updateStmt, p++, stats.gammaTrueCount());
                setNullablePositiveLong(updateStmt, p++, stats.neutronTrueCount());
                setNullablePositiveLong(updateStmt, p++, stats.anyAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.adjudicatedAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedGammaAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedNeutronAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedGammaNeutronAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.adjudicatedGammaAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.adjudicatedNeutronAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.adjudicatedGammaNeutronAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.gammaHighFaultCount());
                setNullablePositiveLong(updateStmt, p++, stats.gammaLowFaultCount());
                setNullablePositiveLong(updateStmt, p++, stats.neutronFaultCount());
                setNullablePositiveLong(updateStmt, p++, stats.neutronHighFaultCount());
                setNullablePositiveLong(updateStmt, p++, stats.extendedOccupancyFaultCount());
                setNullablePositiveLong(updateStmt, p++, stats.tamperTrueCount());
                setNullablePositiveLong(updateStmt, p++, stats.rs350GammaAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.rs350NeutronAlarmCount());
                setNullablePositiveLong(updateStmt, p++, stats.alarmCategoryGammaCount());
                setNullablePositiveLong(updateStmt, p++, stats.alarmCategoryNeutronCount());
                OcrBloomFilter.Snapshot ocr = !isRawTelemetry ? stats.ocrSnapshot() : null;
                if (ocr != null) {
                    updateStmt.setBytes(p++, ocr.bloomBytes());
                    if (ocr.minNorm() == null) updateStmt.setNull(p++, Types.VARCHAR); else updateStmt.setString(p++, ocr.minNorm());
                    if (ocr.maxNorm() == null) updateStmt.setNull(p++, Types.VARCHAR); else updateStmt.setString(p++, ocr.maxNorm());
                } else {
                    if (!isRawTelemetry)
                        updateStmt.setBytes(p++, OcrBloomFilter.EMPTY_INDEXED_SENTINEL);
                    else
                        updateStmt.setNull(p++, Types.BINARY);
                    updateStmt.setNull(p++, Types.VARCHAR);
                    updateStmt.setNull(p++, Types.VARCHAR);
                }
                SpatialEnvelopeExtractor.SpatialBounds bounds = stats.spatialBounds();
                setNullableDouble(updateStmt, p++, bounds != null ? bounds.minLat() : null);
                setNullableDouble(updateStmt, p++, bounds != null ? bounds.maxLat() : null);
                setNullableDouble(updateStmt, p++, bounds != null ? bounds.minLon() : null);
                setNullableDouble(updateStmt, p++, bounds != null ? bounds.maxLon() : null);
                updateStmt.setObject(p++, generation.id());
                updateStmt.setLong(p, entry.getKey());
                updateStmt.addBatch();
            }
            updateStmt.executeBatch();
        }
        upsertStreamingLocatorsAndLatest(connection, generation, schemaHashByDs,
                staged.latestByStream(), staged.eventLocators());
    }

    private void upsertStreamingLocatorsAndLatest(
            Connection connection,
            ArchiveGeneration generation,
            Map<Long, String> schemaHashByDs,
            List<StreamLatestCandidate> latestCandidates,
            List<EventLocatorCandidate> eventLocators) throws SQLException {
        if (eventLocators != null && !eventLocators.isEmpty()) {
            try (PreparedStatement locStmt = connection.prepareStatement(
                    "INSERT INTO oscar_event_locator(" +
                            "store_key, id_scope, public_id, observation_id, generation_id, state, updated_at) " +
                            "VALUES (?, ?, ?, ?, ?, 'ACTIVE', now()) " +
                            "ON CONFLICT (store_key, id_scope, public_id) DO UPDATE SET " +
                            "observation_id = EXCLUDED.observation_id, " +
                            "generation_id = EXCLUDED.generation_id, " +
                            "state = 'ACTIVE', " +
                            "updated_at = now() " +
                            "WHERE EXCLUDED.observation_id >= oscar_event_locator.observation_id")) {
                for (EventLocatorCandidate loc : eventLocators) {
                    locStmt.setString(1, storeKey);
                    locStmt.setInt(2, idScope);
                    locStmt.setString(3, loc.eventId());
                    locStmt.setLong(4, loc.observationId());
                    locStmt.setObject(5, generation.id());
                    locStmt.addBatch();
                }
                locStmt.executeBatch();
            }
        }
        if (latestCandidates != null && !latestCandidates.isEmpty()) {
            try (PreparedStatement latStmt = connection.prepareStatement(
                    "INSERT INTO oscar_obs_latest(" +
                            "store_key, id_scope, datastream_id, generation_id, observation_id, " +
                            "foi_id, phenomenon_time, result_time, result_json, schema_json, schema_sha256, profile, " +
                            "latest_lat, latest_lon, latest_alt, updated_at) " +
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, NULL, ?, ?, ?, ?, ?, now()) " +
                            "ON CONFLICT (store_key, id_scope, datastream_id) DO UPDATE SET " +
                            "generation_id = EXCLUDED.generation_id, " +
                            "observation_id = EXCLUDED.observation_id, " +
                            "foi_id = EXCLUDED.foi_id, " +
                            "phenomenon_time = EXCLUDED.phenomenon_time, " +
                            "result_time = EXCLUDED.result_time, " +
                            "result_json = EXCLUDED.result_json, " +
                            "schema_json = NULL, " +
                            "schema_sha256 = EXCLUDED.schema_sha256, " +
                            "profile = EXCLUDED.profile, " +
                            "latest_lat = EXCLUDED.latest_lat, " +
                            "latest_lon = EXCLUDED.latest_lon, " +
                            "latest_alt = EXCLUDED.latest_alt, " +
                            "updated_at = now() " +
                            "WHERE NOT (oscar_obs_latest.observation_id = EXCLUDED.observation_id " +
                            "AND EXISTS (SELECT 1 FROM oscar_obs_overlay ov " +
                            "  WHERE ov.store_key = oscar_obs_latest.store_key " +
                            "    AND ov.id_scope = oscar_obs_latest.id_scope " +
                            "    AND ov.observation_id = oscar_obs_latest.observation_id)) " +
                            "AND (oscar_obs_latest.phenomenon_time IS NULL " +
                            "OR (EXCLUDED.phenomenon_time IS NOT NULL AND (" +
                            "EXCLUDED.phenomenon_time > oscar_obs_latest.phenomenon_time " +
                            "OR (EXCLUDED.phenomenon_time = oscar_obs_latest.phenomenon_time " +
                            "AND EXCLUDED.observation_id >= oscar_obs_latest.observation_id))))")) {
                for (StreamLatestCandidate lat : latestCandidates) {
                    String schemaHash = schemaHashByDs.get(lat.dataStreamId());
                    if (schemaHash == null)
                        continue;
                    SpatialEnvelopeExtractor.SpatialPoint point = SpatialEnvelopeExtractor.extractPoint(lat.resultJson());
                    latStmt.setString(1, storeKey);
                    latStmt.setInt(2, idScope);
                    latStmt.setLong(3, lat.dataStreamId());
                    latStmt.setObject(4, generation.id());
                    latStmt.setLong(5, lat.observationId());
                    if (lat.foiId() == null) latStmt.setNull(6, Types.BIGINT); else latStmt.setLong(6, lat.foiId());
                    if (lat.phenomenonTime() == null) latStmt.setNull(7, Types.TIMESTAMP_WITH_TIMEZONE); else UtcJdbcTime.setInstant(latStmt, 7, lat.phenomenonTime());
                    if (lat.resultTime() == null) latStmt.setNull(8, Types.TIMESTAMP_WITH_TIMEZONE); else UtcJdbcTime.setInstant(latStmt, 8, lat.resultTime());
                    latStmt.setString(9, lat.resultJson());
                    latStmt.setString(10, schemaHash);
                    latStmt.setString(11, generation.profile());
                    setNullableDouble(latStmt, 12, point != null ? point.lat() : null);
                    setNullableDouble(latStmt, 13, point != null ? point.lon() : null);
                    setNullableDouble(latStmt, 14, point != null ? point.alt() : null);
                    latStmt.addBatch();
                }
                latStmt.executeBatch();
            }
        }
    }

    public void failJob(UUID jobId, Throwable error) {
        String message = error == null ? "unknown failure" : String.valueOf(error.getMessage());
        if (message.length() > 4000)
            message = message.substring(0, 4000);
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "UPDATE oscar_archive_job SET state='FAILED', error=?, updated_at=now() " +
                        "WHERE id=? AND store_key=? AND id_scope=?")) {
            statement.setString(1, message);
            statement.setObject(2, jobId);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot record archive failure", e);
        }
    }

    /**
     * Completes a reclaimed job that no longer owns any eligible source rows.
     * This is an audited no-op, not an export failure: concurrent removal or
     * an overlapping recovery may legitimately make an old retry window empty.
     */
    public void supersedeEmptyJob(UUID jobId, String detail) {
        String message = detail == null ? "No eligible source rows remain" : detail;
        if (message.length() > 4000)
            message = message.substring(0, 4000);
        String sql = "UPDATE oscar_archive_job job SET state='SUPERSEDED', error=?, updated_at=now() " +
                "WHERE job.id=? AND job.store_key=? AND job.id_scope=? AND job.state='EXPORTING' " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_archive_generation generation WHERE generation.job_id=job.id)";
        try (Connection connection = connections.open(); PreparedStatement statement =
                connection.prepareStatement(sql)) {
            statement.setString(1, message);
            statement.setObject(2, jobId);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            if (statement.executeUpdate() != 1)
                throw new IllegalStateException("Empty archive job was not eligible for supersession");
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot supersede empty archive job", e);
        }
    }

    /** True only after activation has committed the generation catalog row. */
    public boolean isGenerationRegistered(UUID generationId) {
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "SELECT 1 FROM oscar_archive_generation WHERE id=? AND store_key=? AND id_scope=?")) {
            statement.setObject(1, generationId);
            statement.setString(2, storeKey);
            statement.setInt(3, idScope);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archive generation registration", e);
        }
    }

    static boolean shouldRetryJob(String state, boolean stale) {
        return "FAILED".equals(state) || ("EXPORTING".equals(state) && stale);
    }

    static int nextRevision(int previousRevision) {
        return Math.incrementExact(previousRevision);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId) {
        return candidates(start, end, observationId, null, null, null);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams) {
        return candidates(start, end, observationId, minObservationId, maxObservationId, dataStreams, null, null);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime) {
        return candidates(start, end, observationId, minObservationId, maxObservationId, dataStreams, minResultTime, null);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime,
                                              Instant maxResultTime) {
        return candidates(start, end, observationId, minObservationId, maxObservationId,
                dataStreams, minResultTime, maxResultTime, null);
    }

    public List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime,
                                              Instant maxResultTime, Set<String> allowedProfiles) {
        if ((dataStreams != null && dataStreams.isEmpty()) ||
                (allowedProfiles != null && allowedProfiles.isEmpty()))
            return List.of();
        try (Connection connection = connections.open()) {
            return candidates(connection, start, end, observationId,
                    minObservationId, maxObservationId, dataStreams, minResultTime, maxResultTime,
                    allowedProfiles);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot plan archive query", e);
        }
    }

    /**
     * Connection-scoped candidate lookup for callers already holding archive
     * mutation locks.  Reusing that transaction avoids nested pool borrows and
     * the resulting pool-exhaustion deadlock under concurrent cold mutations.
     */
    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId)
            throws SQLException {
        return candidates(connection, start, end, observationId, null, null, null, null, null, null);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams)
            throws SQLException {
        return candidates(connection, start, end, observationId,
                minObservationId, maxObservationId, dataStreams, null, null, null);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime)
            throws SQLException {
        return candidates(connection, start, end, observationId,
                minObservationId, maxObservationId, dataStreams, minResultTime, null, null);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime,
                                               Instant maxResultTime)
            throws SQLException {
        return candidates(connection, start, end, observationId,
                minObservationId, maxObservationId, dataStreams, minResultTime, maxResultTime, null);
    }

    public List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime,
                                               Instant maxResultTime, Set<String> allowedProfiles)
            throws SQLException {
        if ((dataStreams != null && dataStreams.isEmpty()) ||
                (allowedProfiles != null && allowedProfiles.isEmpty()))
            return List.of();
        boolean filterIdRange = observationId == null &&
                minObservationId != null && maxObservationId != null;
        boolean filterDataStreams = dataStreams != null;
        boolean filterProfiles = allowedProfiles != null;
        String sql = (observationId != null ? "SELECT DISTINCT " : "SELECT ") +
                "g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g ";
        if (observationId != null)
            sql += "JOIN oscar_archive_id_block b ON b.generation_id=g.id ";
        sql += "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') ";
        if (filterProfiles)
            sql += "AND g.profile=ANY (?::text[]) ";
        sql += "AND g.window_start < ? AND g.window_end > ? ";
        if (minResultTime != null)
            sql += "AND (g.max_result_time IS NULL OR g.max_result_time >= ?) ";
        if (maxResultTime != null)
            sql += "AND (g.min_result_time IS NULL OR g.min_result_time <= ?) ";
        if (observationId != null)
            sql += "AND ? BETWEEN b.min_id AND b.max_id ";
        if (filterIdRange)
            sql += "AND g.max_id >= ? AND g.min_id <= ? ";
        if (filterDataStreams)
            sql += "AND ((g.telemetry_stream_set_id IS NOT NULL AND g.telemetry_stream_set_id = ANY (" +
                    "ARRAY(SELECT ss.id FROM oscar_archive_stream_set ss WHERE ss.datastream_ids && ?::bigint[]))) " +
                    "OR (g.telemetry_stream_set_id IS NULL AND EXISTS (SELECT 1 FROM oscar_archive_schema s " +
                    "WHERE s.generation_id=g.id AND s.datastream_id=ANY (?::bigint[])))) ";
        sql += "ORDER BY g.window_start, g.id";

        List<ArchiveGeneration> generations = new ArrayList<>();
        java.sql.Array profileArray = filterProfiles
                ? connection.createArrayOf("text", allowedProfiles.toArray(String[]::new))
                : null;
        java.sql.Array streamArray = filterDataStreams
                ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                : null;
        try {
            if (streamArray != null && minResultTime == null && maxResultTime == null) {
                if (!hasAnyArchivedStream(connection, streamArray))
                    return generations;
            }
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int parameter = 1;
                statement.setString(parameter++, storeKey);
                statement.setInt(parameter++, idScope);
                if (profileArray != null)
                    statement.setArray(parameter++, profileArray);
                UtcJdbcTime.setInstant(statement, parameter++, end);
                UtcJdbcTime.setInstant(statement, parameter++, start);
                if (minResultTime != null)
                    UtcJdbcTime.setInstant(statement, parameter++, minResultTime);
                if (maxResultTime != null)
                    UtcJdbcTime.setInstant(statement, parameter++, maxResultTime);
                if (observationId != null)
                    statement.setLong(parameter++, observationId);
                if (filterIdRange) {
                    statement.setLong(parameter++, minObservationId);
                    statement.setLong(parameter++, maxObservationId);
                }
                if (streamArray != null) {
                    statement.setArray(parameter++, streamArray);
                    statement.setArray(parameter, streamArray);
                }
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        generations.add(readGeneration(result));
                    }
                }
            }
        } finally {
            if (profileArray != null)
                profileArray.free();
            if (streamArray != null)
                streamArray.free();
        }
        return generations;
    }

    /**
     * Resolves every active/sealed archive generation whose ID block covers at
     * least one requested observation ID in a single PostgreSQL round trip.
     */
    public List<ArchiveGeneration> candidatesForObservationIds(Collection<Long> observationIds) {
        return candidatesForObservationIds(observationIds, null, null, null, null, null);
    }

    public List<ArchiveGeneration> candidatesForObservationIds(
            Collection<Long> observationIds,
            Instant start,
            Instant end,
            Set<Long> dataStreams,
            Instant minResultTime,
            Instant maxResultTime) {
        if (observationIds == null || observationIds.isEmpty())
            return List.of();
        if (dataStreams != null && dataStreams.isEmpty())
            return List.of();
        if (start != null && end != null && !start.isBefore(end))
            return List.of();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            return candidatesForObservationIds(
                    connection, observationIds, start, end, dataStreams, minResultTime, maxResultTime);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot plan archive point-ID query", e);
        }
    }

    public List<ArchiveGeneration> candidatesForObservationIds(
            Connection connection, Collection<Long> observationIds) throws SQLException {
        return candidatesForObservationIds(connection, observationIds, null, null, null, null, null);
    }

    public List<ArchiveGeneration> candidatesForObservationIds(
            Connection connection,
            Collection<Long> observationIds,
            Instant start,
            Instant end,
            Set<Long> dataStreams,
            Instant minResultTime,
            Instant maxResultTime) throws SQLException {
        if (observationIds == null || observationIds.isEmpty())
            return List.of();
        if (dataStreams != null && dataStreams.isEmpty())
            return List.of();
        if (start != null && end != null && !start.isBefore(end))
            return List.of();
        boolean filterWindow = start != null && end != null;
        boolean filterDataStreams = dataStreams != null;
        StringBuilder sql = new StringBuilder(
                "WITH requested(id) AS (SELECT DISTINCT unnest(?::bigint[])) " +
                "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g " +
                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                "AND EXISTS (SELECT 1 FROM requested r JOIN oscar_archive_id_block b " +
                "ON r.id BETWEEN b.min_id AND b.max_id WHERE b.generation_id=g.id)");
        if (filterWindow)
            sql.append(" AND g.window_start < ? AND g.window_end > ?");
        if (minResultTime != null)
            sql.append(" AND (g.max_result_time IS NULL OR g.max_result_time >= ?)");
        if (maxResultTime != null)
            sql.append(" AND (g.min_result_time IS NULL OR g.min_result_time <= ?)");
        if (filterDataStreams)
            sql.append(" AND ((g.telemetry_stream_set_id IS NOT NULL AND g.telemetry_stream_set_id = ANY (" +
                    "ARRAY(SELECT ss.id FROM oscar_archive_stream_set ss WHERE ss.datastream_ids && ?::bigint[]))) " +
                    "OR (g.telemetry_stream_set_id IS NULL AND EXISTS (SELECT 1 FROM oscar_archive_schema s " +
                    "WHERE s.generation_id=g.id AND s.datastream_id=ANY (?::bigint[]))))");
        sql.append(" ORDER BY g.window_start, g.id");

        List<ArchiveGeneration> generations = new ArrayList<>();
        java.sql.Array ids = connection.createArrayOf("bigint", observationIds.toArray(Long[]::new));
        java.sql.Array streamArray = filterDataStreams
                ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                : null;
        try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            int p = 1;
            statement.setArray(p++, ids);
            statement.setString(p++, storeKey);
            statement.setInt(p++, idScope);
            if (filterWindow) {
                UtcJdbcTime.setInstant(statement, p++, end);
                UtcJdbcTime.setInstant(statement, p++, start);
            }
            if (minResultTime != null)
                UtcJdbcTime.setInstant(statement, p++, minResultTime);
            if (maxResultTime != null)
                UtcJdbcTime.setInstant(statement, p++, maxResultTime);
            if (streamArray != null) {
                statement.setArray(p++, streamArray);
                statement.setArray(p, streamArray);
            }
            try (ResultSet result = statement.executeQuery()) {
                while (result.next())
                    generations.add(readGeneration(result));
            }
        } finally {
            ids.free();
            if (streamArray != null)
                streamArray.free();
        }
        return generations;
    }

    public boolean isGenerationQueryVisible(UUID generationId) {
        if (generationId == null)
            return false;
        try (Connection connection = connections.open();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT 1 FROM oscar_archive_generation " +
                             "WHERE id=? AND store_key=? AND id_scope=? AND state IN ('ACTIVE','SEALED')")) {
            connection.setReadOnly(true);
            statement.setObject(1, generationId);
            statement.setString(2, storeKey);
            statement.setInt(3, idScope);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archive generation visibility", e);
        }
    }

    public Set<UUID> activeOrSealedGenerationIds(Connection connection, Collection<UUID> generationIds)
            throws SQLException {
        if (generationIds == null || generationIds.isEmpty())
            return Set.of();
        Set<UUID> visible = new HashSet<>();
        java.sql.Array genArray = connection.createArrayOf("uuid", generationIds.toArray(UUID[]::new));
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT id FROM oscar_archive_generation " +
                        "WHERE store_key=? AND id_scope=? AND state IN ('ACTIVE','SEALED') " +
                        "AND id=ANY (?::uuid[])")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setArray(3, genArray);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next())
                    visible.add(result.getObject(1, UUID.class));
            }
        } finally {
            genArray.free();
        }
        return visible;
    }

    /**
     * Pushes {@code resultTime} lower-bound / {@code resultTime=latest} high-water
     * filtering into PostgreSQL so multi-year archives do not materialize tens of
     * thousands of historical generations whose {@code max_result_time} is older
     * than the requested lower bound or hot tier.
     */
    public List<ArchiveGeneration> candidatesPotentiallyNewerThanResultTime(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime) {
        return candidates(start, end, null, null, null, dataStreams, minResultTime, null, null);
    }

    public List<ArchiveGeneration> candidatesPotentiallyNewerThanResultTime(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Set<String> allowedProfiles) {
        return candidates(start, end, null, null, null, dataStreams, minResultTime, null, allowedProfiles);
    }

    /**
     * Backfills {@code max_result_time} on a pre-upgrade generation row once its
     * Parquet metadata has been inspected so future queries filter it in SQL.
     */
    public void backfillMaxResultTime(UUID generationId, Instant maxResultTime) {
        if (generationId == null || maxResultTime == null)
            return;
        try (Connection connection = connections.open();
             PreparedStatement statement = connection.prepareStatement(
                     "UPDATE oscar_archive_generation SET max_result_time=?, " +
                             "min_result_time=COALESCE(min_result_time, LEAST(window_start, ?)) " +
                             "WHERE id=? AND store_key=? AND id_scope=? AND max_result_time IS NULL")) {
            UtcJdbcTime.setInstant(statement, 1, maxResultTime);
            UtcJdbcTime.setInstant(statement, 2, maxResultTime);
            statement.setObject(3, generationId);
            statement.setString(4, storeKey);
            statement.setInt(5, idScope);
            statement.executeUpdate();
        } catch (SQLException ignored) {
            // Best-effort metadata cache persistence; in-memory SHA-256 cache remains authoritative.
        }
    }

    public record InitialCandidateBatch(List<ArchiveGeneration> generations, boolean complete) {
    }

    /**
     * Fetches a bounded initial window-cluster prefix for {@code LIMIT}-bounded
     * queries so time-unbounded queries over multi-year archives do not load
     * all {@code 87,600+} catalog rows when the first window cluster already
     * satisfies the caller's limit.
     */
    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams,
            boolean descending, int batchLimit) {
        return candidatesInitialClusters(start, end, dataStreams, null, null, descending, batchLimit);
    }

    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            boolean descending, int batchLimit) {
        return candidatesInitialClusters(start, end, dataStreams, minResultTime, null, descending, batchLimit);
    }

    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, int batchLimit) {
        return candidatesInitialClusters(
                start, end, dataStreams, minResultTime, maxResultTime, descending, batchLimit, null);
    }

    public InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, int batchLimit,
            Set<String> allowedProfiles) {
        if (batchLimit < 2)
            throw new IllegalArgumentException("Candidate batch limit must be at least 2");
        if ((dataStreams != null && dataStreams.isEmpty()) ||
                (allowedProfiles != null && allowedProfiles.isEmpty()))
            return new InitialCandidateBatch(List.of(), true);
        boolean filterDataStreams = dataStreams != null;
        boolean filterProfiles = allowedProfiles != null;
        String orderBy = descending
                ? "ORDER BY g.window_end DESC, g.window_start DESC, g.id ASC LIMIT ?"
                : "ORDER BY g.window_start ASC, g.window_end ASC, g.id ASC LIMIT ?";
        String sql = "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g " +
                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') ";
        if (filterProfiles)
            sql += "AND g.profile=ANY (?::text[]) ";
        sql += "AND g.window_start < ? AND g.window_end > ? ";
        if (minResultTime != null)
            sql += "AND (g.max_result_time IS NULL OR g.max_result_time >= ?) ";
        if (maxResultTime != null)
            sql += "AND (g.min_result_time IS NULL OR g.min_result_time <= ?) ";
        if (filterDataStreams)
            sql += "AND ((g.telemetry_stream_set_id IS NOT NULL AND g.telemetry_stream_set_id = ANY (" +
                    "ARRAY(SELECT ss.id FROM oscar_archive_stream_set ss WHERE ss.datastream_ids && ?::bigint[]))) " +
                    "OR (g.telemetry_stream_set_id IS NULL AND EXISTS (SELECT 1 FROM oscar_archive_schema s " +
                    "WHERE s.generation_id=g.id AND s.datastream_id=ANY (?::bigint[])))) ";
        sql += orderBy;

        List<ArchiveGeneration> fetched = new ArrayList<>();
        try (Connection connection = connections.open()) {
            java.sql.Array profileArray = filterProfiles
                    ? connection.createArrayOf("text", allowedProfiles.toArray(String[]::new))
                    : null;
            java.sql.Array streamArray = filterDataStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try {
                if (streamArray != null) {
                    if (!hasAnyArchivedStream(connection, streamArray))
                        return new InitialCandidateBatch(List.of(), true);
                }
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    int parameter = 1;
                    statement.setString(parameter++, storeKey);
                    statement.setInt(parameter++, idScope);
                    if (profileArray != null)
                        statement.setArray(parameter++, profileArray);
                    UtcJdbcTime.setInstant(statement, parameter++, end);
                    UtcJdbcTime.setInstant(statement, parameter++, start);
                    if (minResultTime != null)
                        UtcJdbcTime.setInstant(statement, parameter++, minResultTime);
                    if (maxResultTime != null)
                        UtcJdbcTime.setInstant(statement, parameter++, maxResultTime);
                    if (streamArray != null) {
                        statement.setArray(parameter++, streamArray);
                        statement.setArray(parameter++, streamArray);
                    }
                    statement.setInt(parameter, Math.addExact(batchLimit, 1));
                    try (ResultSet result = statement.executeQuery()) {
                        while (result.next())
                            fetched.add(readGeneration(result));
                    }
                }
            } finally {
                if (profileArray != null)
                    profileArray.free();
                if (streamArray != null)
                    streamArray.free();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot plan bounded archive query", e);
        }

        if (fetched.size() <= batchLimit) {
            fetched.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                    .thenComparing(ArchiveGeneration::id));
            return new InitialCandidateBatch(fetched, true);
        }

        List<ArchiveGeneration> sample = new ArrayList<>(fetched.subList(0, batchLimit));
        sample.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(ArchiveGeneration::id));
        List<List<ArchiveGeneration>> clusters = new ArrayList<>();
        Instant clusterEnd = null;
        for (ArchiveGeneration generation : sample) {
            if (clusters.isEmpty() || !generation.start().isBefore(clusterEnd)) {
                clusters.add(new ArrayList<>());
                clusterEnd = generation.end();
            } else if (generation.end().isAfter(clusterEnd)) {
                clusterEnd = generation.end();
            }
            clusters.get(clusters.size() - 1).add(generation);
        }
        if (clusters.size() < 2) {
            List<ArchiveGeneration> all = candidates(
                    start, end, null, null, null, dataStreams, minResultTime, maxResultTime, allowedProfiles);
            return new InitialCandidateBatch(all, true);
        }
        List<List<ArchiveGeneration>> completeClusters = descending
                ? clusters.subList(1, clusters.size())
                : clusters.subList(0, clusters.size() - 1);
        List<ArchiveGeneration> completePrefix = new ArrayList<>();
        for (List<ArchiveGeneration> cluster : completeClusters)
            completePrefix.addAll(cluster);
        completePrefix.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::id));
        return new InitialCandidateBatch(completePrefix, false);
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

    /**
     * Fetches the next keyset-paginated chunk of candidate archive generations
     * matching the temporal/stream/profile predicates in deterministic index order
     * ({@code window_end DESC, id ASC} for descending reads;
     * {@code window_start ASC, window_end ASC, id ASC} for ascending reads).
     */
    public CandidateChunk candidatesNextChunk(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, Set<String> allowedProfiles,
            CandidateCursor cursor, int chunkSize) {
        if (chunkSize < 1)
            throw new IllegalArgumentException("Candidate chunk size must be at least 1");
        if ((dataStreams != null && dataStreams.isEmpty()) ||
                (allowedProfiles != null && allowedProfiles.isEmpty())) {
            return new CandidateChunk(List.of(), null, null, false);
        }
        boolean filterDataStreams = dataStreams != null;
        boolean filterProfiles = allowedProfiles != null;
        StringBuilder sql = new StringBuilder(
                "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g " +
                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') ");
        if (filterProfiles)
            sql.append("AND g.profile=ANY (?::text[]) ");
        sql.append("AND g.window_start < ? AND g.window_end > ? ");
        if (minResultTime != null)
            sql.append("AND (g.max_result_time IS NULL OR g.max_result_time >= ?) ");
        if (maxResultTime != null)
            sql.append("AND (g.min_result_time IS NULL OR g.min_result_time <= ?) ");
        if (cursor != null) {
            if (descending) {
                sql.append("AND g.window_end <= ? AND (g.window_end < ? OR g.id > ?) ");
            } else {
                sql.append("AND g.window_start >= ? AND (g.window_start > ? OR g.window_end > ? ")
                        .append("OR (g.window_end = ? AND g.id > ?)) ");
            }
        }
        if (filterDataStreams) {
            sql.append("AND ((g.telemetry_stream_set_id IS NOT NULL AND g.telemetry_stream_set_id = ANY (")
                    .append("ARRAY(SELECT ss.id FROM oscar_archive_stream_set ss WHERE ss.datastream_ids && ?::bigint[]))) ")
                    .append("OR (g.telemetry_stream_set_id IS NULL AND EXISTS (SELECT 1 FROM oscar_archive_schema s ")
                    .append("WHERE s.generation_id=g.id AND s.datastream_id=ANY (?::bigint[])))) ");
        }
        sql.append(descending
                ? "ORDER BY g.window_end DESC, g.id ASC LIMIT ?"
                : "ORDER BY g.window_start ASC, g.window_end ASC, g.id ASC LIMIT ?");

        List<ArchiveGeneration> fetched = new ArrayList<>(Math.min(chunkSize + 1, 1_025));
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array profileArray = filterProfiles
                    ? connection.createArrayOf("text", allowedProfiles.toArray(String[]::new))
                    : null;
            java.sql.Array streamArray = filterDataStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try {
                if (cursor == null && streamArray != null) {
                    if (!hasAnyArchivedStream(connection, streamArray))
                        return new CandidateChunk(List.of(), null, null, false);
                }
                try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
                    int parameter = 1;
                    statement.setString(parameter++, storeKey);
                    statement.setInt(parameter++, idScope);
                    if (profileArray != null)
                        statement.setArray(parameter++, profileArray);
                    UtcJdbcTime.setInstant(statement, parameter++, end);
                    UtcJdbcTime.setInstant(statement, parameter++, start);
                    if (minResultTime != null)
                        UtcJdbcTime.setInstant(statement, parameter++, minResultTime);
                    if (maxResultTime != null)
                        UtcJdbcTime.setInstant(statement, parameter++, maxResultTime);
                    if (cursor != null) {
                        if (descending) {
                            UtcJdbcTime.setInstant(statement, parameter++, cursor.windowEnd());
                            UtcJdbcTime.setInstant(statement, parameter++, cursor.windowEnd());
                            statement.setObject(parameter++, cursor.id());
                        } else {
                            UtcJdbcTime.setInstant(statement, parameter++, cursor.windowStart());
                            UtcJdbcTime.setInstant(statement, parameter++, cursor.windowStart());
                            UtcJdbcTime.setInstant(statement, parameter++, cursor.windowEnd());
                            UtcJdbcTime.setInstant(statement, parameter++, cursor.windowEnd());
                            statement.setObject(parameter++, cursor.id());
                        }
                    }
                    if (streamArray != null) {
                        statement.setArray(parameter++, streamArray);
                        statement.setArray(parameter++, streamArray);
                    }
                    statement.setInt(parameter, Math.addExact(chunkSize, 1));
                    try (ResultSet result = statement.executeQuery()) {
                        while (result.next())
                            fetched.add(readGeneration(result));
                    }
                }
            } finally {
                freeQuietly(profileArray);
                freeQuietly(streamArray);
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot fetch candidate archive chunk", e);
        }

        if (fetched.size() <= chunkSize) {
            return new CandidateChunk(List.copyOf(fetched), null, null, false);
        }
        List<ArchiveGeneration> page = List.copyOf(fetched.subList(0, chunkSize));
        ArchiveGeneration last = page.get(chunkSize - 1);
        ArchiveGeneration lookahead = fetched.get(chunkSize);
        CandidateCursor nextCursor = new CandidateCursor(last.start(), last.end(), last.id());
        Instant lookaheadBoundary = descending ? lookahead.end() : lookahead.start();
        return new CandidateChunk(page, nextCursor, lookaheadBoundary, true);
    }

    static boolean shouldReindexArchiveSchema(long relationBytes, long deadTuples, long liveTuples) {
        if (relationBytes < SCHEMA_REINDEX_SMALL_TABLE_BYTES)
            return true;
        if (deadTuples >= SCHEMA_REINDEX_MIN_DEAD_TUPLES)
            return true;
        return liveTuples > 0L && (double) deadTuples >= liveTuples * SCHEMA_REINDEX_MIN_DEAD_RATIO;
    }

    static boolean shouldMaintainOverlayTable(long totalBytes, long deadTuples, long liveTuples) {
        if (deadTuples >= OVERLAY_REINDEX_MIN_DEAD_TUPLES)
            return true;
        if (liveTuples > 0L && (double) deadTuples >= liveTuples * OVERLAY_REINDEX_MIN_DEAD_RATIO)
            return true;
        if (totalBytes >= OVERLAY_REINDEX_MIN_BLOAT_BYTES) {
            long expectedBytes = Math.max(4L * 1024L * 1024L, liveTuples * OVERLAY_REINDEX_BYTES_PER_LIVE_ROW);
            return totalBytes > expectedBytes;
        }
        return false;
    }

    private static final List<String> CORE_CATALOG_STATS_TABLES = List.of(
            "oscar_archive_generation",
            "oscar_archive_object",
            "oscar_archive_schema",
            "oscar_event_locator",
            "oscar_obs_overlay",
            "oscar_obs_latest",
            "oscar_obs_stage_owner"
    );
    private static final int MISSING_STATS_MIN_RELPAGES = 16;

    /**
     * Detects populated core catalog tables whose PostgreSQL planner/activity
     * statistics were wiped (for example, after an unclean power loss / crash
     * recovery or offline filesystem snapshot restore where {@code last_analyze}
     * and {@code last_autoanalyze} are both {@code NULL} while {@code relpages > 16})
     * and runs non-blocking {@code ANALYZE} on only those tables.
     *
     * <p>During normal steady-state operation every populated table has a
     * non-null analyze timestamp and this check returns immediately with zero
     * {@code ANALYZE} work and zero table locks.</p>
     *
     * @return the list of catalog tables analyzed during this call
     */
    public List<String> analyzeCatalogTablesWithMissingStats() {
        List<String> analyzed = new ArrayList<>();
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            if (!oldAutoCommit)
                connection.setAutoCommit(true);
            try {
                List<String> staleTables = new ArrayList<>();
                java.sql.Array tableArray = connection.createArrayOf(
                        "text", CORE_CATALOG_STATS_TABLES.toArray(String[]::new));
                try (PreparedStatement query = connection.prepareStatement(
                        "SELECT t.tbl " +
                                "FROM unnest(?::text[]) AS t(tbl) " +
                                "JOIN pg_class c ON c.oid = to_regclass(t.tbl) " +
                                "JOIN pg_stat_user_tables s ON s.relid = c.oid " +
                                "WHERE c.relpages > ? " +
                                "AND s.last_analyze IS NULL " +
                                "AND s.last_autoanalyze IS NULL")) {
                    query.setArray(1, tableArray);
                    query.setInt(2, MISSING_STATS_MIN_RELPAGES);
                    try (ResultSet rs = query.executeQuery()) {
                        while (rs.next()) {
                            String tableName = rs.getString(1);
                            if (tableName != null && CORE_CATALOG_STATS_TABLES.contains(tableName)) {
                                staleTables.add(tableName);
                            }
                        }
                    }
                } finally {
                    tableArray.free();
                }
                if (!staleTables.isEmpty()) {
                    try (Statement statement = connection.createStatement()) {
                        for (String tableName : staleTables) {
                            statement.execute("ANALYZE " + safeIdentifier(tableName));
                            analyzed.add(tableName);
                        }
                    }
                }
            } finally {
                if (!oldAutoCommit)
                    connection.setAutoCommit(false);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot audit or analyze core OSCAR catalog table statistics", e);
        }
        return List.copyOf(analyzed);
    }

    /**
     * Rebuilds B-tree indexes online on the mutable observation parent table
     * and its companion datastream metadata table so multi-year DELETE/UPDATE
     * churn cannot accumulate unbounded dead index pages.
     *
     * <p>Reindexing {@code oscar_archive_schema} is bloat-gated once the table
     * exceeds {@code 256 MiB} so multi-year append-only {@code RAW_TELEMETRY}
     * archives do not pay multi-gigabyte nightly B-tree rebuilds while still
     * reclaiming dead pages after large compactions or purges. Maintenance on
     * {@code oscar_obs_overlay} is likewise bloat-gated to reclaim dead TOAST
     * and index pages left by repeated adjudication/EML overlay updates.</p>
     */
    public void reindexMutableTables(String observationTable, String dataStreamTable) {
        String observations = safeIdentifier(observationTable);
        String dataStreams = safeIdentifier(dataStreamTable);
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            if (!oldAutoCommit)
                connection.setAutoCommit(true);
            try (Statement statement = connection.createStatement()) {
                if (resourceConfig.enabled) {
                    deduplicateSingletonParentRows(statement, observations, dataStreams);
                    statement.execute("REINDEX TABLE CONCURRENTLY " + observations);
                    statement.execute("REINDEX TABLE CONCURRENTLY oscar_obs_stage_owner");
                }
                boolean reindexArchiveSchema = true;
                try (ResultSet stats = statement.executeQuery(
                        "SELECT COALESCE(pg_relation_size('oscar_archive_schema'::regclass), 0), " +
                                "COALESCE(s.n_dead_tup, 0), COALESCE(s.n_live_tup, 0) " +
                                "FROM pg_stat_user_tables s " +
                                "WHERE s.relid = 'oscar_archive_schema'::regclass")) {
                    if (stats.next()) {
                        reindexArchiveSchema = shouldReindexArchiveSchema(
                                stats.getLong(1), stats.getLong(2), stats.getLong(3));
                    }
                }
                if (reindexArchiveSchema) {
                    statement.execute("VACUUM (ANALYZE, PARALLEL 0) oscar_archive_schema");
                    statement.execute("REINDEX TABLE CONCURRENTLY oscar_archive_schema");
                }
                boolean maintainOverlay = false;
                try (ResultSet overlayStats = statement.executeQuery(
                        "SELECT COALESCE(pg_total_relation_size('oscar_obs_overlay'::regclass), 0), " +
                                "COALESCE(s.n_dead_tup, 0) + COALESCE(t.n_dead_tup, 0), " +
                                "COALESCE(s.n_live_tup, 0) " +
                                "FROM pg_stat_user_tables s " +
                                "JOIN pg_class c ON c.oid = s.relid " +
                                "LEFT JOIN pg_stat_all_tables t ON t.relid = c.reltoastrelid " +
                                "WHERE s.relid = 'oscar_obs_overlay'::regclass")) {
                    if (overlayStats.next()) {
                        maintainOverlay = shouldMaintainOverlayTable(
                                overlayStats.getLong(1), overlayStats.getLong(2), overlayStats.getLong(3));
                    }
                }
                if (maintainOverlay) {
                    statement.execute("VACUUM (ANALYZE, PARALLEL 0) oscar_obs_overlay");
                    statement.execute("REINDEX TABLE CONCURRENTLY oscar_obs_overlay");
                }
                statement.execute("REINDEX TABLE CONCURRENTLY " + dataStreams);
            } finally {
                if (!oldAutoCommit)
                    connection.setAutoCommit(false);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot reindex mutable observation tables", e);
        }
    }

    /**
     * Reclaims dead heap and index pages from the parent observation table once
     * legacy rows of newly-allowlisted streams have been drained into stage
     * partitions.
     */
    public void compactDrainedParentTable(String observationTable, String dataStreamTable) {
        String observations = safeIdentifier(observationTable);
        String dataStreams = safeIdentifier(dataStreamTable);
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            if (!oldAutoCommit)
                connection.setAutoCommit(true);
            try (Statement statement = connection.createStatement()) {
                if (resourceConfig.enabled) {
                    deduplicateSingletonParentRows(statement, observations, dataStreams);
                    statement.execute("VACUUM (FULL, ANALYZE) oscar_obs_stage_owner");
                }
                statement.execute("VACUUM (FULL, ANALYZE) " + observations);
                statement.execute("VACUUM (FULL, ANALYZE) oscar_archive_schema");
                statement.execute("REINDEX TABLE CONCURRENTLY " + dataStreams);
            } finally {
                if (!oldAutoCommit)
                    connection.setAutoCommit(false);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot compact drained observation parent table", e);
        }
    }

    private void deduplicateSingletonParentRows(Statement statement,
                                                String observations,
                                                String dataStreams) throws SQLException {
        statement.execute(
                "DELETE FROM ONLY " + observations + " o USING (" +
                "  SELECT o2.id FROM ONLY " + observations + " o2 " +
                "  JOIN " + dataStreams + " d ON d.id = o2.datastreamid " +
                "  WHERE COALESCE(d.data->>'outputName', d.data->'recordSchema'->>'name', '') " +
                "        IN ('sensorLocation', 'adjudicationCodes', 'siteInfo') " +
                "    AND EXISTS (" +
                "      SELECT 1 FROM ONLY " + observations + " newer " +
                "      WHERE newer.datastreamid = o2.datastreamid " +
                "        AND (newer.phenomenontime > o2.phenomenontime " +
                "             OR (newer.phenomenontime = o2.phenomenontime AND newer.id > o2.id))" +
                "    )" +
                ") dup WHERE o.id = dup.id");
    }

    private volatile int inlineMigrationMaxGenerations = 64;

    void setInlineMigrationMaxGenerationsForTesting(int maxGenerations) {
        this.inlineMigrationMaxGenerations = Math.max(0, maxGenerations);
    }

    void setBackfillScanBatchSizeForTesting(int scanBatchSize) {
        this.backfillScanBatchSize = Math.max(1, scanBatchSize);
    }

    void resetBackfillCursors() {
        synchronized (sqlUpgradeBackfillLock) {
            this.sqlUpgradeCursor = null;
        }
        synchronized (genSummaryBackfillLock) {
            this.genSummaryCursor = null;
        }
        synchronized (extendedSummaryBackfillLock) {
            this.extendedSummaryCursor = null;
        }
    }

    boolean hasActiveBackfillCursorForTesting(short flagBit) {
        if (flagBit == BACKFILL_FLAG_SQL_UPGRADE)
            return sqlUpgradeCursor != null;
        if (flagBit == BACKFILL_FLAG_GEN_SUMMARY)
            return genSummaryCursor != null;
        if (flagBit == BACKFILL_FLAG_EXTENDED_SUMMARY)
            return extendedSummaryCursor != null;
        return false;
    }

    /**
     * Returns {@code true} when {@code oscar_archive_generation} holds at most
     * {@code maxGenerations} rows (bounded probe, never scans full history).
     */
    public boolean hasAtMostGenerations(int maxGenerations) {
        if (maxGenerations < 0)
            return false;
        String sql = "SELECT count(*) <= ? FROM (SELECT 1 FROM oscar_archive_generation LIMIT ?) t";
        try (Connection connection = connections.open();
             PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setInt(1, maxGenerations);
            stmt.setInt(2, maxGenerations + 1);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        } catch (SQLException e) {
            return false;
        }
    }

    /**
     * Bounded, newest-first committed SQL backfill for upgrade columns added to
     * {@code oscar_archive_schema} ({@code schema_sha256} deduplication, derivable
     * {@code unadjudicated_* / adjudicated_*} alarm splits, and schema-ineligible
     * zero-fills for {@code neutron_high_fault_count} and {@code alarm_category_*}).
     * Combines all pending column updates into a single per-batch UPDATE so multi-year
     * upgrades touch each row at most once and never block datastore startup.
     *
     * <p>Seeks directly along {@code oscar_archive_generation_window_end_desc_idx}
     * ({@code window_end DESC, id ASC}) via an in-memory keyset cursor so multi-year
     * upgrades complete in {@code O(N)} instead of re-scanning already-flagged rows.</p>
     *
     * @return number of generations updated in this batch ({@code 0} when caught up)
     */
    public int backfillPendingSchemaUpgradeColumnsBatch(int maxGenerations) {
        if (maxGenerations < 1)
            return 0;
        synchronized (sqlUpgradeBackfillLock) {
            int totalUpdated = 0;
            List<String> ineligibleNh = null;
            List<String> ineligibleAc = null;
            BackfillCursor cursor = this.sqlUpgradeCursor;
            while (totalUpdated < maxGenerations) {
                int remaining = maxGenerations - totalUpdated;
                int scanLimit = Math.max(remaining, backfillScanBatchSize);
                List<BackfillCursor> slice = new ArrayList<>();
                Map<UUID, Boolean> slicePendingInlineJson = new HashMap<>();
                try (Connection connection = connections.open()) {
                    connection.setReadOnly(true);
                    String selectSql = "SELECT g.id, g.window_end FROM oscar_archive_generation g " +
                            "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                            "AND (g.summary_backfill_flags & " + BACKFILL_FLAG_SQL_UPGRADE + ") = 0 " +
                            (cursor != null
                                    ? "AND g.window_end <= ? AND (g.window_end < ? OR g.id > ?) "
                                    : "") +
                            "ORDER BY g.window_end DESC, g.id ASC LIMIT ?";
                    try (PreparedStatement uncheckedStmt = connection.prepareStatement(selectSql)) {
                        int p = 1;
                        uncheckedStmt.setString(p++, storeKey);
                        uncheckedStmt.setInt(p++, idScope);
                        if (cursor != null) {
                            UtcJdbcTime.setInstant(uncheckedStmt, p++, cursor.windowEnd());
                            UtcJdbcTime.setInstant(uncheckedStmt, p++, cursor.windowEnd());
                            uncheckedStmt.setObject(p++, cursor.id());
                        }
                        uncheckedStmt.setInt(p, scanLimit);
                        try (ResultSet rs = uncheckedStmt.executeQuery()) {
                            while (rs.next()) {
                                slice.add(new BackfillCursor(
                                        UtcJdbcTime.getInstant(rs, 2),
                                        rs.getObject(1, UUID.class)));
                            }
                        }
                    }
                    if (slice.isEmpty()) {
                        this.sqlUpgradeCursor = null;
                        return totalUpdated;
                    }

                    if (ineligibleNh == null) {
                        ineligibleNh = new ArrayList<>();
                        ineligibleAc = new ArrayList<>();
                        loadIneligibleExtendedSchemaHashes(connection, ineligibleNh, ineligibleAc);
                    }
                    UUID[] sliceIds = new UUID[slice.size()];
                    for (int i = 0; i < slice.size(); i++)
                        sliceIds[i] = slice.get(i).id();
                    java.sql.Array uncheckedSqlArr = connection.createArrayOf("uuid", sliceIds);
                    java.sql.Array nhSqlArr = connection.createArrayOf("text", ineligibleNh.toArray(new String[0]));
                    java.sql.Array acSqlArr = connection.createArrayOf("text", ineligibleAc.toArray(new String[0]));
                    String pendingSql = "SELECT s.generation_id, bool_or(s.schema_json IS NOT NULL) AS has_inline_json " +
                            "FROM oscar_archive_schema s " +
                            "WHERE s.generation_id = ANY (?::uuid[]) AND (" +
                            "  s.schema_json IS NOT NULL " +
                            "  OR (s.summary_populated AND COALESCE(s.summary_version, 0) < 2 AND (" +
                            "    ((s.unadjudicated_gamma_alarm_count IS NULL " +
                            "      OR s.unadjudicated_neutron_alarm_count IS NULL " +
                            "      OR s.unadjudicated_gamma_neutron_alarm_count IS NULL) " +
                            "     AND (COALESCE(s.any_alarm_count, 0) = 0 " +
                            "       OR COALESCE(s.unadjudicated_alarm_count, 0) = 0 " +
                            "       OR COALESCE(s.adjudicated_alarm_count, 0) = 0 " +
                            "       OR (COALESCE(s.neutron_alarm_count, 0) = 0 AND COALESCE(s.gamma_neutron_alarm_count, 0) = 0) " +
                            "       OR (COALESCE(s.gamma_alarm_count, 0) = 0 AND COALESCE(s.gamma_neutron_alarm_count, 0) = 0) " +
                            "       OR (COALESCE(s.gamma_alarm_count, 0) = 0 AND COALESCE(s.neutron_alarm_count, 0) = 0))) " +
                            "    OR (s.neutron_high_fault_count IS NULL " +
                            "        AND (COALESCE(s.row_count, 0) = 0 OR s.schema_sha256 = ANY (?::text[]))) " +
                            "    OR ((s.alarm_category_gamma_count IS NULL OR s.alarm_category_neutron_count IS NULL) " +
                            "        AND (COALESCE(s.row_count, 0) = 0 OR s.schema_sha256 = ANY (?::text[])))" +
                            "  ))" +
                            ") GROUP BY s.generation_id";
                    try (PreparedStatement stmt = connection.prepareStatement(pendingSql)) {
                        stmt.setArray(1, uncheckedSqlArr);
                        stmt.setArray(2, nhSqlArr);
                        stmt.setArray(3, acSqlArr);
                        try (ResultSet rs = stmt.executeQuery()) {
                            while (rs.next()) {
                                slicePendingInlineJson.put(rs.getObject(1, UUID.class), rs.getBoolean(2));
                            }
                        }
                    } finally {
                        uncheckedSqlArr.free();
                        nhSqlArr.free();
                        acSqlArr.free();
                    }
                } catch (SQLException e) {
                    return totalUpdated;
                }

                List<UUID> consumedIds = new ArrayList<>(slice.size());
                List<UUID> pendingIds = new ArrayList<>(Math.min(remaining, slicePendingInlineJson.size()));
                boolean anyInlineSchemaJson = false;
                BackfillCursor lastConsumed = null;
                boolean stoppedEarlyForBudget = false;
                for (BackfillCursor entry : slice) {
                    Boolean hasInline = slicePendingInlineJson.get(entry.id());
                    if (hasInline != null) {
                        if (pendingIds.size() >= remaining) {
                            stoppedEarlyForBudget = true;
                            break;
                        }
                        pendingIds.add(entry.id());
                        if (hasInline)
                            anyInlineSchemaJson = true;
                    } else if (pendingIds.size() >= remaining) {
                        stoppedEarlyForBudget = true;
                        break;
                    }
                    consumedIds.add(entry.id());
                    lastConsumed = entry;
                }

                try (Connection connection = connections.open()) {
                    boolean oldAutoCommit = connection.getAutoCommit();
                    connection.setAutoCommit(false);
                    try {
                        if (!pendingIds.isEmpty()) {
                            java.sql.Array genArray = connection.createArrayOf("uuid", pendingIds.toArray(new UUID[0]));
                            try {
                                if (anyInlineSchemaJson) {
                                    try (PreparedStatement insBlob = connection.prepareStatement(
                                            "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) " +
                                                    "SELECT DISTINCT encode(sha256(convert_to(schema_json::text, 'UTF8')), 'hex'), schema_json " +
                                                    "FROM oscar_archive_schema WHERE generation_id = ANY (?::uuid[]) AND schema_json IS NOT NULL " +
                                                    "ON CONFLICT (schema_sha256) DO NOTHING")) {
                                        insBlob.setArray(1, genArray);
                                        insBlob.executeUpdate();
                                    }
                                    try (PreparedStatement updBlob = connection.prepareStatement(
                                            "UPDATE oscar_archive_schema " +
                                                    "SET schema_sha256=encode(sha256(convert_to(schema_json::text, 'UTF8')), 'hex'), " +
                                                    "schema_json=NULL " +
                                                    "WHERE generation_id = ANY (?::uuid[]) AND schema_json IS NOT NULL")) {
                                        updBlob.setArray(1, genArray);
                                        updBlob.executeUpdate();
                                    }
                                    ineligibleNh.clear();
                                    ineligibleAc.clear();
                                    loadIneligibleExtendedSchemaHashes(connection, ineligibleNh, ineligibleAc);
                                }
                                java.sql.Array nhSqlArr = connection.createArrayOf("text", ineligibleNh.toArray(new String[0]));
                                java.sql.Array acSqlArr = connection.createArrayOf("text", ineligibleAc.toArray(new String[0]));
                                try (PreparedStatement upd = connection.prepareStatement(
                                        "UPDATE oscar_archive_schema SET " +
                                                "unadjudicated_gamma_alarm_count = COALESCE(unadjudicated_gamma_alarm_count, CASE " +
                                                "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                                                "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_alarm_count, 0) " +
                                                "  WHEN COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_alarm_count, 0) = 0 THEN 0 ELSE NULL END), " +
                                                "unadjudicated_neutron_alarm_count = COALESCE(unadjudicated_neutron_alarm_count, CASE " +
                                                "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                                                "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(neutron_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                                                "  WHEN COALESCE(neutron_alarm_count, 0) = 0 THEN 0 ELSE NULL END), " +
                                                "unadjudicated_gamma_neutron_alarm_count = COALESCE(unadjudicated_gamma_neutron_alarm_count, CASE " +
                                                "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                                                "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_neutron_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN 0 ELSE NULL END), " +
                                                "adjudicated_gamma_alarm_count = COALESCE(adjudicated_gamma_alarm_count, CASE " +
                                                "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                                                "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_alarm_count, 0) " +
                                                "  WHEN COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_alarm_count, 0) = 0 THEN 0 ELSE NULL END), " +
                                                "adjudicated_neutron_alarm_count = COALESCE(adjudicated_neutron_alarm_count, CASE " +
                                                "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                                                "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(neutron_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                                                "  WHEN COALESCE(neutron_alarm_count, 0) = 0 THEN 0 ELSE NULL END), " +
                                                "adjudicated_gamma_neutron_alarm_count = COALESCE(adjudicated_gamma_neutron_alarm_count, CASE " +
                                                "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                                                "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_neutron_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                                                "  WHEN COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN 0 ELSE NULL END), " +
                                                "neutron_high_fault_count = CASE " +
                                                "  WHEN neutron_high_fault_count IS NOT NULL THEN neutron_high_fault_count " +
                                                "  WHEN COALESCE(row_count, 0) = 0 OR schema_sha256 = ANY (?::text[]) THEN 0 " +
                                                "  ELSE NULL END, " +
                                                "alarm_category_gamma_count = CASE " +
                                                "  WHEN alarm_category_gamma_count IS NOT NULL THEN alarm_category_gamma_count " +
                                                "  WHEN COALESCE(row_count, 0) = 0 OR schema_sha256 = ANY (?::text[]) THEN 0 " +
                                                "  ELSE NULL END, " +
                                                "alarm_category_neutron_count = CASE " +
                                                "  WHEN alarm_category_neutron_count IS NOT NULL THEN alarm_category_neutron_count " +
                                                "  WHEN COALESCE(row_count, 0) = 0 OR schema_sha256 = ANY (?::text[]) THEN 0 " +
                                                "  ELSE NULL END " +
                                                "WHERE generation_id = ANY (?::uuid[]) AND summary_populated AND COALESCE(summary_version, 0) < 2 AND (" +
                                                "  ((unadjudicated_gamma_alarm_count IS NULL OR unadjudicated_neutron_alarm_count IS NULL OR unadjudicated_gamma_neutron_alarm_count IS NULL) " +
                                                "   AND (COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 " +
                                                "     OR (COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0) " +
                                                "     OR (COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0) " +
                                                "     OR (COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0))) " +
                                                "  OR (neutron_high_fault_count IS NULL AND (COALESCE(row_count, 0) = 0 OR schema_sha256 = ANY (?::text[]))) " +
                                                "  OR ((alarm_category_gamma_count IS NULL OR alarm_category_neutron_count IS NULL) AND (COALESCE(row_count, 0) = 0 OR schema_sha256 = ANY (?::text[])))" +
                                                ")")) {
                                    upd.setArray(1, nhSqlArr);
                                    upd.setArray(2, acSqlArr);
                                    upd.setArray(3, acSqlArr);
                                    upd.setArray(4, genArray);
                                    upd.setArray(5, nhSqlArr);
                                    upd.setArray(6, acSqlArr);
                                    upd.executeUpdate();
                                } finally {
                                    nhSqlArr.free();
                                    acSqlArr.free();
                                }
                            } finally {
                                genArray.free();
                            }
                        }
                        markGenerationsBackfillFlag(connection, consumedIds, BACKFILL_FLAG_SQL_UPGRADE);
                        connection.commit();
                        totalUpdated += pendingIds.size();
                        if (!stoppedEarlyForBudget && slice.size() < scanLimit) {
                            this.sqlUpgradeCursor = null;
                            break;
                        }
                        if (lastConsumed != null) {
                            cursor = lastConsumed;
                            this.sqlUpgradeCursor = cursor;
                        }
                        if (stoppedEarlyForBudget)
                            break;
                    } catch (Exception e) {
                        connection.rollback();
                        return totalUpdated;
                    } finally {
                        connection.setAutoCommit(oldAutoCommit);
                    }
                } catch (SQLException e) {
                    return totalUpdated;
                }
            }
            return totalUpdated;
        }
    }

    private void markGenerationsBackfillFlag(Connection connection, Collection<UUID> generationIds, short flagBit)
            throws SQLException {
        if (generationIds == null || generationIds.isEmpty())
            return;
        List<UUID> idList = generationIds instanceof List<UUID> list
                ? list
                : new ArrayList<>(generationIds);
        try (PreparedStatement mark = connection.prepareStatement(
                "UPDATE oscar_archive_generation " +
                        "SET summary_backfill_flags = summary_backfill_flags | ? " +
                        "WHERE id = ANY (?::uuid[]) AND store_key=? AND id_scope=?")) {
            for (int offset = 0; offset < idList.size(); offset += BACKFILL_SCAN_BATCH_SIZE) {
                int end = Math.min(idList.size(), offset + BACKFILL_SCAN_BATCH_SIZE);
                UUID[] chunk = idList.subList(offset, end).toArray(new UUID[0]);
                java.sql.Array idArr = connection.createArrayOf("uuid", chunk);
                try {
                    mark.setShort(1, flagBit);
                    mark.setArray(2, idArr);
                    mark.setString(3, storeKey);
                    mark.setInt(4, idScope);
                    mark.executeUpdate();
                } finally {
                    idArr.free();
                }
            }
        }
    }

    private static void loadIneligibleExtendedSchemaHashes(Connection connection,
                                                           List<String> ineligibleNh,
                                                           List<String> ineligibleAc) throws SQLException {
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT schema_sha256, " +
                             "(position('alarmState' in schema_json::text) = 0 " +
                             " OR ((position('Fault - Gamma High' in schema_json::text) > 0 " +
                             "      OR position('Fault - Extended Occupancy' in schema_json::text) > 0) " +
                             "     AND position('Fault - Neutron High' in schema_json::text) = 0)) AS inelig_nh, " +
                             "(position('alarmCategoryCode' in schema_json::text) = 0) AS inelig_ac " +
                             "FROM oscar_archive_schema_blob")) {
            while (rs.next()) {
                String hash = rs.getString(1);
                if (hash == null)
                    continue;
                if (rs.getBoolean(2))
                    ineligibleNh.add(hash);
                if (rs.getBoolean(3))
                    ineligibleAc.add(hash);
            }
        }
    }

    /**
     * Incrementally populates per-datastream summary counters, event locators,
     * and {@code oscar_obs_latest} for pre-upgrade archive generations using a
     * keyset cursor over {@code oscar_archive_generation_window_end_desc_idx}.
     */
    public int backfillGenerationSummariesBatch(Path archiveRoot, int maxGenerations) {
        if (archiveRoot == null || maxGenerations < 1)
            return 0;
        synchronized (genSummaryBackfillLock) {
            int backfilled = 0;
            BackfillCursor cursor = this.genSummaryCursor;
            boolean reachedTail = false;
            while (backfilled == 0 && !reachedTail) {
                List<ArchiveGeneration> pending = new ArrayList<>();
                while (pending.size() < maxGenerations) {
                    int remaining = maxGenerations - pending.size();
                    int scanLimit = Math.max(remaining, backfillScanBatchSize);
                    List<ArchiveGeneration> unchecked = new ArrayList<>();
                    Set<UUID> needsWork = new HashSet<>();
                    try (Connection connection = connections.open()) {
                        connection.setReadOnly(true);
                        String selectSql = "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                                "FROM oscar_archive_generation g " +
                                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                                "AND (g.summary_backfill_flags & " + BACKFILL_FLAG_GEN_SUMMARY + ") = 0 " +
                                (cursor != null
                                        ? "AND g.window_end <= ? AND (g.window_end < ? OR g.id > ?) "
                                        : "") +
                                "ORDER BY g.window_end DESC, g.id ASC LIMIT ?";
                        try (PreparedStatement stmt = connection.prepareStatement(selectSql)) {
                            int p = 1;
                            stmt.setString(p++, storeKey);
                            stmt.setInt(p++, idScope);
                            if (cursor != null) {
                                UtcJdbcTime.setInstant(stmt, p++, cursor.windowEnd());
                                UtcJdbcTime.setInstant(stmt, p++, cursor.windowEnd());
                                stmt.setObject(p++, cursor.id());
                            }
                            stmt.setInt(p, scanLimit);
                            try (ResultSet rs = stmt.executeQuery()) {
                                while (rs.next())
                                    unchecked.add(readGeneration(rs));
                            }
                        }
                        if (unchecked.isEmpty()) {
                            this.genSummaryCursor = null;
                            reachedTail = true;
                            break;
                        }
                        java.sql.Array idArr = connection.createArrayOf("uuid",
                                unchecked.stream().map(ArchiveGeneration::id).toArray(UUID[]::new));
                        try (PreparedStatement check = connection.prepareStatement(
                                "SELECT DISTINCT generation_id FROM oscar_archive_schema " +
                                        "WHERE generation_id = ANY (?::uuid[]) " +
                                        "AND (NOT summary_populated OR (COALESCE(summary_version, 0) < 2 AND unadjudicated_gamma_alarm_count IS NULL))")) {
                            check.setArray(1, idArr);
                            try (ResultSet rs = check.executeQuery()) {
                                while (rs.next())
                                    needsWork.add(rs.getObject(1, UUID.class));
                            }
                        } finally {
                            idArr.free();
                        }
                    } catch (SQLException e) {
                        return backfilled;
                    }
                    List<UUID> cleanIds = new ArrayList<>();
                    BackfillCursor lastConsumed = null;
                    boolean stoppedEarlyForBudget = false;
                    for (ArchiveGeneration gen : unchecked) {
                        if (pending.size() >= maxGenerations) {
                            stoppedEarlyForBudget = true;
                            break;
                        }
                        if (needsWork.contains(gen.id()))
                            pending.add(gen);
                        else
                            cleanIds.add(gen.id());
                        lastConsumed = new BackfillCursor(gen.end(), gen.id());
                    }
                    if (!cleanIds.isEmpty()) {
                        try (Connection connection = connections.open()) {
                            markGenerationsBackfillFlag(connection, cleanIds, BACKFILL_FLAG_GEN_SUMMARY);
                        } catch (SQLException ignored) {
                            return backfilled;
                        }
                    }
                    if (!stoppedEarlyForBudget && unchecked.size() < scanLimit) {
                        cursor = null;
                        this.genSummaryCursor = null;
                        reachedTail = true;
                        break;
                    }
                    if (lastConsumed != null) {
                        cursor = lastConsumed;
                        this.genSummaryCursor = cursor;
                    }
                    if (stoppedEarlyForBudget)
                        break;
                }
                if (pending.isEmpty())
                    break;
                // Scoped fast-path strictly for the bounded pending batch (never a full-table UPDATE)
                try (Connection connection = connections.open()) {
                    java.sql.Array genArray = connection.createArrayOf("uuid",
                            pending.stream().map(ArchiveGeneration::id).toArray(UUID[]::new));
                    try (PreparedStatement fastPath = connection.prepareStatement(
                            "UPDATE oscar_archive_schema s SET " +
                                    "summary_populated = TRUE, " +
                                    "unadjudicated_gamma_alarm_count = COALESCE(s.unadjudicated_gamma_alarm_count, 0), " +
                                    "unadjudicated_neutron_alarm_count = COALESCE(s.unadjudicated_neutron_alarm_count, 0), " +
                                    "unadjudicated_gamma_neutron_alarm_count = COALESCE(s.unadjudicated_gamma_neutron_alarm_count, 0), " +
                                    "adjudicated_gamma_alarm_count = COALESCE(s.adjudicated_gamma_alarm_count, 0), " +
                                    "adjudicated_neutron_alarm_count = COALESCE(s.adjudicated_neutron_alarm_count, 0), " +
                                    "adjudicated_gamma_neutron_alarm_count = COALESCE(s.adjudicated_gamma_neutron_alarm_count, 0) " +
                                    "FROM oscar_archive_generation g, " + safeIdentifier(storeKey + "_datastreams") + " d, oscar_obs_latest l " +
                                    "WHERE g.id = s.generation_id AND g.id = ANY (?::uuid[]) AND g.store_key=? AND g.id_scope=? " +
                                    "AND (NOT s.summary_populated OR (COALESCE(s.summary_version, 0) < 2 AND s.unadjudicated_gamma_alarm_count IS NULL)) " +
                                    "AND d.id = s.datastream_id " +
                                    "AND l.store_key = g.store_key AND l.id_scope = g.id_scope AND l.datastream_id = s.datastream_id " +
                                    "AND l.phenomenon_time >= g.window_end " +
                                    "AND COALESCE(d.data->>'outputName', d.data->'recordSchema'->>'name', '') " +
                                    "    NOT IN ('occupancy', 'tamper', 'connectionStatus', 'occupancyStatus', 'adjudication', 'report')")) {
                        fastPath.setArray(1, genArray);
                        fastPath.setString(2, storeKey);
                        fastPath.setInt(3, idScope);
                        fastPath.executeUpdate();
                    } finally {
                        genArray.free();
                    }
                } catch (Exception ignored) {
                    // Optional fast-path when datastream table is accessible.
                }
                // Re-check which of the bounded pending generations still need Parquet backfill
                List<ArchiveGeneration> stillPending = new ArrayList<>();
                try (Connection connection = connections.open()) {
                    java.sql.Array genArray = connection.createArrayOf("uuid",
                            pending.stream().map(ArchiveGeneration::id).toArray(UUID[]::new));
                    try (PreparedStatement recheck = connection.prepareStatement(
                            "SELECT DISTINCT generation_id FROM oscar_archive_schema " +
                                    "WHERE generation_id = ANY (?::uuid[]) " +
                                    "AND (NOT summary_populated OR (COALESCE(summary_version, 0) < 2 AND unadjudicated_gamma_alarm_count IS NULL))")) {
                        recheck.setArray(1, genArray);
                        Set<UUID> remaining = new HashSet<>();
                        try (ResultSet rs = recheck.executeQuery()) {
                            while (rs.next())
                                remaining.add(rs.getObject(1, UUID.class));
                        }
                        for (ArchiveGeneration g : pending) {
                            if (remaining.contains(g.id()))
                                stillPending.add(g);
                        }
                    } finally {
                        genArray.free();
                    }
                } catch (SQLException e) {
                    stillPending = pending;
                }
                int fastDone = pending.size() - stillPending.size();
                backfilled += fastDone;
                if (fastDone > 0) {
                    Set<UUID> stillIds = stillPending.stream().map(ArchiveGeneration::id).collect(java.util.stream.Collectors.toSet());
                    List<UUID> fastDoneIds = pending.stream()
                            .map(ArchiveGeneration::id)
                            .filter(id -> !stillIds.contains(id))
                            .toList();
                    try (Connection connection = connections.open()) {
                        markGenerationsBackfillFlag(connection, fastDoneIds, BACKFILL_FLAG_GEN_SUMMARY);
                    } catch (SQLException ignored) {
                    }
                }
                for (ArchiveGeneration generation : stillPending) {
                    try {
                        Path normalizedRoot = archiveRoot.toAbsolutePath().normalize();
                        Path parquetPath = normalizedRoot.resolve(generation.objectPath()).normalize();
                        if (!parquetPath.startsWith(normalizedRoot))
                            throw new IllegalStateException("Archive object path escapes root");
                        StagedExportSummary staged = stageExportedRows(parquetPath, generation, false);
                        try (Connection connection = connections.open()) {
                            boolean oldAutoCommit = connection.getAutoCommit();
                            connection.setAutoCommit(false);
                            try {
                                if (staged.minResultTime() != null || staged.maxResultTime() != null) {
                                    try (PreparedStatement updateBounds = connection.prepareStatement(
                                            "UPDATE oscar_archive_generation " +
                                                    "SET min_result_time = COALESCE(min_result_time, ?), " +
                                                    "max_result_time = COALESCE(max_result_time, ?) " +
                                                    "WHERE id=? AND store_key=? AND id_scope=?")) {
                                        UtcJdbcTime.setInstant(updateBounds, 1, staged.minResultTime());
                                        UtcJdbcTime.setInstant(updateBounds, 2, staged.maxResultTime());
                                        updateBounds.setObject(3, generation.id());
                                        updateBounds.setString(4, storeKey);
                                        updateBounds.setInt(5, idScope);
                                        updateBounds.executeUpdate();
                                    }
                                }
                                populateGenerationSummariesAndLatest(connection, generation, staged);
                                markGenerationsBackfillFlag(connection, List.of(generation.id()), BACKFILL_FLAG_GEN_SUMMARY);
                                connection.commit();
                                backfilled++;
                            } catch (Exception ignored) {
                                connection.rollback();
                            } finally {
                                connection.setAutoCommit(oldAutoCommit);
                            }
                        }
                    } catch (Exception ignored) {
                        // Best-effort background backfill; cursor already advanced past broken fixtures.
                    }
                }
            }
            return backfilled;
        }
    }

    /**
     * Targeted DuckDB backfill for extended fault ({@code Fault - Neutron High})
     * and RS-350 {@code alarmCategoryCode} summary counters on pre-upgrade archive
     * generations without staging rows into PostgreSQL temporary tables.
     *
     * <p>Seeks directly along {@code oscar_archive_generation_window_end_desc_idx}
     * ({@code window_end DESC, id ASC}) via an in-memory keyset cursor so multi-year
     * upgrades scan each generation at most once.</p>
     *
     * @return number of generations backfilled, {@code 0} when no readable pending
     *         generations remain, or {@code -1} when DuckDB background admission
     *         was transiently busy so the caller should retry after a short backoff.
     */
    public int backfillExtendedSummaryCountersBatch(Path archiveRoot, int maxGenerations) {
        if (archiveRoot == null || maxGenerations < 1)
            return 0;
        Path realRoot;
        try {
            Path normalizedRoot = archiveRoot.toAbsolutePath().normalize();
            if (!Files.isDirectory(normalizedRoot))
                return 0;
            realRoot = normalizedRoot.toRealPath();
        } catch (Exception e) {
            return 0;
        }
        synchronized (extendedSummaryBackfillLock) {
            int backfilled = 0;
            boolean transientBusy = false;
            boolean reachedTail = false;
            BackfillCursor cursor = this.extendedSummaryCursor;
            boolean stageFor9p = ParquetArchiveReader.isPathOn9pMount(realRoot);
            final int chunkSize = stageFor9p ? 8 : 16;

            while (backfilled == 0 && !transientBusy && !reachedTail) {
                List<ArchiveGeneration> readable = new ArrayList<>();
                Map<UUID, Path> realPathByGen = new HashMap<>();
                Map<UUID, Set<Long>> neededStreamsByGen = new HashMap<>();
                Set<UUID> gensNeedingNh = new HashSet<>();
                Set<UUID> gensNeedingAc = new HashSet<>();
                BackfillCursor cursorBeforeFirstPending = cursor;
                boolean scanReachedTail = false;
                BackfillCursor afterScanCursor = cursor;

                while (readable.size() < maxGenerations) {
                    int remaining = maxGenerations - readable.size();
                    int scanLimit = Math.max(remaining, backfillScanBatchSize);
                    List<ArchiveGeneration> unchecked = new ArrayList<>();
                    Set<UUID> chunkPendingIds = new HashSet<>();
                    try (Connection connection = connections.open()) {
                        connection.setReadOnly(true);
                        String selectSql = "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                                "FROM oscar_archive_generation g " +
                                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                                "AND (g.summary_backfill_flags & " + BACKFILL_FLAG_EXTENDED_SUMMARY + ") = 0 " +
                                (cursor != null
                                        ? "AND g.window_end <= ? AND (g.window_end < ? OR g.id > ?) "
                                        : "") +
                                "ORDER BY g.window_end DESC, g.id ASC LIMIT ?";
                        try (PreparedStatement statement = connection.prepareStatement(selectSql)) {
                            int p = 1;
                            statement.setString(p++, storeKey);
                            statement.setInt(p++, idScope);
                            if (cursor != null) {
                                UtcJdbcTime.setInstant(statement, p++, cursor.windowEnd());
                                UtcJdbcTime.setInstant(statement, p++, cursor.windowEnd());
                                statement.setObject(p++, cursor.id());
                            }
                            statement.setInt(p, scanLimit);
                            try (ResultSet result = statement.executeQuery()) {
                                while (result.next())
                                    unchecked.add(readGeneration(result));
                            }
                        }
                        if (unchecked.isEmpty()) {
                            scanReachedTail = true;
                            afterScanCursor = null;
                            break;
                        }
                        java.sql.Array genArray = connection.createArrayOf("uuid",
                                unchecked.stream().map(ArchiveGeneration::id).toArray(UUID[]::new));
                        try (PreparedStatement streamsStmt = connection.prepareStatement(
                                "SELECT generation_id, datastream_id, " +
                                        "(neutron_high_fault_count IS NULL) AS need_nh, " +
                                        "(alarm_category_gamma_count IS NULL OR alarm_category_neutron_count IS NULL) AS need_ac " +
                                        "FROM oscar_archive_schema " +
                                        "WHERE generation_id = ANY (?::uuid[]) AND summary_populated AND COALESCE(summary_version, 0) < 2 " +
                                        "AND (neutron_high_fault_count IS NULL OR alarm_category_gamma_count IS NULL " +
                                        "OR alarm_category_neutron_count IS NULL)")) {
                            streamsStmt.setArray(1, genArray);
                            try (ResultSet rs = streamsStmt.executeQuery()) {
                                while (rs.next()) {
                                    UUID genId = rs.getObject(1, UUID.class);
                                    chunkPendingIds.add(genId);
                                    neededStreamsByGen
                                            .computeIfAbsent(genId, ignored -> new HashSet<>())
                                            .add(rs.getLong(2));
                                    if (rs.getBoolean(3))
                                        gensNeedingNh.add(genId);
                                    if (rs.getBoolean(4))
                                        gensNeedingAc.add(genId);
                                }
                            }
                        } finally {
                            genArray.free();
                        }
                    } catch (SQLException e) {
                        return backfilled;
                    }
                    List<UUID> cleanIds = new ArrayList<>();
                    BackfillCursor lastConsumed = null;
                    boolean stoppedEarlyForBudget = false;
                    for (ArchiveGeneration gen : unchecked) {
                        if (readable.size() >= maxGenerations) {
                            stoppedEarlyForBudget = true;
                            break;
                        }
                        if (chunkPendingIds.contains(gen.id())) {
                            Set<Long> needed = neededStreamsByGen.get(gen.id());
                            Path resolved = (needed != null && !needed.isEmpty())
                                    ? resolveReadableArchiveFile(realRoot, gen.objectPath())
                                    : null;
                            if (resolved != null) {
                                if (readable.isEmpty()) {
                                    cursorBeforeFirstPending = lastConsumed != null ? lastConsumed : cursor;
                                }
                                readable.add(gen);
                                realPathByGen.put(gen.id(), resolved);
                            }
                        } else {
                            cleanIds.add(gen.id());
                        }
                        lastConsumed = new BackfillCursor(gen.end(), gen.id());
                    }
                    if (!cleanIds.isEmpty()) {
                        try (Connection connection = connections.open()) {
                            markGenerationsBackfillFlag(connection, cleanIds, BACKFILL_FLAG_EXTENDED_SUMMARY);
                        } catch (SQLException ignored) {
                            return backfilled;
                        }
                    }
                    if (!stoppedEarlyForBudget && unchecked.size() < scanLimit) {
                        scanReachedTail = true;
                        afterScanCursor = null;
                        break;
                    }
                    if (lastConsumed != null) {
                        cursor = lastConsumed;
                        afterScanCursor = lastConsumed;
                        if (readable.isEmpty()) {
                            this.extendedSummaryCursor = cursor;
                        }
                    }
                    if (stoppedEarlyForBudget)
                        break;
                }

                if (readable.isEmpty()) {
                    this.extendedSummaryCursor = afterScanCursor;
                    if (scanReachedTail)
                        reachedTail = true;
                    break;
                }

                BackfillCursor lastProcessedPendingCursor = cursorBeforeFirstPending;
                for (int start = 0; start < readable.size(); start += chunkSize) {
                    List<ArchiveGeneration> chunk = readable.subList(start, Math.min(readable.size(), start + chunkSize));
                    ArchiveGeneration lastInChunk = chunk.get(chunk.size() - 1);
                    Set<Long> chunkStreams = new HashSet<>();
                    boolean chunkNeedNh = false;
                    boolean chunkNeedAc = false;
                    for (ArchiveGeneration gen : chunk) {
                        chunkStreams.addAll(neededStreamsByGen.getOrDefault(gen.id(), Set.of()));
                        if (gensNeedingNh.contains(gen.id()))
                            chunkNeedNh = true;
                        if (gensNeedingAc.contains(gen.id()))
                            chunkNeedAc = true;
                    }
                    if (chunkStreams.isEmpty() || (!chunkNeedNh && !chunkNeedAc)) {
                        lastProcessedPendingCursor = new BackfillCursor(lastInChunk.end(), lastInChunk.id());
                        continue;
                    }

                    List<Long> sortedStreams = new ArrayList<>(chunkStreams);
                    sortedStreams.sort(Long::compareTo);
                    StringBuilder streamList = new StringBuilder(sortedStreams.size() * 6);
                    for (int i = 0; i < sortedStreams.size(); i++) {
                        if (i > 0)
                            streamList.append(',');
                        streamList.append(sortedStreams.get(i));
                    }

                    // Pre-filter in WHERE so non-matching rows (~99.99% of telemetry) never enter DuckDB's
                    // GROUP BY hash aggregate, and omit FILTER expressions for columns already populated.
                    List<String> whereMatchTerms = new ArrayList<>(3);
                    if (chunkNeedNh)
                        whereMatchTerms.add("contains(result_json, 'Fault - Neutron High')");
                    if (chunkNeedAc)
                        whereMatchTerms.add("contains(result_json, 'alarmCategoryCode')");
                    whereMatchTerms.add("contains(result_json, '\\u')");

                    String nhExpr = chunkNeedNh
                            ? "count(*) FILTER (WHERE json_valid(result_json) " +
                              "  AND json_type(json_extract(result_json, '$.alarmState')) = 'VARCHAR' " +
                              "  AND json_extract_string(result_json, '$.alarmState') = 'Fault - Neutron High')::bigint"
                            : "0::bigint";
                    String acGammaExpr = chunkNeedAc
                            ? "count(*) FILTER (WHERE json_valid(result_json) " +
                              "  AND json_type(json_extract(result_json, '$.alarmCategoryCode')) = 'VARCHAR' " +
                              "  AND json_extract_string(result_json, '$.alarmCategoryCode') = 'Gamma')::bigint"
                            : "0::bigint";
                    String acNeutronExpr = chunkNeedAc
                            ? "count(*) FILTER (WHERE json_valid(result_json) " +
                              "  AND json_type(json_extract(result_json, '$.alarmCategoryCode')) = 'VARCHAR' " +
                              "  AND json_extract_string(result_json, '$.alarmCategoryCode') = 'Neutron')::bigint"
                            : "0::bigint";

                    Map<UUID, Map<Long, long[]>> countsByGenStream = new HashMap<>(chunk.size() * 2);
                    try (DuckDbResourcePolicy.Session duckSession = DuckDbResourcePolicy.open(
                            resourceConfig, "summary-backfill")) {
                        Map<String, UUID> genByPathString = new HashMap<>(chunk.size() * 2);
                        Map<Path, UUID> genByNormPath = new HashMap<>(chunk.size() * 2);
                        StringBuilder fileList = new StringBuilder();
                        int idx = 0;
                        for (ArchiveGeneration gen : chunk) {
                            Path sourceFile = realPathByGen.get(gen.id());
                            // On Windows WSL 2 9p/drvfs bind mounts, DuckDB C++ pread(>=64 KiB) can fail
                            // with ENOMEM; stage into the ext4 operationDirectory via 16 KiB bounded reads.
                            Path readableFile = stageFor9p
                                    ? ArchiveExporter.stageToLocalDirectory(
                                            sourceFile, duckSession.operationDirectory(), "bf-" + (idx++) + ".parquet")
                                    : sourceFile;
                            String pathStr = readableFile.toString();
                            if (fileList.length() > 0)
                                fileList.append(',');
                            fileList.append('\'').append(pathStr.replace("'", "''")).append('\'');
                            genByPathString.put(pathStr, gen.id());
                            genByNormPath.put(readableFile.toAbsolutePath().normalize(), gen.id());
                        }
                        String duckSql = "SELECT filename, datastream_id, " +
                                nhExpr + ", " + acGammaExpr + ", " + acNeutronExpr + " " +
                                "FROM read_parquet([" + fileList + "], filename=true, union_by_name=true) " +
                                "WHERE datastream_id IN (" + streamList + ") " +
                                "AND result_json IS NOT NULL " +
                                "AND (" + String.join(" OR ", whereMatchTerms) + ") " +
                                "GROUP BY filename, datastream_id";
                        try (Statement stmt = duckSession.connection().createStatement();
                             ResultSet rs = stmt.executeQuery(duckSql)) {
                            while (rs.next()) {
                                String rawFile = rs.getString(1);
                                UUID genId = genByPathString.get(rawFile);
                                if (genId == null && rawFile != null) {
                                    genId = genByNormPath.get(Path.of(rawFile).toAbsolutePath().normalize());
                                }
                                if (genId == null)
                                    continue;
                                long dsId = rs.getLong(2);
                                long[] counts = new long[]{rs.getLong(3), rs.getLong(4), rs.getLong(5)};
                                countsByGenStream.computeIfAbsent(genId, ignored -> new HashMap<>()).put(dsId, counts);
                            }
                        }
                    } catch (java.sql.SQLTransientException busy) {
                        transientBusy = true;
                        this.extendedSummaryCursor = lastProcessedPendingCursor;
                        break;
                    } catch (Exception ignored) {
                        lastProcessedPendingCursor = new BackfillCursor(lastInChunk.end(), lastInChunk.id());
                        continue;
                    }

                    try (Connection connection = connections.open()) {
                        boolean oldAutoCommit = connection.getAutoCommit();
                        connection.setAutoCommit(false);
                        try (PreparedStatement update = connection.prepareStatement(
                                "UPDATE oscar_archive_schema SET " +
                                        "neutron_high_fault_count = COALESCE(neutron_high_fault_count, ?), " +
                                        "alarm_category_gamma_count = COALESCE(alarm_category_gamma_count, ?), " +
                                        "alarm_category_neutron_count = COALESCE(alarm_category_neutron_count, ?) " +
                                        "WHERE generation_id = ? AND datastream_id = ?")) {
                            int batchCount = 0;
                            for (ArchiveGeneration gen : chunk) {
                                Map<Long, long[]> streamCounts = countsByGenStream.getOrDefault(gen.id(), Map.of());
                                for (Long dsId : neededStreamsByGen.getOrDefault(gen.id(), Set.of())) {
                                    long[] c = streamCounts.get(dsId);
                                    update.setLong(1, c != null ? c[0] : 0L);
                                    update.setLong(2, c != null ? c[1] : 0L);
                                    update.setLong(3, c != null ? c[2] : 0L);
                                    update.setObject(4, gen.id());
                                    update.setLong(5, dsId);
                                    update.addBatch();
                                    batchCount++;
                                    if (batchCount % 500 == 0)
                                        update.executeBatch();
                                }
                            }
                            if (batchCount > 0)
                                update.executeBatch();
                            markGenerationsBackfillFlag(connection,
                                    chunk.stream().map(ArchiveGeneration::id).toList(),
                                    BACKFILL_FLAG_EXTENDED_SUMMARY);
                            connection.commit();
                            backfilled += chunk.size();
                        } catch (Exception ignored) {
                            connection.rollback();
                        } finally {
                            connection.setAutoCommit(oldAutoCommit);
                        }
                    } catch (Exception ignored) {
                        // Best-effort background backfill.
                    }
                    lastProcessedPendingCursor = new BackfillCursor(lastInChunk.end(), lastInChunk.id());
                }

                if (!transientBusy) {
                    this.extendedSummaryCursor = afterScanCursor;
                    cursor = afterScanCursor;
                    if (scanReachedTail)
                        reachedTail = true;
                }
            }
            return (backfilled == 0 && transientBusy) ? -1 : backfilled;
        }
    }

    private static Path resolveReadableArchiveFile(Path realRoot, Path relativeObjectPath) {
        if (relativeObjectPath == null || relativeObjectPath.isAbsolute())
            return null;
        try {
            Path candidate = realRoot.resolve(relativeObjectPath).normalize();
            if (!candidate.startsWith(realRoot))
                return null;
            Path current = realRoot;
            for (Path part : realRoot.relativize(candidate)) {
                current = current.resolve(part);
                if (!Files.exists(current, LinkOption.NOFOLLOW_LINKS))
                    return null;
                BasicFileAttributes attrs = Files.readAttributes(
                        current, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (attrs.isSymbolicLink())
                    return null;
            }
            BasicFileAttributes fileAttrs = Files.readAttributes(
                    candidate, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!fileAttrs.isRegularFile())
                return null;
            Path realFile = candidate.toRealPath();
            return realFile.startsWith(realRoot) ? realFile : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    private boolean hasAnyArchivedStream(Connection connection, java.sql.Array streamArray) throws SQLException {
        try (PreparedStatement hasAny = connection.prepareStatement(
                "SELECT 1 FROM oscar_archive_stream_catalog " +
                        "WHERE store_key=? AND id_scope=? AND datastream_id=ANY (?::bigint[]) " +
                        "UNION ALL " +
                        "SELECT 1 FROM oscar_archive_schema WHERE datastream_id=ANY (?::bigint[]) " +
                        "LIMIT 1")) {
            hasAny.setString(1, storeKey);
            hasAny.setInt(2, idScope);
            hasAny.setArray(3, streamArray);
            hasAny.setArray(4, streamArray);
            try (ResultSet rs = hasAny.executeQuery()) {
                return rs.next();
            }
        }
    }

    /**
     * Returns the subset of {@code dataStreams} that appear in at least one
     * active or sealed archive generation overlapping {@code [start, end)}.
     * Uses {@code oscar_archive_stream_catalog} + {@code oscar_archive_schema_datastream_idx}
     * so datastreams with no archived observations are excluded without scanning Parquet files.
     */
    public Set<Long> filterPresentDataStreams(Instant start, Instant end, Collection<Long> dataStreams) {
        if (dataStreams == null || dataStreams.isEmpty() || !start.isBefore(end))
            return Set.of();
        String sql = "SELECT u.ds_id " +
                "FROM unnest(?::bigint[]) AS u(ds_id) " +
                "WHERE EXISTS (" +
                "  SELECT 1 FROM oscar_archive_schema s " +
                "  JOIN oscar_archive_generation g ON g.id = s.generation_id " +
                "  WHERE s.datastream_id = u.ds_id " +
                "    AND g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                "    AND g.window_start < ? AND g.window_end > ?" +
                ") OR (" +
                "  EXISTS (" +
                "    SELECT 1 FROM oscar_archive_stream_catalog sc " +
                "    WHERE sc.store_key=? AND sc.id_scope=? AND sc.datastream_id = u.ds_id " +
                "      AND sc.has_telemetry_profile = true " +
                "      AND (sc.min_window_start IS NULL OR sc.min_window_start < ?) " +
                "      AND (sc.max_window_end IS NULL OR sc.max_window_end > ?)" +
                "  ) AND EXISTS (" +
                "    SELECT 1 FROM oscar_archive_generation g " +
                "    JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                "    WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                "      AND g.window_start < ? AND g.window_end > ? " +
                "      AND u.ds_id = ANY (ss.datastream_ids)" +
                "  )" +
                ")";
        Set<Long> present = new HashSet<>();
        try (Connection connection = connections.open()) {
            java.sql.Array streamArray = connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new));
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int p = 1;
                statement.setArray(p++, streamArray);
                statement.setString(p++, storeKey);
                statement.setInt(p++, idScope);
                UtcJdbcTime.setInstant(statement, p++, end);
                UtcJdbcTime.setInstant(statement, p++, start);
                statement.setString(p++, storeKey);
                statement.setInt(p++, idScope);
                UtcJdbcTime.setInstant(statement, p++, end);
                UtcJdbcTime.setInstant(statement, p++, start);
                statement.setString(p++, storeKey);
                statement.setInt(p++, idScope);
                UtcJdbcTime.setInstant(statement, p++, end);
                UtcJdbcTime.setInstant(statement, p, start);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next())
                        present.add(result.getLong(1));
                }
            } finally {
                streamArray.free();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archived datastreams", e);
        }
        return present;
    }

    /**
     * Returns the subset of {@code dataStreams} that currently appear in any
     * active/sealed telemetry-only generation ({@code RAW_TELEMETRY} or
     * {@code DAILY_TELEMETRY}). Used once per event datastream to confirm
     * whether pure event queries can safely restrict catalog scans to
     * {@link TieredArchiveConfig#EVENT_QUERY_PROFILES} without risking
     * invisibility if a future release promotes a formerly-telemetry output.
     */
    public Set<Long> dataStreamsWithTelemetryProfiles(Collection<Long> dataStreams) {
        if (dataStreams == null || dataStreams.isEmpty())
            return Set.of();
        String sql = "SELECT u.ds_id " +
                "FROM unnest(?::bigint[]) AS u(ds_id) " +
                "WHERE EXISTS (" +
                "  SELECT 1 FROM oscar_archive_stream_catalog sc " +
                "  WHERE sc.store_key=? AND sc.id_scope=? AND sc.datastream_id = u.ds_id " +
                "    AND sc.has_telemetry_profile = true" +
                ") OR EXISTS (" +
                "  SELECT 1 FROM oscar_archive_schema s " +
                "  JOIN oscar_archive_generation g ON g.id = s.generation_id " +
                "  WHERE s.datastream_id = u.ds_id " +
                "    AND g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                "    AND g.profile IN ('" + TieredArchiveConfig.PROFILE_RAW_TELEMETRY +
                "','" + TieredArchiveConfig.PROFILE_DAILY_TELEMETRY + "')" +
                ")";
        Set<Long> inTelemetry = new HashSet<>();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            java.sql.Array streamArray = connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new));
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setArray(1, streamArray);
                statement.setString(2, storeKey);
                statement.setInt(3, idScope);
                statement.setString(4, storeKey);
                statement.setInt(5, idScope);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next())
                        inTelemetry.add(result.getLong(1));
                }
            } finally {
                streamArray.free();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect telemetry profile presence for datastreams", e);
        }
        return inTelemetry;
    }

    private static ArchiveGeneration readGeneration(ResultSet result) throws SQLException {
        return new ArchiveGeneration(
                result.getObject(1, UUID.class),
                result.getString(2),
                UtcJdbcTime.getInstant(result, 3),
                UtcJdbcTime.getInstant(result, 4),
                Path.of(result.getString(5)),
                result.getString(6),
                result.getLong(7),
                result.getLong(8),
                result.getLong(9),
                result.getString(10),
                result.getBoolean(11),
                UtcJdbcTime.getInstant(result, 12),
                UtcJdbcTime.getInstant(result, 13));
    }

    public Optional<Instant> latestWindowEnd(long dataStreamId) {
        long epochBefore = generationEpoch();
        long nowNanos = System.nanoTime();
        CachedWindowEnd cached = latestWindowEndByStreamCache.get(dataStreamId);
        if (cached != null && cached.epoch() == epochBefore && nowNanos < cached.expiresAtNanos()) {
            return cached.value();
        }
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "SELECT GREATEST(" +
                        "(SELECT g.window_end FROM oscar_archive_generation g " +
                        "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                        "AND g.telemetry_stream_set_id = ANY (" +
                        "  ARRAY(SELECT ss.id FROM oscar_archive_stream_set ss WHERE ? = ANY (ss.datastream_ids))) " +
                        "AND EXISTS (SELECT 1 FROM oscar_archive_stream_catalog sc " +
                        "  WHERE sc.store_key=? AND sc.id_scope=? AND sc.datastream_id=? AND sc.has_telemetry_profile = true) " +
                        "AND g.window_end <= COALESCE(" +
                        "  (SELECT sc.max_window_end FROM oscar_archive_stream_catalog sc " +
                        "   WHERE sc.store_key=? AND sc.id_scope=? AND sc.datastream_id=?), 'infinity'::timestamptz) " +
                        "ORDER BY g.window_end DESC LIMIT 1), " +
                        "(SELECT max(g.window_end) FROM oscar_archive_generation g " +
                        "JOIN oscar_archive_schema s ON s.generation_id=g.id " +
                        "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                        "AND s.datastream_id=?))")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setLong(3, dataStreamId);
            statement.setString(4, storeKey);
            statement.setInt(5, idScope);
            statement.setLong(6, dataStreamId);
            statement.setString(7, storeKey);
            statement.setInt(8, idScope);
            statement.setLong(9, dataStreamId);
            statement.setString(10, storeKey);
            statement.setInt(11, idScope);
            statement.setLong(12, dataStreamId);
            try (ResultSet result = statement.executeQuery()) {
                Optional<Instant> value;
                if (!result.next()) {
                    value = Optional.empty();
                } else {
                    Instant instant = UtcJdbcTime.getInstant(result, 1);
                    value = instant == null ? Optional.empty() : Optional.of(instant);
                }
                if (generationEpoch() == epochBefore) {
                    if (latestWindowEndByStreamCache.size() >= LATEST_WINDOW_END_CACHE_MAX_ENTRIES) {
                        latestWindowEndByStreamCache.clear();
                    }
                    latestWindowEndByStreamCache.put(
                            dataStreamId,
                            new CachedWindowEnd(value, epochBefore, System.nanoTime() + LATEST_WINDOW_END_CACHE_TTL_NANOS));
                }
                return value;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect datastream archive high-water mark", e);
        }
    }

    public Optional<Instant> latestWindowEnd(String profile) {
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "SELECT max(window_end) FROM oscar_archive_generation WHERE store_key=? AND id_scope=? " +
                        "AND profile=? AND state IN ('ACTIVE','SEALED')")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, profile);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) return Optional.empty();
                Instant value = UtcJdbcTime.getInstant(result, 1);
                return value == null ? Optional.empty() : Optional.of(value);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archive high-water mark", e);
        }
    }

    /**
     * Conservative observation high-water mark across every query-visible
     * archive profile in this store namespace. A window end can be later than
     * its last observation, which is intentional: it only causes a bounded
     * cold identity probe for an out-of-order add and never skips one.
     */
    public Optional<Instant> latestWindowEnd() {
        long epochBefore = generationEpoch();
        long nowNanos = System.nanoTime();
        CachedWindowEnd cached = globalLatestWindowEndCache;
        if (cached != null && cached.epoch() == epochBefore && nowNanos < cached.expiresAtNanos()) {
            return cached.value();
        }
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "SELECT max(window_end) FROM oscar_archive_generation " +
                        "WHERE store_key=? AND id_scope=? AND state IN ('ACTIVE','SEALED')")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            try (ResultSet result = statement.executeQuery()) {
                Optional<Instant> value;
                if (!result.next()) {
                    value = Optional.empty();
                } else {
                    Instant instant = UtcJdbcTime.getInstant(result, 1);
                    if (instant != null) {
                        advanceConservativeMaxActivatedWindowEnd(instant);
                    }
                    value = instant == null ? Optional.empty() : Optional.of(instant);
                }
                if (generationEpoch() == epochBefore) {
                    globalLatestWindowEndCache = new CachedWindowEnd(
                            value, epochBefore, System.nanoTime() + LATEST_WINDOW_END_CACHE_TTL_NANOS);
                }
                return value;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archive high-water mark", e);
        }
    }

    /**
     * Durable observation ID high-water for this exact store namespace.  All
     * catalog states are included so IDs are never reused after a generation
     * is sealed or purged and an external reference may still exist.
     */
    public Optional<Long> maximumObservationId() {
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "SELECT max(max_id) FROM oscar_archive_generation WHERE store_key=? AND id_scope=?")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    return Optional.empty();
                Long value = result.getObject(1, Long.class);
                return Optional.ofNullable(value);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archived observation ID high-water", e);
        }
    }

    public void recordVerification(UUID generationId, String type, boolean success,
                                   long expectedRows, long actualRows, String detail) {
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try (PreparedStatement receipt = connection.prepareStatement(
                    "INSERT INTO oscar_archive_verification(generation_id, verification_type, status, expected_rows, actual_rows, detail) " +
                            "SELECT generation.id, ?, ?, ?, ?, ? FROM oscar_archive_generation generation " +
                            "WHERE generation.id=? AND generation.store_key=? AND generation.id_scope=?");
                 PreparedStatement generation = connection.prepareStatement(
                         "UPDATE oscar_archive_generation SET parity_verified=? " +
                                 "WHERE id=? AND store_key=? AND id_scope=?")) {
                receipt.setString(1, type);
                receipt.setString(2, success ? "PASSED" : "FAILED");
                receipt.setLong(3, expectedRows);
                receipt.setLong(4, actualRows);
                receipt.setString(5, detail);
                receipt.setObject(6, generationId);
                receipt.setString(7, storeKey);
                receipt.setInt(8, idScope);
                if (receipt.executeUpdate() != 1)
                    throw new IllegalArgumentException("Archive generation does not belong to this observation store: " + generationId);
                if ("HOT_COLD_PARITY".equals(type)) {
                    generation.setBoolean(1, success);
                    generation.setObject(2, generationId);
                    generation.setString(3, storeKey);
                    generation.setInt(4, idScope);
                    if (generation.executeUpdate() != 1)
                        throw new IllegalStateException("Archive generation disappeared while recording parity: " + generationId);
                }
                connection.commit();
            } catch (Exception e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot record archive verification", e);
        }
    }

    public List<ArchiveGeneration> unverifiedGenerations(int limit) {
        List<ArchiveGeneration> generations = new ArrayList<>();
        String sql = "SELECT id, profile, window_start, window_end, object_path, sha256, row_count, min_id, max_id, state, parity_verified, max_result_time, min_result_time " +
                "FROM oscar_archive_generation WHERE store_key=? AND id_scope=? " +
                        "AND state='ACTIVE' AND parity_verified=false ORDER BY activated_at LIMIT ?";
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setInt(3, limit);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    generations.add(readGeneration(result));
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot list unverified archive generations", e);
        }
        return generations;
    }

    public void markSealed(UUID generationId) {
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                // Sealing is a store-wide lifecycle boundary.  Serialize it
                // with all logical mutations just like activation, after all
                // per-ID hot-deletion transactions have completed.
                lockForActivation(connection);
                try (PreparedStatement statement = connection.prepareStatement(
                        "UPDATE oscar_archive_generation SET state='SEALED', sealed_at=now() " +
                                "WHERE id=? AND store_key=? AND id_scope=? AND state='ACTIVE' AND parity_verified=true")) {
                    statement.setObject(1, generationId);
                    statement.setString(2, storeKey);
                    statement.setInt(3, idScope);
                    if (statement.executeUpdate() != 1)
                        throw new IllegalStateException("Generation is not eligible to seal: " + generationId);
                }
                connection.commit();
                invalidateGenerationCaches();
            } catch (Exception error) {
                connection.rollback();
                throw error;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot seal archive generation", e);
        }
    }

    public boolean hasObservationHold(long observationId) {
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "SELECT 1 FROM oscar_retention_hold WHERE store_key=? AND id_scope=? AND released_at IS NULL " +
                        "AND subject_type='OBSERVATION' AND subject_id=?")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, Long.toString(observationId));
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect observation hold", e);
        }
    }

    public Optional<String> schemaJson(UUID generationId, long dataStreamId) {
        try (Connection connection = connections.open()) {
            return schemaJson(connection, generationId, dataStreamId);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load archived datastream schema", e);
        }
    }

    public Optional<String> schemaJson(Connection connection, UUID generationId, long dataStreamId)
            throws SQLException {
        return schemaReference(connection, generationId, dataStreamId)
                .map(SchemaReference::schemaJson);
    }

    public record SchemaReference(String schemaSha256, String schemaJson) {}

    public record GenerationStreamSchemaRef(
            UUID generationId, long dataStreamId, String schemaSha256, String schemaJson) {}

    public Optional<SchemaReference> schemaReference(UUID generationId, long dataStreamId) {
        try (Connection connection = connections.open()) {
            return schemaReference(connection, generationId, dataStreamId);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load archived datastream schema", e);
        }
    }

    public Optional<SchemaReference> schemaReference(Connection connection, UUID generationId, long dataStreamId)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT schema.schema_sha256, COALESCE(schema.schema_json, blob.schema_json)::text " +
                        "FROM oscar_archive_schema schema " +
                        "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256=schema.schema_sha256 " +
                        "JOIN oscar_archive_generation generation ON generation.id=schema.generation_id " +
                        "WHERE schema.generation_id=? AND schema.datastream_id=? " +
                        "AND generation.store_key=? AND generation.id_scope=?")) {
            statement.setObject(1, generationId);
            statement.setLong(2, dataStreamId);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    String hash = result.getString(1);
                    String json = result.getString(2);
                    if (json != null) {
                        return Optional.of(new SchemaReference(
                                hash != null ? hash : computeSchemaSha256(json), json));
                    }
                }
            }
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT ss.schema_sha256s[pos], blob.schema_json::text " +
                        "FROM oscar_archive_generation g " +
                        "JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                        "CROSS JOIN LATERAL array_position(ss.datastream_ids, ?::bigint) AS pos " +
                        "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256 = ss.schema_sha256s[pos] " +
                        "WHERE g.id = ? AND g.store_key = ? AND g.id_scope = ? AND pos IS NOT NULL")) {
            statement.setLong(1, dataStreamId);
            statement.setObject(2, generationId);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    String hash = result.getString(1);
                    String json = result.getString(2);
                    if (json != null) {
                        return Optional.of(new SchemaReference(
                                hash != null ? hash : computeSchemaSha256(json), json));
                    }
                }
            }
        }
        return Optional.ofNullable(loadSidecarSchemaMap(connection, generationId).get(dataStreamId));
    }

    /**
     * Batch-resolves {@code (generation_id, datastream_id) -> schema_sha256} and
     * omits {@code schema_json} text transfer for hashes already decoded by the caller.
     * Falls back to immutable {@code generation-<uuid>.schemas.json.gz} sidecars for
     * sparse {@code RAW_TELEMETRY} generations whose zero-signal rows are omitted from
     * {@code oscar_archive_schema}.
     */
    public List<GenerationStreamSchemaRef> loadSchemaReferences(
            Collection<UUID> generationIds, Set<Long> dataStreams, Set<String> alreadyDecodedHashes) {
        if (generationIds == null || generationIds.isEmpty())
            return List.of();
        boolean filterStreams = dataStreams != null && !dataStreams.isEmpty();
        boolean hasKnownHashes = alreadyDecodedHashes != null && !alreadyDecodedHashes.isEmpty();
        String jsonProjection = hasKnownHashes
                ? "CASE WHEN schema.schema_sha256 IS NOT NULL AND schema.schema_sha256 = ANY (?::text[]) " +
                  "THEN NULL ELSE COALESCE(schema.schema_json, blob.schema_json)::text END"
                : "COALESCE(schema.schema_json, blob.schema_json)::text";
        String sql = "SELECT schema.generation_id, schema.datastream_id, schema.schema_sha256, " +
                jsonProjection + " " +
                "FROM oscar_archive_schema schema " +
                "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256=schema.schema_sha256 " +
                "JOIN oscar_archive_generation generation ON generation.id=schema.generation_id " +
                "WHERE schema.generation_id = ANY (?::uuid[]) " +
                (filterStreams ? "AND schema.datastream_id = ANY (?::bigint[]) " : "") +
                "AND generation.store_key=? AND generation.id_scope=?";
        List<GenerationStreamSchemaRef> refs = new ArrayList<>();
        Map<UUID, Set<Long>> foundByGen = new HashMap<>();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            java.sql.Array knownHashesArray = hasKnownHashes
                    ? connection.createArrayOf("text", alreadyDecodedHashes.toArray(String[]::new))
                    : null;
            java.sql.Array genArray = connection.createArrayOf(
                    "uuid", generationIds.toArray(UUID[]::new));
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int param = 1;
                if (knownHashesArray != null)
                    statement.setArray(param++, knownHashesArray);
                statement.setArray(param++, genArray);
                if (streamArray != null)
                    statement.setArray(param++, streamArray);
                statement.setString(param++, storeKey);
                statement.setInt(param, idScope);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        UUID genId = result.getObject(1, UUID.class);
                        long dsId = result.getLong(2);
                        String hash = result.getString(3);
                        String json = result.getString(4);
                        if (hash == null && json != null)
                            hash = computeSchemaSha256(json);
                        if (hash != null) {
                            refs.add(new GenerationStreamSchemaRef(genId, dsId, hash, json));
                            foundByGen.computeIfAbsent(genId, ignored -> new HashSet<>()).add(dsId);
                        }
                    }
                }
            } finally {
                if (knownHashesArray != null)
                    knownHashesArray.free();
                if (streamArray != null)
                    streamArray.free();
            }
            // Resolve sparse RAW_TELEMETRY schemas directly from deduplicated oscar_archive_stream_set +
            // oscar_archive_schema_blob in PostgreSQL (zero sidecar disk I/O during normal reads); fall
            // back to SHA-256-verified generation-<uuid>.schemas.json.gz only if any blob is missing.
            List<UUID> sidecarNeeded = new ArrayList<>();
            String streamSetJsonProj = hasKnownHashes
                    ? "CASE WHEN u.schema_sha256 = ANY (?::text[]) THEN NULL ELSE blob.schema_json::text END"
                    : "blob.schema_json::text";
            String streamSetSql = "SELECT g.id, u.ds_id, u.schema_sha256, " + streamSetJsonProj + ", " +
                    "(blob.schema_sha256 IS NOT NULL) " +
                    "FROM oscar_archive_generation g " +
                    "JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                    "CROSS JOIN LATERAL unnest(ss.datastream_ids, ss.schema_sha256s) AS u(ds_id, schema_sha256) " +
                    "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256 = u.schema_sha256 " +
                    "WHERE g.id = ANY (?::uuid[]) AND g.store_key=? AND g.id_scope=?" +
                    (filterStreams ? " AND u.ds_id = ANY (?::bigint[])" : "");
            java.sql.Array ssKnownArr = hasKnownHashes
                    ? connection.createArrayOf("text", alreadyDecodedHashes.toArray(String[]::new))
                    : null;
            java.sql.Array ssStreamArr = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement ssStmt = connection.prepareStatement(streamSetSql)) {
                int p = 1;
                if (ssKnownArr != null)
                    ssStmt.setArray(p++, ssKnownArr);
                ssStmt.setArray(p++, genArray);
                ssStmt.setString(p++, storeKey);
                ssStmt.setInt(p++, idScope);
                if (ssStreamArr != null)
                    ssStmt.setArray(p, ssStreamArr);
                try (ResultSet rs = ssStmt.executeQuery()) {
                    while (rs.next()) {
                        UUID genId = rs.getObject(1, UUID.class);
                        long dsId = rs.getLong(2);
                        String hash = rs.getString(3);
                        String json = rs.getString(4);
                        boolean blobExists = rs.getBoolean(5);
                        if (foundByGen.getOrDefault(genId, Set.of()).contains(dsId))
                            continue;
                        if (hash != null && (blobExists || (hasKnownHashes && alreadyDecodedHashes.contains(hash)))) {
                            refs.add(new GenerationStreamSchemaRef(genId, dsId, hash, json));
                            foundByGen.computeIfAbsent(genId, ignored -> new HashSet<>()).add(dsId);
                        } else if (!sidecarNeeded.contains(genId)) {
                            sidecarNeeded.add(genId);
                        }
                    }
                }
            } finally {
                freeQuietly(ssKnownArr);
                freeQuietly(ssStreamArr);
                genArray.free();
            }
            if (!sidecarNeeded.isEmpty()) {
                Map<UUID, Map<Long, SchemaReference>> sidecars = loadSidecarSchemaMaps(connection, sidecarNeeded);
                for (UUID genId : sidecarNeeded) {
                    Map<Long, SchemaReference> map = sidecars.getOrDefault(genId, Map.of());
                    Set<Long> found = foundByGen.getOrDefault(genId, Set.of());
                    if (filterStreams) {
                        for (Long dsId : dataStreams) {
                            if (found.contains(dsId))
                                continue;
                            SchemaReference ref = map.get(dsId);
                            if (ref != null) {
                                String json = hasKnownHashes && alreadyDecodedHashes.contains(ref.schemaSha256())
                                        ? null : ref.schemaJson();
                                refs.add(new GenerationStreamSchemaRef(genId, dsId, ref.schemaSha256(), json));
                            }
                        }
                    } else {
                        for (Map.Entry<Long, SchemaReference> entry : map.entrySet()) {
                            long dsId = entry.getKey();
                            if (found.contains(dsId))
                                continue;
                            SchemaReference ref = entry.getValue();
                            String json = hasKnownHashes && alreadyDecodedHashes.contains(ref.schemaSha256())
                                    ? null : ref.schemaJson();
                            refs.add(new GenerationStreamSchemaRef(genId, dsId, ref.schemaSha256(), json));
                        }
                    }
                }
            }
            return refs;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot batch-load archived datastream schemas", e);
        }
    }

    private Map<Long, SchemaReference> loadSidecarSchemaMap(Connection connection, UUID generationId)
            throws SQLException {
        if (generationId == null)
            return Map.of();
        Map<Long, SchemaReference> cached = sidecarSchemasCache.get(generationId);
        if (cached != null)
            return cached;
        return loadSidecarSchemaMaps(connection, List.of(generationId)).getOrDefault(generationId, Map.of());
    }

    private Map<UUID, Map<Long, SchemaReference>> loadSidecarSchemaMaps(
            Connection connection, Collection<UUID> generationIds) throws SQLException {
        Map<UUID, Map<Long, SchemaReference>> result = new HashMap<>();
        List<UUID> misses = new ArrayList<>();
        for (UUID genId : generationIds) {
            if (genId == null)
                continue;
            Map<Long, SchemaReference> cached = sidecarSchemasCache.get(genId);
            if (cached != null) {
                result.put(genId, cached);
            } else {
                misses.add(genId);
            }
        }
        if (misses.isEmpty())
            return result;
        if (resourceConfig == null || resourceConfig.rootDirectory == null || resourceConfig.rootDirectory.isBlank())
            return result;
        Path realRoot;
        try {
            realRoot = Path.of(resourceConfig.rootDirectory).toRealPath();
        } catch (IOException e) {
            return result;
        }
        Map<UUID, String[]> sidecarMetaByGen = new HashMap<>();
        java.sql.Array missArr = connection.createArrayOf("uuid", misses.toArray(UUID[]::new));
        try (PreparedStatement stmt = connection.prepareStatement(
                "SELECT o.generation_id, o.relative_path, o.sha256 " +
                        "FROM oscar_archive_object o " +
                        "JOIN oscar_archive_generation g ON g.id = o.generation_id " +
                        "WHERE o.generation_id = ANY (?::uuid[]) AND o.kind = 'DATASTREAM_SCHEMAS' " +
                        "AND o.state = 'ACTIVE' " +
                        "AND g.store_key = ? AND g.id_scope = ?")) {
            stmt.setArray(1, missArr);
            stmt.setString(2, storeKey);
            stmt.setInt(3, idScope);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    UUID genId = rs.getObject(1, UUID.class);
                    String rel = rs.getString(2);
                    String expectedSha = rs.getString(3);
                    if (genId != null && rel != null && !rel.isBlank()) {
                        sidecarMetaByGen.put(genId, new String[]{rel, expectedSha});
                    }
                }
            }
        } finally {
            freeQuietly(missArr);
        }
        for (Map.Entry<UUID, String[]> entry : sidecarMetaByGen.entrySet()) {
            UUID genId = entry.getKey();
            String rel = entry.getValue()[0];
            String expectedSha = entry.getValue()[1];
            Path readable = resolveReadableArchiveFile(realRoot, Path.of(rel));
            if (readable == null) {
                throw new IllegalStateException("Archive schema sidecar is missing or escapes archive root: " + rel);
            }
            Map<Long, SchemaReference> parsed = readSchemaSnapshotSidecar(readable, expectedSha);
            if (!parsed.isEmpty()) {
                sidecarSchemasCache.put(genId, parsed);
                result.put(genId, parsed);
            }
        }
        return result;
    }

    private static final int MAX_SIDECAR_SCHEMA_BYTES = 64 * 1024 * 1024;

    private static Map<Long, SchemaReference> readSchemaSnapshotSidecar(Path sidecarPath, String expectedSha256) {
        try {
            byte[] compressed;
            java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
            try (var rawIn = Files.newInputStream(sidecarPath);
                 var out = new java.io.ByteArrayOutputStream()) {
                byte[] buf = new byte[ArchiveExporter.SHA256_READ_BUFFER_BYTES];
                int read;
                int total = 0;
                while ((read = rawIn.read(buf)) >= 0) {
                    total += read;
                    if (total > MAX_SIDECAR_SCHEMA_BYTES) {
                        throw new IllegalStateException("Archive schema sidecar exceeds maximum allowed size: " + sidecarPath);
                    }
                    digest.update(buf, 0, read);
                    out.write(buf, 0, read);
                }
                compressed = out.toByteArray();
            }
            if (expectedSha256 != null && !expectedSha256.isBlank()) {
                String actualSha = java.util.HexFormat.of().formatHex(digest.digest());
                if (!expectedSha256.equalsIgnoreCase(actualSha)) {
                    throw new IllegalStateException("Archive schema sidecar checksum mismatch for " + sidecarPath +
                            ": expected " + expectedSha256 + " but found " + actualSha);
                }
            }
            try (var gzIn = new GZIPInputStream(new java.io.ByteArrayInputStream(compressed),
                         ArchiveExporter.SHA256_READ_BUFFER_BYTES);
                 var reader = new InputStreamReader(gzIn, StandardCharsets.UTF_8)) {
                JsonElement rootElem = JsonParser.parseReader(reader);
                if (rootElem == null || !rootElem.isJsonObject())
                    return Map.of();
                JsonArray arr = rootElem.getAsJsonObject().getAsJsonArray("schemas");
                if (arr == null || arr.isEmpty())
                    return Map.of();
                Map<Long, SchemaReference> map = new HashMap<>(arr.size() * 2);
                for (JsonElement elem : arr) {
                    if (!elem.isJsonObject())
                        continue;
                    JsonObject obj = elem.getAsJsonObject();
                    JsonElement dsElem = obj.get("dataStreamId");
                    JsonElement jsonElem = obj.get("json");
                    if (dsElem == null || !dsElem.isJsonPrimitive() || jsonElem == null || !jsonElem.isJsonPrimitive())
                        continue;
                    long dsId = dsElem.getAsLong();
                    String json = jsonElem.getAsString();
                    if (json != null && !json.isBlank()) {
                        map.put(dsId, new SchemaReference(computeSchemaSha256(json), json));
                    }
                }
                return Map.copyOf(map);
            }
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read archive schema sidecar: " + sidecarPath, e);
        }
    }

    public static String computeSchemaSha256(String schemaJson) {
        return sha256Hex(schemaJson);
    }

    public void recordPersistedSchemaBlobHashes(Collection<String> hashes) {
        if (hashes == null || hashes.isEmpty() || persistedSchemaBlobHashes.size() >= 4096)
            return;
        for (String hash : hashes) {
            if (hash != null && persistedSchemaBlobHashes.size() < 4096)
                persistedSchemaBlobHashes.add(hash);
        }
    }

    public record PointLookupStatus(boolean tombstoned, ArchivedOverlay overlay) {}

    /**
     * Checks both active/sealed observation tombstone status and overlay state
     * in a single PostgreSQL round trip, preserving tombstone precedence.
     */
    public PointLookupStatus lookupOverlayOrTombstone(long observationId, int scope, String profile) {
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
                    return new PointLookupStatus(false, null);
                if (result.getBoolean(1))
                    return new PointLookupStatus(true, null);
                UUID generationId = result.getObject(2, UUID.class);
                if (generationId == null)
                    return new PointLookupStatus(false, null);
                Long foi = result.getObject(4, Long.class);
                Instant phenomenon = UtcJdbcTime.getInstant(result, 5);
                Instant resultTime = UtcJdbcTime.getInstant(result, 6);
                ArchivedObservation observation = new ArchivedObservation(
                        scope, observationId, scope, result.getLong(3),
                        foi == null ? null : scope, foi, phenomenon,
                        resultTime, result.getString(7), profile);
                return new PointLookupStatus(false,
                        new ArchivedOverlay(generationId, result.getString(8), observation));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect archive overlay/tombstone state", e);
        }
    }

    private static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    public Optional<ArchivedObservation> overlay(long observationId, int scope, String profile) {
        return overlayWithGeneration(observationId, scope, profile).map(ArchivedOverlay::observation);
    }

    public Optional<ArchivedOverlay> overlayWithGeneration(long observationId, int scope, String profile) {
        try (Connection connection = connections.open()) {
            return overlayWithGeneration(connection, observationId, scope, profile, false);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read archive overlay", e);
        }
    }

    public Optional<ArchivedOverlay> overlayWithGeneration(Connection connection, long observationId,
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
                return Optional.of(new ArchivedOverlay(generationId, result.getString(7), observation));
            }
        }
    }

    /**
     * Convert a bounded page of legacy inline schemas without rewriting archive
     * files or blocking startup on an unbounded table migration. Each page is
     * independently atomic and safe to retry after a crash.
     */
    public int migrateLegacyOverlaySchemas(int limit) {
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
                            rows.add(new LegacySchema(result.getLong(1), json, sha256Hex(json)));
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

    public record OverlayBatchItem(UUID generationId, ArchivedObservation observation,
                                   String schemaJson, String schemaSha256,
                                   Integer baseSummaryMask, Long baseDataStreamId, Long baseFoiId) {
        public OverlayBatchItem(UUID generationId, ArchivedObservation observation,
                                String schemaJson, String schemaSha256) {
            this(generationId, observation, schemaJson, schemaSha256, null, null, null);
        }
    }

    /**
     * Inserts any uncached schema blobs in ascending {@code schemaSha256} order
     * before the caller locks {@code oscar_obs_overlay} rows, preserving the
     * global lock order required by concurrent legacy-schema migration.
     */
    public void ensureSchemaBlobsPersisted(Connection connection,
                                           Map<String, String> schemaJsonByHash) throws SQLException {
        if (schemaJsonByHash == null || schemaJsonByHash.isEmpty())
            return;
        List<Map.Entry<String, String>> pending = schemaJsonByHash.entrySet().stream()
                .filter(entry -> entry.getKey() != null && entry.getValue() != null &&
                        !persistedSchemaBlobHashes.contains(entry.getKey()))
                .sorted(Map.Entry.comparingByKey())
                .toList();
        if (pending.isEmpty())
            return;
        try (PreparedStatement blob = connection.prepareStatement(
                "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) VALUES (?, ?::jsonb) " +
                        "ON CONFLICT (schema_sha256) DO NOTHING")) {
            for (Map.Entry<String, String> entry : pending) {
                blob.setString(1, entry.getKey());
                blob.setString(2, entry.getValue());
                blob.addBatch();
            }
            blob.executeBatch();
        }
    }

    /**
     * Batch-upserts generation-owned overlays and updates {@code oscar_obs_latest}
     * within a caller-owned transaction after {@link #ensureSchemaBlobsPersisted}
     * and {@link #lockForMutation(Connection, Collection)} have completed.
     */
    public void upsertOverlaysBatch(Connection connection, List<OverlayBatchItem> items) throws SQLException {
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
            for (OverlayBatchItem item : items) {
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
            for (OverlayBatchItem item : items) {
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
                setNullableDouble(latestUpdate, 7, point != null ? point.lat() : null);
                setNullableDouble(latestUpdate, 8, point != null ? point.lon() : null);
                setNullableDouble(latestUpdate, 9, point != null ? point.alt() : null);
                latestUpdate.setString(10, storeKey);
                latestUpdate.setInt(11, idScope);
                latestUpdate.setLong(12, observation.dataStreamId());
                latestUpdate.setLong(13, observation.id());
                latestUpdate.addBatch();
            }
            latestUpdate.executeBatch();
        }
        invalidateMutationBreakdownCache();
    }

    public void upsertOverlay(UUID generationId, ArchivedObservation observation, String schemaJson) {
        if (schemaJson == null || schemaJson.isBlank())
            throw new IllegalArgumentException("Archived observation overlays require an immutable schema snapshot");
        String schemaHash = sha256Hex(schemaJson);
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                lockForMutation(connection, observation.id());
                upsertOverlay(connection, generationId, observation, schemaJson, schemaHash);
                connection.commit();
                invalidateMutationBreakdownCache();
                recordPersistedSchemaBlobHashes(List.of(schemaHash));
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
    public void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson) throws SQLException {
        if (schemaJson == null || schemaJson.isBlank())
            throw new IllegalArgumentException("Archived observation overlays require an immutable schema snapshot");
        upsertOverlay(connection, generationId, observation, schemaJson, sha256Hex(schemaJson));
    }

    public void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson,
                              String schemaHash) throws SQLException {
        upsertOverlay(connection, generationId, observation, schemaJson, schemaHash, null, null, null);
    }

    public void upsertOverlay(Connection connection, UUID generationId,
                              ArchivedObservation observation, String schemaJson,
                              String schemaHash, Integer baseSummaryMask,
                              Long baseDataStreamId, Long baseFoiId) throws SQLException {
        if (schemaJson == null || schemaJson.isBlank())
            throw new IllegalArgumentException("Archived observation overlays require an immutable schema snapshot");
        if (schemaHash == null || schemaHash.isBlank())
            schemaHash = sha256Hex(schemaJson);
        if (!persistedSchemaBlobHashes.contains(schemaHash)) {
            try (PreparedStatement blob = connection.prepareStatement(
                    "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) VALUES (?, ?::jsonb) " +
                            "ON CONFLICT (schema_sha256) DO NOTHING")) {
                blob.setString(1, schemaHash);
                blob.setString(2, schemaJson);
                blob.executeUpdate();
            }
        }
        upsertOverlaysBatch(connection, List.of(
                new OverlayBatchItem(generationId, observation, schemaJson, schemaHash,
                        baseSummaryMask, baseDataStreamId, baseFoiId)));
    }

    public Set<Long> activeTombstonedObservationIds(Connection connection,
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

    public boolean isTombstoned(long observationId) {
        try (Connection connection = connections.open()) {
            return isTombstoned(connection, observationId);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read archive tombstone", e);
        }
    }

    public boolean isTombstoned(Connection connection, long observationId) throws SQLException {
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

    public boolean hasObservationMutations() {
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

    public record MutationCounts(long overlayCount, long tombstoneCount) {
        public long total() {
            if (overlayCount >= Long.MAX_VALUE - tombstoneCount)
                return Long.MAX_VALUE;
            return overlayCount + tombstoneCount;
        }
    }

    /**
     * Returns the number of active/sealed overlays and observation tombstones
     * affecting the requested {@code dataStreams} (or all streams when {@code null}).
     */
    public long countObservationMutations(Set<Long> dataStreams) {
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
    public MutationCounts countObservationMutationBreakdownCached(Set<Long> dataStreams) {
        if (dataStreams != null && dataStreams.isEmpty())
            return new MutationCounts(0L, 0L);
        Set<Long> cacheKey = dataStreams == null ? ALL_STREAMS_CACHE_KEY : Set.copyOf(dataStreams);
        long epochBefore = mutationEpoch();
        long nowNanos = System.nanoTime();
        CachedMutationCounts cached = mutationBreakdownCache.get(cacheKey);
        if (cached != null && cached.epoch() == epochBefore && nowNanos < cached.expiresAtNanos()) {
            return cached.counts();
        }
        MutationCounts counts = countObservationMutationBreakdown(dataStreams);
        if (mutationEpoch() == epochBefore) {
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
    public MutationCounts countObservationMutationBreakdown(Set<Long> dataStreams) {
        if (dataStreams != null && dataStreams.isEmpty())
            return new MutationCounts(0L, 0L);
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
                            ? new MutationCounts(result.getLong(1), result.getLong(2))
                            : new MutationCounts(0L, 0L);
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
    public Map<Long, ArchivedOverlay> loadVerifiedColdLatestByDataStream(int scope, Set<Long> dataStreams) {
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
        Map<Long, ArchivedOverlay> byStream = new HashMap<>();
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
                        byStream.put(dsId, new ArchivedOverlay(genId, schemaJson, obs));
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
     * Prunes candidate generations whose per-datastream summary counters prove
     * zero matching rows (or filters to the exact generation recorded in
     * {@code oscar_event_locator} when {@code exactEventId} is present).
     */
    public List<ArchiveGeneration> pruneZeroMatchSummaryCandidates(
            List<ArchiveGeneration> candidates, Set<Long> dataStreams,
            String summaryExpr, String exactEventId) {
        if (candidates == null || candidates.isEmpty())
            return List.of();
        List<ArchiveGeneration> working = candidates;
        if (exactEventId != null && !exactEventId.isEmpty()) {
            String locatorSql = "SELECT generation_id FROM oscar_event_locator " +
                    "WHERE store_key=? AND id_scope=? AND public_id=? AND state='ACTIVE' " +
                    "AND generation_id IS NOT NULL";
            try (Connection connection = connections.open();
                 PreparedStatement statement = connection.prepareStatement(locatorSql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setString(3, exactEventId);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        UUID targetGen = result.getObject(1, UUID.class);
                        if (targetGen != null) {
                            working = working.stream()
                                    .filter(g -> targetGen.equals(g.id()))
                                    .toList();
                            if (working.isEmpty())
                                return List.of();
                        }
                    }
                }
            } catch (SQLException ignored) {
                // Fall back to full candidate list if locator lookup fails.
            }
        }
        if (summaryExpr == null)
            return working;
        if ("0::bigint".equals(summaryExpr))
            return List.of();

        boolean filterStreams = dataStreams != null;
        boolean zeroOnOmitted = JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(summaryExpr);
        String sql = "SELECT s.generation_id FROM oscar_archive_schema s WHERE " +
                "s.generation_id=ANY (?::uuid[])" +
                (filterStreams ? " AND s.datastream_id=ANY (?::bigint[])" : "") +
                " GROUP BY s.generation_id " +
                "HAVING BOOL_AND(s.summary_populated) AND COALESCE(SUM(" + summaryExpr + "), 0) = 0";
        Set<UUID> prune = new HashSet<>();
        Set<UUID> seenInSchema = new HashSet<>();
        Set<UUID> sparseComplete = Set.of();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            sparseComplete = loadSparseCompleteTelemetryGenerationIds(connection, working);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int offset = 0; offset < working.size(); offset += SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + SUMMARY_GENERATION_BATCH_SIZE, working.size());
                    UUID[] batchIds = new UUID[end - offset];
                    for (int i = offset; i < end; i++)
                        batchIds[i - offset] = working.get(i).id();
                    java.sql.Array genArray = connection.createArrayOf("uuid", batchIds);
                    try {
                        statement.setArray(1, genArray);
                        if (streamArray != null)
                            statement.setArray(2, streamArray);
                        try (ResultSet result = statement.executeQuery()) {
                            while (result.next()) {
                                UUID gid = result.getObject(1, UUID.class);
                                prune.add(gid);
                            }
                        }
                    } finally {
                        genArray.free();
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
            }
            if (zeroOnOmitted && !sparseComplete.isEmpty()) {
                // Any sparse-complete RAW_TELEMETRY generation with NO matching row in
                // oscar_archive_schema has exact 0 across all signal counters.
                java.sql.Array sparseArr = connection.createArrayOf("uuid", sparseComplete.toArray(UUID[]::new));
                java.sql.Array dsArr = filterStreams
                        ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                        : null;
                try (PreparedStatement presentStmt = connection.prepareStatement(
                        "SELECT DISTINCT generation_id FROM oscar_archive_schema " +
                                "WHERE generation_id = ANY (?::uuid[])" +
                                (filterStreams ? " AND datastream_id = ANY (?::bigint[])" : ""))) {
                    presentStmt.setArray(1, sparseArr);
                    if (dsArr != null)
                        presentStmt.setArray(2, dsArr);
                    try (ResultSet rs = presentStmt.executeQuery()) {
                        while (rs.next())
                            seenInSchema.add(rs.getObject(1, UUID.class));
                    }
                } finally {
                    freeQuietly(sparseArr);
                    freeQuietly(dsArr);
                }
                for (UUID gid : sparseComplete) {
                    if (!seenInSchema.contains(gid)) {
                        prune.add(gid);
                    }
                }
            } else if (!zeroOnOmitted && !sparseComplete.isEmpty()) {
                prune.removeAll(sparseComplete);
            }
        } catch (SQLException e) {
            return working;
        }
        return prune.isEmpty() ? working : working.stream().filter(g -> !prune.contains(g.id())).toList();
    }

    private Set<UUID> loadSparseCompleteTelemetryGenerationIds(
            Connection connection, List<ArchiveGeneration> candidates) throws SQLException {
        List<UUID> telemetryIds = new ArrayList<>();
        for (ArchiveGeneration gen : candidates) {
            if (TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(gen.profile())) {
                telemetryIds.add(gen.id());
            }
        }
        if (telemetryIds.isEmpty())
            return Set.of();
        Set<UUID> sparse = new HashSet<>(telemetryIds.size() * 2);
        for (int offset = 0; offset < telemetryIds.size(); offset += SUMMARY_GENERATION_BATCH_SIZE) {
            int end = Math.min(offset + SUMMARY_GENERATION_BATCH_SIZE, telemetryIds.size());
            UUID[] batch = telemetryIds.subList(offset, end).toArray(UUID[]::new);
            java.sql.Array arr = connection.createArrayOf("uuid", batch);
            try (PreparedStatement stmt = connection.prepareStatement(
                    "SELECT id FROM oscar_archive_generation " +
                            "WHERE id = ANY (?::uuid[]) AND telemetry_summary_complete = true")) {
                stmt.setArray(1, arr);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next())
                        sparse.add(rs.getObject(1, UUID.class));
                }
            } finally {
                freeQuietly(arr);
            }
        }
        return sparse;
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

    /**
     * Prunes zero-match archive generations using {@code oscar_archive_schema}
     * summary counters (or {@code oscar_event_locator} when {@code exactEventId}
     * is present), and slices surviving clusters into a bounded {@code primaryCandidates}
     * prefix that satisfies {@code readerLimit} plus a lazy {@code overflowCandidates}
     * remainder.
     */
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
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, readerLimit, readerLimit,
                hasMutations, summarySpec, exactEventId);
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
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, callerLimit, readerLimit,
                hasMutations, summarySpec, exactEventId, null);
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
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, callerLimit, readerLimit,
                hasMutations, summarySpec, exactEventId, exactMutatedMatchResolver, 0L, null);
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
        return selectSummaryMatchedCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, descending, callerLimit, readerLimit,
                hasMutations, summarySpec, null, exactEventId,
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
        if (candidates == null || candidates.isEmpty())
            return new CandidateSelectionPlan(List.of(), List.of());

        List<ArchiveGeneration> working = candidates;
        if (exactEventId != null && !exactEventId.isEmpty()) {
            String locatorSql = "SELECT generation_id FROM oscar_event_locator " +
                    "WHERE store_key=? AND id_scope=? AND public_id=? AND state='ACTIVE' " +
                    "AND generation_id IS NOT NULL";
            try (Connection connection = connections.open();
                 PreparedStatement statement = connection.prepareStatement(locatorSql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setString(3, exactEventId);
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        UUID targetGen = result.getObject(1, UUID.class);
                        if (targetGen != null) {
                            working = working.stream()
                                    .filter(g -> targetGen.equals(g.id()))
                                    .toList();
                            if (working.isEmpty())
                                return new CandidateSelectionPlan(List.of(), List.of());
                        }
                    }
                }
            } catch (SQLException ignored) {
                // Fall back to full candidate list if locator lookup fails.
            }
        }

        if (summarySpec == null && timeContainedSpec == null)
            return new CandidateSelectionPlan(working, List.of());
        if (summarySpec != null &&
                "0::bigint".equals(summarySpec.upperBoundExpr()) &&
                "true".equals(summarySpec.exactReadyExpr()))
            return new CandidateSelectionPlan(List.of(), List.of());

        String upperExpr = summarySpec != null ? summarySpec.upperBoundExpr() : timeContainedSpec.upperBoundExpr();
        String exactReadyExpr = summarySpec != null ? summarySpec.exactReadyExpr() : "false";
        String exactExpr = summarySpec != null ? summarySpec.exactExpr() : "0::bigint";
        boolean checkTimeContained = timeContainedSpec != null &&
                !timeContainedSpec.requiredTimeFields().isEmpty();
        String tcReadyExpr = checkTimeContained
                ? "((" + timeContainedSpec.exactReadyExpr() + ") AND ((" +
                  timeContainedSpec.upperBoundExpr() + ") = 0 OR (" +
                  buildRequiredTimeFieldsSchemaSql(timeContainedSpec.requiredTimeFields()) + ")))"
                : "false";
        String tcExactExpr = checkTimeContained ? timeContainedSpec.exactExpr() : "0::bigint";

        boolean filterStreams = dataStreams != null;
        String sql = "SELECT s.generation_id, " +
                "BOOL_AND(s.summary_populated), " +
                "COALESCE(SUM(" + upperExpr + "), 0)::bigint, " +
                "BOOL_AND(" + exactReadyExpr + "), " +
                "COALESCE(SUM(" + exactExpr + "), 0)::bigint" +
                (checkTimeContained
                        ? ", BOOL_AND(" + tcReadyExpr + "), COALESCE(SUM(" + tcExactExpr + "), 0)::bigint"
                        : "") +
                " FROM oscar_archive_schema s " +
                (checkTimeContained ? "LEFT JOIN oscar_archive_schema_blob b ON b.schema_sha256 = s.schema_sha256 " : "") +
                "WHERE s.generation_id=ANY (?::uuid[])" +
                (filterStreams ? " AND s.datastream_id=ANY (?::bigint[])" : "") +
                " GROUP BY s.generation_id";

        Map<UUID, Boolean> populatedByGen = new HashMap<>();
        Map<UUID, Long> upperByGen = new HashMap<>();
        Map<UUID, Boolean> exactReadyByGen = new HashMap<>();
        Map<UUID, Long> exactByGen = new HashMap<>();
        Map<UUID, Boolean> tcReadyByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Map<UUID, Long> tcExactByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Set<UUID> sparseComplete = Set.of();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            sparseComplete = loadSparseCompleteTelemetryGenerationIds(connection, working);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int offset = 0; offset < working.size(); offset += SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + SUMMARY_GENERATION_BATCH_SIZE, working.size());
                    UUID[] batchIds = new UUID[end - offset];
                    for (int i = offset; i < end; i++)
                        batchIds[i - offset] = working.get(i).id();
                    java.sql.Array genArray = connection.createArrayOf("uuid", batchIds);
                    try {
                        statement.setArray(1, genArray);
                        if (streamArray != null)
                            statement.setArray(2, streamArray);
                        try (ResultSet result = statement.executeQuery()) {
                            while (result.next()) {
                                UUID genId = result.getObject(1, UUID.class);
                                populatedByGen.put(genId, result.getBoolean(2));
                                upperByGen.put(genId, result.getLong(3));
                                exactReadyByGen.put(genId, result.getBoolean(4));
                                exactByGen.put(genId, result.getLong(5));
                                if (checkTimeContained) {
                                    tcReadyByGen.put(genId, result.getBoolean(6));
                                    tcExactByGen.put(genId, result.getLong(7));
                                }
                            }
                        }
                    } finally {
                        genArray.free();
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
            }
        } catch (SQLException e) {
            return new CandidateSelectionPlan(working, List.of());
        }

        if (!sparseComplete.isEmpty()) {
            boolean zeroOnOmitted = JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(upperExpr)
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(exactExpr);
            boolean tcZeroOnOmitted = checkTimeContained
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(tcExactExpr);
            boolean pureRowCountAllStreams = !filterStreams
                    && "COALESCE(s.row_count, 0)".equals(upperExpr)
                    && "COALESCE(s.row_count, 0)".equals(exactExpr);
            for (ArchiveGeneration gen : working) {
                UUID genId = gen.id();
                if (!sparseComplete.contains(genId))
                    continue;
                if (zeroOnOmitted) {
                    if (!populatedByGen.containsKey(genId)) {
                        populatedByGen.put(genId, Boolean.TRUE);
                        upperByGen.put(genId, 0L);
                        exactReadyByGen.put(genId, Boolean.TRUE);
                        exactByGen.put(genId, 0L);
                        if (tcZeroOnOmitted) {
                            tcReadyByGen.put(genId, Boolean.TRUE);
                            tcExactByGen.put(genId, 0L);
                        }
                    }
                } else if (pureRowCountAllStreams) {
                    populatedByGen.put(genId, Boolean.TRUE);
                    upperByGen.put(genId, gen.rowCount());
                    exactReadyByGen.put(genId, Boolean.TRUE);
                    exactByGen.put(genId, gen.rowCount());
                } else {
                    populatedByGen.remove(genId);
                    upperByGen.remove(genId);
                    exactReadyByGen.remove(genId);
                    exactByGen.remove(genId);
                    if (checkTimeContained) {
                        tcReadyByGen.remove(genId);
                        tcExactByGen.remove(genId);
                    }
                }
            }
        }

        if (checkTimeContained) {
            for (ArchiveGeneration gen : working) {
                UUID genId = gen.id();
                if (!Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                        Boolean.TRUE.equals(tcReadyByGen.get(genId)) &&
                        isGenerationInsideTimeContainedBounds(gen, timeContainedSpec)) {
                    exactReadyByGen.put(genId, Boolean.TRUE);
                    exactByGen.put(genId, tcExactByGen.getOrDefault(genId, 0L));
                }
            }
        }

        List<ArchiveGeneration> surviving = new ArrayList<>();
        for (ArchiveGeneration generation : working) {
            UUID genId = generation.id();
            boolean populated = Boolean.TRUE.equals(populatedByGen.get(genId));
            long upper = upperByGen.getOrDefault(genId, 0L);
            if (populated && upper == 0L)
                continue;
            surviving.add(generation);
        }
        if (surviving.isEmpty())
            return new CandidateSelectionPlan(List.of(), List.of());

        boolean boundedTarget = callerLimit != Long.MAX_VALUE && readerLimit != Long.MAX_VALUE;
        boolean canSkipClusters = boundedTarget && offsetForSkip > 0L && preClusterPrecedingNonColdCount != null;
        if (!hasMutations && !canSkipClusters && (!boundedTarget || surviving.size() <= 1))
            return new CandidateSelectionPlan(surviving, List.of());

        List<List<ArchiveGeneration>> clusters = groupDisjointClusters(surviving);
        if (descending)
            java.util.Collections.reverse(clusters);
        if (!hasMutations && !canSkipClusters && clusters.size() <= 1)
            return new CandidateSelectionPlan(surviving, List.of());

        Map<UUID, Set<Long>> mutatedByGen = hasMutations
                ? mutatedObservationIdsByGeneration(
                        surviving.stream().map(ArchiveGeneration::id).toList())
                : Map.of();
        if (mutatedByGen.isEmpty() && !canSkipClusters && (!boundedTarget || clusters.size() <= 1))
            return new CandidateSelectionPlan(surviving, List.of());

        long targetMatches = boundedTarget ? Math.max(1L, Math.min(callerLimit, readerLimit)) : Long.MAX_VALUE;
        Map<UUID, Long> exactMutatedMatches = new HashMap<>();
        if (exactMutatedMatchResolver != null && !mutatedByGen.isEmpty()) {
            int resolveLimit = clusters.size();
            if (boundedTarget) {
                long fastGuaranteed = 0L;
                for (int i = 0; i < clusters.size(); i++) {
                    List<ArchiveGeneration> cluster = clusters.get(i);
                    boolean clusterExact = true;
                    long clusterExactSum = 0L;
                    for (ArchiveGeneration gen : cluster) {
                        UUID genId = gen.id();
                        long mutatedCount = mutatedByGen.getOrDefault(genId, Set.of()).size();
                        if (Boolean.TRUE.equals(populatedByGen.get(genId)) &&
                                Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                                isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                                isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                            long exactUnmutated = Math.max(0L, exactByGen.getOrDefault(genId, 0L) - mutatedCount);
                            clusterExactSum = saturateAddLong(clusterExactSum, exactUnmutated);
                        } else {
                            clusterExact = false;
                            break;
                        }
                    }
                    if (clusterExact) {
                        fastGuaranteed = saturateAddLong(fastGuaranteed, clusterExactSum);
                        if (fastGuaranteed >= targetMatches) {
                            resolveLimit = i + 1;
                            break;
                        }
                    }
                }
            }

            List<ArchiveGeneration> eligibleMutated = new ArrayList<>();
            Map<UUID, Integer> lastGenClusterIndex = new HashMap<>();
            for (int i = 0; i < resolveLimit; i++) {
                List<ArchiveGeneration> cluster = clusters.get(i);
                for (ArchiveGeneration gen : cluster) {
                    UUID genId = gen.id();
                    if (!mutatedByGen.getOrDefault(genId, Set.of()).isEmpty() &&
                            Boolean.TRUE.equals(populatedByGen.get(genId)) &&
                            Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                            isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                            isGenerationResultTimeFullyContained(gen, resultTimeFilter) &&
                            exactByGen.getOrDefault(genId, 0L) > 0L) {
                        eligibleMutated.add(gen);
                        lastGenClusterIndex.put(genId, i);
                    }
                }
            }

            int nextClusterToCheck = 0;
            long resolvedGuaranteed = 0L;
            int chunkSize = boundedTarget && targetMatches <= 128
                    ? 8
                    : (boundedTarget && targetMatches <= 2048 ? 16 : 256);
            int start = 0;
            while (start < eligibleMutated.size()) {
                int end = Math.min(eligibleMutated.size(), start + chunkSize);
                List<ArchiveGeneration> chunk = eligibleMutated.subList(start, end);
                exactMutatedMatches.putAll(exactMutatedMatchResolver.apply(chunk, mutatedByGen));
                if (boundedTarget) {
                    boolean moreChunksRemain = end < eligibleMutated.size();
                    int safeClusterExclusive = moreChunksRemain
                            ? lastGenClusterIndex.getOrDefault(eligibleMutated.get(end).id(), resolveLimit)
                            : resolveLimit;
                    while (nextClusterToCheck < safeClusterExclusive) {
                        List<ArchiveGeneration> cluster = clusters.get(nextClusterToCheck);
                        boolean clusterExact = true;
                        long clusterExactSum = 0L;
                        for (ArchiveGeneration gen : cluster) {
                            UUID genId = gen.id();
                            long mutatedCount = mutatedByGen.getOrDefault(genId, Set.of()).size();
                            if (Boolean.TRUE.equals(populatedByGen.get(genId)) &&
                                    Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                                    isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                                    isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                                long exactVal = exactByGen.getOrDefault(genId, 0L);
                                long exactUnmutated = exactMutatedMatches.containsKey(genId)
                                        ? Math.max(0L, exactVal - exactMutatedMatches.get(genId))
                                        : Math.max(0L, exactVal - mutatedCount);
                                clusterExactSum = saturateAddLong(clusterExactSum, exactUnmutated);
                            } else {
                                clusterExact = false;
                            }
                        }
                        nextClusterToCheck++;
                        if (clusterExact)
                            resolvedGuaranteed = saturateAddLong(resolvedGuaranteed, clusterExactSum);
                    }
                    if (resolvedGuaranteed >= targetMatches)
                        break;
                }
                start = end;
                if (chunkSize < 256) {
                    chunkSize = Math.min(256, chunkSize * 2);
                }
            }
        }

        long skippedExactRows = 0L;
        int startClusterIndex = 0;
        if (canSkipClusters) {
            while (startClusterIndex < clusters.size()) {
                List<ArchiveGeneration> rawCluster = clusters.get(startClusterIndex);
                boolean clusterExactForSkip = true;
                long clusterExactRemaining = 0L;
                Instant clusterMinStart = null;
                Instant clusterMaxEnd = null;
                for (ArchiveGeneration gen : rawCluster) {
                    if (gen.start() == null || gen.end() == null) {
                        clusterExactForSkip = false;
                        break;
                    }
                    if (clusterMinStart == null || gen.start().isBefore(clusterMinStart))
                        clusterMinStart = gen.start();
                    if (clusterMaxEnd == null || gen.end().isAfter(clusterMaxEnd))
                        clusterMaxEnd = gen.end();
                    UUID genId = gen.id();
                    Set<Long> genMutated = mutatedByGen.getOrDefault(genId, Set.of());
                    if (!Boolean.TRUE.equals(populatedByGen.get(genId)) ||
                            !Boolean.TRUE.equals(exactReadyByGen.get(genId)) ||
                            !isGenerationWindowFullyContained(gen, phenomenonTimeFilter) ||
                            !isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                        clusterExactForSkip = false;
                        break;
                    }
                    long exactVal = exactByGen.getOrDefault(genId, 0L);
                    long exactRemaining;
                    if (genMutated.isEmpty()) {
                        exactRemaining = exactVal;
                    } else if (exactMutatedMatches.containsKey(genId)) {
                        exactRemaining = Math.max(0L, exactVal - exactMutatedMatches.get(genId));
                    } else {
                        clusterExactForSkip = false;
                        break;
                    }
                    clusterExactRemaining = saturateAddLong(clusterExactRemaining, exactRemaining);
                }
                if (!clusterExactForSkip || clusterMinStart == null || clusterMaxEnd == null)
                    break;
                if (clusterExactRemaining == 0L) {
                    startClusterIndex++;
                    continue;
                }
                long nonColdPreceding = preClusterPrecedingNonColdCount.applyAsLong(
                        clusterMinStart, clusterMaxEnd);
                if (nonColdPreceding < 0L)
                    break;
                long cumulativeRows = saturateAddLong(
                        nonColdPreceding, saturateAddLong(skippedExactRows, clusterExactRemaining));
                if (cumulativeRows <= offsetForSkip) {
                    skippedExactRows = saturateAddLong(skippedExactRows, clusterExactRemaining);
                    startClusterIndex++;
                } else {
                    break;
                }
            }
        }

        long remainingTargetMatches = boundedTarget
                ? Math.max(1L, targetMatches - skippedExactRows)
                : Long.MAX_VALUE;
        List<ArchiveGeneration> primary = new ArrayList<>();
        List<ArchiveGeneration> overflow = new ArrayList<>();
        long guaranteedMatches = 0L;
        long upperBoundMatches = 0L;
        int primaryClusterCount = 0;
        boolean fillOverflow = false;

        for (int clusterIdx = startClusterIndex; clusterIdx < clusters.size(); clusterIdx++) {
            List<ArchiveGeneration> rawCluster = clusters.get(clusterIdx);
            List<ArchiveGeneration> cluster = new ArrayList<>(rawCluster.size());
            for (ArchiveGeneration gen : rawCluster) {
                UUID genId = gen.id();
                if (exactMutatedMatches.containsKey(genId)) {
                    long exactRemaining = Math.max(0L,
                            exactByGen.getOrDefault(genId, 0L) - exactMutatedMatches.get(genId));
                    if (exactRemaining == 0L)
                        continue;
                }
                cluster.add(gen);
            }
            if (cluster.isEmpty())
                continue;
            if (!boundedTarget) {
                primary.addAll(cluster);
                continue;
            }
            if (fillOverflow) {
                overflow.addAll(cluster);
                continue;
            }
            primary.addAll(cluster);
            primaryClusterCount++;
            boolean clusterExact = true;
            long clusterExactSum = 0L;
            long clusterUpperSum = 0L;
            for (ArchiveGeneration gen : cluster) {
                UUID genId = gen.id();
                boolean populated = Boolean.TRUE.equals(populatedByGen.get(genId));
                long mutatedCount = mutatedByGen.getOrDefault(genId, Set.of()).size();
                if (exactMutatedMatches.containsKey(genId)) {
                    long exactRemaining = Math.max(0L,
                            exactByGen.getOrDefault(genId, 0L) - exactMutatedMatches.get(genId));
                    clusterUpperSum = saturateAddLong(clusterUpperSum, exactRemaining);
                    clusterExactSum = saturateAddLong(clusterExactSum, exactRemaining);
                    continue;
                }
                long upper = populated ? upperByGen.getOrDefault(genId, 0L) : remainingTargetMatches;
                clusterUpperSum = saturateAddLong(clusterUpperSum, Math.max(0L, upper - mutatedCount));
                if (clusterExact &&
                        Boolean.TRUE.equals(exactReadyByGen.get(genId)) &&
                        isGenerationWindowFullyContained(gen, phenomenonTimeFilter) &&
                        isGenerationResultTimeFullyContained(gen, resultTimeFilter)) {
                    long exactUnmutated = Math.max(0L, exactByGen.getOrDefault(genId, 0L) - mutatedCount);
                    clusterExactSum = saturateAddLong(clusterExactSum, exactUnmutated);
                } else {
                    clusterExact = false;
                }
            }
            upperBoundMatches = saturateAddLong(upperBoundMatches, clusterUpperSum);
            if (clusterExact)
                guaranteedMatches = saturateAddLong(guaranteedMatches, clusterExactSum);

            if (guaranteedMatches >= remainingTargetMatches) {
                break;
            }
            if (upperBoundMatches >= remainingTargetMatches && primaryClusterCount >= 4) {
                fillOverflow = true;
            }
        }

        primary.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(ArchiveGeneration::id));
        overflow.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(ArchiveGeneration::id));
        return new CandidateSelectionPlan(primary, overflow, skippedExactRows);
    }

    private static List<List<ArchiveGeneration>> groupDisjointClusters(List<ArchiveGeneration> generations) {
        List<ArchiveGeneration> ordered = new ArrayList<>(generations);
        ordered.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::end)
                .thenComparing(ArchiveGeneration::id));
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
        return clusters;
    }

    private static long saturateAddLong(long a, long b) {
        if (a == Long.MAX_VALUE || b <= 0L)
            return a;
        long r = a + b;
        return r < 0L ? Long.MAX_VALUE : r;
    }

    public record ColdSummaryPlan(
            long summarizedCount,
            List<ArchiveGeneration> remainingCandidates,
            List<ArchiveGeneration> exactMutatedCandidates) {
        public ColdSummaryPlan(long summarizedCount, List<ArchiveGeneration> remainingCandidates) {
            this(summarizedCount, remainingCandidates, List.of());
        }
    }

    /**
     * Sums fully-contained generations directly from {@code oscar_archive_schema}
     * summary counters in PostgreSQL, records mutated interior generations whose
     * base matches must be subtracted by ID, and prunes zero-match generations.
     */
    public ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds, String summaryExpr) {
        if (summaryExpr == null)
            return new ColdSummaryPlan(0L, candidates == null ? List.of() : candidates, List.of());
        return summarizeColdCandidates(candidates, phenomenonTimeFilter, null,
                dataStreams, mutatedGenerationIds,
                new JsonCqlEvaluator.SummaryCounterSpec(summaryExpr, summaryExpr, "s.summary_populated"));
    }

    public ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec) {
        return summarizeColdCandidates(
                candidates, phenomenonTimeFilter, resultTimeFilter,
                dataStreams, mutatedGenerationIds, summarySpec, null);
    }

    public ColdSummaryPlan summarizeColdCandidates(
            List<ArchiveGeneration> candidates, TemporalFilter phenomenonTimeFilter,
            TemporalFilter resultTimeFilter,
            Set<Long> dataStreams, Set<UUID> mutatedGenerationIds,
            JsonCqlEvaluator.SummaryCounterSpec summarySpec,
            JsonCqlEvaluator.TimeContainedSummarySpec timeContainedSpec) {
        if (candidates == null || candidates.isEmpty() || (summarySpec == null && timeContainedSpec == null))
            return new ColdSummaryPlan(0L, candidates == null ? List.of() : candidates, List.of());
        if (summarySpec != null &&
                "0::bigint".equals(summarySpec.upperBoundExpr()) &&
                "true".equals(summarySpec.exactReadyExpr()))
            return new ColdSummaryPlan(0L, List.of(), List.of());
        String upperExpr = summarySpec != null ? summarySpec.upperBoundExpr() : timeContainedSpec.upperBoundExpr();
        String exactReadyExpr = summarySpec != null ? summarySpec.exactReadyExpr() : "false";
        String exactExpr = summarySpec != null ? summarySpec.exactExpr() : "0::bigint";
        boolean checkTimeContained = timeContainedSpec != null && !timeContainedSpec.requiredTimeFields().isEmpty();
        String tcReadyExpr = checkTimeContained
                ? "((" + timeContainedSpec.exactReadyExpr() + ") AND ((" +
                  timeContainedSpec.upperBoundExpr() + ") = 0 OR (" +
                  buildRequiredTimeFieldsSchemaSql(timeContainedSpec.requiredTimeFields()) + ")))"
                : "false";
        String tcExactExpr = checkTimeContained ? timeContainedSpec.exactExpr() : "0::bigint";

        boolean filterStreams = dataStreams != null;
        String sql = "SELECT s.generation_id, BOOL_AND(s.summary_populated), " +
                "COALESCE(SUM(" + upperExpr + "), 0)::bigint, " +
                "BOOL_AND(" + exactReadyExpr + "), " +
                "COALESCE(SUM(" + exactExpr + "), 0)::bigint, " +
                "BOOL_AND(" + tcReadyExpr + "), " +
                "COALESCE(SUM(" + tcExactExpr + "), 0)::bigint " +
                "FROM oscar_archive_schema s " +
                (checkTimeContained ? "LEFT JOIN oscar_archive_schema_blob b ON b.schema_sha256 = s.schema_sha256 " : "") +
                "WHERE s.generation_id=ANY (?::uuid[])" +
                (filterStreams ? " AND s.datastream_id=ANY (?::bigint[])" : "") +
                " GROUP BY s.generation_id";
        Map<UUID, Boolean> populatedByGen = new HashMap<>();
        Map<UUID, Long> upperByGen = new HashMap<>();
        Map<UUID, Boolean> exactReadyByGen = new HashMap<>();
        Map<UUID, Long> exactByGen = new HashMap<>();
        Map<UUID, Boolean> tcReadyByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Map<UUID, Long> tcExactByGen = checkTimeContained ? new HashMap<>() : Map.of();
        Set<UUID> sparseComplete = Set.of();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            sparseComplete = loadSparseCompleteTelemetryGenerationIds(connection, candidates);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int offset = 0; offset < candidates.size(); offset += SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + SUMMARY_GENERATION_BATCH_SIZE, candidates.size());
                    UUID[] batchIds = new UUID[end - offset];
                    for (int i = offset; i < end; i++)
                        batchIds[i - offset] = candidates.get(i).id();
                    java.sql.Array genArray = connection.createArrayOf("uuid", batchIds);
                    try {
                        statement.setArray(1, genArray);
                        if (streamArray != null)
                            statement.setArray(2, streamArray);
                        try (ResultSet result = statement.executeQuery()) {
                            while (result.next()) {
                                UUID genId = result.getObject(1, UUID.class);
                                populatedByGen.put(genId, result.getBoolean(2));
                                upperByGen.put(genId, result.getLong(3));
                                exactReadyByGen.put(genId, result.getBoolean(4));
                                exactByGen.put(genId, result.getLong(5));
                                if (checkTimeContained) {
                                    tcReadyByGen.put(genId, result.getBoolean(6));
                                    tcExactByGen.put(genId, result.getLong(7));
                                }
                            }
                        }
                    } finally {
                        genArray.free();
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
            }
        } catch (SQLException e) {
            return new ColdSummaryPlan(0L, candidates, List.of());
        }

        if (!sparseComplete.isEmpty()) {
            boolean zeroOnOmitted = JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(upperExpr)
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(exactExpr);
            boolean tcZeroOnOmitted = checkTimeContained
                    && JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(tcExactExpr);
            boolean pureRowCountAllStreams = !filterStreams
                    && "COALESCE(s.row_count, 0)".equals(upperExpr)
                    && "COALESCE(s.row_count, 0)".equals(exactExpr);
            for (ArchiveGeneration gen : candidates) {
                UUID genId = gen.id();
                if (!sparseComplete.contains(genId))
                    continue;
                if (zeroOnOmitted) {
                    if (!populatedByGen.containsKey(genId)) {
                        populatedByGen.put(genId, Boolean.TRUE);
                        upperByGen.put(genId, 0L);
                        exactReadyByGen.put(genId, Boolean.TRUE);
                        exactByGen.put(genId, 0L);
                        if (tcZeroOnOmitted) {
                            tcReadyByGen.put(genId, Boolean.TRUE);
                            tcExactByGen.put(genId, 0L);
                        }
                    }
                } else if (pureRowCountAllStreams) {
                    populatedByGen.put(genId, Boolean.TRUE);
                    upperByGen.put(genId, gen.rowCount());
                    exactReadyByGen.put(genId, Boolean.TRUE);
                    exactByGen.put(genId, gen.rowCount());
                } else {
                    populatedByGen.remove(genId);
                    upperByGen.remove(genId);
                    exactReadyByGen.remove(genId);
                    exactByGen.remove(genId);
                    if (checkTimeContained) {
                        tcReadyByGen.remove(genId);
                        tcExactByGen.remove(genId);
                    }
                }
            }
        }

        long summarized = 0L;
        List<ArchiveGeneration> remaining = new ArrayList<>();
        List<ArchiveGeneration> exactMutated = new ArrayList<>();
        for (ArchiveGeneration generation : candidates) {
            UUID genId = generation.id();
            boolean populated = Boolean.TRUE.equals(populatedByGen.get(genId));
            long upper = upperByGen.getOrDefault(genId, 0L);
            boolean exactReady = Boolean.TRUE.equals(exactReadyByGen.get(genId));
            long exact = exactByGen.getOrDefault(genId, 0L);
            boolean mutated = mutatedGenerationIds != null && mutatedGenerationIds.contains(genId);
            if (populated && upper == 0L) {
                continue; // Zero matching base rows in this generation even at window boundaries.
            }
            if (populated && exactReady &&
                    isGenerationWindowFullyContained(generation, phenomenonTimeFilter) &&
                    isGenerationResultTimeFullyContained(generation, resultTimeFilter)) {
                summarized = Math.addExact(summarized, exact);
                if (mutated && exact > 0L) {
                    exactMutated.add(generation);
                }
                continue;
            }
            if (checkTimeContained && populated &&
                    Boolean.TRUE.equals(tcReadyByGen.get(genId)) &&
                    isGenerationWindowFullyContained(generation, phenomenonTimeFilter) &&
                    isGenerationResultTimeFullyContained(generation, resultTimeFilter) &&
                    isGenerationInsideTimeContainedBounds(generation, timeContainedSpec)) {
                long tcExact = tcExactByGen.getOrDefault(genId, 0L);
                summarized = Math.addExact(summarized, tcExact);
                if (mutated && tcExact > 0L) {
                    exactMutated.add(generation);
                }
                continue;
            }
            remaining.add(generation);
        }
        return new ColdSummaryPlan(summarized, remaining, exactMutated);
    }

    private static boolean isGenerationInsideTimeContainedBounds(
            ArchiveGeneration generation, JsonCqlEvaluator.TimeContainedSummarySpec spec) {
        if (generation.start() == null || generation.end() == null)
            return false;
        Instant minStart = spec.minContainedWindowStart();
        if (minStart != null && generation.start().isBefore(minStart))
            return false;
        Instant maxEnd = spec.maxContainedWindowEnd();
        if (maxEnd != null && generation.end().isAfter(maxEnd))
            return false;
        return true;
    }

    private static String buildRequiredTimeFieldsSchemaSql(Set<String> requiredTimeFields) {
        List<String> checks = new ArrayList<>(requiredTimeFields.size());
        for (String field : requiredTimeFields) {
            String literal = switch (field) {
                case "startTime" -> "'[{\"name\":\"startTime\",\"type\":\"Time\"}]'::jsonb";
                case "endTime" -> "'[{\"name\":\"endTime\",\"type\":\"Time\"}]'::jsonb";
                case "samplingTime" -> "'[{\"name\":\"samplingTime\",\"type\":\"Time\"}]'::jsonb";
                default -> throw new IllegalArgumentException("Unsupported time summary field: " + field);
            };
            checks.add("COALESCE(s.schema_json, b.schema_json)->'recordSchema'->'fields' @> " + literal);
        }
        return checks.isEmpty() ? "false" : String.join(" AND ", checks);
    }

    private static boolean isGenerationWindowFullyContained(
            ArchiveGeneration generation, TemporalFilter filter) {
        if (filter == null)
            return true;
        if (filter.isLatestTime() || filter.isCurrentTime())
            return false;
        Instant min = filter.getMin();
        if (min != null && !Instant.MIN.equals(min)) {
            boolean lowerClosed = filter.getRange().lowerBoundType() == BoundType.CLOSED;
            if (lowerClosed ? generation.start().isBefore(min) : !generation.start().isAfter(min))
                return false;
        }
        Instant max = filter.getMax();
        if (max != null && !Instant.MAX.equals(max)) {
            // Every row in generation satisfies phenomenon_time < generation.end().
            if (generation.end().isAfter(max))
                return false;
        }
        return true;
    }

    private static boolean isGenerationResultTimeFullyContained(
            ArchiveGeneration generation, TemporalFilter filter) {
        if (filter == null)
            return true;
        if (filter.isLatestTime() || filter.isCurrentTime())
            return false;
        Instant min = filter.getMin();
        if (min != null && !Instant.MIN.equals(min)) {
            Instant minResult = generation.minResultTime();
            if (minResult == null)
                return false;
            boolean lowerClosed = filter.getRange().lowerBoundType() == BoundType.CLOSED;
            if (lowerClosed ? minResult.isBefore(min) : !minResult.isAfter(min))
                return false;
        }
        Instant max = filter.getMax();
        if (max != null && !Instant.MAX.equals(max)) {
            Instant maxResult = generation.maxResultTime();
            if (maxResult == null)
                return false;
            boolean upperClosed = filter.getRange().upperBoundType() == BoundType.CLOSED;
            if (upperClosed ? maxResult.isAfter(max) : !maxResult.isBefore(max))
                return false;
        }
        return true;
    }

    /** Returns whether this store has any generation visible to cold queries. */
    public boolean hasQueryVisibleGenerations() {
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM oscar_archive_generation " +
                        "WHERE store_key=? AND id_scope=? AND state IN ('ACTIVE','SEALED'))")) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect query-visible archive generations", e);
        }
    }

    /**
     * Resolves mutation membership for one bounded page of observation IDs.
     * This avoids retaining every historical tombstone and overlay in heap for
     * each query while preserving exact suppression of cold/hot base rows.
     */
    public Set<Long> mutatedObservationIds(Collection<Long> observationIds) {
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
    public Set<Long> tombstonedObservationIds(Collection<Long> observationIds) {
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
    public Stream<ArchivedOverlay> streamOverlays(int scope, ObsFilter filter,
                                                   Set<Long> dataStreams, Set<Long> fois) {
        return streamOverlays(scope, filter, dataStreams, fois, 1_000);
    }

    /**
     * A small first page avoids materializing hundreds of unused overlays for
     * short, unfiltered reads. Later pages grow to the usual bounded size.
     */
    public Stream<ArchivedOverlay> streamOverlays(int scope, ObsFilter filter,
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
    public long countMatchingOverlays(ObsFilter filter, Set<Long> dataStreams, Set<Long> fois) {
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
    private Map<UUID, Set<Long>> getOrLoadMutatedIdsSnapshot() {
        long mutEpochBefore = mutationEpoch();
        long genEpochBefore = generationEpoch();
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
        if (mutationEpoch() == mutEpochBefore && generationEpoch() == genEpochBefore) {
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
    public Map<UUID, Set<Long>> mutatedObservationIdsByGeneration(Collection<UUID> generationIds) {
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
                for (int offset = 0; offset < idList.size(); offset += SUMMARY_GENERATION_BATCH_SIZE) {
                    int end = Math.min(offset + SUMMARY_GENERATION_BATCH_SIZE, idList.size());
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
    public Set<Long> mutatedObservationIdsInGenerations(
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

    public record LegacyTombstoneTarget(long observationId, UUID generationId) {}

    public List<LegacyTombstoneTarget> loadObservationTombstonesMissingDataStream(int limit) {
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
        List<LegacyTombstoneTarget> targets = new ArrayList<>();
        try (Connection connection = connections.open();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            connection.setReadOnly(true);
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setInt(3, limit);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    targets.add(new LegacyTombstoneTarget(
                            result.getLong(1), result.getObject(2, UUID.class)));
                }
            }
            return targets;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect legacy observation tombstones", e);
        }
    }

    public Map<UUID, ArchiveGeneration> activeOrSealedGenerationsByIds(Collection<UUID> generationIds) {
        if (generationIds == null || generationIds.isEmpty())
            return Map.of();
        String sql = "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g " +
                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                "AND g.id=ANY (?::uuid[])";
        Map<UUID, ArchiveGeneration> byId = new HashMap<>();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", generationIds.toArray());
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setArray(3, genArray);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        ArchiveGeneration gen = readGeneration(result);
                        byId.put(gen.id(), gen);
                    }
                }
            } finally {
                genArray.free();
            }
            return byId;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load archive generations by ID", e);
        }
    }

    public void updateTombstoneDataStreams(Map<Long, Long> dataStreamByObservationId) {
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
                invalidateMutationBreakdownCache();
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

    public int getOpenOverlayCursorCount() {
        return openOverlayCursors.get();
    }

    public long getOverlayRowsRead() {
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

    private final class OverlayCursor implements Iterator<ArchivedOverlay>, AutoCloseable {
        private static final int PAGE_SIZE = 1_000;

        private final int scope;
        private final String baseSql;
        private final List<QueryParameter> baseParameters;
        private final boolean descending;
        private final ArrayDeque<ArchivedOverlay> ready = new ArrayDeque<>();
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
        public ArchivedOverlay next() {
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
                        ready.addLast(new ArchivedOverlay(generationId, result.getString(8),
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

    /**
     * Returns the exact logical observation cardinality without opening or
     * decoding Parquet payloads. Generation row IDs are disjoint by contract;
     * hot rows carrying an active generation marker are the deliberate grace
     * overlap and are therefore subtracted once. Observation tombstones are
     * subtracted only while their generation is query-visible.
     */
    public long countTieredRecords(String observationTable) {
        String observations = safeIdentifier(observationTable);
        String overlap = "overlap AS (SELECT count(*)::bigint count FROM " + observations + " o " +
                "JOIN oscar_obs_stage_owner owner ON owner.store_key=? AND owner.id_scope=? " +
                "AND owner.observation_id=o.id " +
                "JOIN oscar_archive_generation g ON g.id=owner.generation_id " +
                "WHERE g.store_key=owner.store_key AND g.id_scope=owner.id_scope " +
                "AND g.state IN ('ACTIVE','SEALED')), ";
        String sql = "WITH cold AS (" +
                "SELECT COALESCE(sum(row_count), 0)::bigint count FROM oscar_archive_generation " +
                "WHERE store_key=? AND id_scope=? AND state IN ('ACTIVE','SEALED')), " +
                overlap +
                "deleted AS (SELECT count(*)::bigint count FROM oscar_tombstone t " +
                "WHERE t.store_key=? AND t.id_scope=? AND t.subject_type='OBSERVATION' " +
                "AND t.subject_id ~ '^[0-9]+$' " +
                "AND t.generation_id IS NOT NULL AND EXISTS (SELECT 1 FROM oscar_archive_generation exact_generation " +
                "WHERE exact_generation.id=t.generation_id AND exact_generation.store_key=t.store_key " +
                "AND exact_generation.id_scope=t.id_scope AND exact_generation.state IN ('ACTIVE','SEALED'))) " +
                "SELECT (SELECT count(*) FROM " + observations + ") + cold.count - overlap.count - deleted.count " +
                "FROM cold, overlap, deleted";
        try (Connection connection = connections.open(); PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, storeKey);
            statement.setInt(2, idScope);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            statement.setString(5, storeKey);
            statement.setInt(6, idScope);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    return 0;
                long count = result.getLong(1);
                if (count < 0)
                    throw new IllegalStateException("Tiered observation count invariant was violated");
                return count;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot count tiered observations", e);
        }
    }

    public void tombstone(long observationId, String reason, String policy) {
        throw new IllegalArgumentException("Archived observation tombstones require an exact generation ID");
    }

    public void tombstone(long observationId, UUID generationId, String reason, String policy) {
        if (generationId == null)
            throw new IllegalArgumentException("Archived observation tombstones require an exact generation ID");
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                lockForMutation(connection, observationId);
                ActiveRemovalHolds holds = lockActiveRemovalHolds(
                        connection, List.of(observationId));
                requireRemovalAllowed(holds, observationId, generationId);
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
                invalidateMutationBreakdownCache();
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
    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, String reason, String policy)
            throws SQLException {
        ActiveRemovalHolds holds = lockActiveRemovalHolds(connection, List.of(observationId));
        return tombstoneIfAbsent(connection, observationId, generationId, reason, policy, holds);
    }

    /**
     * Batch form using the caller's transaction-scoped hold snapshot. The
     * snapshot must have been acquired after the same transaction took all
     * relevant mutation locks.
     */
    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        return tombstoneIfAbsent(connection, observationId, generationId, null, reason, policy, holds);
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId, String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        return tombstoneIfAbsent(connection, observationId, generationId, dataStreamId,
                null, null, reason, policy, holds);
    }

    /**
     * Extracts the public {@code eventId} string stored in
     * {@code oscar_event_locator.public_id} from an observation result JSON
     * document, or {@code null} when the observation does not carry one.
     */
    public static String extractEventId(String resultJson) {
        return ProjectedEventColumns.extract(resultJson).eventId();
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId,
                                     Integer unmutatedBaseSummaryMask, Long unmutatedBaseFoiId,
                                     String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        return tombstoneIfAbsent(connection, observationId, generationId, dataStreamId,
                unmutatedBaseSummaryMask, unmutatedBaseFoiId, false, null, reason, policy, holds);
    }

    public boolean tombstoneIfAbsent(Connection connection, long observationId,
                                     UUID generationId, Long dataStreamId,
                                     Integer unmutatedBaseSummaryMask, Long unmutatedBaseFoiId,
                                     boolean eventIdKnown, String eventId,
                                     String reason, String policy,
                                     ActiveRemovalHolds holds)
            throws SQLException {
        if (connection == null)
            throw new IllegalArgumentException("A transaction connection is required");
        if (generationId == null)
            throw new IllegalArgumentException("Archived observation tombstones require an exact generation ID");
        requireTransaction(connection);
        requireRemovalAllowed(holds, observationId, generationId);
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
                invalidateMutationBreakdownCache();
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

    private static String safeIdentifier(String identifier) {
        if (identifier == null || !identifier.matches("[A-Za-z_][A-Za-z0-9_]*"))
            throw new IllegalArgumentException("Unsafe SQL identifier: " + identifier);
        return identifier;
    }

    public record SchemaSnapshot(long dataStreamId, String json) {}
    public record ArchivedOverlay(UUID generationId, String schemaJson, ArchivedObservation observation) {}
    public record MutatedBaseSummaryRow(
            UUID generationId,
            long observationId,
            String generationSha256,
            Long dataStreamId,
            Long foiId,
            Integer summaryMask) {}

    /**
     * Loads persisted 4-byte cold base summary bitmasks for all mutated
     * (overlaid or tombstoned) observations across {@code generationIds} in a
     * single indexed PostgreSQL round-trip.
     */
    public Map<UUID, Map<Long, MutatedBaseSummaryRow>> loadMutatedBaseSummariesByGeneration(
            Collection<UUID> generationIds) {
        if (generationIds == null || generationIds.isEmpty())
            return Map.of();
        Collection<UUID> effectiveGenerationIds = generationIds;
        Map<UUID, Set<Long>> snapshot = getOrLoadMutatedIdsSnapshot();
        if (snapshot != null) {
            if (snapshot.isEmpty())
                return Map.of();
            List<UUID> pruned = new ArrayList<>();
            for (UUID genId : generationIds) {
                if (snapshot.containsKey(genId)) {
                    pruned.add(genId);
                }
            }
            if (pruned.isEmpty())
                return Map.of();
            effectiveGenerationIds = pruned;
        }
        String sql = "WITH target_gen(id) AS (SELECT unnest(?::uuid[])), " +
                "raw_mutated AS (" +
                "  SELECT ov.generation_id, ov.observation_id, ov.base_generation_sha256 AS gen_sha, " +
                "         COALESCE(ov.base_datastream_id, ov.datastream_id) AS ds_id, " +
                "         ov.base_foi_id AS foi_id, ov.base_summary_mask AS mask, 0 AS src_rank " +
                "  FROM oscar_obs_overlay ov " +
                "  JOIN target_gen tg ON tg.id=ov.generation_id " +
                "  JOIN oscar_archive_generation g ON g.id=ov.generation_id " +
                "  WHERE ov.store_key=? AND ov.id_scope=? " +
                "    AND g.store_key=ov.store_key AND g.id_scope=ov.id_scope " +
                "    AND g.state IN ('ACTIVE','SEALED') " +
                "  UNION ALL " +
                "  SELECT tb.generation_id, tb.subject_id::bigint AS observation_id, tb.base_generation_sha256 AS gen_sha, " +
                "         tb.datastream_id AS ds_id, tb.base_foi_id AS foi_id, tb.base_summary_mask AS mask, 1 AS src_rank " +
                "  FROM oscar_tombstone tb " +
                "  JOIN target_gen tg ON tg.id=tb.generation_id " +
                "  JOIN oscar_archive_generation g ON g.id=tb.generation_id " +
                "  WHERE tb.store_key=? AND tb.id_scope=? " +
                "    AND tb.subject_type='OBSERVATION' AND tb.subject_id ~ '^[0-9]+$' " +
                "    AND g.store_key=tb.store_key AND g.id_scope=tb.id_scope " +
                "    AND g.state IN ('ACTIVE','SEALED')" +
                ") " +
                "SELECT DISTINCT ON (generation_id, observation_id) " +
                "       generation_id, observation_id, gen_sha, ds_id, foi_id, mask " +
                "FROM raw_mutated " +
                "ORDER BY generation_id, observation_id, (mask IS NULL) ASC, src_rank ASC";
        Map<UUID, Map<Long, MutatedBaseSummaryRow>> byGeneration = new HashMap<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", effectiveGenerationIds.toArray());
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setArray(1, genArray);
                statement.setString(2, storeKey);
                statement.setInt(3, idScope);
                statement.setString(4, storeKey);
                statement.setInt(5, idScope);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        UUID genId = result.getObject(1, UUID.class);
                        long obsId = result.getLong(2);
                        String genSha = result.getString(3);
                        Long dsId = result.getObject(4, Long.class);
                        Long foiId = result.getObject(5, Long.class);
                        Integer mask = result.getObject(6, Integer.class);
                        byGeneration.computeIfAbsent(genId, ignored -> new HashMap<>())
                                .put(obsId, new MutatedBaseSummaryRow(genId, obsId, genSha, dsId, foiId, mask));
                    }
                }
            } finally {
                genArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return byGeneration;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load mutated observation base summary masks", e);
        }
    }

    /**
     * Persists backfilled 4-byte cold base summary bitmasks onto existing
     * {@code oscar_obs_overlay} and {@code oscar_tombstone} rows whose mask was
     * not yet populated (such as pre-upgrade overlays).
     */
    public void backfillMutatedBaseSummaries(List<MutatedBaseSummaryRow> rows) {
        if (rows == null || rows.isEmpty())
            return;
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            if (oldReadOnly)
                connection.setReadOnly(false);
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                try (PreparedStatement ovStmt = connection.prepareStatement(
                        "UPDATE oscar_obs_overlay SET " +
                                "base_summary_mask=?, base_datastream_id=?, base_foi_id=?, base_generation_sha256=? " +
                                "WHERE store_key=? AND id_scope=? AND generation_id=? AND observation_id=? " +
                                "AND (base_summary_mask IS NULL OR (base_summary_mask & " +
                                JsonCqlEvaluator.BIT_MASK_V2 + ") = 0 OR base_generation_sha256 IS DISTINCT FROM ?)");
                     PreparedStatement tbStmt = connection.prepareStatement(
                             "UPDATE oscar_tombstone SET " +
                                     "base_summary_mask=?, datastream_id=COALESCE(datastream_id, ?), " +
                                     "base_foi_id=?, base_generation_sha256=? " +
                                     "WHERE store_key=? AND id_scope=? AND subject_type='OBSERVATION' " +
                                     "AND generation_id=? AND subject_id=? " +
                                     "AND (base_summary_mask IS NULL OR (base_summary_mask & " +
                                     JsonCqlEvaluator.BIT_MASK_V2 + ") = 0 OR base_generation_sha256 IS DISTINCT FROM ?)")) {
                    for (MutatedBaseSummaryRow row : rows) {
                        if (row.summaryMask() == null || row.generationSha256() == null)
                            continue;
                        ovStmt.setInt(1, row.summaryMask());
                        if (row.dataStreamId() == null)
                            ovStmt.setNull(2, Types.BIGINT);
                        else
                            ovStmt.setLong(2, row.dataStreamId());
                        if (row.foiId() == null)
                            ovStmt.setNull(3, Types.BIGINT);
                        else
                            ovStmt.setLong(3, row.foiId());
                        ovStmt.setString(4, row.generationSha256());
                        ovStmt.setString(5, storeKey);
                        ovStmt.setInt(6, idScope);
                        ovStmt.setObject(7, row.generationId());
                        ovStmt.setLong(8, row.observationId());
                        ovStmt.setString(9, row.generationSha256());
                        ovStmt.addBatch();

                        tbStmt.setInt(1, row.summaryMask());
                        if (row.dataStreamId() == null)
                            tbStmt.setNull(2, Types.BIGINT);
                        else
                            tbStmt.setLong(2, row.dataStreamId());
                        if (row.foiId() == null)
                            tbStmt.setNull(3, Types.BIGINT);
                        else
                            tbStmt.setLong(3, row.foiId());
                        tbStmt.setString(4, row.generationSha256());
                        tbStmt.setString(5, storeKey);
                        tbStmt.setInt(6, idScope);
                        tbStmt.setObject(7, row.generationId());
                        tbStmt.setString(8, Long.toString(row.observationId()));
                        tbStmt.setString(9, row.generationSha256());
                        tbStmt.addBatch();
                    }
                    ovStmt.executeBatch();
                    tbStmt.executeBatch();
                }
                connection.commit();
                invalidateMutationBreakdownCache();
            } catch (Exception e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
                if (oldReadOnly)
                    connection.setReadOnly(true);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot backfill mutated observation base summary masks", e);
        }
    }

    /**
     * Finds up to {@code maxGenerations} active/sealed archive generations that
     * have at least one overlay or observation tombstone missing a valid
     * {@code base_summary_mask}, returning the missing observation IDs per generation.
     */
    public java.util.LinkedHashMap<ArchiveGeneration, Set<Long>> findMutatedGenerationsMissingBaseSummary(
            int maxGenerations) {
        if (maxGenerations < 1)
            return new java.util.LinkedHashMap<>();
        String sql = "WITH missing AS (" +
                "  SELECT ov.generation_id, ov.observation_id " +
                "  FROM oscar_obs_overlay ov " +
                "  JOIN oscar_archive_generation g ON g.id=ov.generation_id " +
                "  WHERE ov.store_key=? AND ov.id_scope=? " +
                "    AND g.store_key=ov.store_key AND g.id_scope=ov.id_scope " +
                "    AND g.state IN ('ACTIVE','SEALED') " +
                "    AND (ov.base_summary_mask IS NULL OR ov.base_generation_sha256 IS DISTINCT FROM g.sha256) " +
                "  UNION " +
                "  SELECT tb.generation_id, tb.subject_id::bigint AS observation_id " +
                "  FROM oscar_tombstone tb " +
                "  JOIN oscar_archive_generation g ON g.id=tb.generation_id " +
                "  WHERE tb.store_key=? AND tb.id_scope=? " +
                "    AND tb.subject_type='OBSERVATION' AND tb.subject_id ~ '^[0-9]+$' " +
                "    AND g.store_key=tb.store_key AND g.id_scope=tb.id_scope " +
                "    AND g.state IN ('ACTIVE','SEALED') " +
                "    AND (tb.base_summary_mask IS NULL OR tb.base_generation_sha256 IS DISTINCT FROM g.sha256)" +
                "), chosen_gens AS (" +
                "  SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "         g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, " +
                "         g.min_result_time, g.max_result_time " +
                "  FROM oscar_archive_generation g " +
                "  WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') " +
                "    AND EXISTS (SELECT 1 FROM missing m WHERE m.generation_id=g.id) " +
                "  ORDER BY g.window_start DESC " +
                "  LIMIT ?" +
                ") " +
                "SELECT cg.id, cg.profile, cg.window_start, cg.window_end, cg.object_path, cg.sha256, " +
                "       cg.row_count, cg.min_id, cg.max_id, cg.state, cg.parity_verified, " +
                "       cg.min_result_time, cg.max_result_time, m.observation_id " +
                "FROM chosen_gens cg " +
                "JOIN missing m ON m.generation_id=cg.id " +
                "ORDER BY cg.window_start DESC, cg.id, m.observation_id";
        java.util.LinkedHashMap<ArchiveGeneration, Set<Long>> out = new java.util.LinkedHashMap<>();
        Map<UUID, ArchiveGeneration> genById = new HashMap<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, storeKey);
                statement.setInt(2, idScope);
                statement.setString(3, storeKey);
                statement.setInt(4, idScope);
                statement.setString(5, storeKey);
                statement.setInt(6, idScope);
                statement.setInt(7, maxGenerations);
                try (ResultSet rs = statement.executeQuery()) {
                    while (rs.next()) {
                        UUID id = rs.getObject(1, UUID.class);
                        ArchiveGeneration gen = genById.computeIfAbsent(id, ignored -> {
                            try {
                                return new ArchiveGeneration(
                                        id,
                                        rs.getString(2),
                                        UtcJdbcTime.getInstant(rs, 3),
                                        UtcJdbcTime.getInstant(rs, 4),
                                        Path.of(rs.getString(5)),
                                        rs.getString(6),
                                        rs.getLong(7),
                                        rs.getLong(8),
                                        rs.getLong(9),
                                        rs.getString(10),
                                        rs.getBoolean(11),
                                        UtcJdbcTime.getInstant(rs, 12),
                                        UtcJdbcTime.getInstant(rs, 13));
                            } catch (SQLException ex) {
                                throw new IllegalStateException(ex);
                            }
                        });
                        out.computeIfAbsent(gen, ignored -> new HashSet<>()).add(rs.getLong(14));
                    }
                }
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
            return out;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect missing mutated observation base summary masks", e);
        }
    }

    public Map<UUID, ParquetArchiveReader.GenerationSummary> generationSummaries(
            Collection<UUID> generationIds, Set<Long> dataStreams) {
        if (generationIds == null || generationIds.isEmpty())
            return Map.of();
        if (dataStreams != null && dataStreams.isEmpty())
            return Map.of();
        boolean filterStreams = dataStreams != null;
        String sql = "SELECT generation_id, bool_and(summary_populated), " +
                "COALESCE(SUM(row_count), 0), " +
                "COALESCE(SUM(gamma_alarm_count), 0), " +
                "COALESCE(SUM(neutron_alarm_count), 0), " +
                "COALESCE(SUM(gamma_neutron_alarm_count), 0), " +
                "COALESCE(SUM(gamma_true_count), 0), " +
                "COALESCE(SUM(neutron_true_count), 0), " +
                "bool_and(summary_populated AND (COALESCE(summary_version, 0) >= 2 OR (" +
                "adjudicated_gamma_alarm_count IS NOT NULL AND " +
                "adjudicated_neutron_alarm_count IS NOT NULL AND " +
                "adjudicated_gamma_neutron_alarm_count IS NOT NULL AND " +
                "unadjudicated_gamma_alarm_count IS NOT NULL AND " +
                "unadjudicated_neutron_alarm_count IS NOT NULL AND " +
                "unadjudicated_gamma_neutron_alarm_count IS NOT NULL))), " +
                "COALESCE(SUM(non_alarm_occupancy_count), 0), " +
                "COALESCE(SUM(any_alarm_count), 0), " +
                "COALESCE(SUM(adjudicated_alarm_count), 0), " +
                "COALESCE(SUM(unadjudicated_alarm_count), 0), " +
                "COALESCE(SUM(adjudicated_gamma_alarm_count), 0), " +
                "COALESCE(SUM(adjudicated_neutron_alarm_count), 0), " +
                "COALESCE(SUM(adjudicated_gamma_neutron_alarm_count), 0), " +
                "COALESCE(SUM(unadjudicated_gamma_alarm_count), 0), " +
                "COALESCE(SUM(unadjudicated_neutron_alarm_count), 0), " +
                "COALESCE(SUM(unadjudicated_gamma_neutron_alarm_count), 0) " +
                "FROM oscar_archive_schema " +
                "WHERE generation_id = ANY (?::uuid[])" +
                (filterStreams ? " AND datastream_id = ANY (?::bigint[])" : "") +
                " GROUP BY generation_id";
        Map<UUID, ParquetArchiveReader.GenerationSummary> out = new HashMap<>(generationIds.size() * 2);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", generationIds.toArray(UUID[]::new));
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setArray(1, genArray);
                if (streamArray != null)
                    stmt.setArray(2, streamArray);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        UUID genId = rs.getObject(1, UUID.class);
                        boolean populated = rs.getBoolean(2) && !rs.wasNull();
                        boolean splitPopulated = rs.getBoolean(9) && !rs.wasNull();
                        out.put(genId, new ParquetArchiveReader.GenerationSummary(
                                populated,
                                rs.getLong(3),
                                rs.getLong(4),
                                rs.getLong(5),
                                rs.getLong(6),
                                rs.getLong(7),
                                rs.getLong(8),
                                splitPopulated,
                                rs.getLong(10),
                                rs.getLong(11),
                                rs.getLong(12),
                                rs.getLong(13),
                                rs.getLong(14),
                                rs.getLong(15),
                                rs.getLong(16),
                                rs.getLong(17),
                                rs.getLong(18),
                                rs.getLong(19)));
                    }
                }
                // Synthesize safe summaries for sparse-complete RAW_TELEMETRY generations
                // whose zero-signal rows are omitted from oscar_archive_schema:
                // - Preserve non-zero rowCount (g.row_count) whenever the generation matches
                //   the requested streams so non-alarm CQL predicates are never falsely pruned.
                // - Keep alarm counters exact (0 when omitted, or summed from sparse rows) so
                //   alarm CQL predicates still prune zero-alarm telemetry generations with 0 DuckDB opens.
                try (PreparedStatement sparseStmt = connection.prepareStatement(
                        "SELECT g.id, g.row_count, " +
                                (filterStreams
                                        ? "(ss.id IS NULL OR ss.datastream_ids && ?::bigint[])"
                                        : "true") + " " +
                                "FROM oscar_archive_generation g " +
                                "LEFT JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                                "WHERE g.id = ANY (?::uuid[]) AND g.telemetry_summary_complete = true")) {
                    int p = 1;
                    if (streamArray != null)
                        sparseStmt.setArray(p++, streamArray);
                    sparseStmt.setArray(p, genArray);
                    try (ResultSet sparseRs = sparseStmt.executeQuery()) {
                        while (sparseRs.next()) {
                            UUID genId = sparseRs.getObject(1, UUID.class);
                            long genRowCount = sparseRs.getLong(2);
                            boolean streamOverlaps = sparseRs.getBoolean(3);
                            ParquetArchiveReader.GenerationSummary existing = out.get(genId);
                            if (existing == null) {
                                out.put(genId, new ParquetArchiveReader.GenerationSummary(
                                        true,
                                        streamOverlaps ? Math.max(1L, genRowCount) : 0L,
                                        0L, 0L, 0L, 0L, 0L,
                                        true,
                                        0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L));
                            } else if (streamOverlaps && existing.rowCount() <= 0L && genRowCount > 0L) {
                                out.put(genId, new ParquetArchiveReader.GenerationSummary(
                                        existing.populated(),
                                        genRowCount,
                                        existing.gammaAlarmCount(),
                                        existing.neutronAlarmCount(),
                                        existing.gammaNeutronAlarmCount(),
                                        existing.gammaTrueCount(),
                                        existing.neutronTrueCount(),
                                        existing.splitAdjudicationPopulated(),
                                        existing.nonAlarmOccupancyCount(),
                                        existing.anyAlarmCount(),
                                        existing.adjudicatedAlarmCount(),
                                        existing.unadjudicatedAlarmCount(),
                                        existing.adjudicatedGammaAlarmCount(),
                                        existing.adjudicatedNeutronAlarmCount(),
                                        existing.adjudicatedGammaNeutronAlarmCount(),
                                        existing.unadjudicatedGammaAlarmCount(),
                                        existing.unadjudicatedNeutronAlarmCount(),
                                        existing.unadjudicatedGammaNeutronAlarmCount()));
                            }
                        }
                    }
                }
            } finally {
                genArray.free();
                if (streamArray != null)
                    streamArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return out;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load generation summary counters", e);
        }
    }

    public List<ArchiveGeneration> pruneOcrCandidates(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreams,
            org.geotools.api.filter.Filter cqlFilter) {
        if (candidates == null || candidates.isEmpty() || cqlFilter == null)
            return candidates;
        Optional<JsonCqlEvaluator.OcrGenerationMatcher> matcherOpt =
                JsonCqlEvaluator.extractOcrGenerationMatcher(cqlFilter);
        if (matcherOpt.isEmpty())
            return candidates;
        JsonCqlEvaluator.OcrGenerationMatcher matcher = matcherOpt.get();
        if (dataStreams != null && dataStreams.isEmpty())
            return List.of();

        boolean filterStreams = dataStreams != null;
        String sql = "SELECT generation_id, ocr_bloom, ocr_min_norm, ocr_max_norm " +
                "FROM oscar_archive_schema WHERE generation_id = ANY (?::uuid[])" +
                (filterStreams ? " AND datastream_id = ANY (?::bigint[])" : "");
        Map<UUID, Boolean> genMightMatch = new HashMap<>(candidates.size() * 2);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            UUID[] genIds = candidates.stream().map(ArchiveGeneration::id).toArray(UUID[]::new);
            java.sql.Array genArray = connection.createArrayOf("uuid", genIds);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setArray(1, genArray);
                if (streamArray != null)
                    stmt.setArray(2, streamArray);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        UUID genId = rs.getObject(1, UUID.class);
                        if (Boolean.TRUE.equals(genMightMatch.get(genId)))
                            continue;
                        byte[] bloom = rs.getBytes(2);
                        String minNorm = rs.getString(3);
                        String maxNorm = rs.getString(4);
                        boolean match = matcher.mightMatch(bloom, minNorm, maxNorm);
                        genMightMatch.merge(genId, match, Boolean::logicalOr);
                    }
                }
            } finally {
                genArray.free();
                if (streamArray != null)
                    streamArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            List<ArchiveGeneration> kept = new ArrayList<>(candidates.size());
            for (ArchiveGeneration gen : candidates) {
                Boolean status = genMightMatch.get(gen.id());
                if (status == null || status) {
                    kept.add(gen);
                }
            }
            return kept;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prune OCR archive candidates", e);
        }
    }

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
     * Lists active/sealed archive generations that have at least one datastream
     * whose stored WGS-84 spatial envelope intersects the requested bounding box.
     * Supports both standard ({@code minLon <= maxLon}) and antimeridian-crossing
     * ({@code minLon > maxLon}) bounding boxes. Generations without spatial bounds
     * are pruned in PostgreSQL without opening DuckDB or Parquet files.
     */
    public List<ArchiveGeneration> listGenerationsIntersectingBbox(
            Set<Long> dataStreamIds,
            Instant start,
            Instant end,
            double minLat,
            double maxLat,
            double minLon,
            double maxLon) {
        if (!Double.isFinite(minLat) || !Double.isFinite(maxLat)
                || !Double.isFinite(minLon) || !Double.isFinite(maxLon)
                || minLat < -90.0 || maxLat > 90.0 || minLat > maxLat
                || minLon < -180.0 || minLon > 180.0 || maxLon < -180.0 || maxLon > 180.0) {
            throw new IllegalArgumentException("Invalid WGS-84 bounding box");
        }
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return List.of();
        if (start != null && end != null && !start.isBefore(end))
            return List.of();
        boolean filterStreams = dataStreamIds != null;
        boolean crossesAntimeridian = minLon > maxLon;
        String lonPredicate = crossesAntimeridian
                ? "(s.max_lon >= ? OR s.min_lon <= ?)"
                : "(s.max_lon >= ? AND s.min_lon <= ?)";
        StringBuilder sql = new StringBuilder(
                "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g " +
                "WHERE g.store_key=? AND g.id_scope=? AND g.state IN ('ACTIVE','SEALED') ");
        if (end != null)
            sql.append("AND g.window_start < ? ");
        if (start != null)
            sql.append("AND g.window_end > ? ");
        sql.append("AND EXISTS (SELECT 1 FROM oscar_archive_schema s WHERE s.generation_id=g.id ")
                .append("AND s.min_lat IS NOT NULL AND s.max_lat IS NOT NULL ")
                .append("AND s.min_lon IS NOT NULL AND s.max_lon IS NOT NULL ")
                .append("AND s.max_lat >= ? AND s.min_lat <= ? AND ")
                .append(lonPredicate);
        if (filterStreams)
            sql.append(" AND s.datastream_id = ANY (?::bigint[])");
        sql.append(") ORDER BY g.window_start, g.id");

        List<ArchiveGeneration> out = new ArrayList<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setString(p++, storeKey);
                stmt.setInt(p++, idScope);
                if (end != null)
                    UtcJdbcTime.setInstant(stmt, p++, end);
                if (start != null)
                    UtcJdbcTime.setInstant(stmt, p++, start);
                stmt.setDouble(p++, minLat);
                stmt.setDouble(p++, maxLat);
                stmt.setDouble(p++, minLon);
                stmt.setDouble(p++, maxLon);
                if (streamArray != null)
                    stmt.setArray(p, streamArray);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        out.add(readGeneration(rs));
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return out;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot query archive generations by spatial bounding box", e);
        }
    }

    /**
     * Conservatively prunes candidate generations whose matching stream schemas
     * all carry non-null WGS-84 spatial bounds strictly disjoint from the
     * requested bounding box (including antimeridian wrap). Generations with
     * {@code NULL} spatial bounds (non-spatial fixed portals or legacy schemas)
     * are preserved so no matching observation can ever be falsely pruned.
     */
    public List<ArchiveGeneration> pruneDisjointSpatialGenerations(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreamIds,
            double minLat,
            double maxLat,
            double minLon,
            double maxLon) {
        if (candidates == null || candidates.isEmpty())
            return List.of();
        if (!Double.isFinite(minLat) || !Double.isFinite(maxLat)
                || !Double.isFinite(minLon) || !Double.isFinite(maxLon)
                || minLat < -90.0 || maxLat > 90.0 || minLat > maxLat
                || minLon < -180.0 || minLon > 180.0 || maxLon < -180.0 || maxLon > 180.0) {
            return candidates;
        }
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return List.of();
        boolean filterStreams = dataStreamIds != null;
        boolean crossesAntimeridian = minLon > maxLon;
        String lonPredicate = crossesAntimeridian
                ? "(s.max_lon >= ? OR s.min_lon <= ?)"
                : "(s.max_lon >= ? AND s.min_lon <= ?)";
        StringBuilder sql = new StringBuilder(
                "SELECT DISTINCT s.generation_id FROM oscar_archive_schema s " +
                "WHERE s.generation_id = ANY (?::uuid[]) ");
        if (filterStreams)
            sql.append("AND s.datastream_id = ANY (?::bigint[]) ");
        sql.append("AND (s.min_lat IS NULL OR s.max_lat IS NULL OR s.min_lon IS NULL OR s.max_lon IS NULL ")
                .append("OR (s.max_lat >= ? AND s.min_lat <= ? AND ").append(lonPredicate).append("))");
        UUID[] candidateIds = candidates.stream().map(ArchiveGeneration::id).distinct().toArray(UUID[]::new);
        Set<UUID> kept = new HashSet<>(candidateIds.length * 2);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", candidateIds);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setArray(p++, genArray);
                if (streamArray != null)
                    stmt.setArray(p++, streamArray);
                stmt.setDouble(p++, minLat);
                stmt.setDouble(p++, maxLat);
                stmt.setDouble(p++, minLon);
                stmt.setDouble(p, maxLon);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        kept.add(rs.getObject(1, UUID.class));
                    }
                }
            }
            // Conservatively preserve sparse RAW_TELEMETRY generations that have at least one
            // matching non-spatial stream omitted from oscar_archive_schema (NULL spatial bounds).
            String sparseSpatialSql = "SELECT g.id FROM oscar_archive_generation g " +
                    "JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                    "WHERE g.id = ANY (?::uuid[]) AND g.telemetry_summary_complete = true " +
                    "AND EXISTS (" +
                    "  SELECT 1 FROM unnest(ss.datastream_ids) AS ds(id) " +
                    "  WHERE " + (filterStreams ? "ds.id = ANY (?::bigint[]) AND " : "") +
                    "  NOT EXISTS (SELECT 1 FROM oscar_archive_schema s " +
                    "    WHERE s.generation_id = g.id AND s.datastream_id = ds.id))";
            try (PreparedStatement sparseStmt = connection.prepareStatement(sparseSpatialSql)) {
                sparseStmt.setArray(1, genArray);
                if (streamArray != null)
                    sparseStmt.setArray(2, streamArray);
                try (ResultSet rs = sparseStmt.executeQuery()) {
                    while (rs.next()) {
                        kept.add(rs.getObject(1, UUID.class));
                    }
                }
            } finally {
                freeQuietly(genArray);
                freeQuietly(streamArray);
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prune disjoint spatial archive generations", e);
        }
        if (kept.size() == candidateIds.length)
            return candidates;
        List<ArchiveGeneration> filtered = new ArrayList<>(kept.size());
        for (ArchiveGeneration gen : candidates) {
            if (kept.contains(gen.id()))
                filtered.add(gen);
        }
        return filtered;
    }

    /**
     * Kept generations paired with the narrowed set of spatial datastream IDs
     * matching the requested WGS-84 spatial bounds.
     */
    public record SpatialPruneResult(
            List<ArchiveGeneration> generations,
            Set<Long> matchedDataStreams) {}

    /**
     * Prunes candidate generations AND narrows spatial {@code datastream_id}s
     * against {@code oscar_archive_schema} WGS-84 envelopes.
     *
     * <p>Unlike legacy conservative pruning, compact V2 ({@code summary_version >= 2})
     * rows with {@code NULL} spatial bounds and {@code telemetry_summary_complete = true}
     * omitted streams are proven to carry zero spatial observations and are excluded,
     * cutting fixed non-spatial RPM portals out of mobile spatial queries while still
     * preserving legacy pre-V2 ({@code COALESCE(summary_version, 0) < 2}) rows whose
     * spatial envelopes have not been populated.</p>
     */
    public SpatialPruneResult pruneDisjointSpatialGenerationsAndStreams(
            List<ArchiveGeneration> candidates,
            Set<Long> dataStreamIds,
            Double minLat,
            Double maxLat,
            Double minLon,
            Double maxLon,
            boolean allowAntimeridianWrap) {
        if (candidates == null || candidates.isEmpty())
            return new SpatialPruneResult(List.of(), Set.of());
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return new SpatialPruneResult(List.of(), Set.of());
        if (minLat == null && maxLat == null && minLon == null && maxLon == null)
            return new SpatialPruneResult(candidates, dataStreamIds);
        if ((minLat != null && (!Double.isFinite(minLat) || minLat < -90.0 || minLat > 90.0))
                || (maxLat != null && (!Double.isFinite(maxLat) || maxLat < -90.0 || maxLat > 90.0))
                || (minLon != null && (!Double.isFinite(minLon) || minLon < -180.0 || minLon > 180.0))
                || (maxLon != null && (!Double.isFinite(maxLon) || maxLon < -180.0 || maxLon > 180.0))) {
            return new SpatialPruneResult(candidates, dataStreamIds);
        }
        if (minLat != null && maxLat != null && minLat > maxLat)
            return new SpatialPruneResult(List.of(), Set.of());
        if (!allowAntimeridianWrap && minLon != null && maxLon != null && minLon > maxLon)
            return new SpatialPruneResult(List.of(), Set.of());

        boolean filterStreams = dataStreamIds != null;
        StringBuilder sql = new StringBuilder(
                "SELECT DISTINCT s.generation_id, s.datastream_id FROM oscar_archive_schema s " +
                "WHERE s.generation_id = ANY (?::uuid[]) ");
        if (filterStreams)
            sql.append("AND s.datastream_id = ANY (?::bigint[]) ");
        sql.append("AND ((s.min_lat IS NOT NULL AND s.max_lat IS NOT NULL ")
                .append("AND s.min_lon IS NOT NULL AND s.max_lon IS NOT NULL");
        if (minLat != null)
            sql.append(" AND s.max_lat >= ?");
        if (maxLat != null)
            sql.append(" AND s.min_lat <= ?");
        if (minLon != null && maxLon != null) {
            boolean crossesAntimeridian = allowAntimeridianWrap && minLon > maxLon;
            sql.append(crossesAntimeridian
                    ? " AND (s.max_lon >= ? OR s.min_lon <= ?)"
                    : " AND (s.max_lon >= ? AND s.min_lon <= ?)");
        } else if (minLon != null) {
            sql.append(" AND s.max_lon >= ?");
        } else if (maxLon != null) {
            sql.append(" AND s.min_lon <= ?");
        }
        sql.append(") OR (COALESCE(s.summary_version, 0) < 2 ")
                .append("AND (s.min_lat IS NULL OR s.max_lat IS NULL OR s.min_lon IS NULL OR s.max_lon IS NULL)))");

        UUID[] candidateIds = candidates.stream().map(ArchiveGeneration::id).distinct().toArray(UUID[]::new);
        Set<UUID> keptGenerations = new HashSet<>(candidateIds.length * 2);
        Set<Long> matchedStreams = new HashSet<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", candidateIds);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setArray(p++, genArray);
                if (streamArray != null)
                    stmt.setArray(p++, streamArray);
                if (minLat != null)
                    stmt.setDouble(p++, minLat);
                if (maxLat != null)
                    stmt.setDouble(p++, maxLat);
                if (minLon != null && maxLon != null) {
                    stmt.setDouble(p++, minLon);
                    stmt.setDouble(p, maxLon);
                } else if (minLon != null) {
                    stmt.setDouble(p, minLon);
                } else if (maxLon != null) {
                    stmt.setDouble(p, maxLon);
                }
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        keptGenerations.add(rs.getObject(1, UUID.class));
                        matchedStreams.add(rs.getLong(2));
                    }
                }
            } finally {
                freeQuietly(genArray);
                freeQuietly(streamArray);
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prune disjoint spatial archive generations and streams", e);
        }
        if (keptGenerations.isEmpty() || matchedStreams.isEmpty())
            return new SpatialPruneResult(List.of(), Set.of());
        List<ArchiveGeneration> filtered;
        if (keptGenerations.size() == candidateIds.length) {
            filtered = candidates;
        } else {
            filtered = new ArrayList<>(keptGenerations.size());
            for (ArchiveGeneration gen : candidates) {
                if (keptGenerations.contains(gen.id()))
                    filtered.add(gen);
            }
        }
        return new SpatialPruneResult(filtered, Collections.unmodifiableSet(matchedStreams));
    }

    /**
     * Returns the latest non-tombstoned spatial positions recorded in
     * {@code oscar_obs_latest}, optionally filtered by datastream IDs and/or
     * a WGS-84 bounding box.
     */
    public List<LatestSpatialPosition> selectLatestSpatialPositions(
            Set<Long> dataStreamIds,
            Double minLat,
            Double maxLat,
            Double minLon,
            Double maxLon) {
        if (dataStreamIds != null && dataStreamIds.isEmpty())
            return List.of();
        boolean hasAnyBbox = minLat != null || maxLat != null || minLon != null || maxLon != null;
        if (hasAnyBbox) {
            if (minLat == null || maxLat == null || minLon == null || maxLon == null
                    || !Double.isFinite(minLat) || !Double.isFinite(maxLat)
                    || !Double.isFinite(minLon) || !Double.isFinite(maxLon)
                    || minLat < -90.0 || maxLat > 90.0 || minLat > maxLat
                    || minLon < -180.0 || minLon > 180.0 || maxLon < -180.0 || maxLon > 180.0) {
                throw new IllegalArgumentException("Invalid WGS-84 bounding box");
            }
        }
        boolean filterStreams = dataStreamIds != null;
        StringBuilder sql = new StringBuilder(
                "SELECT latest.datastream_id, " +
                "COALESCE(ov.generation_id, latest.generation_id), " +
                "latest.observation_id, " +
                "COALESCE(ov.foi_id, latest.foi_id), " +
                "COALESCE(ov.phenomenon_time, latest.phenomenon_time), " +
                "COALESCE(ov.result_time, latest.result_time), " +
                "latest.latest_lat, latest.latest_lon, latest.latest_alt, " +
                "COALESCE(ov.result_json, latest.result_json)::text " +
                "FROM oscar_obs_latest latest " +
                "JOIN oscar_archive_generation g ON g.id = latest.generation_id " +
                "LEFT JOIN oscar_obs_overlay ov ON ov.store_key = latest.store_key " +
                "AND ov.id_scope = latest.id_scope AND ov.observation_id = latest.observation_id " +
                "WHERE latest.store_key=? AND latest.id_scope=? " +
                "AND g.store_key = latest.store_key AND g.id_scope = latest.id_scope " +
                "AND g.state IN ('ACTIVE','SEALED') " +
                "AND latest.latest_lat IS NOT NULL AND latest.latest_lon IS NOT NULL " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone t " +
                "JOIN oscar_archive_generation tg ON tg.id = t.generation_id " +
                "WHERE t.store_key = latest.store_key AND t.id_scope = latest.id_scope " +
                "AND t.subject_type = 'OBSERVATION' AND t.subject_id = latest.observation_id::text " +
                "AND tg.store_key = t.store_key AND tg.id_scope = t.id_scope " +
                "AND tg.state IN ('ACTIVE','SEALED')) ");
        if (filterStreams)
            sql.append("AND latest.datastream_id = ANY (?::bigint[]) ");
        if (hasAnyBbox) {
            sql.append("AND latest.latest_lat >= ? AND latest.latest_lat <= ? ");
            if (minLon > maxLon)
                sql.append("AND (latest.latest_lon >= ? OR latest.latest_lon <= ?) ");
            else
                sql.append("AND latest.latest_lon >= ? AND latest.latest_lon <= ? ");
        }
        sql.append("ORDER BY COALESCE(ov.phenomenon_time, latest.phenomenon_time) DESC NULLS LAST, latest.observation_id DESC");

        List<LatestSpatialPosition> out = new ArrayList<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreamIds.toArray(Long[]::new))
                    : null;
            try (PreparedStatement stmt = connection.prepareStatement(sql.toString())) {
                int p = 1;
                stmt.setString(p++, storeKey);
                stmt.setInt(p++, idScope);
                if (streamArray != null)
                    stmt.setArray(p++, streamArray);
                if (hasAnyBbox) {
                    stmt.setDouble(p++, minLat);
                    stmt.setDouble(p++, maxLat);
                    stmt.setDouble(p++, minLon);
                    stmt.setDouble(p, maxLon);
                }
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        double altVal = rs.getDouble(9);
                        Double alt = rs.wasNull() ? null : altVal;
                        out.add(new LatestSpatialPosition(
                                rs.getLong(1),
                                rs.getObject(2, UUID.class),
                                rs.getLong(3),
                                rs.getObject(4, Long.class),
                                UtcJdbcTime.getInstant(rs, 5),
                                UtcJdbcTime.getInstant(rs, 6),
                                rs.getDouble(7),
                                rs.getDouble(8),
                                alt,
                                rs.getString(10)));
                    }
                }
            } finally {
                if (streamArray != null)
                    streamArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return out;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read latest spatial positions", e);
        }
    }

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

    private static boolean relationExists(Connection connection, String tableName) throws SQLException {
        if (tableName == null || tableName.isBlank())
            return false;
        String safe = safeIdentifier(tableName);
        try (PreparedStatement stmt = connection.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            stmt.setString(1, safe);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private static String buildSourceBlockedPredicate(
            String alias, String safeObsTableOrNull, boolean hasStageOwnerTable) {
        StringBuilder sb = new StringBuilder("(");
        sb.append(alias).append(".state <> 'SEALED' OR NOT ").append(alias).append(".parity_verified ");
        sb.append("OR ").append(alias).append(".activated_at > ? ");
        if (hasStageOwnerTable) {
            sb.append("OR EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner WHERE owner.generation_id = ")
                    .append(alias).append(".id) ");
        }
        if (safeObsTableOrNull != null) {
            sb.append("OR EXISTS (SELECT 1 FROM ").append(safeObsTableOrNull)
                    .append(" hot WHERE hot.archivegenerationid = ").append(alias).append(".id) ");
        }
        sb.append("OR EXISTS (SELECT 1 FROM oscar_deletion_plan_item dpi ")
                .append("JOIN oscar_deletion_plan dp ON dp.id = dpi.plan_id ")
                .append("WHERE dpi.generation_id = ").append(alias).append(".id ")
                .append("AND (dp.state = 'CONFIRMED' OR (dp.state = 'PLANNED' AND dp.expires_at > ?))) ");
        sb.append("OR EXISTS (SELECT 1 FROM oscar_retention_hold h ")
                .append("WHERE h.store_key = ").append(alias).append(".store_key ")
                .append("AND h.id_scope = ").append(alias).append(".id_scope ")
                .append("AND h.released_at IS NULL ")
                .append("AND ((h.subject_type = 'ARCHIVE_GENERATION' AND h.subject_id = ")
                .append(alias).append(".id::text) ")
                .append("OR (h.subject_type = 'OBSERVATION' AND h.subject_id ~ '^[0-9]+$' ")
                .append("AND EXISTS (SELECT 1 FROM oscar_archive_id_block b WHERE b.generation_id = ")
                .append(alias).append(".id AND h.subject_id::bigint BETWEEN b.min_id AND b.max_id)))))");
        return sb.toString();
    }

    public List<CompactionWindowCandidate> findEligibleUtcDaysForCompaction(
            Instant now, String observationTable, int maxDays) {
        if (maxDays <= 0)
            return List.of();
        Instant minAgeCutoff = now.minus(2, java.time.temporal.ChronoUnit.HOURS);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                String safeObs = relationExists(connection, observationTable)
                        ? safeIdentifier(observationTable)
                        : null;
                boolean hasStageTable = relationExists(connection, "oscar_obs_stage_partition");
                boolean hasStageOwnerTable = relationExists(connection, "oscar_obs_stage_owner");
                String blockedExpr = buildSourceBlockedPredicate("g2", safeObs, hasStageOwnerTable);
                String stageOverlapCheck = (safeObs != null && hasStageTable)
                        ? "AND NOT EXISTS (SELECT 1 FROM oscar_obs_stage_partition sp " +
                          "WHERE sp.store_key = ? AND sp.id_scope = ? " +
                          "AND sp.state IN ('ATTACHED', 'DETACHED') " +
                          "AND sp.window_start < d.day_end AND sp.window_end > d.day_start) "
                        : "";
                String daySql = "WITH raw_days AS (" +
                        "  SELECT DISTINCT (date_trunc('day', g.window_start AT TIME ZONE 'UTC') AT TIME ZONE 'UTC') AS day_start, " +
                        "         ((date_trunc('day', g.window_start AT TIME ZONE 'UTC') + interval '1 day') AT TIME ZONE 'UTC') AS day_end " +
                        "  FROM oscar_archive_generation g " +
                        "  WHERE g.store_key = ? AND g.id_scope = ? AND g.profile = 'RAW_EVENTS' " +
                        "    AND g.state IN ('ACTIVE', 'SEALED')" +
                        ") " +
                        "SELECT d.day_start, d.day_end FROM raw_days d " +
                        "WHERE d.day_end <= ? " +
                        stageOverlapCheck +
                        "AND NOT EXISTS (" +
                        "  SELECT 1 FROM oscar_archive_generation g2 " +
                        "  WHERE g2.store_key = ? AND g2.id_scope = ? AND g2.profile = 'RAW_EVENTS' " +
                        "    AND g2.state IN ('ACTIVE', 'SEALED') " +
                        "    AND g2.window_start < d.day_end AND g2.window_end > d.day_start " +
                        "    AND (g2.window_start < d.day_start OR g2.window_end > d.day_end OR " + blockedExpr + ")" +
                        ") " +
                        "ORDER BY d.day_start ASC LIMIT ?";

                List<Instant[]> dayWindows = new ArrayList<>();
                try (PreparedStatement stmt = connection.prepareStatement(daySql)) {
                    int p = 1;
                    stmt.setString(p++, storeKey);
                    stmt.setInt(p++, idScope);
                    UtcJdbcTime.setInstant(stmt, p++, minAgeCutoff);
                    if (safeObs != null && hasStageTable) {
                        stmt.setString(p++, safeObs);
                        stmt.setInt(p++, idScope);
                    }
                    stmt.setString(p++, storeKey);
                    stmt.setInt(p++, idScope);
                    UtcJdbcTime.setInstant(stmt, p++, minAgeCutoff);
                    UtcJdbcTime.setInstant(stmt, p++, now);
                    stmt.setInt(p, maxDays);
                    try (ResultSet rs = stmt.executeQuery()) {
                        while (rs.next()) {
                            dayWindows.add(new Instant[]{
                                    UtcJdbcTime.getInstant(rs, 1),
                                    UtcJdbcTime.getInstant(rs, 2)});
                        }
                    }
                }
                List<CompactionWindowCandidate> out = new ArrayList<>(dayWindows.size());
                for (Instant[] bounds : dayWindows) {
                    List<ArchiveGeneration> gens = loadGenerationsForProfileInWindow(
                            connection, TieredArchiveConfig.PROFILE_RAW_EVENTS, bounds[0], bounds[1]);
                    if (!gens.isEmpty()) {
                        out.add(new CompactionWindowCandidate(bounds[0], bounds[1], gens));
                    }
                }
                return out;
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot discover eligible UTC days for archive compaction", e);
        }
    }

    public List<CompactionWindowCandidate> findEligibleUtcMonthsForConsolidation(
            Instant now, String observationTable, int maxMonths) {
        if (maxMonths <= 0)
            return List.of();
        Instant monthCutoff = now.minus(15, java.time.temporal.ChronoUnit.DAYS);
        Instant minAgeCutoff = now.minus(2, java.time.temporal.ChronoUnit.HOURS);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                String safeObs = relationExists(connection, observationTable)
                        ? safeIdentifier(observationTable)
                        : null;
                boolean hasStageOwnerTable = relationExists(connection, "oscar_obs_stage_owner");
                String blockedExpr = buildSourceBlockedPredicate("g2", safeObs, hasStageOwnerTable);
                String monthSql = "WITH daily_months AS (" +
                        "  SELECT DISTINCT (date_trunc('month', g.window_start AT TIME ZONE 'UTC') AT TIME ZONE 'UTC') AS month_start, " +
                        "         ((date_trunc('month', g.window_start AT TIME ZONE 'UTC') + interval '1 month') AT TIME ZONE 'UTC') AS month_end " +
                        "  FROM oscar_archive_generation g " +
                        "  WHERE g.store_key = ? AND g.id_scope = ? AND g.profile = 'DAILY_EVENTS' " +
                        "    AND g.state IN ('ACTIVE', 'SEALED')" +
                        ") " +
                        "SELECT m.month_start, m.month_end FROM daily_months m " +
                        "WHERE m.month_end <= ? " +
                        "AND NOT EXISTS (" +
                        "  SELECT 1 FROM oscar_archive_generation rawg " +
                        "  WHERE rawg.store_key = ? AND rawg.id_scope = ? AND rawg.profile = 'RAW_EVENTS' " +
                        "    AND rawg.state IN ('ACTIVE', 'SEALED') " +
                        "    AND rawg.window_start < m.month_end AND rawg.window_end > m.month_start" +
                        ") " +
                        "AND NOT EXISTS (" +
                        "  SELECT 1 FROM oscar_archive_generation g2 " +
                        "  WHERE g2.store_key = ? AND g2.id_scope = ? AND g2.profile = 'DAILY_EVENTS' " +
                        "    AND g2.state IN ('ACTIVE', 'SEALED') " +
                        "    AND g2.window_start < m.month_end AND g2.window_end > m.month_start " +
                        "    AND (g2.window_start < m.month_start OR g2.window_end > m.month_end OR " + blockedExpr + ")" +
                        ") " +
                        "ORDER BY m.month_start ASC LIMIT ?";

                List<Instant[]> monthWindows = new ArrayList<>();
                try (PreparedStatement stmt = connection.prepareStatement(monthSql)) {
                    int p = 1;
                    stmt.setString(p++, storeKey);
                    stmt.setInt(p++, idScope);
                    UtcJdbcTime.setInstant(stmt, p++, monthCutoff);
                    stmt.setString(p++, storeKey);
                    stmt.setInt(p++, idScope);
                    stmt.setString(p++, storeKey);
                    stmt.setInt(p++, idScope);
                    UtcJdbcTime.setInstant(stmt, p++, minAgeCutoff);
                    UtcJdbcTime.setInstant(stmt, p++, now);
                    stmt.setInt(p, maxMonths);
                    try (ResultSet rs = stmt.executeQuery()) {
                        while (rs.next()) {
                            monthWindows.add(new Instant[]{
                                    UtcJdbcTime.getInstant(rs, 1),
                                    UtcJdbcTime.getInstant(rs, 2)});
                        }
                    }
                }
                List<CompactionWindowCandidate> out = new ArrayList<>(monthWindows.size());
                for (Instant[] bounds : monthWindows) {
                    List<ArchiveGeneration> gens = loadGenerationsForProfileInWindow(
                            connection, TieredArchiveConfig.PROFILE_DAILY_EVENTS, bounds[0], bounds[1]);
                    if (!gens.isEmpty()) {
                        out.add(new CompactionWindowCandidate(bounds[0], bounds[1], gens));
                    }
                }
                return out;
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot discover eligible UTC months for consolidation", e);
        }
    }

    public List<CompactionWindowCandidate> findEligibleDailyGenerationsForDefrag(
            Instant now, String observationTable, int minSettledOverlays, int maxGenerations) {
        return findEligibleGenerationsForDefrag(
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                now,
                observationTable,
                ArchiveCompactionManager.DAILY_DEFRAG_OVERLAY_SETTLED_AGE,
                minSettledOverlays,
                maxGenerations);
    }

    public List<CompactionWindowCandidate> findEligibleMonthlyGenerationsForDefrag(
            Instant now, String observationTable, int minSettledOverlays, int maxGenerations) {
        return findEligibleGenerationsForDefrag(
                TieredArchiveConfig.PROFILE_MONTHLY_EVENTS,
                now,
                observationTable,
                ArchiveCompactionManager.MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE,
                minSettledOverlays,
                maxGenerations);
    }

    // INVARIANT (ORNL/osh-addons #24, #25, #53):
    // 1. Do NOT gate defrag eligibility on PostgreSQL wall-clock `g0.activated_at <= now - ...`:
    //    `activated_at` uses DB clock time, which diverges from injected Java `Instant now` in
    //    deterministic time-travel tests and freshly consolidated generations.
    // 2. Do NOT gate defrag eligibility on `MAX(ov.updated_at) <= cutoff`:
    //    even 1 trickling adjudication per day permanently starves a month from ever folding
    //    previously settled overlays.
    // Instead, bound write amplification strictly via `overlaySettledAge` (24h daily / 7d monthly)
    // and `minSettledOverlays` (128 daily / 256 monthly).
    private List<CompactionWindowCandidate> findEligibleGenerationsForDefrag(
            String profile, Instant now, String observationTable,
            java.time.Duration overlaySettledAge, int minSettledOverlays, int maxGenerations) {
        if (maxGenerations <= 0 || minSettledOverlays <= 0)
            return List.of();
        Instant minAgeCutoff = now.minus(2, java.time.temporal.ChronoUnit.HOURS);
        Instant overlaySettledCutoff = now.minus(overlaySettledAge);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                String safeObs = relationExists(connection, observationTable)
                        ? safeIdentifier(observationTable)
                        : null;
                boolean hasStageOwnerTable = relationExists(connection, "oscar_obs_stage_owner");
                String blockedExpr = buildSourceBlockedPredicate("g", safeObs, hasStageOwnerTable);
                String sql = "WITH candidate_counts AS (" +
                        "  SELECT ov.generation_id, count(*) AS settled_count " +
                        "  FROM oscar_obs_overlay ov " +
                        "  JOIN oscar_archive_generation g0 ON g0.id = ov.generation_id " +
                        "  WHERE ov.store_key = ? AND ov.id_scope = ? " +
                        "    AND g0.store_key = ov.store_key AND g0.id_scope = ov.id_scope " +
                        "    AND g0.profile = ? AND g0.state = 'SEALED' AND g0.parity_verified = true " +
                        "    AND ov.updated_at <= ? " +
                        "    AND ov.phenomenon_time IS NOT NULL " +
                        "    AND ov.phenomenon_time >= g0.window_start AND ov.phenomenon_time < g0.window_end " +
                        "    AND NOT EXISTS (SELECT 1 FROM oscar_tombstone tb " +
                        "      WHERE tb.subject_type = 'OBSERVATION' AND tb.store_key = ov.store_key " +
                        "        AND tb.id_scope = ov.id_scope AND tb.subject_id = ov.observation_id::text) " +
                        "  GROUP BY ov.generation_id " +
                        "  HAVING count(*) >= ?" +
                        ") " +
                        "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                        "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, " +
                        "g.max_result_time, g.min_result_time " +
                        "FROM candidate_counts cc " +
                        "JOIN oscar_archive_generation g ON g.id = cc.generation_id " +
                        "WHERE NOT " + blockedExpr + " " +
                        "ORDER BY cc.settled_count DESC, g.window_start ASC, g.id ASC LIMIT ?";

                List<CompactionWindowCandidate> out = new ArrayList<>();
                try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                    int p = 1;
                    stmt.setString(p++, storeKey);
                    stmt.setInt(p++, idScope);
                    stmt.setString(p++, profile);
                    UtcJdbcTime.setInstant(stmt, p++, overlaySettledCutoff);
                    stmt.setInt(p++, minSettledOverlays);
                    UtcJdbcTime.setInstant(stmt, p++, minAgeCutoff);
                    UtcJdbcTime.setInstant(stmt, p++, now);
                    stmt.setInt(p, maxGenerations);
                    try (ResultSet rs = stmt.executeQuery()) {
                        while (rs.next()) {
                            ArchiveGeneration gen = readGeneration(rs);
                            out.add(new CompactionWindowCandidate(gen.start(), gen.end(), List.of(gen)));
                        }
                    }
                }
                return out;
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot discover " + profile + " generations for defragmentation", e);
        }
    }

    private List<ArchiveGeneration> loadGenerationsForProfileInWindow(
            Connection connection, String profile, Instant windowStart, Instant windowEnd) throws SQLException {
        String sql = "SELECT g.id, g.profile, g.window_start, g.window_end, g.object_path, g.sha256, " +
                "g.row_count, g.min_id, g.max_id, g.state, g.parity_verified, " +
                "g.max_result_time, g.min_result_time " +
                "FROM oscar_archive_generation g " +
                "WHERE g.store_key = ? AND g.id_scope = ? AND g.profile = ? " +
                "AND g.state = 'SEALED' AND g.parity_verified = true " +
                "AND g.window_start >= ? AND g.window_end <= ? " +
                "ORDER BY g.window_start ASC, g.id ASC";
        List<ArchiveGeneration> out = new ArrayList<>();
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, storeKey);
            stmt.setInt(2, idScope);
            stmt.setString(3, profile);
            UtcJdbcTime.setInstant(stmt, 4, windowStart);
            UtcJdbcTime.setInstant(stmt, 5, windowEnd);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    out.add(readGeneration(rs));
                }
            }
        }
        return out;
    }

    public CompactionSchemaCatalog loadCompactionSchemas(
            Collection<UUID> sourceGenerationIds, String dataStreamTable) {
        if (sourceGenerationIds == null || sourceGenerationIds.isEmpty())
            return new CompactionSchemaCatalog(Map.of(), Map.of(), Map.of());
        Map<Long, SchemaSnapshot> schemasByStream = new HashMap<>();
        Map<Long, String> outputNameByStream = new HashMap<>();
        Map<UUID, Set<Long>> streamIdsByGen = new HashMap<>();
        Map<String, List<Long>> streamIdsByHash = new HashMap<>();
        Set<Long> queuedBlobStreams = new HashSet<>();
        // Query 1: read compact (generation_id, datastream_id, schema_sha256) rows with no
        // ORDER BY and no schema_blob join so PostgreSQL never spills repeated TOASTed schema
        // JSON to temporary disk across multi-day generation batches.
        String sql = "SELECT s.generation_id, s.datastream_id, s.schema_sha256, " +
                "CASE WHEN s.schema_sha256 IS NULL THEN s.schema_json::text ELSE NULL END, " +
                "CASE WHEN s.schema_sha256 IS NULL THEN s.schema_json->>'outputName' ELSE NULL END " +
                "FROM oscar_archive_schema s " +
                "WHERE s.generation_id = ANY (?::uuid[])";
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", sourceGenerationIds.toArray(UUID[]::new));
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setArray(1, genArray);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        UUID genId = rs.getObject(1, UUID.class);
                        long dsId = rs.getLong(2);
                        String sha = rs.getString(3);
                        String inlineSchema = rs.getString(4);
                        String inlineOutputName = rs.getString(5);
                        if (genId != null)
                            streamIdsByGen.computeIfAbsent(genId, ignored -> new HashSet<>()).add(dsId);
                        if (inlineSchema != null)
                            schemasByStream.putIfAbsent(dsId, new SchemaSnapshot(dsId, inlineSchema));
                        if (inlineOutputName != null && !inlineOutputName.isBlank())
                            outputNameByStream.putIfAbsent(dsId, inlineOutputName);
                        if (sha != null && !schemasByStream.containsKey(dsId) && queuedBlobStreams.add(dsId)) {
                            streamIdsByHash.computeIfAbsent(sha, ignored -> new ArrayList<>()).add(dsId);
                        }
                    }
                }
                // Query 2: resolve each distinct schema_sha256 once via primary-key lookup.
                if (!streamIdsByHash.isEmpty()) {
                    java.sql.Array hashArray = connection.createArrayOf(
                            "text", streamIdsByHash.keySet().toArray(String[]::new));
                    try (PreparedStatement blobStmt = connection.prepareStatement(
                            "SELECT schema_sha256, schema_json::text, schema_json->>'outputName' " +
                                    "FROM oscar_archive_schema_blob WHERE schema_sha256 = ANY (?::text[])")) {
                        blobStmt.setArray(1, hashArray);
                        try (ResultSet blobRs = blobStmt.executeQuery()) {
                            while (blobRs.next()) {
                                String sha = blobRs.getString(1);
                                String schemaText = blobRs.getString(2);
                                String outputName = blobRs.getString(3);
                                List<Long> dsIds = streamIdsByHash.get(sha);
                                if (dsIds == null)
                                    continue;
                                for (Long dsId : dsIds) {
                                    if (schemaText != null)
                                        schemasByStream.putIfAbsent(dsId, new SchemaSnapshot(dsId, schemaText));
                                    if (outputName != null && !outputName.isBlank())
                                        outputNameByStream.putIfAbsent(dsId, outputName);
                                }
                            }
                        }
                    } finally {
                        hashArray.free();
                    }
                }
                if (relationExists(connection, dataStreamTable)) {
                    List<Long> missingIds = schemasByStream.keySet().stream()
                            .filter(dsId -> !outputNameByStream.containsKey(dsId))
                            .toList();
                    if (!missingIds.isEmpty()) {
                        String safeDs = safeIdentifier(dataStreamTable);
                        java.sql.Array dsArray = connection.createArrayOf("bigint", missingIds.toArray(Long[]::new));
                        try (PreparedStatement dsStmt = connection.prepareStatement(
                                "SELECT id, data::text, data->>'outputName' FROM " + safeDs +
                                        " WHERE id = ANY (?::bigint[])")) {
                            dsStmt.setArray(1, dsArray);
                            try (ResultSet dsRs = dsStmt.executeQuery()) {
                                while (dsRs.next()) {
                                    long dsId = dsRs.getLong(1);
                                    String dataText = dsRs.getString(2);
                                    String outName = dsRs.getString(3);
                                    if (dataText != null)
                                        schemasByStream.putIfAbsent(dsId, new SchemaSnapshot(dsId, dataText));
                                    if (outName != null && !outName.isBlank())
                                        outputNameByStream.putIfAbsent(dsId, outName);
                                }
                            }
                        } finally {
                            dsArray.free();
                        }
                    }
                }
            } finally {
                genArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return new CompactionSchemaCatalog(schemasByStream, outputNameByStream, streamIdsByGen);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load compaction schema metadata", e);
        }
    }

    public Map<Long, SchemaSnapshot> loadDataStreamSchemasByIds(
            Collection<Long> streamIds, String dataStreamTable) {
        if (streamIds == null || streamIds.isEmpty() ||
                dataStreamTable == null || dataStreamTable.isBlank())
            return Map.of();
        Long[] distinctIds = streamIds.stream()
                .filter(Objects::nonNull)
                .distinct()
                .toArray(Long[]::new);
        if (distinctIds.length == 0)
            return Map.of();
        String safeDs = safeIdentifier(dataStreamTable);
        Map<Long, SchemaSnapshot> schemasByStream = new HashMap<>(distinctIds.length * 2);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                if (!relationExists(connection, safeDs))
                    return Map.of();
                java.sql.Array dsArray = connection.createArrayOf("bigint", distinctIds);
                try (PreparedStatement dsStmt = connection.prepareStatement(
                        "SELECT id, data::text FROM " + safeDs + " WHERE id = ANY (?::bigint[])")) {
                    dsStmt.setArray(1, dsArray);
                    try (ResultSet dsRs = dsStmt.executeQuery()) {
                        while (dsRs.next()) {
                            long dsId = dsRs.getLong(1);
                            String dataText = dsRs.getString(2);
                            if (dataText != null && !dataText.isBlank())
                                schemasByStream.putIfAbsent(dsId, new SchemaSnapshot(dsId, dataText));
                        }
                    }
                } finally {
                    dsArray.free();
                }
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
            return schemasByStream;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load datastream schemas by IDs", e);
        }
    }

    public Map<Long, FoldedOverlayCandidate> loadSettledOverlaysForFolding(
            Collection<UUID> sourceGenerationIds,
            Instant settledCutoff,
            Instant windowStart,
            Instant windowEnd) {
        if (sourceGenerationIds == null || sourceGenerationIds.isEmpty())
            return Map.of();
        String sql = "SELECT ov.observation_id, ov.generation_id, ov.datastream_id, ov.foi_id, " +
                "ov.phenomenon_time, ov.result_time, ov.result_json::text, ov.updated_at " +
                "FROM oscar_obs_overlay ov " +
                "WHERE ov.store_key = ? AND ov.id_scope = ? " +
                "AND ov.generation_id = ANY (?::uuid[]) " +
                "AND ov.updated_at <= ? " +
                "AND ov.phenomenon_time IS NOT NULL " +
                "AND ov.phenomenon_time >= ? AND ov.phenomenon_time < ? " +
                "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone tb " +
                "  WHERE tb.subject_type = 'OBSERVATION' AND tb.store_key = ov.store_key " +
                "    AND tb.id_scope = ov.id_scope AND tb.subject_id = ov.observation_id::text) " +
                "ORDER BY ov.observation_id";
        Map<Long, FoldedOverlayCandidate> out = new HashMap<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            java.sql.Array genArray = connection.createArrayOf("uuid", sourceGenerationIds.toArray(UUID[]::new));
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setString(1, storeKey);
                stmt.setInt(2, idScope);
                stmt.setArray(3, genArray);
                UtcJdbcTime.setInstant(stmt, 4, settledCutoff);
                UtcJdbcTime.setInstant(stmt, 5, windowStart);
                UtcJdbcTime.setInstant(stmt, 6, windowEnd);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        long obsId = rs.getLong(1);
                        Long foiId = rs.getObject(4, Long.class);
                        out.put(obsId, new FoldedOverlayCandidate(
                                obsId,
                                rs.getObject(2, UUID.class),
                                rs.getLong(3),
                                foiId,
                                UtcJdbcTime.getInstant(rs, 5),
                                UtcJdbcTime.getInstant(rs, 6),
                                rs.getString(7),
                                UtcJdbcTime.getInstant(rs, 8)));
                    }
                }
            } finally {
                genArray.free();
                connection.setReadOnly(oldReadOnly);
            }
            return out;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot snapshot settled overlays for compaction", e);
        }
    }

    public Set<Long> loadReferencedObservationIdsOnGenerations(Collection<UUID> sourceGenerationIds) {
        if (sourceGenerationIds == null || sourceGenerationIds.isEmpty())
            return Set.of();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                return queryReferencedObservationIds(connection, sourceGenerationIds);
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect referenced observation IDs on source generations", e);
        }
    }

    private Set<Long> queryReferencedObservationIds(
            Connection connection, Collection<UUID> sourceGenerationIds) throws SQLException {
        String sql = "SELECT observation_id FROM oscar_obs_latest " +
                "WHERE store_key = ? AND id_scope = ? AND generation_id = ANY (?::uuid[]) " +
                "UNION " +
                "SELECT observation_id FROM oscar_event_locator " +
                "WHERE store_key = ? AND id_scope = ? AND generation_id = ANY (?::uuid[]) " +
                "UNION " +
                "SELECT observation_id FROM oscar_obs_overlay " +
                "WHERE store_key = ? AND id_scope = ? AND generation_id = ANY (?::uuid[]) " +
                "UNION " +
                "SELECT subject_id::bigint AS observation_id FROM oscar_tombstone " +
                "WHERE store_key = ? AND id_scope = ? AND subject_type = 'OBSERVATION' " +
                "  AND subject_id ~ '^[0-9]+$' AND generation_id = ANY (?::uuid[])";
        Set<Long> ids = new HashSet<>();
        java.sql.Array genArray = connection.createArrayOf("uuid", sourceGenerationIds.toArray(UUID[]::new));
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            int p = 1;
            for (int i = 0; i < 4; i++) {
                stmt.setString(p++, storeKey);
                stmt.setInt(p++, idScope);
                stmt.setArray(p++, genArray);
            }
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getLong(1));
                }
            }
        } finally {
            genArray.free();
        }
        return ids;
    }

    public boolean activateCompactionSwap(
            List<UUID> sourceGenerationIds,
            List<CompactedGenerationActivation> targetActivations,
            Map<Long, FoldedOverlayCandidate> foldedOverlays,
            Map<Long, CompactedRowOwner> initialRowOwners,
            MissingCompactedRowResolver missingRowResolver,
            String observationTable,
            Instant now) {
        if (sourceGenerationIds == null || sourceGenerationIds.isEmpty() ||
                targetActivations == null || targetActivations.isEmpty()) {
            return false;
        }
        Instant minAgeCutoff = now.minus(2, java.time.temporal.ChronoUnit.HOURS);
        Map<Long, CompactedRowOwner> rowOwners = new HashMap<>(initialRowOwners);

        // Pre-resolve any referenced IDs before entering the exclusive lock critical section.
        Set<Long> preRefIds = loadReferencedObservationIdsOnGenerations(sourceGenerationIds);
        Set<Long> preMissing = new HashSet<>();
        for (Long id : preRefIds) {
            if (!rowOwners.containsKey(id))
                preMissing.add(id);
        }
        if (!preMissing.isEmpty() && missingRowResolver != null) {
            try {
                rowOwners.putAll(missingRowResolver.resolveMissing(preMissing));
            } catch (Exception e) {
                throw new IllegalStateException("Cannot resolve compacted row owners before swap", e);
            }
        }

        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                lockForActivation(connection);
                // lockForActivation holds the exclusive store-wide advisory lock, which
                // strictly excludes every concurrent lockForMutation (they acquire the
                // shared store-wide lock first). Acquiring per-observation locks here is
                // redundant and overflows PostgreSQL's max_locks_per_transaction shared
                // memory table on large multi-year compaction swaps.
                Set<Long> allReferencedUnderLock = queryReferencedObservationIds(connection, sourceGenerationIds);
                try (Statement holdLock = connection.createStatement()) {
                    holdLock.execute("LOCK TABLE oscar_retention_hold IN SHARE ROW EXCLUSIVE MODE");
                }

                // Resolve any last-millisecond referenced IDs added right before lock acquisition.
                Set<Long> lateMissing = new HashSet<>();
                for (Long id : allReferencedUnderLock) {
                    if (!rowOwners.containsKey(id))
                        lateMissing.add(id);
                }
                if (!lateMissing.isEmpty() && missingRowResolver != null) {
                    rowOwners.putAll(missingRowResolver.resolveMissing(lateMissing));
                }

                String safeObs = relationExists(connection, observationTable)
                        ? safeIdentifier(observationTable)
                        : null;
                boolean hasStageOwnerTable = relationExists(connection, "oscar_obs_stage_owner");
                String blockedExpr = buildSourceBlockedPredicate("g", safeObs, hasStageOwnerTable);
                java.sql.Array srcArray = connection.createArrayOf("uuid", sourceGenerationIds.toArray(UUID[]::new));
                try {
                    String verifySql = "SELECT count(*) FROM oscar_archive_generation g " +
                            "WHERE g.store_key = ? AND g.id_scope = ? AND g.id = ANY (?::uuid[]) " +
                            "AND NOT " + blockedExpr;
                    try (PreparedStatement verify = connection.prepareStatement(verifySql)) {
                        int p = 1;
                        verify.setString(p++, storeKey);
                        verify.setInt(p++, idScope);
                        verify.setArray(p++, srcArray);
                        UtcJdbcTime.setInstant(verify, p++, minAgeCutoff);
                        UtcJdbcTime.setInstant(verify, p, now);
                        try (ResultSet rs = verify.executeQuery()) {
                            int eligibleCount = rs.next() ? rs.getInt(1) : 0;
                            if (eligibleCount != sourceGenerationIds.size()) {
                                connection.rollback();
                                return false;
                            }
                        }
                    }

                    // Insert target SEALED jobs, generations, objects, id_blocks, schemas, and PARITY receipts.
                    for (CompactedGenerationActivation target : targetActivations) {
                        ArchiveGeneration gen = target.generation();
                        UUID jobId = UUID.randomUUID();
                        int revision = allocateNextJobRevision(
                                connection, gen.profile(), gen.start(), gen.end());
                        try (PreparedStatement insJob = connection.prepareStatement(
                                "INSERT INTO oscar_archive_job(" +
                                        "id, store_key, id_scope, profile, window_start, window_end, revision, state, attempt, created_at, updated_at) " +
                                        "VALUES (?, ?, ?, ?, ?, ?, ?, 'SEALED', 1, ?, ?)")) {
                            insJob.setObject(1, jobId);
                            insJob.setString(2, storeKey);
                            insJob.setInt(3, idScope);
                            insJob.setString(4, gen.profile());
                            UtcJdbcTime.setInstant(insJob, 5, gen.start());
                            UtcJdbcTime.setInstant(insJob, 6, gen.end());
                            insJob.setInt(7, revision);
                            UtcJdbcTime.setInstant(insJob, 8, now);
                            UtcJdbcTime.setInstant(insJob, 9, now);
                            insJob.executeUpdate();
                        }

                        try (PreparedStatement insGen = connection.prepareStatement(
                                "INSERT INTO oscar_archive_generation(" +
                                        "id, job_id, store_key, id_scope, profile, window_start, window_end, state, " +
                                        "object_path, manifest_path, sha256, row_count, min_id, max_id, parity_verified, " +
                                        "activated_at, sealed_at, max_result_time, min_result_time, summary_backfill_flags) " +
                                        "VALUES (?, ?, ?, ?, ?, ?, ?, 'SEALED', ?, ?, ?, ?, ?, ?, true, ?, ?, ?, ?, " + BACKFILL_FLAGS_ALL + ")")) {
                            insGen.setObject(1, gen.id());
                            insGen.setObject(2, jobId);
                            insGen.setString(3, storeKey);
                            insGen.setInt(4, idScope);
                            insGen.setString(5, gen.profile());
                            UtcJdbcTime.setInstant(insGen, 6, gen.start());
                            UtcJdbcTime.setInstant(insGen, 7, gen.end());
                            insGen.setString(8, gen.objectPath().toString());
                            insGen.setString(9, target.manifestPath().toString());
                            insGen.setString(10, gen.sha256());
                            insGen.setLong(11, gen.rowCount());
                            insGen.setLong(12, gen.minimumId());
                            insGen.setLong(13, gen.maximumId());
                            UtcJdbcTime.setInstant(insGen, 14, now);
                            UtcJdbcTime.setInstant(insGen, 15, now);
                            if (gen.maxResultTime() == null)
                                insGen.setNull(16, Types.TIMESTAMP_WITH_TIMEZONE);
                            else
                                UtcJdbcTime.setInstant(insGen, 16, gen.maxResultTime());
                            if (gen.minResultTime() == null)
                                insGen.setNull(17, Types.TIMESTAMP_WITH_TIMEZONE);
                            else
                                UtcJdbcTime.setInstant(insGen, 17, gen.minResultTime());
                            insGen.executeUpdate();
                        }

                        try (PreparedStatement insObj = connection.prepareStatement(
                                "INSERT INTO oscar_archive_object(generation_id, relative_path, kind, sha256, bytes, state) " +
                                        "VALUES (?, ?, ?, ?, ?, 'ACTIVE')")) {
                            insObj.setObject(1, gen.id());
                            insObj.setString(2, gen.objectPath().toString());
                            insObj.setString(3, "OBSERVATIONS_PARQUET");
                            insObj.setString(4, gen.sha256());
                            insObj.setLong(5, target.parquetBytes());
                            insObj.executeUpdate();

                            insObj.setObject(1, gen.id());
                            insObj.setString(2, target.manifestPath().toString());
                            insObj.setString(3, "GENERATION_MANIFEST");
                            insObj.setString(4, target.manifestSha256());
                            insObj.setLong(5, target.manifestBytes());
                            insObj.executeUpdate();

                            insObj.setObject(1, gen.id());
                            insObj.setString(2, target.schemaPath().toString());
                            insObj.setString(3, "DATASTREAM_SCHEMAS");
                            insObj.setString(4, target.schemaSha256());
                            insObj.setLong(5, target.schemaBytes());
                            insObj.executeUpdate();
                        }

                        try (PreparedStatement insBlock = connection.prepareStatement(
                                "INSERT INTO oscar_archive_id_block(generation_id, min_id, max_id) VALUES (?, ?, ?)")) {
                            insBlock.setObject(1, gen.id());
                            insBlock.setLong(2, gen.minimumId());
                            insBlock.setLong(3, gen.maximumId());
                            insBlock.executeUpdate();
                        }

                        insertCompactedGenerationSchemas(connection, gen, target.schemas(), target.streamSummaries());

                        try (PreparedStatement insVerify = connection.prepareStatement(
                                "INSERT INTO oscar_archive_verification(" +
                                        "generation_id, verification_type, status, expected_rows, actual_rows, detail, verified_at) " +
                                        "VALUES (?, 'PARITY', 'PASSED', ?, ?, ?, ?)")) {
                            insVerify.setObject(1, gen.id());
                            insVerify.setLong(2, gen.rowCount());
                            insVerify.setLong(3, gen.rowCount());
                            insVerify.setString(4, target.parityDetail());
                            UtcJdbcTime.setInstant(insVerify, 5, now);
                            insVerify.executeUpdate();
                        }
                    }

                    // Collect tombstoned observation IDs on source generations first.
                    Set<Long> tombstonedIds = new HashSet<>();
                    Map<Long, String> tombstoneSubjects = new HashMap<>();
                    try (PreparedStatement tbQuery = connection.prepareStatement(
                            "SELECT subject_id FROM oscar_tombstone " +
                                    "WHERE store_key = ? AND id_scope = ? AND subject_type = 'OBSERVATION' " +
                                    "AND subject_id ~ '^[0-9]+$' AND generation_id = ANY (?::uuid[]) FOR UPDATE")) {
                        tbQuery.setString(1, storeKey);
                        tbQuery.setInt(2, idScope);
                        tbQuery.setArray(3, srcArray);
                        try (ResultSet rs = tbQuery.executeQuery()) {
                            while (rs.next()) {
                                String subj = rs.getString(1);
                                long obsId = Long.parseLong(subj);
                                tombstonedIds.add(obsId);
                                tombstoneSubjects.put(obsId, subj);
                            }
                        }
                    }

                    // Fold unchanged settled overlays; remap concurrently modified or non-settled overlays.
                    List<Long> overlaysToDelete = new ArrayList<>();
                    List<Long> overlaysToRemap = new ArrayList<>();
                    try (PreparedStatement ovQuery = connection.prepareStatement(
                            "SELECT observation_id, updated_at FROM oscar_obs_overlay " +
                                    "WHERE store_key = ? AND id_scope = ? AND generation_id = ANY (?::uuid[]) FOR UPDATE")) {
                        ovQuery.setString(1, storeKey);
                        ovQuery.setInt(2, idScope);
                        ovQuery.setArray(3, srcArray);
                        try (ResultSet rs = ovQuery.executeQuery()) {
                            while (rs.next()) {
                                long obsId = rs.getLong(1);
                                Instant liveUpdatedAt = UtcJdbcTime.getInstant(rs, 2);
                                FoldedOverlayCandidate folded = foldedOverlays != null ? foldedOverlays.get(obsId) : null;
                                if (folded != null &&
                                        java.util.Objects.equals(folded.updatedAt(), liveUpdatedAt) &&
                                        !tombstonedIds.contains(obsId)) {
                                    overlaysToDelete.add(obsId);
                                } else {
                                    overlaysToRemap.add(obsId);
                                }
                            }
                        }
                    }

                    if (!overlaysToDelete.isEmpty()) {
                        try (PreparedStatement delOv = connection.prepareStatement(
                                "DELETE FROM oscar_obs_overlay WHERE store_key = ? AND id_scope = ? AND observation_id = ?")) {
                            for (long obsId : overlaysToDelete) {
                                delOv.setString(1, storeKey);
                                delOv.setInt(2, idScope);
                                delOv.setLong(3, obsId);
                                delOv.addBatch();
                            }
                            delOv.executeBatch();
                        }
                    }

                    if (!overlaysToRemap.isEmpty()) {
                        try (PreparedStatement updOv = connection.prepareStatement(
                                "UPDATE oscar_obs_overlay SET generation_id = ?, base_generation_sha256 = ?, " +
                                        "base_summary_mask = ?, base_datastream_id = ?, base_foi_id = ? " +
                                        "WHERE store_key = ? AND id_scope = ? AND observation_id = ?")) {
                            for (long obsId : overlaysToRemap) {
                                CompactedRowOwner owner = requireRowOwner(rowOwners, obsId);
                                updOv.setObject(1, owner.targetGenerationId());
                                updOv.setString(2, owner.targetSha256());
                                updOv.setInt(3, owner.summaryMask());
                                updOv.setLong(4, owner.dataStreamId());
                                if (owner.foiId() == null)
                                    updOv.setNull(5, Types.BIGINT);
                                else
                                    updOv.setLong(5, owner.foiId());
                                updOv.setString(6, storeKey);
                                updOv.setInt(7, idScope);
                                updOv.setLong(8, obsId);
                                updOv.addBatch();
                            }
                            updOv.executeBatch();
                        }
                    }

                    // Remap observation tombstones onto their exact target generation.
                    if (!tombstoneSubjects.isEmpty()) {
                        try (PreparedStatement updTb = connection.prepareStatement(
                                "UPDATE oscar_tombstone SET generation_id = ?, base_generation_sha256 = ?, " +
                                        "base_summary_mask = ?, datastream_id = COALESCE(datastream_id, ?), base_foi_id = ? " +
                                        "WHERE subject_type = 'OBSERVATION' AND store_key = ? AND id_scope = ? AND subject_id = ?")) {
                            for (Map.Entry<Long, String> entry : tombstoneSubjects.entrySet()) {
                                CompactedRowOwner owner = requireRowOwner(rowOwners, entry.getKey());
                                updTb.setObject(1, owner.targetGenerationId());
                                updTb.setString(2, owner.targetSha256());
                                updTb.setInt(3, owner.summaryMask());
                                updTb.setLong(4, owner.dataStreamId());
                                if (owner.foiId() == null)
                                    updTb.setNull(5, Types.BIGINT);
                                else
                                    updTb.setLong(5, owner.foiId());
                                updTb.setString(6, storeKey);
                                updTb.setInt(7, idScope);
                                updTb.setString(8, entry.getValue());
                                updTb.addBatch();
                            }
                            updTb.executeBatch();
                        }
                    }

                    // Upsert compacted latest-by-stream and event locators AFTER overlay delete/remap and tombstone scan.
                    Set<Long> liveOverlayIds = new HashSet<>(overlaysToRemap);
                    for (CompactedGenerationActivation target : targetActivations) {
                        upsertCompactedLatestAndLocators(
                                connection,
                                target.generation(),
                                target.schemas(),
                                target.latestByStream(),
                                target.eventLocators(),
                                tombstonedIds,
                                liveOverlayIds);
                    }

                    // Remap any remaining oscar_obs_latest rows still referencing superseded source generations.
                    Map<Long, Long> latestDsToObs = new HashMap<>();
                    try (PreparedStatement latQuery = connection.prepareStatement(
                            "SELECT datastream_id, observation_id FROM oscar_obs_latest " +
                                    "WHERE store_key = ? AND id_scope = ? AND generation_id = ANY (?::uuid[]) FOR UPDATE")) {
                        latQuery.setString(1, storeKey);
                        latQuery.setInt(2, idScope);
                        latQuery.setArray(3, srcArray);
                        try (ResultSet rs = latQuery.executeQuery()) {
                            while (rs.next()) {
                                latestDsToObs.put(rs.getLong(1), rs.getLong(2));
                            }
                        }
                    }
                    if (!latestDsToObs.isEmpty()) {
                        try (PreparedStatement updLat = connection.prepareStatement(
                                "UPDATE oscar_obs_latest SET generation_id = ?, profile = ?, updated_at = now() " +
                                        "WHERE store_key = ? AND id_scope = ? AND datastream_id = ?")) {
                            for (Map.Entry<Long, Long> entry : latestDsToObs.entrySet()) {
                                long dsId = entry.getKey();
                                long obsId = entry.getValue();
                                CompactedRowOwner owner = requireRowOwner(rowOwners, obsId);
                                String nextProfile = liveOverlayIds.contains(obsId)
                                        ? "OVERLAY"
                                        : owner.targetProfile();
                                updLat.setObject(1, owner.targetGenerationId());
                                updLat.setString(2, nextProfile);
                                updLat.setString(3, storeKey);
                                updLat.setInt(4, idScope);
                                updLat.setLong(5, dsId);
                                updLat.addBatch();
                            }
                            updLat.executeBatch();
                        }
                    }

                    // Verify zero oscar_obs_latest rows still point to source generations (ON DELETE CASCADE guard).
                    try (PreparedStatement verifyLat = connection.prepareStatement(
                            "SELECT count(*) FROM oscar_obs_latest " +
                                    "WHERE store_key = ? AND id_scope = ? AND generation_id = ANY (?::uuid[])")) {
                        verifyLat.setString(1, storeKey);
                        verifyLat.setInt(2, idScope);
                        verifyLat.setArray(3, srcArray);
                        try (ResultSet rs = verifyLat.executeQuery()) {
                            if (rs.next() && rs.getLong(1) != 0L) {
                                throw new IllegalStateException("Unremapped oscar_obs_latest row detected during compaction");
                            }
                        }
                    }

                    // Remap any remaining oscar_event_locator rows still referencing source generations.
                    Map<String, Long> locPublicToObs = new HashMap<>();
                    try (PreparedStatement locQuery = connection.prepareStatement(
                            "SELECT public_id, observation_id FROM oscar_event_locator " +
                                    "WHERE store_key = ? AND id_scope = ? AND generation_id = ANY (?::uuid[]) FOR UPDATE")) {
                        locQuery.setString(1, storeKey);
                        locQuery.setInt(2, idScope);
                        locQuery.setArray(3, srcArray);
                        try (ResultSet rs = locQuery.executeQuery()) {
                            while (rs.next()) {
                                locPublicToObs.put(rs.getString(1), rs.getLong(2));
                            }
                        }
                    }
                    if (!locPublicToObs.isEmpty()) {
                        try (PreparedStatement updLoc = connection.prepareStatement(
                                "UPDATE oscar_event_locator SET generation_id = ?, updated_at = now() " +
                                        "WHERE store_key = ? AND id_scope = ? AND public_id = ?")) {
                            for (Map.Entry<String, Long> entry : locPublicToObs.entrySet()) {
                                CompactedRowOwner owner = requireRowOwner(rowOwners, entry.getValue());
                                updLoc.setObject(1, owner.targetGenerationId());
                                updLoc.setString(2, storeKey);
                                updLoc.setInt(3, idScope);
                                updLoc.setString(4, entry.getKey());
                                updLoc.addBatch();
                            }
                            updLoc.executeBatch();
                        }
                    }

                    // Purge any expired PLANNED deletion_plan_items referencing source generations.
                    try (PreparedStatement delExpiredPlanItems = connection.prepareStatement(
                            "DELETE FROM oscar_deletion_plan_item dpi USING oscar_deletion_plan dp " +
                                    "WHERE dpi.plan_id = dp.id AND dpi.generation_id = ANY (?::uuid[]) " +
                                    "AND dp.state = 'PLANNED' AND dp.expires_at <= ?")) {
                        delExpiredPlanItems.setArray(1, srcArray);
                        UtcJdbcTime.setInstant(delExpiredPlanItems, 2, now);
                        delExpiredPlanItems.executeUpdate();
                    }

                    // Transition superseded objects and generations to DELETING (row_count = 0 prevents double-count).
                    try (PreparedStatement markObjDeleting = connection.prepareStatement(
                            "UPDATE oscar_archive_object SET state = 'DELETING' WHERE generation_id = ANY (?::uuid[])")) {
                        markObjDeleting.setArray(1, srcArray);
                        markObjDeleting.executeUpdate();
                    }
                    try (PreparedStatement markGenDeleting = connection.prepareStatement(
                            "UPDATE oscar_archive_generation SET state = 'DELETING', row_count = 0, sealed_at = ? " +
                                    "WHERE store_key = ? AND id_scope = ? AND id = ANY (?::uuid[])")) {
                        UtcJdbcTime.setInstant(markGenDeleting, 1, now);
                        markGenDeleting.setString(2, storeKey);
                        markGenDeleting.setInt(3, idScope);
                        markGenDeleting.setArray(4, srcArray);
                        markGenDeleting.executeUpdate();
                    }

                    for (CompactedGenerationActivation target : targetActivations) {
                        advanceConservativeMaxActivatedWindowEnd(target.generation().end());
                    }
                    connection.commit();
                    invalidateGenerationCaches();
                    invalidateMutationBreakdownCache();
                    if (overlaysToDelete.size() >= OVERLAY_POST_COMPACTION_VACUUM_MIN_DELETED) {
                        vacuumOverlayBestEffort(connection);
                    }
                    return true;
                } finally {
                    srcArray.free();
                }
            } catch (Exception e) {
                if (!connection.getAutoCommit())
                    connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot atomically swap compacted archive generations", e);
        }
    }

    static void ensureAutovacuumReloptions(Statement statement) throws SQLException {
        // INVARIANT (ORNL/osh-addons #24, #25, #53):
        // Tighten per-table autovacuum reloptions STRICTLY on these 3 small/hot catalog tables
        // (17-60 MB steady state). Intentionally EXCLUDE `oscar_event_locator`!
        // `oscar_event_locator` is a 10-year 800 MB-2 GB (3.67M+ rows, 324 MB PK index) table:
        // setting `autovacuum_vacuum_scale_factor = 0.05` on it triggers 4x more frequent
        // full-index vacuum sweeps, amplifying NVMe wear, WAL/USB-backup delta volume, and
        // Windows WSL 2 VHDX slack. Dead-tuple spikes on `oscar_event_locator` are a symptom
        // of excessive MONTHLY_EVENTS defrag churn, NOT autovacuum misconfiguration.
        ensureTableReloptions(statement, "oscar_archive_schema",
                "autovacuum_vacuum_scale_factor=0.02",
                "autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02");
        ensureTableReloptions(statement, "oscar_obs_overlay",
                "autovacuum_vacuum_scale_factor=0.05",
                "autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.05, " +
                        "toast.autovacuum_vacuum_scale_factor = 0.05, toast.autovacuum_vacuum_threshold = 50");
        ensureTableReloptions(statement, "oscar_obs_stage_owner",
                "autovacuum_vacuum_scale_factor=0.02",
                "autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02");
    }

    private static void ensureTableReloptions(
            Statement statement, String tableName, String expectedMarker, String setClause) throws SQLException {
        String safeTable = safeIdentifier(tableName);
        boolean exists = false;
        boolean configured = false;
        try (ResultSet rs = statement.executeQuery(
                "SELECT COALESCE(array_to_string(c.reloptions, ','), '') || ',' || " +
                        "COALESCE(array_to_string(tc.reloptions, ','), '') " +
                        "FROM pg_class c " +
                        "LEFT JOIN pg_class tc ON tc.oid = c.reltoastrelid " +
                        "WHERE c.oid = to_regclass('" + safeTable + "')")) {
            if (rs.next()) {
                exists = true;
                String current = rs.getString(1);
                if (current != null && current.contains(expectedMarker)) {
                    configured = !setClause.contains("toast.") || current.contains("autovacuum_vacuum_threshold=50");
                }
            }
        }
        if (exists && !configured) {
            statement.execute("ALTER TABLE " + safeTable + " SET (" + setClause + ")");
        }
    }

    private static void vacuumOverlayBestEffort(Connection connection) {
        try {
            connection.setAutoCommit(true);
            try (Statement vacuum = connection.createStatement()) {
                vacuum.execute("VACUUM (ANALYZE, PARALLEL 0) oscar_obs_overlay");
            }
        } catch (SQLException ignored) {
            // Best-effort post-compaction cleanup; nightly reindexMutableTables provides backstop.
        }
    }

    private static CompactedRowOwner requireRowOwner(Map<Long, CompactedRowOwner> rowOwners, long observationId) {
        CompactedRowOwner owner = rowOwners.get(observationId);
        if (owner == null) {
            throw new IllegalStateException(
                    "Compacted archive target is missing referenced observation ID " + observationId);
        }
        return owner;
    }

    private int allocateNextJobRevision(
            Connection connection, String profile, Instant windowStart, Instant windowEnd) throws SQLException {
        String sql = "SELECT COALESCE(MAX(revision), 0) FROM oscar_archive_job " +
                "WHERE store_key = ? AND id_scope = ? AND profile = ? AND window_start = ? AND window_end = ?";
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, storeKey);
            stmt.setInt(2, idScope);
            stmt.setString(3, profile);
            UtcJdbcTime.setInstant(stmt, 4, windowStart);
            UtcJdbcTime.setInstant(stmt, 5, windowEnd);
            try (ResultSet rs = stmt.executeQuery()) {
                int prev = rs.next() ? rs.getInt(1) : 0;
                return nextRevision(prev);
            }
        }
    }

    private static void setNullablePositiveLong(PreparedStatement stmt, int idx, long value) throws SQLException {
        if (value <= 0L)
            stmt.setNull(idx, Types.BIGINT);
        else
            stmt.setLong(idx, value);
    }

    private void insertCompactedGenerationSchemas(
            Connection connection,
            ArchiveGeneration generation,
            List<SchemaSnapshot> schemas,
            Map<Long, StreamSummaryCounters> summaries) throws SQLException {
        try (PreparedStatement blobStmt = connection.prepareStatement(
                "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) " +
                        "VALUES (?, ?::jsonb) ON CONFLICT (schema_sha256) DO NOTHING");
             PreparedStatement schemaStmt = connection.prepareStatement(
                "INSERT INTO oscar_archive_schema(" +
                        "generation_id, datastream_id, schema_sha256, summary_populated, summary_version, row_count, " +
                        "gamma_alarm_count, neutron_alarm_count, gamma_neutron_alarm_count, non_alarm_occupancy_count, " +
                        "gamma_true_count, neutron_true_count, any_alarm_count, " +
                        "unadjudicated_alarm_count, adjudicated_alarm_count, " +
                        "unadjudicated_gamma_alarm_count, unadjudicated_neutron_alarm_count, unadjudicated_gamma_neutron_alarm_count, " +
                        "adjudicated_gamma_alarm_count, adjudicated_neutron_alarm_count, adjudicated_gamma_neutron_alarm_count, " +
                        "gamma_high_fault_count, gamma_low_fault_count, neutron_fault_count, neutron_high_fault_count, extended_occupancy_fault_count, " +
                        "tamper_true_count, rs350_gamma_alarm_count, rs350_neutron_alarm_count, " +
                        "alarm_category_gamma_count, alarm_category_neutron_count, " +
                        "ocr_bloom, ocr_min_norm, ocr_max_norm, min_lat, max_lat, min_lon, max_lon) " +
                        "VALUES (?, ?, ?, true, " + SCHEMA_SUMMARY_VERSION_COMPACT + "::smallint, " +
                        "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            Set<String> insertedBlobs = new HashSet<>();
            List<Long> presentStreamIds = new ArrayList<>(schemas.size());
            for (SchemaSnapshot schema : schemas) {
                StreamSummaryCounters stats = summaries.get(schema.dataStreamId());
                if (stats == null || stats.rowCount() <= 0L)
                    continue;
                presentStreamIds.add(schema.dataStreamId());
                String schemaHash = sha256Hex(schema.json());
                if (insertedBlobs.add(schemaHash)) {
                    blobStmt.setString(1, schemaHash);
                    blobStmt.setString(2, schema.json());
                    blobStmt.addBatch();
                }
                bindSchemaSummaryInsert(schemaStmt, generation.id(), schema.dataStreamId(), schemaHash,
                        stats, false, true);
                schemaStmt.addBatch();
            }
            blobStmt.executeBatch();
            schemaStmt.executeBatch();
            boolean isTelemetryProfile = TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(generation.profile())
                    || TieredArchiveConfig.PROFILE_DAILY_TELEMETRY.equals(generation.profile());
            upsertArchiveStreamCatalog(
                    connection, presentStreamIds, generation.start(), generation.end(), isTelemetryProfile);
        }
    }

    private void upsertCompactedLatestAndLocators(
            Connection connection,
            ArchiveGeneration generation,
            List<SchemaSnapshot> schemas,
            List<StreamLatestCandidate> latestCandidates,
            List<EventLocatorCandidate> eventLocators,
            Set<Long> tombstonedIds,
            Set<Long> liveOverlayIds) throws SQLException {
        if (eventLocators != null && !eventLocators.isEmpty()) {
            try (PreparedStatement locStmt = connection.prepareStatement(
                    "INSERT INTO oscar_event_locator(" +
                            "store_key, id_scope, public_id, observation_id, generation_id, state, updated_at) " +
                            "VALUES (?, ?, ?, ?, ?, 'ACTIVE', now()) " +
                            "ON CONFLICT (store_key, id_scope, public_id) DO UPDATE SET " +
                            "observation_id = EXCLUDED.observation_id, " +
                            "generation_id = EXCLUDED.generation_id, " +
                            "state = 'ACTIVE', " +
                            "updated_at = now() " +
                            "WHERE EXCLUDED.observation_id >= oscar_event_locator.observation_id")) {
                for (EventLocatorCandidate loc : eventLocators) {
                    if (tombstonedIds != null && tombstonedIds.contains(loc.observationId()))
                        continue;
                    locStmt.setString(1, storeKey);
                    locStmt.setInt(2, idScope);
                    locStmt.setString(3, loc.eventId());
                    locStmt.setLong(4, loc.observationId());
                    locStmt.setObject(5, generation.id());
                    locStmt.addBatch();
                }
                locStmt.executeBatch();
            }
        }

        if (latestCandidates != null && !latestCandidates.isEmpty()) {
            Map<Long, String> schemaHashByDs = new HashMap<>(schemas.size() * 2);
            Map<String, String> blobsByHash = new HashMap<>();
            for (SchemaSnapshot s : schemas) {
                if (s.json() == null)
                    continue;
                String hash = sha256Hex(s.json());
                schemaHashByDs.put(s.dataStreamId(), hash);
                blobsByHash.putIfAbsent(hash, s.json());
            }
            if (!blobsByHash.isEmpty()) {
                try (PreparedStatement blobStmt = connection.prepareStatement(
                        "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) " +
                                "VALUES (?, ?::jsonb) ON CONFLICT (schema_sha256) DO NOTHING")) {
                    for (Map.Entry<String, String> entry : blobsByHash.entrySet()) {
                        blobStmt.setString(1, entry.getKey());
                        blobStmt.setString(2, entry.getValue());
                        blobStmt.addBatch();
                    }
                    blobStmt.executeBatch();
                }
            }
            try (PreparedStatement latStmt = connection.prepareStatement(
                    "INSERT INTO oscar_obs_latest(" +
                            "store_key, id_scope, datastream_id, generation_id, observation_id, " +
                            "foi_id, phenomenon_time, result_time, result_json, schema_json, schema_sha256, profile, " +
                            "latest_lat, latest_lon, latest_alt, updated_at) " +
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, NULL, ?, ?, ?, ?, ?, now()) " +
                            "ON CONFLICT (store_key, id_scope, datastream_id) DO UPDATE SET " +
                            "generation_id = EXCLUDED.generation_id, " +
                            "observation_id = EXCLUDED.observation_id, " +
                            "foi_id = EXCLUDED.foi_id, " +
                            "phenomenon_time = EXCLUDED.phenomenon_time, " +
                            "result_time = EXCLUDED.result_time, " +
                            "result_json = EXCLUDED.result_json, " +
                            "schema_json = NULL, " +
                            "schema_sha256 = EXCLUDED.schema_sha256, " +
                            "profile = EXCLUDED.profile, " +
                            "latest_lat = EXCLUDED.latest_lat, " +
                            "latest_lon = EXCLUDED.latest_lon, " +
                            "latest_alt = EXCLUDED.latest_alt, " +
                            "updated_at = now() " +
                            "WHERE oscar_obs_latest.profile <> 'OVERLAY' " +
                            "AND NOT EXISTS (SELECT 1 FROM oscar_obs_overlay ov " +
                            "  WHERE ov.store_key = oscar_obs_latest.store_key " +
                            "    AND ov.id_scope = oscar_obs_latest.id_scope " +
                            "    AND ov.observation_id = oscar_obs_latest.observation_id) " +
                            "AND (oscar_obs_latest.phenomenon_time IS NULL " +
                            "OR (EXCLUDED.phenomenon_time IS NOT NULL AND (" +
                            "EXCLUDED.phenomenon_time > oscar_obs_latest.phenomenon_time " +
                            "OR (EXCLUDED.phenomenon_time = oscar_obs_latest.phenomenon_time " +
                            "AND EXCLUDED.observation_id >= oscar_obs_latest.observation_id))))")) {
                for (StreamLatestCandidate lat : latestCandidates) {
                    if ((tombstonedIds != null && tombstonedIds.contains(lat.observationId())) ||
                            (liveOverlayIds != null && liveOverlayIds.contains(lat.observationId())))
                        continue;
                    String schemaHash = schemaHashByDs.get(lat.dataStreamId());
                    if (schemaHash == null)
                        continue;
                    SpatialEnvelopeExtractor.SpatialPoint point = SpatialEnvelopeExtractor.extractPoint(lat.resultJson());
                    latStmt.setString(1, storeKey);
                    latStmt.setInt(2, idScope);
                    latStmt.setLong(3, lat.dataStreamId());
                    latStmt.setObject(4, generation.id());
                    latStmt.setLong(5, lat.observationId());
                    if (lat.foiId() == null)
                        latStmt.setNull(6, Types.BIGINT);
                    else
                        latStmt.setLong(6, lat.foiId());
                    if (lat.phenomenonTime() == null)
                        latStmt.setNull(7, Types.TIMESTAMP_WITH_TIMEZONE);
                    else
                        UtcJdbcTime.setInstant(latStmt, 7, lat.phenomenonTime());
                    if (lat.resultTime() == null)
                        latStmt.setNull(8, Types.TIMESTAMP_WITH_TIMEZONE);
                    else
                        UtcJdbcTime.setInstant(latStmt, 8, lat.resultTime());
                    latStmt.setString(9, lat.resultJson());
                    latStmt.setString(10, schemaHash);
                    latStmt.setString(11, generation.profile());
                    setNullableDouble(latStmt, 12, point != null ? point.lat() : null);
                    setNullableDouble(latStmt, 13, point != null ? point.lon() : null);
                    setNullableDouble(latStmt, 14, point != null ? point.alt() : null);
                    latStmt.addBatch();
                }
                latStmt.executeBatch();
            }
        }
    }

    public List<DeletingGenerationRecord> listDrainableDeletingGenerations(Instant unlinkCutoff) {
        String sql = "SELECT g.id, g.job_id, g.sha256, o.relative_path " +
                "FROM oscar_archive_generation g " +
                "LEFT JOIN oscar_archive_object o ON o.generation_id = g.id " +
                "WHERE g.store_key = ? AND g.id_scope = ? AND g.state = 'DELETING' " +
                "AND (g.sealed_at IS NULL OR g.sealed_at <= ?) " +
                "ORDER BY g.sealed_at ASC NULLS FIRST, g.id ASC, o.relative_path ASC";
        Map<UUID, DeletingGenerationRecord> byId = new java.util.LinkedHashMap<>();
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setString(1, storeKey);
                stmt.setInt(2, idScope);
                UtcJdbcTime.setInstant(stmt, 3, unlinkCutoff);
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        UUID genId = rs.getObject(1, UUID.class);
                        UUID jobId = rs.getObject(2, UUID.class);
                        String sha256 = rs.getString(3);
                        String relPath = rs.getString(4);
                        DeletingGenerationRecord rec = byId.computeIfAbsent(
                                genId, ignored -> new DeletingGenerationRecord(genId, jobId, sha256, new ArrayList<>()));
                        if (relPath != null && !relPath.isBlank()) {
                            rec.objectRelativePaths().add(Path.of(relPath));
                        }
                    }
                }
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
            return List.copyOf(byId.values());
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect DELETING archive generations", e);
        }
    }

    public boolean finalizeDeletedGeneration(UUID generationId, UUID jobId, Instant now) {
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                try (PreparedStatement delExpiredPlanItems = connection.prepareStatement(
                        "DELETE FROM oscar_deletion_plan_item dpi USING oscar_deletion_plan dp " +
                                "WHERE dpi.plan_id = dp.id AND dpi.generation_id = ? " +
                                "AND dp.state = 'PLANNED' AND dp.expires_at <= ?")) {
                    delExpiredPlanItems.setObject(1, generationId);
                    UtcJdbcTime.setInstant(delExpiredPlanItems, 2, now);
                    delExpiredPlanItems.executeUpdate();
                }

                boolean hasStageOwnerTable = relationExists(connection, "oscar_obs_stage_owner");
                String refGuardSql = "SELECT (" +
                        "EXISTS (SELECT 1 FROM oscar_obs_latest WHERE generation_id = ?) OR " +
                        "EXISTS (SELECT 1 FROM oscar_event_locator WHERE generation_id = ?) OR " +
                        "EXISTS (SELECT 1 FROM oscar_obs_overlay WHERE generation_id = ?) OR " +
                        "EXISTS (SELECT 1 FROM oscar_tombstone WHERE generation_id = ?) OR " +
                        (hasStageOwnerTable ? "EXISTS (SELECT 1 FROM oscar_obs_stage_owner WHERE generation_id = ?) OR " : "") +
                        "EXISTS (SELECT 1 FROM oscar_deletion_plan_item WHERE generation_id = ?))";
                int bindCount = hasStageOwnerTable ? 6 : 5;
                try (PreparedStatement guard = connection.prepareStatement(refGuardSql)) {
                    for (int i = 1; i <= bindCount; i++)
                        guard.setObject(i, generationId);
                    try (ResultSet rs = guard.executeQuery()) {
                        if (rs.next() && rs.getBoolean(1)) {
                            connection.rollback();
                            return false;
                        }
                    }
                }

                int deleted;
                try (PreparedStatement delGen = connection.prepareStatement(
                        "DELETE FROM oscar_archive_generation " +
                                "WHERE id = ? AND store_key = ? AND id_scope = ? AND state = 'DELETING'")) {
                    delGen.setObject(1, generationId);
                    delGen.setString(2, storeKey);
                    delGen.setInt(3, idScope);
                    deleted = delGen.executeUpdate();
                }
                if (jobId != null) {
                    try (PreparedStatement delJob = connection.prepareStatement(
                            "DELETE FROM oscar_archive_job j " +
                                    "WHERE j.id = ? AND j.store_key = ? AND j.id_scope = ? " +
                                    "AND NOT EXISTS (SELECT 1 FROM oscar_archive_generation g WHERE g.job_id = j.id)")) {
                        delJob.setObject(1, jobId);
                        delJob.setString(2, storeKey);
                        delJob.setInt(3, idScope);
                        delJob.executeUpdate();
                    }
                }
                connection.commit();
                if (deleted > 0) {
                    invalidateGenerationCaches();
                    invalidateMutationBreakdownCache();
                }
                return deleted > 0;
            } catch (Exception e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot finalize deletion of superseded archive generation " + generationId, e);
        }
    }

    public boolean hasActiveExportingJobs() {
        try (Connection connection = connections.open();
             PreparedStatement stmt = connection.prepareStatement(
                     "SELECT 1 FROM oscar_archive_job WHERE store_key = ? AND id_scope = ? AND state = 'EXPORTING' LIMIT 1")) {
            stmt.setString(1, storeKey);
            stmt.setInt(2, idScope);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect active archive export jobs", e);
        }
    }

    public record TelemetryPressureRetirementResult(int generationsRetired, long queuedBytes) {}

    public long sumDeletingArchiveBytes() {
        String sql = "SELECT COALESCE(SUM(o.bytes), 0) " +
                "FROM oscar_archive_object o " +
                "JOIN oscar_archive_generation g ON g.id = o.generation_id " +
                "WHERE g.store_key = ? AND g.id_scope = ? AND g.state = 'DELETING'";
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setString(1, storeKey);
                stmt.setInt(2, idScope);
                try (ResultSet rs = stmt.executeQuery()) {
                    return rs.next() ? rs.getLong(1) : 0L;
                }
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect pending DELETING archive bytes", e);
        }
    }

    /**
     * Counts currently uncompacted {@code RAW_EVENTS} generations in {@code ACTIVE} or
     * {@code SEALED} state using the existing catalog table (zero additional indexes).
     */
    public long countPendingUncompactedEventGenerations() {
        String sql = "SELECT COUNT(*) FROM oscar_archive_generation " +
                "WHERE store_key = ? AND id_scope = ? AND profile = ? AND state IN ('ACTIVE', 'SEALED')";
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                stmt.setString(1, storeKey);
                stmt.setInt(2, idScope);
                stmt.setString(3, TieredArchiveConfig.PROFILE_RAW_EVENTS);
                try (ResultSet rs = stmt.executeQuery()) {
                    return rs.next() ? rs.getLong(1) : 0L;
                }
            } finally {
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot count uncompacted RAW_EVENTS generations", e);
        }
    }

    /**
     * Retires the oldest unheld, unreferenced {@code SEALED} {@code RAW_TELEMETRY} or
     * {@code DAILY_TELEMETRY} generations older than {@code windowEndCutoff} into the
     * standard {@code DELETING} state so {@link ArchiveCompactionManager#drainDeletingGenerations}
     * can safely unlink their Parquet objects after reader pins and unlink grace clear.
     *
     * <p>Operational event profiles ({@code RAW_EVENTS}, {@code DAILY_EVENTS},
     * {@code MONTHLY_EVENTS}) and legacy mixed {@code RAW_GATED} generations are strictly
     * excluded, as are any generations covered by active {@code oscar_retention_hold} rows
     * or referenced by {@code oscar_obs_latest}, overlays, locators, tombstones, staging
     * owners, or active deletion plans.</p>
     */
    public TelemetryPressureRetirementResult retireOldestUnheldTelemetryGenerationsForPressure(
            Instant windowEndCutoff, long targetBytes, int maxGenerations, Instant now) {
        if (windowEndCutoff == null || targetBytes <= 0L || maxGenerations <= 0 || now == null)
            return new TelemetryPressureRetirementResult(0, 0L);

        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                lockForActivation(connection);
                try (Statement lock = connection.createStatement()) {
                    lock.execute("LOCK TABLE oscar_retention_hold IN SHARE MODE");
                }
                boolean hasStageOwnerTable = relationExists(connection, "oscar_obs_stage_owner");
                String selectSql = "SELECT g.id, g.job_id, " +
                        "COALESCE((SELECT SUM(o.bytes) FROM oscar_archive_object o WHERE o.generation_id = g.id), 0) AS gen_bytes " +
                        "FROM oscar_archive_generation g " +
                        "WHERE g.store_key = ? AND g.id_scope = ? " +
                        "AND g.state = 'SEALED' " +
                        "AND g.profile IN ('" + TieredArchiveConfig.PROFILE_RAW_TELEMETRY + "', '" +
                        TieredArchiveConfig.PROFILE_DAILY_TELEMETRY + "') " +
                        "AND g.window_end <= ? " +
                        "AND NOT EXISTS (" +
                        "  SELECT 1 FROM oscar_retention_hold h " +
                        "  WHERE h.store_key = g.store_key AND h.id_scope = g.id_scope AND h.released_at IS NULL " +
                        "  AND ((h.subject_type = 'ARCHIVE_GENERATION' AND h.subject_id = g.id::text) " +
                        "    OR (h.subject_type = 'OBSERVATION' AND h.subject_id ~ '^[0-9]+$' AND EXISTS (" +
                        "      SELECT 1 FROM oscar_archive_id_block b " +
                        "      WHERE b.generation_id = g.id AND h.subject_id::bigint BETWEEN b.min_id AND b.max_id)))) " +
                        "AND NOT EXISTS (SELECT 1 FROM oscar_obs_latest l WHERE l.generation_id = g.id) " +
                        "AND NOT EXISTS (SELECT 1 FROM oscar_obs_overlay ov WHERE ov.generation_id = g.id) " +
                        "AND NOT EXISTS (SELECT 1 FROM oscar_event_locator el WHERE el.generation_id = g.id) " +
                        "AND NOT EXISTS (SELECT 1 FROM oscar_tombstone t WHERE t.generation_id = g.id) " +
                        "AND NOT EXISTS (SELECT 1 FROM oscar_deletion_plan_item dpi WHERE dpi.generation_id = g.id) " +
                        (hasStageOwnerTable
                                ? "AND NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner so WHERE so.generation_id = g.id) "
                                : "") +
                        "ORDER BY g.window_end ASC, g.id ASC LIMIT ?";

                List<UUID> selectedGenIds = new ArrayList<>();
                List<UUID> selectedJobIds = new ArrayList<>();
                long queuedBytes = 0L;
                try (PreparedStatement stmt = connection.prepareStatement(selectSql)) {
                    stmt.setString(1, storeKey);
                    stmt.setInt(2, idScope);
                    UtcJdbcTime.setInstant(stmt, 3, windowEndCutoff);
                    stmt.setInt(4, maxGenerations);
                    try (ResultSet rs = stmt.executeQuery()) {
                        while (rs.next()) {
                            UUID genId = rs.getObject(1, UUID.class);
                            UUID jobId = rs.getObject(2, UUID.class);
                            long bytes = Math.max(0L, rs.getLong(3));
                            selectedGenIds.add(genId);
                            if (jobId != null)
                                selectedJobIds.add(jobId);
                            queuedBytes = Math.addExact(queuedBytes, bytes);
                            if (queuedBytes >= targetBytes)
                                break;
                        }
                    }
                }
                if (selectedGenIds.isEmpty()) {
                    connection.commit();
                    return new TelemetryPressureRetirementResult(0, 0L);
                }

                java.sql.Array genArr = connection.createArrayOf("uuid", selectedGenIds.toArray(new UUID[0]));
                try {
                    try (PreparedStatement updObj = connection.prepareStatement(
                            "UPDATE oscar_archive_object SET state = 'DELETING' WHERE generation_id = ANY (?::uuid[])")) {
                        updObj.setArray(1, genArr);
                        updObj.executeUpdate();
                    }
                    try (PreparedStatement updGen = connection.prepareStatement(
                            "UPDATE oscar_archive_generation SET state = 'DELETING', row_count = 0, sealed_at = ? " +
                                    "WHERE id = ANY (?::uuid[]) AND store_key = ? AND id_scope = ? AND state = 'SEALED'")) {
                        UtcJdbcTime.setInstant(updGen, 1, now);
                        updGen.setArray(2, genArr);
                        updGen.setString(3, storeKey);
                        updGen.setInt(4, idScope);
                        updGen.executeUpdate();
                    }
                } finally {
                    genArr.free();
                }
                if (!selectedJobIds.isEmpty()) {
                    java.sql.Array jobArr = connection.createArrayOf("uuid", selectedJobIds.toArray(new UUID[0]));
                    try (PreparedStatement updJob = connection.prepareStatement(
                            "UPDATE oscar_archive_job SET state = 'SUPERSEDED', " +
                                    "error = 'Retired oldest unheld RAW_TELEMETRY generation under storage pressure', " +
                                    "updated_at = ? " +
                                    "WHERE id = ANY (?::uuid[]) AND store_key = ? AND id_scope = ?")) {
                        UtcJdbcTime.setInstant(updJob, 1, now);
                        updJob.setArray(2, jobArr);
                        updJob.setString(3, storeKey);
                        updJob.setInt(4, idScope);
                        updJob.executeUpdate();
                    } finally {
                        jobArr.free();
                    }
                }
                connection.commit();
                invalidateGenerationCaches();
                invalidateMutationBreakdownCache();
                return new TelemetryPressureRetirementResult(selectedGenIds.size(), queuedBytes);
            } catch (Exception e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot retire RAW_TELEMETRY generations under storage pressure", e);
        }
    }
}
