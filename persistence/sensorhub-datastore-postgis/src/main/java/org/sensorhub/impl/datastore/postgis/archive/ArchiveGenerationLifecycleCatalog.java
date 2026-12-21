package org.sensorhub.impl.datastore.postgis.archive;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Archive job claiming/reclaim/failure, streaming generation activation,
 * stage-partition inspection, verification/sealing, high-water mark caching,
 * and tiered cardinality queries for {@link ArchiveCatalog}.
 */
final class ArchiveGenerationLifecycleCatalog {
    private static final long LATEST_WINDOW_END_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(15);
    private static final int LATEST_WINDOW_END_CACHE_MAX_ENTRIES = 16_384;

    private record CachedWindowEnd(Optional<Instant> value, long epoch, long expiresAtNanos) {}

    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final TieredArchiveConfig resourceConfig;
    private final LongSupplier generationEpoch;
    private final Consumer<Instant> advanceConservativeWatermark;
    private final Runnable invalidateGenerationCaches;
    private final Runnable invalidateMutationBreakdownCache;
    private final ArchiveCatalogSqlSupport.SqlConnectionAction lockForActivation;

    private final ConcurrentHashMap<Long, CachedWindowEnd> latestWindowEndByStreamCache = new ConcurrentHashMap<>();
    private volatile CachedWindowEnd globalLatestWindowEndCache;

    ArchiveGenerationLifecycleCatalog(
            SqlConnectionProvider connections,
            String storeKey,
            int idScope,
            TieredArchiveConfig resourceConfig,
            LongSupplier generationEpoch,
            Consumer<Instant> advanceConservativeWatermark,
            Runnable invalidateGenerationCaches,
            Runnable invalidateMutationBreakdownCache,
            ArchiveCatalogSqlSupport.SqlConnectionAction lockForActivation) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
        this.resourceConfig = resourceConfig;
        this.generationEpoch = generationEpoch;
        this.advanceConservativeWatermark = advanceConservativeWatermark;
        this.invalidateGenerationCaches = invalidateGenerationCaches;
        this.invalidateMutationBreakdownCache = invalidateMutationBreakdownCache;
        this.lockForActivation = lockForActivation;
    }

    void clearLocalLatestWindowEndCaches() {
        latestWindowEndByStreamCache.clear();
        globalLatestWindowEndCache = null;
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
    int reclaimInterruptedExportingJobsOnStartup() {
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
    Optional<ArchiveCatalog.RetryableJobWindow> nextRetryableJobWindow(String profile, Instant cutoff) {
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
                return Optional.of(new ArchiveCatalog.RetryableJobWindow(
                        UtcJdbcTime.getInstant(result, 1),
                        UtcJdbcTime.getInstant(result, 2)));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot inspect retryable archive jobs", e);
        }
    }

    Optional<UUID> claimJob(String profile, Instant start, Instant end) {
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

    void activate(UUID jobId, ArchiveGeneration generation, Path parquetPath,
                         Path manifestPath, long bytes,
                         String manifestSha256, long manifestBytes, Path schemaPath, long schemaBytes,
                         String schemaSha256, List<ArchiveCatalog.SchemaSnapshot> schemas,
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
                    String observations = ArchiveCatalogSqlSupport.safeIdentifier(observationTable);
                    ArchiveCatalogSqlSupport.safeIdentifier(dataStreamTable);
                    // Acquire the exclusive store lock only for the activation
                    // transaction's critical section so ordinary ingestion is
                    // not blocked by Parquet decoding.  Exact SHA-256 row
                    // predicates below still reject every mutation that
                    // committed before this lock was granted.
                    lockForActivation.accept(connection);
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
                                    "VALUES (?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?, ?, ?, ?, " + ArchiveCatalog.BACKFILL_FLAGS_ALL + ", ?, ?)")) {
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
                    advanceConservativeWatermark.accept(generation.end());
                    connection.commit();
                    invalidateGenerationCaches.run();
                    invalidateMutationBreakdownCache.run();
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
                ArchiveCatalogSqlSupport.freeQuietly(obsArr);
                ArchiveCatalogSqlSupport.freeQuietly(dsArr);
                ArchiveCatalogSqlSupport.freeQuietly(foiArr);
                ArchiveCatalogSqlSupport.freeQuietly(phenArr);
                ArchiveCatalogSqlSupport.freeQuietly(resArr);
                ArchiveCatalogSqlSupport.freeQuietly(shaArr);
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

    /**
     * Lists attached immutable staging partitions so stage-only queries can scan
     * {@code ONLY child} relations directly instead of scanning the mutable parent
     * observation table.
     */
    static List<String> attachedStageChildTables(Connection connection, String observations,
                                                        int idScope) throws SQLException {
        return attachedStageChildTablesOverlapping(connection, observations, idScope, null, null);
    }

    /**
     * Lists attached immutable staging partitions whose {@code [window_start, window_end)}
     * interval overlaps {@code [windowStart, windowEnd)}. Null bounds leave the
     * corresponding side unbounded; an empty interval ({@code windowStart >= windowEnd})
     * returns an empty list without querying PostgreSQL.
     */
    static List<String> attachedStageChildTablesOverlapping(Connection connection, String observations,
                                                                   int idScope, Instant windowStart,
                                                                   Instant windowEnd) throws SQLException {
        List<ArchiveCatalog.AttachedStagePartition> partitions = attachedStagePartitionsOverlapping(
                connection, observations, idScope, windowStart, windowEnd);
        List<String> children = new ArrayList<>(partitions.size());
        for (ArchiveCatalog.AttachedStagePartition partition : partitions)
            children.add(partition.childTable());
        return children;
    }

    /**
     * Lists attached immutable staging partitions overlapping {@code [windowStart, windowEnd)}
     * in chronological {@code window_start ASC, child_table ASC} order, including their
     * cataloged window bounds so callers can short-circuit partition scans cleanly.
     */
    static List<ArchiveCatalog.AttachedStagePartition> attachedStagePartitionsOverlapping(
            Connection connection, String observations, int idScope,
            Instant windowStart, Instant windowEnd) throws SQLException {
        String store = ArchiveCatalogSqlSupport.safeIdentifier(observations);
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
        List<ArchiveCatalog.AttachedStagePartition> children = new ArrayList<>();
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
                    children.add(new ArchiveCatalog.AttachedStagePartition(
                            ArchiveCatalogSqlSupport.safeIdentifier(result.getString(1)),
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
    static String stageChildrenFromClause(List<String> attachedChildren, String columns) {
        if (attachedChildren.isEmpty())
            throw new IllegalArgumentException("At least one attached stage child is required");
        if (attachedChildren.size() == 1)
            return "ONLY " + ArchiveCatalogSqlSupport.safeIdentifier(attachedChildren.get(0)) + " o";
        StringBuilder union = new StringBuilder("(");
        for (int i = 0; i < attachedChildren.size(); i++) {
            if (i > 0)
                union.append(" UNION ALL ");
            union.append("SELECT ").append(columns)
                    .append(" FROM ONLY ").append(ArchiveCatalogSqlSupport.safeIdentifier(attachedChildren.get(i)));
        }
        return union.append(") o").toString();
    }

    record StagedExportSummary(
            Instant minResultTime,
            Instant maxResultTime,
            Map<Long, ArchiveCatalog.StreamSummaryCounters> streamSummaries,
            List<ArchiveCatalog.StreamLatestCandidate> latestByStream,
            List<ArchiveCatalog.EventLocatorCandidate> eventLocators,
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
    StagedExportSummary stageExportedRows(Path parquetPath,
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
        Map<Long, ArchiveCatalog.StreamLatestCandidate> latestByStream = new HashMap<>();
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
                                new ArchiveCatalog.StreamLatestCandidate(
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
        Map<Long, ArchiveCatalog.StreamSummaryCounters> summaries = new HashMap<>(accumulators.size() * 2);
        for (Map.Entry<Long, ArchiveStreamStatsAccumulator> entry : accumulators.entrySet()) {
            summaries.put(entry.getKey(), entry.getValue().finish());
        }
        List<ArchiveCatalog.EventLocatorCandidate> locators = eventLocatorMap.entrySet().stream()
                .map(e -> new ArchiveCatalog.EventLocatorCandidate(e.getKey(), e.getValue()))
                .toList();
        return new StagedExportSummary(
                minResultTime,
                maxResultTime,
                summaries,
                new ArrayList<>(latestByStream.values()),
                locators,
                activationRows);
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
            List<ArchiveCatalog.SchemaSnapshot> schemas,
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
                        "VALUES (?, ?, ?, true, " + ArchiveCatalog.SCHEMA_SUMMARY_VERSION_COMPACT + "::smallint, " +
                        "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            Set<String> insertedBlobs = new HashSet<>();
            Map<Long, String> schemaHashByDs = new HashMap<>(schemas.size() * 2);
            List<Long> allStreamIds = new ArrayList<>(schemas.size());
            int schemaRowsQueued = 0;
            for (ArchiveCatalog.SchemaSnapshot schema : schemas) {
                allStreamIds.add(schema.dataStreamId());
                String schemaHash = ArchiveCatalogSqlSupport.sha256Hex(schema.json());
                schemaHashByDs.put(schema.dataStreamId(), schemaHash);
                if (insertedBlobs.add(schemaHash)) {
                    blobStatement.setString(1, schemaHash);
                    blobStatement.setString(2, schema.json());
                    blobStatement.addBatch();
                }
                ArchiveCatalog.StreamSummaryCounters stats = staged.streamSummaries().get(schema.dataStreamId());
                // For write-once RAW_TELEMETRY generations, omit all-zero non-spatial stream rows
                // from oscar_archive_schema (their datastream membership + schema_sha256 map are
                // deduplicated in oscar_archive_stream_set via the 4-byte telemetry_stream_set_id FK
                // and oscar_archive_stream_catalog, with generation-<uuid>.schemas.json.gz on disk
                // as an immutable recovery sidecar). Any stream carrying a fault/alarm/tamper counter
                // or WGS-84 spatial bounds still gets a sparse row.
                if (isRawTelemetry && (stats == null || !stats.hasSparseCatalogSignal())) {
                    continue;
                }
                ArchiveCatalogSqlSupport.bindSchemaSummaryInsert(schemaStmt, generation.id(), schema.dataStreamId(), schemaHash,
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
            ArchiveCatalogSqlSupport.upsertArchiveStreamCatalog(
                    connection, storeKey, idScope, allStreamIds, generation.start(), generation.end(), isTelemetryProfile);
            upsertStreamingLocatorsAndLatest(connection, generation, schemaHashByDs,
                    staged.latestByStream(), staged.eventLocators());
        }
    }

    private Integer resolveOrCreateStreamSetId(
            Connection connection,
            List<ArchiveCatalog.SchemaSnapshot> schemas) throws SQLException {
        if (schemas == null || schemas.isEmpty())
            return null;
        java.util.TreeMap<Long, String> sorted = new java.util.TreeMap<>();
        for (ArchiveCatalog.SchemaSnapshot schema : schemas) {
            if (schema == null || schema.json() == null)
                continue;
            sorted.putIfAbsent(schema.dataStreamId(), ArchiveCatalogSqlSupport.sha256Hex(schema.json()));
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
        String setHash = ArchiveCatalogSqlSupport.sha256Hex(canonical.toString());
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
            ArchiveCatalogSqlSupport.freeQuietly(dsArr);
            ArchiveCatalogSqlSupport.freeQuietly(shaArr);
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

    void populateGenerationSummariesAndLatest(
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
                            String computedSha = ArchiveCatalogSqlSupport.sha256Hex(json);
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
                "summary_version = " + ArchiveCatalog.SCHEMA_SUMMARY_VERSION_COMPACT + "::smallint, " +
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
            for (Map.Entry<Long, ArchiveCatalog.StreamSummaryCounters> entry : staged.streamSummaries().entrySet()) {
                ArchiveCatalog.StreamSummaryCounters stats = entry.getValue();
                int p = 1;
                updateStmt.setLong(p++, stats.rowCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.gammaAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.neutronAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.gammaNeutronAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.nonAlarmOccupancyCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.gammaTrueCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.neutronTrueCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.anyAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.adjudicatedAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedGammaAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedNeutronAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.unadjudicatedGammaNeutronAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.adjudicatedGammaAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.adjudicatedNeutronAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.adjudicatedGammaNeutronAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.gammaHighFaultCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.gammaLowFaultCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.neutronFaultCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.neutronHighFaultCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.extendedOccupancyFaultCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.tamperTrueCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.rs350GammaAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.rs350NeutronAlarmCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.alarmCategoryGammaCount());
                ArchiveCatalogSqlSupport.setNullablePositiveLong(updateStmt, p++, stats.alarmCategoryNeutronCount());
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
                ArchiveCatalogSqlSupport.setNullableDouble(updateStmt, p++, bounds != null ? bounds.minLat() : null);
                ArchiveCatalogSqlSupport.setNullableDouble(updateStmt, p++, bounds != null ? bounds.maxLat() : null);
                ArchiveCatalogSqlSupport.setNullableDouble(updateStmt, p++, bounds != null ? bounds.minLon() : null);
                ArchiveCatalogSqlSupport.setNullableDouble(updateStmt, p++, bounds != null ? bounds.maxLon() : null);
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
            List<ArchiveCatalog.StreamLatestCandidate> latestCandidates,
            List<ArchiveCatalog.EventLocatorCandidate> eventLocators) throws SQLException {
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
                for (ArchiveCatalog.EventLocatorCandidate loc : eventLocators) {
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
                for (ArchiveCatalog.StreamLatestCandidate lat : latestCandidates) {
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
                    ArchiveCatalogSqlSupport.setNullableDouble(latStmt, 12, point != null ? point.lat() : null);
                    ArchiveCatalogSqlSupport.setNullableDouble(latStmt, 13, point != null ? point.lon() : null);
                    ArchiveCatalogSqlSupport.setNullableDouble(latStmt, 14, point != null ? point.alt() : null);
                    latStmt.addBatch();
                }
                latStmt.executeBatch();
            }
        }
    }

    void failJob(UUID jobId, Throwable error) {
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
    void supersedeEmptyJob(UUID jobId, String detail) {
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
    boolean isGenerationRegistered(UUID generationId) {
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

    boolean isGenerationQueryVisible(UUID generationId) {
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

    Set<UUID> activeOrSealedGenerationIds(Connection connection, Collection<UUID> generationIds)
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

    Optional<Instant> latestWindowEnd(long dataStreamId) {
        long epochBefore = generationEpoch.getAsLong();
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
                if (generationEpoch.getAsLong() == epochBefore) {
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

    Optional<Instant> latestWindowEnd(String profile) {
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
    Optional<Instant> latestWindowEnd() {
        long epochBefore = generationEpoch.getAsLong();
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
                        advanceConservativeWatermark.accept(instant);
                    }
                    value = instant == null ? Optional.empty() : Optional.of(instant);
                }
                if (generationEpoch.getAsLong() == epochBefore) {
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
    Optional<Long> maximumObservationId() {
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

    void recordVerification(UUID generationId, String type, boolean success,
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

    List<ArchiveGeneration> unverifiedGenerations(int limit) {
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
                    generations.add(ArchiveCatalogSqlSupport.readGeneration(result));
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot list unverified archive generations", e);
        }
        return generations;
    }

    void markSealed(UUID generationId) {
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                // Sealing is a store-wide lifecycle boundary.  Serialize it
                // with all logical mutations just like activation, after all
                // per-ID hot-deletion transactions have completed.
                lockForActivation.accept(connection);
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
                invalidateGenerationCaches.run();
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

    boolean hasObservationHold(long observationId) {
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

    /** Returns whether this store has any generation visible to cold queries. */
    boolean hasQueryVisibleGenerations() {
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

    Map<UUID, ArchiveGeneration> activeOrSealedGenerationsByIds(Collection<UUID> generationIds) {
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
                        ArchiveGeneration gen = ArchiveCatalogSqlSupport.readGeneration(result);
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

    /**
     * Returns the exact logical observation cardinality without opening or
     * decoding Parquet payloads. Generation row IDs are disjoint by contract;
     * hot rows carrying an active generation marker are the deliberate grace
     * overlap and are therefore subtracted once. Observation tombstones are
     * subtracted only while their generation is query-visible.
     */
    long countTieredRecords(String observationTable) {
        String observations = ArchiveCatalogSqlSupport.safeIdentifier(observationTable);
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
}
