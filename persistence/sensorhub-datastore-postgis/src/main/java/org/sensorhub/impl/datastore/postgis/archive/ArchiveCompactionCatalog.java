package org.sensorhub.impl.datastore.postgis.archive;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Multi-tier Parquet compaction eligibility discovery, overlay defragmentation,
 * atomic generation swap, superseded generation draining/finalization, and
 * storage-pressure telemetry retirement for {@link ArchiveCatalog}.
 */
final class ArchiveCompactionCatalog {
    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final Consumer<Instant> advanceConservativeWatermark;
    private final Runnable invalidateGenerationCaches;
    private final Runnable invalidateMutationBreakdownCache;
    private final ArchiveCatalogSqlSupport.SqlConnectionAction lockForActivation;

    ArchiveCompactionCatalog(
            SqlConnectionProvider connections,
            String storeKey,
            int idScope,
            Consumer<Instant> advanceConservativeWatermark,
            Runnable invalidateGenerationCaches,
            Runnable invalidateMutationBreakdownCache,
            ArchiveCatalogSqlSupport.SqlConnectionAction lockForActivation) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
        this.advanceConservativeWatermark = advanceConservativeWatermark;
        this.invalidateGenerationCaches = invalidateGenerationCaches;
        this.invalidateMutationBreakdownCache = invalidateMutationBreakdownCache;
        this.lockForActivation = lockForActivation;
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

    List<ArchiveCatalog.CompactionWindowCandidate> findEligibleUtcDaysForCompaction(
            Instant now, String observationTable, int maxDays) {
        if (maxDays <= 0)
            return List.of();
        Instant minAgeCutoff = now.minus(2, java.time.temporal.ChronoUnit.HOURS);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                String safeObs = ArchiveCatalogSqlSupport.relationExists(connection, observationTable)
                        ? ArchiveCatalogSqlSupport.safeIdentifier(observationTable)
                        : null;
                boolean hasStageTable = ArchiveCatalogSqlSupport.relationExists(connection, "oscar_obs_stage_partition");
                boolean hasStageOwnerTable = ArchiveCatalogSqlSupport.relationExists(connection, "oscar_obs_stage_owner");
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
                List<ArchiveCatalog.CompactionWindowCandidate> out = new ArrayList<>(dayWindows.size());
                for (Instant[] bounds : dayWindows) {
                    List<ArchiveGeneration> gens = loadGenerationsForProfileInWindow(
                            connection, TieredArchiveConfig.PROFILE_RAW_EVENTS, bounds[0], bounds[1]);
                    if (!gens.isEmpty()) {
                        out.add(new ArchiveCatalog.CompactionWindowCandidate(bounds[0], bounds[1], gens));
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

    List<ArchiveCatalog.CompactionWindowCandidate> findEligibleUtcMonthsForConsolidation(
            Instant now, String observationTable, int maxMonths) {
        if (maxMonths <= 0)
            return List.of();
        Instant monthCutoff = now.minus(15, java.time.temporal.ChronoUnit.DAYS);
        Instant minAgeCutoff = now.minus(2, java.time.temporal.ChronoUnit.HOURS);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                String safeObs = ArchiveCatalogSqlSupport.relationExists(connection, observationTable)
                        ? ArchiveCatalogSqlSupport.safeIdentifier(observationTable)
                        : null;
                boolean hasStageOwnerTable = ArchiveCatalogSqlSupport.relationExists(connection, "oscar_obs_stage_owner");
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
                List<ArchiveCatalog.CompactionWindowCandidate> out = new ArrayList<>(monthWindows.size());
                for (Instant[] bounds : monthWindows) {
                    List<ArchiveGeneration> gens = loadGenerationsForProfileInWindow(
                            connection, TieredArchiveConfig.PROFILE_DAILY_EVENTS, bounds[0], bounds[1]);
                    if (!gens.isEmpty()) {
                        out.add(new ArchiveCatalog.CompactionWindowCandidate(bounds[0], bounds[1], gens));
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

    List<ArchiveCatalog.CompactionWindowCandidate> findEligibleDailyGenerationsForDefrag(
            Instant now, String observationTable, int minSettledOverlays, int maxGenerations) {
        return findEligibleGenerationsForDefrag(
                TieredArchiveConfig.PROFILE_DAILY_EVENTS,
                now,
                observationTable,
                ArchiveCompactionManager.DAILY_DEFRAG_OVERLAY_SETTLED_AGE,
                minSettledOverlays,
                maxGenerations);
    }

    List<ArchiveCatalog.CompactionWindowCandidate> findEligibleMonthlyGenerationsForDefrag(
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
    private List<ArchiveCatalog.CompactionWindowCandidate> findEligibleGenerationsForDefrag(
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
                String safeObs = ArchiveCatalogSqlSupport.relationExists(connection, observationTable)
                        ? ArchiveCatalogSqlSupport.safeIdentifier(observationTable)
                        : null;
                boolean hasStageOwnerTable = ArchiveCatalogSqlSupport.relationExists(connection, "oscar_obs_stage_owner");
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

                List<ArchiveCatalog.CompactionWindowCandidate> out = new ArrayList<>();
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
                            ArchiveGeneration gen = ArchiveCatalogSqlSupport.readGeneration(rs);
                            out.add(new ArchiveCatalog.CompactionWindowCandidate(gen.start(), gen.end(), List.of(gen)));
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
                    out.add(ArchiveCatalogSqlSupport.readGeneration(rs));
                }
            }
        }
        return out;
    }

    ArchiveCatalog.CompactionSchemaCatalog loadCompactionSchemas(
            Collection<UUID> sourceGenerationIds, String dataStreamTable) {
        if (sourceGenerationIds == null || sourceGenerationIds.isEmpty())
            return new ArchiveCatalog.CompactionSchemaCatalog(Map.of(), Map.of(), Map.of());
        Map<Long, ArchiveCatalog.SchemaSnapshot> schemasByStream = new HashMap<>();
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
                            schemasByStream.putIfAbsent(dsId, new ArchiveCatalog.SchemaSnapshot(dsId, inlineSchema));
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
                                        schemasByStream.putIfAbsent(dsId, new ArchiveCatalog.SchemaSnapshot(dsId, schemaText));
                                    if (outputName != null && !outputName.isBlank())
                                        outputNameByStream.putIfAbsent(dsId, outputName);
                                }
                            }
                        }
                    } finally {
                        hashArray.free();
                    }
                }
                if (ArchiveCatalogSqlSupport.relationExists(connection, dataStreamTable)) {
                    List<Long> missingIds = schemasByStream.keySet().stream()
                            .filter(dsId -> !outputNameByStream.containsKey(dsId))
                            .toList();
                    if (!missingIds.isEmpty()) {
                        String safeDs = ArchiveCatalogSqlSupport.safeIdentifier(dataStreamTable);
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
                                        schemasByStream.putIfAbsent(dsId, new ArchiveCatalog.SchemaSnapshot(dsId, dataText));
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
            return new ArchiveCatalog.CompactionSchemaCatalog(schemasByStream, outputNameByStream, streamIdsByGen);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load compaction schema metadata", e);
        }
    }

    Map<Long, ArchiveCatalog.SchemaSnapshot> loadDataStreamSchemasByIds(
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
        String safeDs = ArchiveCatalogSqlSupport.safeIdentifier(dataStreamTable);
        Map<Long, ArchiveCatalog.SchemaSnapshot> schemasByStream = new HashMap<>(distinctIds.length * 2);
        try (Connection connection = connections.open()) {
            boolean oldReadOnly = connection.isReadOnly();
            connection.setReadOnly(true);
            try {
                if (!ArchiveCatalogSqlSupport.relationExists(connection, safeDs))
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
                                schemasByStream.putIfAbsent(dsId, new ArchiveCatalog.SchemaSnapshot(dsId, dataText));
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

    Map<Long, ArchiveCatalog.FoldedOverlayCandidate> loadSettledOverlaysForFolding(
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
        Map<Long, ArchiveCatalog.FoldedOverlayCandidate> out = new HashMap<>();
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
                        out.put(obsId, new ArchiveCatalog.FoldedOverlayCandidate(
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

    Set<Long> loadReferencedObservationIdsOnGenerations(Collection<UUID> sourceGenerationIds) {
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

    boolean activateCompactionSwap(
            List<UUID> sourceGenerationIds,
            List<ArchiveCatalog.CompactedGenerationActivation> targetActivations,
            Map<Long, ArchiveCatalog.FoldedOverlayCandidate> foldedOverlays,
            Map<Long, ArchiveCatalog.CompactedRowOwner> initialRowOwners,
            ArchiveCatalog.MissingCompactedRowResolver missingRowResolver,
            String observationTable,
            Instant now) {
        if (sourceGenerationIds == null || sourceGenerationIds.isEmpty() ||
                targetActivations == null || targetActivations.isEmpty()) {
            return false;
        }
        Instant minAgeCutoff = now.minus(2, java.time.temporal.ChronoUnit.HOURS);
        Map<Long, ArchiveCatalog.CompactedRowOwner> rowOwners = new HashMap<>(initialRowOwners);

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
                lockForActivation.accept(connection);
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

                String safeObs = ArchiveCatalogSqlSupport.relationExists(connection, observationTable)
                        ? ArchiveCatalogSqlSupport.safeIdentifier(observationTable)
                        : null;
                boolean hasStageOwnerTable = ArchiveCatalogSqlSupport.relationExists(connection, "oscar_obs_stage_owner");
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
                    for (ArchiveCatalog.CompactedGenerationActivation target : targetActivations) {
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
                                        "VALUES (?, ?, ?, ?, ?, ?, ?, 'SEALED', ?, ?, ?, ?, ?, ?, true, ?, ?, ?, ?, " + ArchiveCatalog.BACKFILL_FLAGS_ALL + ")")) {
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
                                ArchiveCatalog.FoldedOverlayCandidate folded = foldedOverlays != null ? foldedOverlays.get(obsId) : null;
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
                                ArchiveCatalog.CompactedRowOwner owner = requireRowOwner(rowOwners, obsId);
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
                                ArchiveCatalog.CompactedRowOwner owner = requireRowOwner(rowOwners, entry.getKey());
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
                    for (ArchiveCatalog.CompactedGenerationActivation target : targetActivations) {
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
                                ArchiveCatalog.CompactedRowOwner owner = requireRowOwner(rowOwners, obsId);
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
                                ArchiveCatalog.CompactedRowOwner owner = requireRowOwner(rowOwners, entry.getValue());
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

                    for (ArchiveCatalog.CompactedGenerationActivation target : targetActivations) {
                        advanceConservativeWatermark.accept(target.generation().end());
                    }
                    connection.commit();
                    invalidateGenerationCaches.run();
                    invalidateMutationBreakdownCache.run();
                    if (overlaysToDelete.size() >= ArchiveCatalog.OVERLAY_POST_COMPACTION_VACUUM_MIN_DELETED) {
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

    private static ArchiveCatalog.CompactedRowOwner requireRowOwner(Map<Long, ArchiveCatalog.CompactedRowOwner> rowOwners, long observationId) {
        ArchiveCatalog.CompactedRowOwner owner = rowOwners.get(observationId);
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
                return ArchiveGenerationLifecycleCatalog.nextRevision(prev);
            }
        }
    }

    private void insertCompactedGenerationSchemas(
            Connection connection,
            ArchiveGeneration generation,
            List<ArchiveCatalog.SchemaSnapshot> schemas,
            Map<Long, ArchiveCatalog.StreamSummaryCounters> summaries) throws SQLException {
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
                        "VALUES (?, ?, ?, true, " + ArchiveCatalog.SCHEMA_SUMMARY_VERSION_COMPACT + "::smallint, " +
                        "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            Set<String> insertedBlobs = new HashSet<>();
            List<Long> presentStreamIds = new ArrayList<>(schemas.size());
            for (ArchiveCatalog.SchemaSnapshot schema : schemas) {
                ArchiveCatalog.StreamSummaryCounters stats = summaries.get(schema.dataStreamId());
                if (stats == null || stats.rowCount() <= 0L)
                    continue;
                presentStreamIds.add(schema.dataStreamId());
                String schemaHash = ArchiveCatalogSqlSupport.sha256Hex(schema.json());
                if (insertedBlobs.add(schemaHash)) {
                    blobStmt.setString(1, schemaHash);
                    blobStmt.setString(2, schema.json());
                    blobStmt.addBatch();
                }
                ArchiveCatalogSqlSupport.bindSchemaSummaryInsert(schemaStmt, generation.id(), schema.dataStreamId(), schemaHash,
                        stats, false, true);
                schemaStmt.addBatch();
            }
            blobStmt.executeBatch();
            schemaStmt.executeBatch();
            boolean isTelemetryProfile = TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(generation.profile())
                    || TieredArchiveConfig.PROFILE_DAILY_TELEMETRY.equals(generation.profile());
            ArchiveCatalogSqlSupport.upsertArchiveStreamCatalog(
                    connection, storeKey, idScope, presentStreamIds, generation.start(), generation.end(), isTelemetryProfile);
        }
    }

    private void upsertCompactedLatestAndLocators(
            Connection connection,
            ArchiveGeneration generation,
            List<ArchiveCatalog.SchemaSnapshot> schemas,
            List<ArchiveCatalog.StreamLatestCandidate> latestCandidates,
            List<ArchiveCatalog.EventLocatorCandidate> eventLocators,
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
                for (ArchiveCatalog.EventLocatorCandidate loc : eventLocators) {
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
            for (ArchiveCatalog.SchemaSnapshot s : schemas) {
                if (s.json() == null)
                    continue;
                String hash = ArchiveCatalogSqlSupport.sha256Hex(s.json());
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
                for (ArchiveCatalog.StreamLatestCandidate lat : latestCandidates) {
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
                    ArchiveCatalogSqlSupport.setNullableDouble(latStmt, 12, point != null ? point.lat() : null);
                    ArchiveCatalogSqlSupport.setNullableDouble(latStmt, 13, point != null ? point.lon() : null);
                    ArchiveCatalogSqlSupport.setNullableDouble(latStmt, 14, point != null ? point.alt() : null);
                    latStmt.addBatch();
                }
                latStmt.executeBatch();
            }
        }
    }

    List<ArchiveCatalog.DeletingGenerationRecord> listDrainableDeletingGenerations(Instant unlinkCutoff) {
        String sql = "SELECT g.id, g.job_id, g.sha256, o.relative_path " +
                "FROM oscar_archive_generation g " +
                "LEFT JOIN oscar_archive_object o ON o.generation_id = g.id " +
                "WHERE g.store_key = ? AND g.id_scope = ? AND g.state = 'DELETING' " +
                "AND (g.sealed_at IS NULL OR g.sealed_at <= ?) " +
                "ORDER BY g.sealed_at ASC NULLS FIRST, g.id ASC, o.relative_path ASC";
        Map<UUID, ArchiveCatalog.DeletingGenerationRecord> byId = new java.util.LinkedHashMap<>();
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
                        ArchiveCatalog.DeletingGenerationRecord rec = byId.computeIfAbsent(
                                genId, ignored -> new ArchiveCatalog.DeletingGenerationRecord(genId, jobId, sha256, new ArrayList<>()));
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

    boolean finalizeDeletedGeneration(UUID generationId, UUID jobId, Instant now) {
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

                boolean hasStageOwnerTable = ArchiveCatalogSqlSupport.relationExists(connection, "oscar_obs_stage_owner");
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
                    invalidateGenerationCaches.run();
                    invalidateMutationBreakdownCache.run();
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

    boolean hasActiveExportingJobs() {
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

    long sumDeletingArchiveBytes() {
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
    long countPendingUncompactedEventGenerations() {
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
    ArchiveCatalog.TelemetryPressureRetirementResult retireOldestUnheldTelemetryGenerationsForPressure(
            Instant windowEndCutoff, long targetBytes, int maxGenerations, Instant now) {
        if (windowEndCutoff == null || targetBytes <= 0L || maxGenerations <= 0 || now == null)
            return new ArchiveCatalog.TelemetryPressureRetirementResult(0, 0L);

        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                lockForActivation.accept(connection);
                try (Statement lock = connection.createStatement()) {
                    lock.execute("LOCK TABLE oscar_retention_hold IN SHARE MODE");
                }
                boolean hasStageOwnerTable = ArchiveCatalogSqlSupport.relationExists(connection, "oscar_obs_stage_owner");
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
                    return new ArchiveCatalog.TelemetryPressureRetirementResult(0, 0L);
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
                invalidateGenerationCaches.run();
                invalidateMutationBreakdownCache.run();
                return new ArchiveCatalog.TelemetryPressureRetirementResult(selectedGenIds.size(), queuedBytes);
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
