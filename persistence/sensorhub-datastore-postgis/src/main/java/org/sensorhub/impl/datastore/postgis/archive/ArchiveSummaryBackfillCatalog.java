package org.sensorhub.impl.datastore.postgis.archive;

import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;

import java.nio.file.Files;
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
import java.util.Set;
import java.util.UUID;

/**
 * Bounded O(N) keyset-cursor background backfills (SQL upgrade columns,
 * generation summaries, extended counters, max result time), mutated base
 * summary mask persistence, and generation summary aggregation for {@link ArchiveCatalog}.
 */
final class ArchiveSummaryBackfillCatalog {
    private record BackfillCursor(Instant windowEnd, UUID id) {}

    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final TieredArchiveConfig resourceConfig;
    private final ArchiveGenerationLifecycleCatalog generationLifecycle;
    private final ArchiveOverlayAndLocatorCatalog overlayCatalog;
    private final Runnable invalidateMutationBreakdownCache;

    private final Object sqlUpgradeBackfillLock = new Object();
    private final Object genSummaryBackfillLock = new Object();
    private final Object extendedSummaryBackfillLock = new Object();
    private volatile BackfillCursor sqlUpgradeCursor;
    private volatile BackfillCursor genSummaryCursor;
    private volatile BackfillCursor extendedSummaryCursor;
    private volatile int backfillScanBatchSize = ArchiveCatalog.BACKFILL_SCAN_BATCH_SIZE;

    ArchiveSummaryBackfillCatalog(
            SqlConnectionProvider connections,
            String storeKey,
            int idScope,
            TieredArchiveConfig resourceConfig,
            ArchiveGenerationLifecycleCatalog generationLifecycle,
            ArchiveOverlayAndLocatorCatalog overlayCatalog,
            Runnable invalidateMutationBreakdownCache) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
        this.resourceConfig = resourceConfig;
        this.generationLifecycle = generationLifecycle;
        this.overlayCatalog = overlayCatalog;
        this.invalidateMutationBreakdownCache = invalidateMutationBreakdownCache;
    }

    /**
     * Backfills {@code max_result_time} on a pre-upgrade generation row once its
     * Parquet metadata has been inspected so future queries filter it in SQL.
     */
    void backfillMaxResultTime(UUID generationId, Instant maxResultTime) {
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
        if (flagBit == ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE)
            return sqlUpgradeCursor != null;
        if (flagBit == ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY)
            return genSummaryCursor != null;
        if (flagBit == ArchiveCatalog.BACKFILL_FLAG_EXTENDED_SUMMARY)
            return extendedSummaryCursor != null;
        return false;
    }

    /**
     * Returns {@code true} when {@code oscar_archive_generation} holds at most
     * {@code maxGenerations} rows (bounded probe, never scans full history).
     */
    boolean hasAtMostGenerations(int maxGenerations) {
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
    int backfillPendingSchemaUpgradeColumnsBatch(int maxGenerations) {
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
                            "AND (g.summary_backfill_flags & " + ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE + ") = 0 " +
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
                        markGenerationsBackfillFlag(connection, consumedIds, ArchiveCatalog.BACKFILL_FLAG_SQL_UPGRADE);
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
            for (int offset = 0; offset < idList.size(); offset += ArchiveCatalog.BACKFILL_SCAN_BATCH_SIZE) {
                int end = Math.min(idList.size(), offset + ArchiveCatalog.BACKFILL_SCAN_BATCH_SIZE);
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
    int backfillGenerationSummariesBatch(Path archiveRoot, int maxGenerations) {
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
                                "AND (g.summary_backfill_flags & " + ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY + ") = 0 " +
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
                                    unchecked.add(ArchiveCatalogSqlSupport.readGeneration(rs));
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
                            markGenerationsBackfillFlag(connection, cleanIds, ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY);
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
                                    "FROM oscar_archive_generation g, " + ArchiveCatalogSqlSupport.safeIdentifier(storeKey + "_datastreams") + " d, oscar_obs_latest l " +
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
                        markGenerationsBackfillFlag(connection, fastDoneIds, ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY);
                    } catch (SQLException ignored) {
                    }
                }
                for (ArchiveGeneration generation : stillPending) {
                    try {
                        Path normalizedRoot = archiveRoot.toAbsolutePath().normalize();
                        Path parquetPath = normalizedRoot.resolve(generation.objectPath()).normalize();
                        if (!parquetPath.startsWith(normalizedRoot))
                            throw new IllegalStateException("Archive object path escapes root");
                        ArchiveGenerationLifecycleCatalog.StagedExportSummary staged = generationLifecycle.stageExportedRows(parquetPath, generation, false);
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
                                generationLifecycle.populateGenerationSummariesAndLatest(connection, generation, staged);
                                markGenerationsBackfillFlag(connection, List.of(generation.id()), ArchiveCatalog.BACKFILL_FLAG_GEN_SUMMARY);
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
    int backfillExtendedSummaryCountersBatch(Path archiveRoot, int maxGenerations) {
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
                                "AND (g.summary_backfill_flags & " + ArchiveCatalog.BACKFILL_FLAG_EXTENDED_SUMMARY + ") = 0 " +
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
                                    unchecked.add(ArchiveCatalogSqlSupport.readGeneration(result));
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
                                    ? ArchiveCatalogSqlSupport.resolveReadableArchiveFile(realRoot, gen.objectPath())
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
                            markGenerationsBackfillFlag(connection, cleanIds, ArchiveCatalog.BACKFILL_FLAG_EXTENDED_SUMMARY);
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
                                    ArchiveCatalog.BACKFILL_FLAG_EXTENDED_SUMMARY);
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

    /**
     * Loads persisted 4-byte cold base summary bitmasks for all mutated
     * (overlaid or tombstoned) observations across {@code generationIds} in a
     * single indexed PostgreSQL round-trip.
     */
    Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> loadMutatedBaseSummariesByGeneration(
            Collection<UUID> generationIds) {
        if (generationIds == null || generationIds.isEmpty())
            return Map.of();
        Collection<UUID> effectiveGenerationIds = generationIds;
        Map<UUID, Set<Long>> snapshot = overlayCatalog.getOrLoadMutatedIdsSnapshot();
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
        Map<UUID, Map<Long, ArchiveCatalog.MutatedBaseSummaryRow>> byGeneration = new HashMap<>();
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
                                .put(obsId, new ArchiveCatalog.MutatedBaseSummaryRow(genId, obsId, genSha, dsId, foiId, mask));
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
    void backfillMutatedBaseSummaries(List<ArchiveCatalog.MutatedBaseSummaryRow> rows) {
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
                    for (ArchiveCatalog.MutatedBaseSummaryRow row : rows) {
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
                invalidateMutationBreakdownCache.run();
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
    java.util.LinkedHashMap<ArchiveGeneration, Set<Long>> findMutatedGenerationsMissingBaseSummary(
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

    Map<UUID, ParquetArchiveReader.GenerationSummary> generationSummaries(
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
}
