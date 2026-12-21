package org.sensorhub.impl.datastore.postgis.archive;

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
import java.sql.Types;
import java.time.Instant;
import java.util.Collection;
import java.util.HexFormat;
import java.util.UUID;

/**
 * Stateless SQL, SHA-256, archive-path validation, and JDBC parameter helpers
 * shared across {@link ArchiveCatalog} collaborators.
 */
final class ArchiveCatalogSqlSupport {
    @FunctionalInterface
    interface SqlConnectionAction {
        void accept(Connection connection) throws SQLException;
    }

    @FunctionalInterface
    interface ObservationMutationLocker {
        void lock(Connection connection, long observationId) throws SQLException;
    }

    @FunctionalInterface
    interface RemovalHoldLocker {
        ArchiveCatalog.ActiveRemovalHolds lock(Connection connection, Collection<Long> observationIds)
                throws SQLException;
    }

    private ArchiveCatalogSqlSupport() {}

    static void requireTransaction(Connection connection) throws SQLException {
        if (connection == null || connection.getAutoCommit())
            throw new IllegalArgumentException("Archive mutation locks require a caller-owned transaction");
    }

    static void freeQuietly(java.sql.Array array) {
        if (array != null) {
            try {
                array.free();
            } catch (SQLException ignored) {
            }
        }
    }

    static void setNullableDouble(PreparedStatement stmt, int idx, Double value) throws SQLException {
        if (value == null || !Double.isFinite(value))
            stmt.setNull(idx, Types.DOUBLE);
        else
            stmt.setDouble(idx, value);
    }

    static void setNullablePositiveLong(PreparedStatement stmt, int idx, long value) throws SQLException {
        if (value <= 0L)
            stmt.setNull(idx, Types.BIGINT);
        else
            stmt.setLong(idx, value);
    }

    static void upsertArchiveStreamCatalog(
            Connection connection,
            String storeKey,
            int idScope,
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

    static void bindSchemaSummaryInsert(
            PreparedStatement schemaStmt,
            UUID generationId,
            long dataStreamId,
            String schemaHash,
            ArchiveCatalog.StreamSummaryCounters stats,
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

    static Path resolveReadableArchiveFile(Path realRoot, Path relativeObjectPath) {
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

    static ArchiveGeneration readGeneration(ResultSet result) throws SQLException {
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

    static String computeSchemaSha256(String schemaJson) {
        return sha256Hex(schemaJson);
    }

    static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    static String safeIdentifier(String identifier) {
        if (identifier == null || !identifier.matches("[A-Za-z_][A-Za-z0-9_]*"))
            throw new IllegalArgumentException("Unsafe SQL identifier: " + identifier);
        return identifier;
    }

    static boolean relationExists(Connection connection, String tableName) throws SQLException {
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
}
