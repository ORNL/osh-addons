package org.sensorhub.impl.datastore.postgis.archive;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Candidate archive generation lookup, keyset chunk pagination, initial
 * cluster slicing, and archived datastream presence filters for {@link ArchiveCatalog}.
 */
final class ArchiveCandidateQueryCatalog {
    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;

    ArchiveCandidateQueryCatalog(SqlConnectionProvider connections, String storeKey, int idScope) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
    }

    List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId) {
        return candidates(start, end, observationId, null, null, null);
    }

    List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams) {
        return candidates(start, end, observationId, minObservationId, maxObservationId, dataStreams, null, null);
    }

    List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime) {
        return candidates(start, end, observationId, minObservationId, maxObservationId, dataStreams, minResultTime, null);
    }

    List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
                                              Long minObservationId, Long maxObservationId,
                                              Set<Long> dataStreams, Instant minResultTime,
                                              Instant maxResultTime) {
        return candidates(start, end, observationId, minObservationId, maxObservationId,
                dataStreams, minResultTime, maxResultTime, null);
    }

    List<ArchiveGeneration> candidates(Instant start, Instant end, Long observationId,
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
    List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId)
            throws SQLException {
        return candidates(connection, start, end, observationId, null, null, null, null, null, null);
    }

    List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams)
            throws SQLException {
        return candidates(connection, start, end, observationId,
                minObservationId, maxObservationId, dataStreams, null, null, null);
    }

    List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime)
            throws SQLException {
        return candidates(connection, start, end, observationId,
                minObservationId, maxObservationId, dataStreams, minResultTime, null, null);
    }

    List<ArchiveGeneration> candidates(Connection connection, Instant start,
                                               Instant end, Long observationId,
                                               Long minObservationId, Long maxObservationId,
                                               Set<Long> dataStreams, Instant minResultTime,
                                               Instant maxResultTime)
            throws SQLException {
        return candidates(connection, start, end, observationId,
                minObservationId, maxObservationId, dataStreams, minResultTime, maxResultTime, null);
    }

    List<ArchiveGeneration> candidates(Connection connection, Instant start,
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
                        generations.add(ArchiveCatalogSqlSupport.readGeneration(result));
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
    List<ArchiveGeneration> candidatesForObservationIds(Collection<Long> observationIds) {
        return candidatesForObservationIds(observationIds, null, null, null, null, null);
    }

    List<ArchiveGeneration> candidatesForObservationIds(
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

    List<ArchiveGeneration> candidatesForObservationIds(
            Connection connection, Collection<Long> observationIds) throws SQLException {
        return candidatesForObservationIds(connection, observationIds, null, null, null, null, null);
    }

    List<ArchiveGeneration> candidatesForObservationIds(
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
                    generations.add(ArchiveCatalogSqlSupport.readGeneration(result));
            }
        } finally {
            ids.free();
            if (streamArray != null)
                streamArray.free();
        }
        return generations;
    }

    /**
     * Pushes {@code resultTime} lower-bound / {@code resultTime=latest} high-water
     * filtering into PostgreSQL so multi-year archives do not materialize tens of
     * thousands of historical generations whose {@code max_result_time} is older
     * than the requested lower bound or hot tier.
     */
    List<ArchiveGeneration> candidatesPotentiallyNewerThanResultTime(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime) {
        return candidates(start, end, null, null, null, dataStreams, minResultTime, null, null);
    }

    List<ArchiveGeneration> candidatesPotentiallyNewerThanResultTime(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Set<String> allowedProfiles) {
        return candidates(start, end, null, null, null, dataStreams, minResultTime, null, allowedProfiles);
    }

    /**
     * Fetches a bounded initial window-cluster prefix for {@code LIMIT}-bounded
     * queries so time-unbounded queries over multi-year archives do not load
     * all {@code 87,600+} catalog rows when the first window cluster already
     * satisfies the caller's limit.
     */
    ArchiveCatalog.InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams,
            boolean descending, int batchLimit) {
        return candidatesInitialClusters(start, end, dataStreams, null, null, descending, batchLimit);
    }

    ArchiveCatalog.InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            boolean descending, int batchLimit) {
        return candidatesInitialClusters(start, end, dataStreams, minResultTime, null, descending, batchLimit);
    }

    ArchiveCatalog.InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, int batchLimit) {
        return candidatesInitialClusters(
                start, end, dataStreams, minResultTime, maxResultTime, descending, batchLimit, null);
    }

    ArchiveCatalog.InitialCandidateBatch candidatesInitialClusters(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, int batchLimit,
            Set<String> allowedProfiles) {
        if (batchLimit < 2)
            throw new IllegalArgumentException("Candidate batch limit must be at least 2");
        if ((dataStreams != null && dataStreams.isEmpty()) ||
                (allowedProfiles != null && allowedProfiles.isEmpty()))
            return new ArchiveCatalog.InitialCandidateBatch(List.of(), true);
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
                        return new ArchiveCatalog.InitialCandidateBatch(List.of(), true);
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
                            fetched.add(ArchiveCatalogSqlSupport.readGeneration(result));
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
            return new ArchiveCatalog.InitialCandidateBatch(fetched, true);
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
            return new ArchiveCatalog.InitialCandidateBatch(all, true);
        }
        List<List<ArchiveGeneration>> completeClusters = descending
                ? clusters.subList(1, clusters.size())
                : clusters.subList(0, clusters.size() - 1);
        List<ArchiveGeneration> completePrefix = new ArrayList<>();
        for (List<ArchiveGeneration> cluster : completeClusters)
            completePrefix.addAll(cluster);
        completePrefix.sort(java.util.Comparator.comparing(ArchiveGeneration::start)
                .thenComparing(ArchiveGeneration::id));
        return new ArchiveCatalog.InitialCandidateBatch(completePrefix, false);
    }

    /**
     * Fetches the next keyset-paginated chunk of candidate archive generations
     * matching the temporal/stream/profile predicates in deterministic index order
     * ({@code window_end DESC, id ASC} for descending reads;
     * {@code window_start ASC, window_end ASC, id ASC} for ascending reads).
     */
    ArchiveCatalog.CandidateChunk candidatesNextChunk(
            Instant start, Instant end, Set<Long> dataStreams, Instant minResultTime,
            Instant maxResultTime, boolean descending, Set<String> allowedProfiles,
            ArchiveCatalog.CandidateCursor cursor, int chunkSize) {
        if (chunkSize < 1)
            throw new IllegalArgumentException("Candidate chunk size must be at least 1");
        if ((dataStreams != null && dataStreams.isEmpty()) ||
                (allowedProfiles != null && allowedProfiles.isEmpty())) {
            return new ArchiveCatalog.CandidateChunk(List.of(), null, null, false);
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
                        return new ArchiveCatalog.CandidateChunk(List.of(), null, null, false);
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
                            fetched.add(ArchiveCatalogSqlSupport.readGeneration(result));
                    }
                }
            } finally {
                ArchiveCatalogSqlSupport.freeQuietly(profileArray);
                ArchiveCatalogSqlSupport.freeQuietly(streamArray);
                connection.setReadOnly(oldReadOnly);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot fetch candidate archive chunk", e);
        }

        if (fetched.size() <= chunkSize) {
            return new ArchiveCatalog.CandidateChunk(List.copyOf(fetched), null, null, false);
        }
        List<ArchiveGeneration> page = List.copyOf(fetched.subList(0, chunkSize));
        ArchiveGeneration last = page.get(chunkSize - 1);
        ArchiveGeneration lookahead = fetched.get(chunkSize);
        ArchiveCatalog.CandidateCursor nextCursor = new ArchiveCatalog.CandidateCursor(last.start(), last.end(), last.id());
        Instant lookaheadBoundary = descending ? lookahead.end() : lookahead.start();
        return new ArchiveCatalog.CandidateChunk(page, nextCursor, lookaheadBoundary, true);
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
    Set<Long> filterPresentDataStreams(Instant start, Instant end, Collection<Long> dataStreams) {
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
    Set<Long> dataStreamsWithTelemetryProfiles(Collection<Long> dataStreams) {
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
}
