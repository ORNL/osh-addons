package org.sensorhub.impl.datastore.postgis.store.obs;

import org.sensorhub.impl.datastore.postgis.archive.ArchiveCatalog;
import org.sensorhub.impl.datastore.postgis.archive.ArchiveExporter;
import org.sensorhub.impl.datastore.postgis.archive.TieredArchiveConfig;
import org.sensorhub.impl.datastore.postgis.archive.UtcJdbcTime;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Selects, measures, and deterministically bisects UTC archive export windows
 * over attached PostgreSQL observation staging partitions.
 */
final class TieredArchiveWindowSizer {
    private static final Duration MINIMUM_ARCHIVE_WINDOW = Duration.ofSeconds(1);

    private final Supplier<Connection> connectionProvider;
    private final String tableName;
    private final Supplier<String> dataStreamsTableNameSupplier;
    private final int idScope;
    private final TieredArchiveConfig archiveConfig;

    TieredArchiveWindowSizer(
            Supplier<Connection> connectionProvider,
            String tableName,
            Supplier<String> dataStreamsTableNameSupplier,
            int idScope,
            TieredArchiveConfig archiveConfig) {
        this.connectionProvider = connectionProvider;
        this.tableName = tableName;
        this.dataStreamsTableNameSupplier = dataStreamsTableNameSupplier;
        this.idScope = idScope;
        this.archiveConfig = archiveConfig;
    }

    /** Returns the oldest unarchived eligible row, including late arrivals. */
    Optional<Instant> nextArchiveWindowStart(Instant cutoff, String profile) {
        try (Connection connection = connectionProvider.get()) {
            boolean rawEvents = TieredArchiveConfig.PROFILE_RAW_EVENTS.equals(profile);
            boolean rawTelemetry = TieredArchiveConfig.PROFILE_RAW_TELEMETRY.equals(profile);
            List<ArchiveCatalog.AttachedStagePartition> attachedPartitions =
                    ArchiveCatalog.attachedStagePartitionsOverlapping(
                            connection, tableName, idScope, null, cutoff);
            if (attachedPartitions.isEmpty())
                return Optional.empty();
            Array eventNamesArray = (rawEvents || rawTelemetry)
                    ? connection.createArrayOf("text",
                            TieredArchiveConfig.EVENT_OUTPUT_NAMES.toArray(String[]::new))
                    : null;
            try {
                Instant oldest = null;
                String dataStreamsTable = dataStreamsTableNameSupplier.get();
                for (ArchiveCatalog.AttachedStagePartition partition : attachedPartitions) {
                    if (oldest != null && partition.windowStart() != null &&
                            !partition.windowStart().isBefore(oldest)) {
                        break;
                    }
                    Instant effectiveCutoff = (oldest != null && oldest.isBefore(cutoff))
                            ? oldest : cutoff;
                    String fromClause = ArchiveCatalog.stageChildrenFromClause(
                            List.of(partition.childTable()), "id, datastreamid, phenomenontime");
                    String sql;
                    if (rawEvents) {
                        sql = "SELECT o.phenomenontime FROM " + fromClause +
                                " WHERE NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner " +
                                "WHERE owner.store_key=? AND owner.id_scope=? AND owner.observation_id=o.id) " +
                                "AND o.phenomenontime < ? " +
                                "AND o.datastreamid = ANY (ARRAY(SELECT id FROM " + dataStreamsTable +
                                " WHERE COALESCE(data->>'outputName', '') = ANY (?))) " +
                                "ORDER BY o.phenomenontime ASC NULLS FIRST, o.id ASC LIMIT 1";
                    } else if (rawTelemetry) {
                        sql = "SELECT o.phenomenontime FROM " + fromClause +
                                " WHERE NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner " +
                                "WHERE owner.store_key=? AND owner.id_scope=? AND owner.observation_id=o.id) " +
                                "AND o.phenomenontime < ? " +
                                "AND NOT (o.datastreamid = ANY (ARRAY(SELECT id FROM " + dataStreamsTable +
                                " WHERE COALESCE(data->>'outputName', '') = ANY (?)))) " +
                                "ORDER BY o.phenomenontime ASC NULLS FIRST, o.id ASC LIMIT 1";
                    } else {
                        sql = "SELECT o.phenomenontime FROM " + fromClause +
                                " WHERE NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner " +
                                "WHERE owner.store_key=? AND owner.id_scope=? AND owner.observation_id=o.id) " +
                                "AND o.phenomenontime < ? " +
                                "ORDER BY o.phenomenontime ASC NULLS FIRST, o.id ASC LIMIT 1";
                    }
                    try (PreparedStatement statement = connection.prepareStatement(sql)) {
                        int parameter = 1;
                        statement.setString(parameter++, tableName);
                        statement.setInt(parameter++, idScope);
                        UtcJdbcTime.setInstant(statement, parameter++, effectiveCutoff);
                        if (eventNamesArray != null)
                            statement.setArray(parameter, eventNamesArray);
                        try (ResultSet result = statement.executeQuery()) {
                            if (result.next()) {
                                Instant candidate = UtcJdbcTime.getInstant(result, 1);
                                if (candidate != null && (oldest == null || candidate.isBefore(oldest)))
                                    oldest = candidate;
                            }
                        }
                    }
                }
                return Optional.ofNullable(oldest);
            } finally {
                if (eventNamesArray != null) {
                    try {
                        eventNamesArray.free();
                    } catch (SQLException ignored) {
                    }
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot determine next archive window", e);
        }
    }

    /**
     * Measures at most {@code rowCap + 1} candidates using the same uncompressed-byte
     * accounting as {@link ArchiveExporter}. If the returned row count is at most the
     * cap, the byte count covers the complete window; once the row cap is exceeded the
     * scheduler must split regardless of the partial byte total.
     */
    OscarTieredObsStore.ArchiveCandidateFootprint measureArchiveCandidates(
            Instant start, Instant end, long rowCap) {
        if (start == null || end == null || !start.isBefore(end))
            throw new IllegalArgumentException("Archive candidate window must be non-empty");
        if (rowCap < 1)
            throw new IllegalArgumentException("Archive candidate row cap must be positive");
        try (Connection connection = connectionProvider.get()) {
            List<String> attachedChildren = ArchiveCatalog.attachedStageChildTablesOverlapping(
                    connection, tableName, idScope, start, end);
            if (attachedChildren.isEmpty())
                return new OscarTieredObsStore.ArchiveCandidateFootprint(0, 0, null);
            String candidateSource = "FROM " + ArchiveCatalog.stageChildrenFromClause(
                    attachedChildren, "id, phenomenontime, result") +
                    " WHERE NOT EXISTS (SELECT 1 FROM oscar_obs_stage_owner owner " +
                    "WHERE owner.store_key=? AND owner.id_scope=? AND owner.observation_id=o.id) " +
                    "AND o.phenomenontime >= ? AND o.phenomenontime < ? ";
            String sql = "SELECT count(*), COALESCE(sum(" +
                    ArchiveExporter.ESTIMATED_FIXED_BYTES_PER_ROW + "::bigint + " +
                    "COALESCE(octet_length(convert_to(candidate.result::text, 'UTF8')), 0)), 0), " +
                    "min(candidate.phenomenontime) FROM (SELECT o.result,o.phenomenontime " +
                    candidateSource + "ORDER BY o.phenomenontime ASC NULLS FIRST, o.id ASC LIMIT ?) candidate";
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, tableName);
                statement.setInt(2, idScope);
                UtcJdbcTime.setInstant(statement, 3, start);
                UtcJdbcTime.setInstant(statement, 4, end);
                statement.setLong(5, Math.addExact(rowCap, 1));
                try (ResultSet result = statement.executeQuery()) {
                    if (!result.next())
                        return new OscarTieredObsStore.ArchiveCandidateFootprint(0, 0, null);
                    BigDecimal measuredBytes = result.getBigDecimal(2);
                    long bytes = measuredBytes.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) >= 0
                            ? Long.MAX_VALUE : measuredBytes.longValueExact();
                    return new OscarTieredObsStore.ArchiveCandidateFootprint(result.getLong(1), bytes,
                            UtcJdbcTime.getInstant(result, 3));
                }
            }
        } catch (SQLException | ArithmeticException e) {
            throw new IllegalStateException("Cannot size next archive window", e);
        }
    }

    /** Selects the largest deterministic prefix that satisfies both generation caps. */
    Instant selectArchiveWindowEnd(Instant start, Instant proposedEnd) {
        Instant end = proposedEnd;
        Instant minimumCandidateEnd = null;
        while (true) {
            OscarTieredObsStore.ArchiveCandidateFootprint footprint = measureArchiveCandidates(
                    start, end, archiveConfig.maximumRowsPerGeneration);
            boolean rowLimitExceeded = footprint.rowCount() > archiveConfig.maximumRowsPerGeneration;
            boolean byteLimitExceeded = footprint.estimatedUncompressedBytes() >
                    archiveConfig.effectiveMaximumUncompressedBytesPerGeneration();
            if (!rowLimitExceeded && !byteLimitExceeded)
                return end;

            if (minimumCandidateEnd == null) {
                Instant earliest = footprint.earliestPhenomenonTime();
                if (earliest == null)
                    throw new IllegalStateException("Oversized archive footprint did not identify its first row");
                // Do not let wall-clock bisection choose an empty prefix when
                // a sparse hour's first observation is in its latter half.
                // PostgreSQL timestamps have microsecond precision, but the
                // documented archive split floor is one whole UTC second.
                minimumCandidateEnd = earliest.truncatedTo(ChronoUnit.SECONDS)
                        .plus(MINIMUM_ARCHIVE_WINDOW);
                Instant absoluteMinimumEnd = start.plus(MINIMUM_ARCHIVE_WINDOW);
                if (minimumCandidateEnd.isBefore(absoluteMinimumEnd))
                    minimumCandidateEnd = absoluteMinimumEnd;
                if (minimumCandidateEnd.isAfter(proposedEnd))
                    minimumCandidateEnd = proposedEnd;
            }

            if (Duration.between(start, end).compareTo(MINIMUM_ARCHIVE_WINDOW) <= 0 ||
                    end.equals(minimumCandidateEnd)) {
                throw new IllegalStateException("Archive candidates in the minimum one-second window " +
                        "exceed configured generation limits: rows=" + footprint.rowCount() + "/" +
                        archiveConfig.maximumRowsPerGeneration + ", estimatedBytes=" +
                        footprint.estimatedUncompressedBytes() + "/" +
                        archiveConfig.effectiveMaximumUncompressedBytesPerGeneration());
            }
            Instant bisected = bisectArchiveWindowEnd(start, end);
            end = bisected.isBefore(minimumCandidateEnd) ? minimumCandidateEnd : bisected;
        }
    }

    /** Deterministic UTC window bisection, clamped to the documented one-second minimum. */
    static Instant bisectArchiveWindowEnd(Instant start, Instant end) {
        if (start == null || end == null || !start.isBefore(end))
            throw new IllegalArgumentException("Archive candidate window must be non-empty");
        Duration width = Duration.between(start, end);
        if (width.compareTo(MINIMUM_ARCHIVE_WINDOW) <= 0)
            throw new IllegalArgumentException("The minimum one-second archive window cannot be bisected");
        Duration half = width.dividedBy(2);
        if (half.compareTo(MINIMUM_ARCHIVE_WINDOW) < 0)
            half = MINIMUM_ARCHIVE_WINDOW;
        return start.plus(half);
    }

    /** Counts at most cap+1 rows for compatibility with existing diagnostics. */
    long countArchiveCandidates(Instant start, Instant end, long cap) {
        return measureArchiveCandidates(start, end, cap).rowCount();
    }
}
