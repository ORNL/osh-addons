package org.sensorhub.impl.datastore.postgis.archive;

import com.google.common.collect.BoundType;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ArchivedMetadataRow;
import org.sensorhub.impl.datastore.postgis.archive.ParquetArchiveReader.ArchivedRow;
import org.sensorhub.impl.datastore.postgis.archive.ParquetObjectAuthorizer.AuthorizedObjects;
import org.sensorhub.impl.datastore.postgis.builder.filter.JsonCqlEvaluator;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * DuckDB SQL plan builders, JDBC parameter binding and row decoding, temporary
 * excluded-ID table management, OOM/ENOMEM error classifiers, and shared
 * pre-stage / session-fallback execution helpers for {@link ParquetArchiveReader}.
 */
final class ParquetDuckDbQueryBuilder {
    static final int MAX_INLINE_MUTATION_EXCLUSIONS = 4_096;
    static final int MAX_INLINE_CQL_AGGREGATE_EXCLUSIONS = 64;

    private static final String METADATA_COLUMNS =
            "filename, id_scope, id_value, datastream_scope, datastream_id, " +
                    "foi_scope, foi_id, phenomenon_time, result_time, profile";
    private static final String FULL_COLUMNS =
            "filename, id_scope, id_value, datastream_scope, datastream_id, " +
                    "foi_scope, foi_id, phenomenon_time, result_time, result_json, profile";

    record ParquetQueryPlan(String sql, List<Object> parameters) {}

    record OpenedQuery(
            PreparedStatement statement,
            ResultSet result,
            AuthorizedObjects activeObjects,
            AuthorizedObjects stagedObjects) {}

    @FunctionalInterface
    interface StagedSessionWork<T> {
        T execute(DuckDbResourcePolicy.Session session,
                  AuthorizedObjects activeObjects,
                  boolean directRead) throws Exception;
    }

    private ParquetDuckDbQueryBuilder() {
    }

    static ParquetQueryPlan queryPlan(AuthorizedObjects objects, ObsFilter filter,
                                      Set<Long> allowedDataStreams, Set<Long> allowedFois,
                                      boolean includeResult, boolean applyLatest, long limit,
                                      boolean ordered) {
        return queryPlan(objects, filter, allowedDataStreams, allowedFois, Set.of(),
                includeResult, applyLatest, limit, ordered, null, null, null, false);
    }

    static ParquetQueryPlan queryPlan(AuthorizedObjects objects, ObsFilter filter,
                                      Set<Long> allowedDataStreams, Set<Long> allowedFois,
                                      Set<Long> excludedObservationIds,
                                      boolean includeResult, boolean applyLatest, long limit,
                                      boolean ordered) {
        return queryPlan(objects, filter, allowedDataStreams, allowedFois, excludedObservationIds,
                includeResult, applyLatest, limit, ordered, null, null, null, false);
    }

    static ParquetQueryPlan queryPlan(AuthorizedObjects objects, ObsFilter filter,
                                      Set<Long> allowedDataStreams, Set<Long> allowedFois,
                                      Set<Long> excludedObservationIds,
                                      boolean includeResult, boolean applyLatest, long limit,
                                      boolean ordered,
                                      JsonCqlEvaluator.ExactDuckDbPredicate exactCqlPredicate,
                                      Instant sliceStartInclusive,
                                      Instant sliceEndExclusive,
                                      boolean includeNullPhenomenon) {
        String columns = includeResult ? FULL_COLUMNS : METADATA_COLUMNS;
        String fileList = formatFileList(objects);
        JsonCqlEvaluator.ProjectedColumnMode mode =
                ParquetClusterPlanner.resolveProjectedColumnMode(objects.byFilename().values());
        StringBuilder source = new StringBuilder("SELECT ").append(columns)
                .append(" FROM read_parquet([").append(fileList)
                .append("], filename=true, union_by_name=true) WHERE true");
        List<Object> parameters = new ArrayList<>();

        if (filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty())
            appendIn(source, "id_value", filter.getInternalIDs().stream().map(BigId::getIdAsLong).toList(), parameters);
        if (excludedObservationIds != null && !excludedObservationIds.isEmpty())
            appendNotIn(source, "id_value", excludedObservationIds.stream().sorted().toList(), parameters);
        if (allowedDataStreams != null)
            appendIn(source, "datastream_id", allowedDataStreams, parameters);
        appendAllowedFois(source, allowedFois, parameters);
        appendTime(source, "phenomenon_time", filter.getPhenomenonTime(), parameters);
        if (sliceStartInclusive != null || sliceEndExclusive != null) {
            StringBuilder sliceCond = new StringBuilder();
            if (sliceStartInclusive != null) {
                sliceCond.append("phenomenon_time >= ?");
                parameters.add(sliceStartInclusive);
            }
            if (sliceEndExclusive != null) {
                if (sliceCond.length() > 0)
                    sliceCond.append(" AND ");
                sliceCond.append("phenomenon_time < ?");
                parameters.add(sliceEndExclusive);
            }
            if (includeNullPhenomenon) {
                source.append(" AND (phenomenon_time IS NULL OR (").append(sliceCond).append("))");
            } else {
                source.append(" AND ").append(sliceCond);
            }
        }
        appendTime(source, "result_time", filter.getResultTime(), parameters);
        if (includeResult && filter.getCQLFilter() != null) {
            if (exactCqlPredicate != null) {
                if ("FALSE".equals(exactCqlPredicate.sql())) {
                    source.append(" AND FALSE");
                } else if (!"TRUE".equals(exactCqlPredicate.sql())) {
                    source.append(" AND (").append(exactCqlPredicate.sql()).append(')');
                    parameters.addAll(exactCqlPredicate.parameters());
                }
            } else {
                JsonCqlEvaluator.appendDuckDbPrefilter(
                        filter.getCQLFilter(), "result_json", mode, source, parameters);
            }
        }

        boolean latestPhenomenon = applyLatest && filter.getPhenomenonTime() != null &&
                filter.getPhenomenonTime().isLatestTime();
        boolean latestResult = applyLatest && filter.getResultTime() != null && filter.getResultTime().isLatestTime();
        StringBuilder sql;
        if (latestPhenomenon || latestResult) {
            String latestColumn = latestResult ? "result_time" : "phenomenon_time";
            sql = new StringBuilder("SELECT ").append(columns).append(" FROM (SELECT ").append(columns)
                    .append(", row_number() OVER (PARTITION BY datastream_id ORDER BY ")
                    .append(latestColumn).append(" DESC NULLS LAST, id_value DESC) AS archive_rank FROM (")
                    .append(source).append(") filtered) ranked WHERE archive_rank=1");
        } else {
            sql = source;
        }
        if (ordered) {
            sql.append(" ORDER BY phenomenon_time ")
                    .append(filter.getPhenomenonTime() != null && filter.getPhenomenonTime().descendingOrder()
                            ? "DESC" : "ASC")
                    .append(" NULLS FIRST, id_value");
        }
        if (limit != Long.MAX_VALUE) {
            if (limit < 0)
                throw new IllegalArgumentException("Archive query limit cannot be negative");
            sql.append(" LIMIT ?");
            parameters.add(limit);
        }
        return new ParquetQueryPlan(sql.toString(), parameters);
    }

    static ParquetQueryPlan cqlExactAggregateCountPlan(
            AuthorizedObjects objects,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois,
            List<Long> batchSortedExclusions,
            JsonCqlEvaluator.ExactDuckDbPredicate exactPredicate,
            boolean collectBaseCounts) {
        String fileList = formatFileList(objects);
        boolean hasExclusions = !batchSortedExclusions.isEmpty();
        boolean useTempExclusions = batchSortedExclusions.size() > MAX_INLINE_MUTATION_EXCLUSIONS;
        boolean dualCounts = collectBaseCounts && hasExclusions;
        List<Object> parameters = new ArrayList<>();
        StringBuilder sql = new StringBuilder();
        if (dualCounts) {
            if (useTempExclusions) {
                sql.append("SELECT sub.filename, CAST(SUM(CASE WHEN ex.id_value IS NULL THEN 1 ELSE 0 END) AS BIGINT), ")
                        .append("CAST(COUNT(*) AS BIGINT) FROM (SELECT filename, id_value FROM read_parquet([");
            } else {
                sql.append("SELECT filename, CAST(SUM(CASE WHEN id_value IN (");
                appendPlaceholders(sql, batchSortedExclusions.size());
                parameters.addAll(batchSortedExclusions);
                sql.append(") THEN 0 ELSE 1 END) AS BIGINT), CAST(COUNT(*) AS BIGINT) FROM read_parquet([");
            }
        } else {
            sql.append(useTempExclusions
                    ? "SELECT sub.filename, COUNT(*) FROM (SELECT filename, id_value FROM read_parquet(["
                    : "SELECT filename, COUNT(*) FROM read_parquet([");
        }
        sql.append(fileList).append("], filename=true, union_by_name=true) WHERE true");
        if (filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty())
            appendIn(sql, "id_value", filter.getInternalIDs().stream().map(BigId::getIdAsLong).toList(), parameters);
        if (!dualCounts && !useTempExclusions && hasExclusions) {
            appendNotIn(sql, "id_value", batchSortedExclusions, parameters);
        }
        if (allowedDataStreams != null)
            appendIn(sql, "datastream_id", allowedDataStreams, parameters);
        appendAllowedFois(sql, allowedFois, parameters);
        appendTime(sql, "phenomenon_time", filter.getPhenomenonTime(), parameters);
        appendTime(sql, "result_time", filter.getResultTime(), parameters);
        if ("FALSE".equals(exactPredicate.sql())) {
            sql.append(" AND FALSE");
        } else if (!"TRUE".equals(exactPredicate.sql())) {
            sql.append(" AND (").append(exactPredicate.sql()).append(')');
            parameters.addAll(exactPredicate.parameters());
        }
        if (dualCounts && useTempExclusions) {
            sql.append(") sub LEFT JOIN (SELECT DISTINCT id_value FROM oscar_cql_excluded_ids) ex ")
                    .append("ON ex.id_value = sub.id_value GROUP BY sub.filename");
        } else if (useTempExclusions) {
            sql.append(") sub WHERE sub.id_value NOT IN (SELECT id_value FROM oscar_cql_excluded_ids) GROUP BY sub.filename");
        } else {
            sql.append(" GROUP BY filename");
        }
        return new ParquetQueryPlan(sql.toString(), parameters);
    }

    static ParquetQueryPlan cqlCountPlan(AuthorizedObjects objects, ObsFilter filter,
                                         Set<Long> allowedDataStreams, Set<Long> allowedFois) {
        String fileList = formatFileList(objects);
        JsonCqlEvaluator.ProjectedColumnMode mode =
                ParquetClusterPlanner.resolveProjectedColumnMode(objects.byFilename().values());
        StringBuilder sql = new StringBuilder("SELECT filename, id_value, result_json FROM read_parquet([")
                .append(fileList).append("], filename=true, union_by_name=true) WHERE true");
        List<Object> parameters = new ArrayList<>();
        if (filter.getInternalIDs() != null && !filter.getInternalIDs().isEmpty())
            appendIn(sql, "id_value", filter.getInternalIDs().stream().map(BigId::getIdAsLong).toList(), parameters);
        if (allowedDataStreams != null)
            appendIn(sql, "datastream_id", allowedDataStreams, parameters);
        appendAllowedFois(sql, allowedFois, parameters);
        appendTime(sql, "phenomenon_time", filter.getPhenomenonTime(), parameters);
        appendTime(sql, "result_time", filter.getResultTime(), parameters);
        if (filter.getCQLFilter() != null)
            JsonCqlEvaluator.appendDuckDbPrefilter(filter.getCQLFilter(), "result_json", mode, sql, parameters);
        return new ParquetQueryPlan(sql.toString(), parameters);
    }

    static ParquetQueryPlan cqlTargetIdsCountPlan(
            AuthorizedObjects objects,
            List<Long> sortedChunkIds,
            ObsFilter filter,
            Set<Long> allowedDataStreams,
            Set<Long> allowedFois) {
        String fileList = formatFileList(objects);
        boolean hasCql = filter.getCQLFilter() != null;
        JsonCqlEvaluator.ProjectedColumnMode mode =
                ParquetClusterPlanner.resolveProjectedColumnMode(objects.byFilename().values());
        String selectCols = hasCql ? "filename, result_json" : "filename";
        StringBuilder sql = new StringBuilder("SELECT ").append(selectCols)
                .append(" FROM read_parquet([").append(fileList)
                .append("], filename=true, union_by_name=true) WHERE id_value >= ? AND id_value <= ?");
        List<Object> parameters = new ArrayList<>();
        parameters.add(sortedChunkIds.get(0));
        parameters.add(sortedChunkIds.get(sortedChunkIds.size() - 1));
        appendIn(sql, "id_value", sortedChunkIds, parameters);
        if (allowedDataStreams != null)
            appendIn(sql, "datastream_id", allowedDataStreams, parameters);
        appendAllowedFois(sql, allowedFois, parameters);
        appendTime(sql, "phenomenon_time", filter.getPhenomenonTime(), parameters);
        appendTime(sql, "result_time", filter.getResultTime(), parameters);
        if (hasCql)
            JsonCqlEvaluator.appendDuckDbPrefilter(filter.getCQLFilter(), "result_json", mode, sql, parameters);
        return new ParquetQueryPlan(sql.toString(), parameters);
    }

    static String maxResultTimesSql(AuthorizedObjects objects) {
        return "SELECT filename, max(COALESCE(result_time, phenomenon_time)) FROM read_parquet([" +
                formatFileList(objects) + "], filename=true, union_by_name=true) GROUP BY filename";
    }

    static String formatFileList(AuthorizedObjects objects) {
        return objects.byFilename().keySet().stream()
                .map(path -> "'" + sqlLiteral(path) + "'")
                .collect(Collectors.joining(","));
    }

    private static void appendAllowedFois(StringBuilder sql, Set<Long> allowedFois, List<Object> parameters) {
        if (allowedFois == null)
            return;
        Set<Long> explicitFois = allowedFois.stream().filter(id -> id != 0L).collect(Collectors.toSet());
        if (allowedFois.contains(0L)) {
            sql.append(" AND (foi_id IS NULL");
            if (!explicitFois.isEmpty()) {
                sql.append(" OR foi_id IN (");
                appendPlaceholders(sql, explicitFois.size());
                sql.append(')');
                parameters.addAll(explicitFois);
            }
            sql.append(')');
        } else {
            appendIn(sql, "foi_id", explicitFois, parameters);
        }
    }

    private static void appendTime(StringBuilder sql, String column, TemporalFilter filter, List<Object> parameters) {
        // Current time is a concrete instant captured by TemporalFilter on
        // first access and must be pushed to cold storage just like hot SQL.
        if (filter == null || filter.isLatestTime())
            return;
        Instant minimum = filter.getMin();
        Instant maximum = filter.getMax();
        if (minimum != null && !Instant.MIN.equals(minimum)) {
            String operator = filter.getRange().lowerBoundType() == BoundType.CLOSED ? ">=" : ">";
            sql.append(" AND ").append(column).append(' ').append(operator).append(" ?");
            parameters.add(minimum);
        }
        if (maximum != null && !Instant.MAX.equals(maximum)) {
            String operator = filter.getRange().upperBoundType() == BoundType.CLOSED ? "<=" : "<";
            sql.append(" AND ").append(column).append(' ').append(operator).append(" ?");
            parameters.add(maximum);
        }
    }

    private static void appendIn(StringBuilder sql, String column, Collection<Long> values, List<Object> parameters) {
        if (values.isEmpty()) {
            sql.append(" AND false");
            return;
        }
        sql.append(" AND ").append(column).append(" IN (");
        appendPlaceholders(sql, values.size());
        sql.append(')');
        parameters.addAll(values);
    }

    private static void appendNotIn(StringBuilder sql, String column, Collection<Long> values, List<Object> parameters) {
        if (values == null || values.isEmpty())
            return;
        sql.append(" AND ").append(column).append(" NOT IN (");
        appendPlaceholders(sql, values.size());
        sql.append(')');
        parameters.addAll(values);
    }

    private static void appendPlaceholders(StringBuilder sql, int count) {
        for (int i = 0; i < count; i++) {
            if (i > 0)
                sql.append(',');
            sql.append('?');
        }
    }

    private static String sqlLiteral(String value) {
        return value.replace("'", "''");
    }

    static void bind(PreparedStatement statement, List<Object> parameters) throws Exception {
        for (int i = 0; i < parameters.size(); i++) {
            Object value = parameters.get(i);
            if (value instanceof Instant instant)
                UtcJdbcTime.setDuckDbInstant(statement, i + 1, instant);
            else
                statement.setObject(i + 1, value);
        }
    }

    static ArchivedRow decodeArchivedRow(ResultSet result, AuthorizedObjects objects) throws SQLException {
        return decodeArchivedRow(result, objects, result.getString(10));
    }

    static ArchivedRow decodeArchivedRow(ResultSet result, AuthorizedObjects objects, String resultJson)
            throws SQLException {
        ArchiveGeneration generation = ParquetObjectAuthorizer.generationForFilename(objects, result.getString(1));
        Integer foiScope = result.getObject(6, Integer.class);
        Long foiId = result.getObject(7, Long.class);
        return new ArchivedRow(generation, new ArchivedObservation(
                result.getInt(2), result.getLong(3),
                result.getInt(4), result.getLong(5),
                foiScope, foiId,
                UtcJdbcTime.getDuckDbInstant(result, 8),
                UtcJdbcTime.getDuckDbInstant(result, 9),
                resultJson, result.getString(11)));
    }

    static ArchivedMetadataRow decodeArchivedMetadataRow(ResultSet result, AuthorizedObjects objects)
            throws SQLException {
        ArchiveGeneration generation = ParquetObjectAuthorizer.generationForFilename(objects, result.getString(1));
        Integer foiScope = result.getObject(6, Integer.class);
        Long foiId = result.getObject(7, Long.class);
        Instant phenomenon = UtcJdbcTime.getDuckDbInstant(result, 8);
        Instant resultTime = UtcJdbcTime.getDuckDbInstant(result, 9);
        return new ArchivedMetadataRow(generation,
                result.getInt(2), result.getLong(3), result.getInt(4), result.getLong(5),
                foiScope, foiId, phenomenon,
                resultTime, result.getString(10));
    }

    static void populateTempExcludedIds(Connection duckConn, List<Long> sortedExcludedIds) throws SQLException {
        try (Statement ddl = duckConn.createStatement()) {
            ddl.execute("CREATE TEMP TABLE IF NOT EXISTS oscar_cql_excluded_ids (id_value BIGINT NOT NULL)");
            ddl.execute("DELETE FROM oscar_cql_excluded_ids");
        }
        final int chunkSize = 1_024;
        for (int offset = 0; offset < sortedExcludedIds.size(); offset += chunkSize) {
            int end = Math.min(sortedExcludedIds.size(), offset + chunkSize);
            int count = end - offset;
            StringBuilder insertSql = new StringBuilder("INSERT INTO oscar_cql_excluded_ids VALUES ");
            for (int idx = 0; idx < count; idx++) {
                if (idx > 0)
                    insertSql.append(',');
                insertSql.append("(?)");
            }
            try (PreparedStatement insert = duckConn.prepareStatement(insertSql.toString())) {
                for (int idx = 0; idx < count; idx++) {
                    insert.setLong(idx + 1, sortedExcludedIds.get(offset + idx));
                }
                insert.executeUpdate();
            }
        }
    }

    static void dropTempExcludedIds(Connection duckConn) {
        try (Statement cleanup = duckConn.createStatement()) {
            cleanup.execute("DROP TABLE IF EXISTS oscar_cql_excluded_ids");
        } catch (Exception ignored) {
        }
    }

    static boolean isDuckDbOutOfMemoryError(Throwable error) {
        int depth = 0;
        for (Throwable current = error; current != null && depth < 16; current = current.getCause(), depth++) {
            String message = current.getMessage();
            if (message == null)
                continue;
            String normalized = message.toLowerCase(Locale.ROOT);
            if (normalized.contains("out of memory error") || normalized.contains("failed to allocate data")) {
                return true;
            }
        }
        return false;
    }

    static boolean isTransientReadMemoryError(Throwable error) {
        int depth = 0;
        for (Throwable current = error; current != null && depth < 16; current = current.getCause(), depth++) {
            String message = current.getMessage();
            if (message == null)
                continue;
            String normalized = message.toLowerCase(Locale.ROOT);
            if (normalized.contains("cannot allocate memory") &&
                    (normalized.contains("could not read from file") || normalized.contains("io error"))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Pre-stages into the persistent local 9p cache BEFORE acquiring a DuckDB
     * session permit, then opens a bounded {@link DuckDbResourcePolicy.Session}
     * and executes {@code work} with proactive/transient-ENOMEM staging fallback.
     */
    static <T> T executeWithPreStageAndSession(
            TieredArchiveConfig config,
            ParquetObjectAuthorizer authorizer,
            AuthorizedObjects objects,
            String operationName,
            BooleanSupplier allowDirectFallback,
            Runnable beforeFallbackRetry,
            StagedSessionWork<T> work) throws Exception {
        AuthorizedObjects preStaged = null;
        try {
            if (authorizer.shouldProactivelyStageIntoLocalCache(objects)) {
                preStaged = authorizer.stageAuthorizedObjectsLocally(objects, null);
            }
            try (DuckDbResourcePolicy.Session duckSession = DuckDbResourcePolicy.open(config, operationName)) {
                return executeOnOpenSessionWithStagingFallback(
                        authorizer, duckSession,
                        preStaged != null ? preStaged : objects,
                        preStaged != null,
                        allowDirectFallback, beforeFallbackRetry, work);
            }
        } finally {
            ParquetObjectAuthorizer.cleanupStagedBatchObjects(preStaged);
        }
    }

    static <T> T executeOnOpenSessionWithStagingFallback(
            ParquetObjectAuthorizer authorizer,
            DuckDbResourcePolicy.Session duckSession,
            AuthorizedObjects objects,
            boolean alreadyStaged,
            BooleanSupplier allowDirectFallback,
            Runnable beforeFallbackRetry,
            StagedSessionWork<T> work) throws Exception {
        if (alreadyStaged) {
            return work.execute(duckSession, objects, false);
        }
        if (authorizer.shouldProactivelyStage(objects, duckSession.operationDirectory())) {
            AuthorizedObjects staged = authorizer.stageAuthorizedObjectsLocally(objects, duckSession.operationDirectory());
            try {
                return work.execute(duckSession, staged, false);
            } finally {
                ParquetObjectAuthorizer.cleanupStagedBatchObjects(staged);
            }
        }
        try {
            return work.execute(duckSession, objects, true);
        } catch (Exception directError) {
            if ((allowDirectFallback != null && !allowDirectFallback.getAsBoolean())
                    || !isTransientReadMemoryError(directError)) {
                throw directError;
            }
            if (beforeFallbackRetry != null) {
                beforeFallbackRetry.run();
            }
            AuthorizedObjects staged = authorizer.stageAuthorizedObjectsLocally(objects, duckSession.operationDirectory());
            try {
                return work.execute(duckSession, staged, false);
            } finally {
                ParquetObjectAuthorizer.cleanupStagedBatchObjects(staged);
            }
        }
    }

    /**
     * Prepares, binds, and executes a streaming DuckDB query on an already-open
     * session, honoring pre-staged objects, proactive staging, or direct read
     * with transient-ENOMEM local-staging fallback. Any objects newly staged by
     * this call are returned in {@link OpenedQuery#stagedObjects()} for
     * cursor-scoped cleanup, or cleaned up immediately on failure.
     */
    static OpenedQuery openStreamingQuery(
            ParquetObjectAuthorizer authorizer,
            DuckDbResourcePolicy.Session duckSession,
            AuthorizedObjects objects,
            AuthorizedObjects preStaged,
            Function<AuthorizedObjects, ParquetQueryPlan> planFactory,
            String statementLabel) throws Exception {
        PreparedStatement statement = null;
        ResultSet result = null;
        AuthorizedObjects newlyStaged = null;
        try {
            if (preStaged != null) {
                ParquetQueryPlan stagedPlan = planFactory.apply(preStaged);
                statement = ConnectionManager.trackCancellableStatement(
                        duckSession.connection().prepareStatement(stagedPlan.sql()), statementLabel);
                bind(statement, stagedPlan.parameters());
                result = statement.executeQuery();
                return new OpenedQuery(statement, result, preStaged, preStaged);
            }
            if (authorizer.shouldProactivelyStage(objects, duckSession.operationDirectory())) {
                newlyStaged = authorizer.stageAuthorizedObjectsLocally(objects, duckSession.operationDirectory());
                ParquetQueryPlan stagedPlan = planFactory.apply(newlyStaged);
                statement = ConnectionManager.trackCancellableStatement(
                        duckSession.connection().prepareStatement(stagedPlan.sql()), statementLabel);
                bind(statement, stagedPlan.parameters());
                result = statement.executeQuery();
                return new OpenedQuery(statement, result, newlyStaged, newlyStaged);
            }
            try {
                authorizer.maybeInjectDirectReadFault(objects);
                ParquetQueryPlan plan = planFactory.apply(objects);
                statement = ConnectionManager.trackCancellableStatement(
                        duckSession.connection().prepareStatement(plan.sql()), statementLabel);
                bind(statement, plan.parameters());
                result = statement.executeQuery();
                return new OpenedQuery(statement, result, objects, null);
            } catch (Exception directError) {
                if (!isTransientReadMemoryError(directError))
                    throw directError;
                closeAndSuppress(result, directError);
                closeAndSuppress(statement, directError);
                result = null;
                statement = null;
                newlyStaged = authorizer.stageAuthorizedObjectsLocally(objects, duckSession.operationDirectory());
                ParquetQueryPlan stagedPlan = planFactory.apply(newlyStaged);
                statement = ConnectionManager.trackCancellableStatement(
                        duckSession.connection().prepareStatement(stagedPlan.sql()), statementLabel);
                bind(statement, stagedPlan.parameters());
                result = statement.executeQuery();
                return new OpenedQuery(statement, result, newlyStaged, newlyStaged);
            }
        } catch (Exception | Error error) {
            closeAndSuppress(result, error);
            closeAndSuppress(statement, error);
            if (newlyStaged != null)
                ParquetObjectAuthorizer.cleanupStagedBatchObjects(newlyStaged);
            throw error;
        }
    }

    static void throwIfInterruptedOrCancelled() {
        ConnectionManager.throwIfCancellableOperationCancelled();
        if (Thread.currentThread().isInterrupted())
            throw new CancellationException("Archive query thread was interrupted");
    }

    /**
     * Checks cancellation on both sides of a raw DuckDB result-set advance.
     * Statement.cancel() remains responsible for interrupting a next() call
     * that is actively executing inside the driver; the second checkpoint
     * covers results that DuckDB materialized before cancellation arrived.
     */
    static boolean nextCancellable(ResultSet result) throws SQLException {
        throwIfInterruptedOrCancelled();
        boolean available = result.next();
        throwIfInterruptedOrCancelled();
        return available;
    }

    static void closeAndSuppress(AutoCloseable closeable, Throwable primary) {
        if (closeable == null)
            return;
        try {
            closeable.close();
        } catch (Throwable cleanupError) {
            if (cleanupError != primary)
                primary.addSuppressed(cleanupError);
        }
    }

    static Throwable closeAndCollect(AutoCloseable closeable, Throwable failure) {
        if (closeable == null)
            return failure;
        try {
            closeable.close();
        } catch (Throwable cleanupError) {
            if (failure == null)
                return cleanupError;
            if (cleanupError != failure)
                failure.addSuppressed(cleanupError);
        }
        return failure;
    }
}
