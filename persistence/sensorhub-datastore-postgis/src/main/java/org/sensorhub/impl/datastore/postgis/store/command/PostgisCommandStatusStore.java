/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.store.command;

import org.postgresql.util.PGobject;
import org.sensorhub.api.command.*;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.common.BigIdLong;
import org.sensorhub.api.datastore.DataStoreException;
import org.sensorhub.api.datastore.command.*;
import org.sensorhub.api.datastore.system.ISystemDescStore;
import org.sensorhub.impl.datastore.postgis.IdProviderType;
import org.sensorhub.impl.datastore.postgis.builder.ParameterizedQuery;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderCommandStatusStore;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;
import org.sensorhub.impl.datastore.postgis.store.PostgisStore;
import org.sensorhub.impl.datastore.postgis.utils.PostgisUtils;
import org.sensorhub.impl.datastore.postgis.utils.SerializerUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.vast.util.TimeExtent;

import java.io.IOException;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.sensorhub.api.datastore.command.ICommandStatusStore.CommandStatusField.*;


public class PostgisCommandStatusStore extends PostgisStore<QueryBuilderCommandStatusStore> implements ICommandStatusStore {
    private static final Logger logger = LoggerFactory.getLogger(PostgisCommandStoreImpl.class);
    private static final int MAX_RESULT_TEXT_TOKEN_LENGTH = 64;
    PostgisCommandStoreImpl commandStore;

    public PostgisCommandStatusStore(PostgisCommandStoreImpl commandStore, String url, String dbName, String login, String password,
                                     int idScope, IdProviderType dsIdProviderType, boolean useBatch) {
        super(idScope, dsIdProviderType, new QueryBuilderCommandStatusStore(),useBatch);
        this.init(commandStore, url,dbName,login,password);
    }

    protected PostgisCommandStatusStore(PostgisCommandStoreImpl commandStore,
                                        int idScope,
                                        IdProviderType dsIdProviderType,
                                        QueryBuilderCommandStatusStore queryBuilder,
                                        boolean useBatch) {
        super(idScope, dsIdProviderType, queryBuilder, useBatch);
        this.commandStore = commandStore;
        if (commandStore != null) {
            queryBuilder.linkTo(commandStore);
            if (commandStore.getCommandStreams() != null) {
                queryBuilder.linkTo(commandStore.getCommandStreams());
            }
        }
    }

    protected void init(PostgisCommandStoreImpl commandStore, String url, String dbName, String login, String password) {
        super.init(url, dbName, login, password, new String[]{
                queryBuilder.createTableQuery(),
                queryBuilder.createCommandReportTimeIndexQuery(),
                queryBuilder.createReportTimeBrinIndexQuery()
        });
        // PostgisStore.init runs creation scripts only for new tables. Existing
        // deployments also need the lookup and constant-size BRIN indexes after an upgrade.
        try (Connection connection = connectionManager.getConnection()) {
            ensureLookupIndexes(connection);
        } catch (SQLException error) {
            throw new IllegalStateException("Cannot create command status lookup indexes", error);
        }
        this.commandStore = commandStore;
        queryBuilder.linkTo(this.commandStore);
        queryBuilder.linkTo(this.commandStore.getCommandStreams());
    }

    protected void ensureLookupIndexes(Connection connection) throws SQLException {
        PostgisUtils.executeQueries(connection, new String[]{
                queryBuilder.createCommandReportTimeIndexQuery(),
                queryBuilder.createReportTimeBrinIndexQuery()
        });
    }

    @Override
    public String getDatastoreName() {
        return queryBuilder.getStoreTableName();
    }

    protected Connection openCursorConnection() {
        return this.connectionManager.getConnection();
    }

    protected BigId resolveCommandStreamIdFallback(BigId commandId) {
        return commandStore != null ? commandStore.getCommandStreamId(commandId) : null;
    }

    protected ICommandStreamInfo resolveCommandStreamInfo(BigId commandStreamId) {
        if (commandStore == null || commandStore.getCommandStreams() == null) {
            return null;
        }
        return commandStore.getCommandStreams().get(new CommandStreamKey(commandStreamId));
    }

    protected int commandStreamIdScope() {
        return commandStore != null ? commandStore.idScope : idScope;
    }

    @Override
    public Stream<Entry<BigId, ICommandStatus>> selectEntries(CommandStatusFilter filter, Set<CommandStatusField> fields) {
        CommandStatusFilter effectiveFilter = filter != null ? filter : selectAllFilter();
        long limit = effectiveFilter.getLimit();
        if (limit <= 0L) {
            return Stream.empty();
        }

        Set<CommandStatusField> hashSet;
        if (fields != null && !fields.isEmpty()) {
            hashSet = new HashSet<>(fields);
            hashSet.add(COMMAND_ID);
        } else {
            hashSet = null;
        }

        ParameterizedQuery query = queryBuilder.createParameterizedSelectEntriesQuery(effectiveFilter, hashSet);
        if (logger.isDebugEnabled()) {
            logger.debug(query.sql());
        }
        CommandStatusCursorIterator iterator = new CommandStatusCursorIterator(
                this::openCursorConnection,
                query,
                limit,
                STREAM_FETCH_SIZE,
                (resultSet, columns) -> resultSetToEntry(resultSet, fields, columns),
                effectiveFilter.getValuePredicate());
        return StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED | Spliterator.NONNULL),
                        false)
                .onClose(iterator::close);
    }

    /**
     * Zero-index SQL pushdown for case- and separator-insensitive alphanumeric
     * substring search against {@code commandstatus.result::text}. Joins
     * {@code command} directly without a {@code MATERIALIZED} CTE so PostgreSQL
     * streams a zero-spill parallel scan (eliminating temp-disk spills on broad
     * multi-year searches) while projecting {@code command.commandStreamID} for
     * N+1-free result deserialization.
     *
     * <p>Falls back cleanly to {@link #selectEntries(CommandStatusFilter)} when
     * {@code normalizedAlnumToken} is invalid or when {@code filter} contains
     * clauses not handled by the pushdown fast path.</p>
     */
    public Stream<Entry<BigId, ICommandStatus>> selectEntriesMatchingResultText(
            CommandStatusFilter filter,
            String normalizedAlnumToken,
            boolean orderedNewestFirst,
            int maxRows) {
        CommandStatusFilter effectiveFilter = filter != null ? filter : selectAllFilter();
        long filterLimit = effectiveFilter.getLimit();
        if (filterLimit <= 0L) {
            return Stream.empty();
        }
        String token = normalizeAlnumToken(normalizedAlnumToken);
        if (token == null) {
            return selectEntries(effectiveFilter);
        }
        long effectiveLimit = maxRows > 0 ? Math.min(filterLimit, (long) maxRows) : filterLimit;
        long sqlLimit = effectiveFilter.getValuePredicate() == null ? effectiveLimit : Long.MAX_VALUE;
        String likePattern = buildSeparatorTolerantLikePattern(token);
        ParameterizedQuery query = queryBuilder.createParameterizedSelectEntriesMatchingResultTextQuery(
                effectiveFilter, likePattern, orderedNewestFirst, sqlLimit);
        if (query == null) {
            return selectEntries(effectiveFilter);
        }
        if (logger.isDebugEnabled()) {
            logger.debug(query.sql());
        }
        // Use non-cursor mode (fetchSize = 0, keeping autoCommit = true) so
        // PostgreSQL enables Parallel Seq Scan + top-N heapsort instead of
        // forcing a single-worker server-side portal cursor.
        CommandStatusCursorIterator iterator = new CommandStatusCursorIterator(
                this::openCursorConnection,
                query,
                effectiveLimit,
                0,
                (resultSet, columns) -> resultSetToEntry(resultSet, null, columns),
                effectiveFilter.getValuePredicate());
        return StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED | Spliterator.NONNULL),
                        false)
                .onClose(iterator::close);
    }

    /**
     * Zero-index SQL pushdown for selecting command status rows whose JSON
     * {@code result} contains a non-blank value for {@code jsonFieldName}
     * (either under {@code inlineRecords[0].<field>} or at top-level
     * {@code <field>}), with top-N ordering and limit applied in PostgreSQL
     * after any {@code command} join predicates.
     *
     * <p>Falls back cleanly to {@link #selectEntries(CommandStatusFilter)} when
     * {@code jsonFieldName} is invalid (must be 1..64 characters matching
     * {@code [A-Za-z0-9_]+}) or when {@code filter} contains clauses not handled
     * by the pushdown fast path.</p>
     */
    public Stream<Entry<BigId, ICommandStatus>> selectEntriesWithNonEmptyJsonField(
            CommandStatusFilter filter,
            String jsonFieldName,
            boolean orderedNewestFirst,
            int maxRows) {
        CommandStatusFilter effectiveFilter = filter != null ? filter : selectAllFilter();
        long filterLimit = effectiveFilter.getLimit();
        if (filterLimit <= 0L) {
            return Stream.empty();
        }
        if (!QueryBuilderCommandStatusStore.isValidJsonFieldName(jsonFieldName)) {
            return selectEntries(effectiveFilter);
        }
        long effectiveLimit = maxRows > 0 ? Math.min(filterLimit, (long) maxRows) : filterLimit;
        long sqlLimit = effectiveFilter.getValuePredicate() == null ? effectiveLimit : Long.MAX_VALUE;
        ParameterizedQuery directQuery = queryBuilder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                effectiveFilter, jsonFieldName, orderedNewestFirst, sqlLimit);
        if (directQuery == null) {
            return selectEntries(effectiveFilter);
        }
        ParameterizedQuery probeQuery = null;
        long probeLimit = 0L;
        if (effectiveFilter.getValuePredicate() == null && sqlLimit > 0L && sqlLimit <= 2_000L) {
            probeLimit = Math.min(Math.max(sqlLimit * 16L, 4_096L), 32_768L);
            probeQuery = queryBuilder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                    effectiveFilter, jsonFieldName, orderedNewestFirst, sqlLimit, probeLimit);
        }
        if (probeQuery == null) {
            if (logger.isDebugEnabled()) {
                logger.debug(directQuery.sql());
            }
            // Use non-cursor mode (fetchSize = 0, keeping autoCommit = true) so
            // PostgreSQL enables Parallel Seq Scan + top-N heapsort instead of
            // forcing a single-worker server-side portal cursor.
            CommandStatusCursorIterator iterator = new CommandStatusCursorIterator(
                    this::openCursorConnection,
                    directQuery,
                    effectiveLimit,
                    0,
                    (resultSet, columns) -> resultSetToEntry(resultSet, null, columns),
                    effectiveFilter.getValuePredicate());
            return StreamSupport.stream(
                            Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED | Spliterator.NONNULL),
                            false)
                    .onClose(iterator::close);
        }
        if (logger.isDebugEnabled()) {
            logger.debug(probeQuery.sql());
        }
        TopKProbeCommandStatusIterator iterator = new TopKProbeCommandStatusIterator(
                this::openCursorConnection,
                probeQuery,
                probeLimit,
                directQuery,
                effectiveLimit,
                (resultSet, columns) -> resultSetToEntry(resultSet, null, columns));
        return StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED | Spliterator.NONNULL),
                        false)
                .onClose(iterator::close);
    }

    /**
     * Zero-index SQL pushdown for case- and separator-insensitive alphanumeric
     * substring search scoped strictly to a single JSON {@code result} field
     * ({@code inlineRecords[0].<field>} or top-level {@code <field>}), with
     * ordering and limit applied in PostgreSQL after any {@code command} join
     * predicates.
     *
     * <p>Unlike {@link #selectEntriesMatchingResultText}, matching is confined
     * to {@code jsonFieldName} rather than the entire serialized JSON payload,
     * eliminating false-positive matches against unrelated JSON keys and values
     * (such as {@code occupancyObsId} or {@code inlineRecords}) while likewise
     * using a zero-spill direct-join plan without a {@code MATERIALIZED} CTE.</p>
     *
     * <p>Falls back cleanly to {@link #selectEntries(CommandStatusFilter)} when
     * {@code jsonFieldName} or {@code normalizedAlnumToken} is invalid or when
     * {@code filter} contains clauses not handled by the pushdown fast path.</p>
     */
    public Stream<Entry<BigId, ICommandStatus>> selectEntriesMatchingNormalizedJsonField(
            CommandStatusFilter filter,
            String jsonFieldName,
            String normalizedAlnumToken,
            boolean orderedNewestFirst,
            int maxRows) {
        CommandStatusFilter effectiveFilter = filter != null ? filter : selectAllFilter();
        long filterLimit = effectiveFilter.getLimit();
        if (filterLimit <= 0L) {
            return Stream.empty();
        }
        if (!QueryBuilderCommandStatusStore.isValidJsonFieldName(jsonFieldName)) {
            return selectEntries(effectiveFilter);
        }
        String token = normalizeAlnumToken(normalizedAlnumToken);
        if (token == null) {
            return selectEntries(effectiveFilter);
        }
        long effectiveLimit = maxRows > 0 ? Math.min(filterLimit, (long) maxRows) : filterLimit;
        long sqlLimit = effectiveFilter.getValuePredicate() == null ? effectiveLimit : Long.MAX_VALUE;
        String ilikeSeparatorPattern = buildSeparatorTolerantLikePattern(token);
        String normalizedSubstringPattern = "%" + token + "%";
        ParameterizedQuery query = queryBuilder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                effectiveFilter,
                jsonFieldName,
                ilikeSeparatorPattern,
                normalizedSubstringPattern,
                orderedNewestFirst,
                sqlLimit);
        if (query == null) {
            return selectEntries(effectiveFilter);
        }
        if (logger.isDebugEnabled()) {
            logger.debug(query.sql());
        }
        // Use non-cursor mode (fetchSize = 0, keeping autoCommit = true) so
        // PostgreSQL enables Parallel Seq Scan + top-N heapsort instead of
        // forcing a single-worker server-side portal cursor.
        CommandStatusCursorIterator iterator = new CommandStatusCursorIterator(
                this::openCursorConnection,
                query,
                effectiveLimit,
                0,
                (resultSet, columns) -> resultSetToEntry(resultSet, null, columns),
                effectiveFilter.getValuePredicate());
        return StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED | Spliterator.NONNULL),
                        false)
                .onClose(iterator::close);
    }

    private static String normalizeAlnumToken(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty() || trimmed.length() > MAX_RESULT_TEXT_TOKEN_LENGTH) {
            return null;
        }
        String upper = trimmed.toUpperCase(Locale.ROOT);
        for (int i = 0; i < upper.length(); i++) {
            char c = upper.charAt(i);
            boolean valid = (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9');
            if (!valid) {
                return null;
            }
        }
        return upper;
    }

    private static String buildSeparatorTolerantLikePattern(String upperAlnumToken) {
        StringBuilder pattern = new StringBuilder(upperAlnumToken.length() * 2 + 1);
        pattern.append('%');
        for (int i = 0; i < upperAlnumToken.length(); i++) {
            pattern.append(upperAlnumToken.charAt(i)).append('%');
        }
        return pattern.toString();
    }

    private Entry<BigId, ICommandStatus> resultSetToEntry(
            ResultSet resultSet,
            Set<ICommandStatusStore.CommandStatusField> fields,
            CommandStatusColumns columns) {
        try {
            var cmdStatusBuilder = new CommandStatus.Builder();

            long idAsLong = columns.idCol > 0 ? resultSet.getLong(columns.idCol) : resultSet.getLong("id");
            BigId id = BigId.fromLong(idScope, idAsLong);
            boolean hasRequestedFields = fields != null && !fields.isEmpty();
            BigId commandId = null;
            if (columns.commandIdCol > 0) {
                long commandIdAsLong = resultSet.getLong(columns.commandIdCol);
                if (!resultSet.wasNull()) {
                    commandId = BigId.fromLong(idScope, commandIdAsLong);
                    cmdStatusBuilder.withCommand(commandId);
                }
            }

            if (columns.progressCol > 0) {
                int progress = resultSet.getInt(columns.progressCol);
                if (!resultSet.wasNull() && progress >= -1) {
                    cmdStatusBuilder.withProgress(progress);
                }
            }

            if (columns.reportTimeCol > 0) {
                Timestamp reportTime = resultSet.getTimestamp(columns.reportTimeCol);
                if (!resultSet.wasNull() && reportTime != null) {
                    cmdStatusBuilder.withReportTime(reportTime.toInstant());
                }
            }

            if (columns.statusCodeCol > 0) {
                String statusCode = resultSet.getString(columns.statusCodeCol);
                if (!resultSet.wasNull() && statusCode != null) {
                    cmdStatusBuilder.withStatusCode(ICommandStatus.CommandStatusCode.valueOf(statusCode));
                }
            }

            if ((!hasRequestedFields || fields.contains(EXEC_TIME)) && columns.execTimeCol > 0) {
                PGobject pgRange = (PGobject) resultSet.getObject(columns.execTimeCol);
                if (!resultSet.wasNull() && pgRange != null) {
                    Instant[] execTime = getInstantArray(pgRange);
                    cmdStatusBuilder.withExecutionTime(TimeExtent.period(execTime[0], execTime[1]));
                }
            }

            if (columns.messageCol > 0) {
                String message = resultSet.getString(columns.messageCol);
                if (!resultSet.wasNull() && message != null && !message.isEmpty()) {
                    cmdStatusBuilder.withMessage(message);
                }
            }

            if (columns.resultCol > 0) {
                String resultJson = resultSet.getString(columns.resultCol);
                if (!resultSet.wasNull() && resultJson != null && !resultJson.isBlank()) {
                    BigId commandStreamId = null;
                    if (columns.hasCmdStreamIdCol) {
                        long projectedStreamId = resultSet.getLong(columns.cmdStreamIdCol);
                        if (!resultSet.wasNull()) {
                            commandStreamId = BigId.fromLong(commandStreamIdScope(), projectedStreamId);
                        }
                    }
                    if (commandStreamId == null && commandId != null) {
                        commandStreamId = resolveCommandStreamIdFallback(commandId);
                    }
                    ICommandResult cmdResult;
                    if (commandStreamId != null) {
                        ICommandStreamInfo commandStreamInfo = resolveCommandStreamInfo(commandStreamId);
                        cmdResult = commandStreamInfo != null
                                ? SerializerUtils.readICommandResultJson(resultJson, commandStreamInfo)
                                : SerializerUtils.readICommandResultJson(resultJson);
                    } else {
                        cmdResult = SerializerUtils.readICommandResultJson(resultJson);
                    }
                    cmdStatusBuilder.withResult(cmdResult);
                }
            }

            return Map.entry(id, cmdStatusBuilder.build());
        } catch (Exception ex) {
            throw new RuntimeException("Cannot parse resultSet to CommandStatus", ex);
        }
    }

    static final class CommandStatusColumns {
        final int idCol;
        final int commandIdCol;
        final int progressCol;
        final int reportTimeCol;
        final int statusCodeCol;
        final int execTimeCol;
        final int messageCol;
        final int resultCol;
        final int cmdStreamIdCol;
        final boolean hasCmdStreamIdCol;
        final int probeRowsCol;

        private CommandStatusColumns(
                int idCol,
                int commandIdCol,
                int progressCol,
                int reportTimeCol,
                int statusCodeCol,
                int execTimeCol,
                int messageCol,
                int resultCol,
                int cmdStreamIdCol,
                int probeRowsCol) {
            this.idCol = idCol;
            this.commandIdCol = commandIdCol;
            this.progressCol = progressCol;
            this.reportTimeCol = reportTimeCol;
            this.statusCodeCol = statusCodeCol;
            this.execTimeCol = execTimeCol;
            this.messageCol = messageCol;
            this.resultCol = resultCol;
            this.cmdStreamIdCol = cmdStreamIdCol;
            this.hasCmdStreamIdCol = cmdStreamIdCol > 0;
            this.probeRowsCol = probeRowsCol;
        }

        static CommandStatusColumns fromMetaData(ResultSetMetaData metaData) throws SQLException {
            int idCol = -1;
            int commandIdCol = -1;
            int progressCol = -1;
            int reportTimeCol = -1;
            int statusCodeCol = -1;
            int execTimeCol = -1;
            int messageCol = -1;
            int resultCol = -1;
            int cmdStreamIdCol = -1;
            int probeRowsCol = -1;

            if (metaData != null) {
                int count = metaData.getColumnCount();
                for (int i = 1; i <= count; i++) {
                    String label = metaData.getColumnLabel(i);
                    if (label == null || label.isEmpty()) {
                        label = metaData.getColumnName(i);
                    }
                    if (label == null) {
                        continue;
                    }
                    switch (label.toLowerCase(Locale.ROOT)) {
                        case "id" -> {
                            if (idCol < 0) idCol = i;
                        }
                        case "commandid" -> {
                            if (commandIdCol < 0) commandIdCol = i;
                        }
                        case "progress" -> {
                            if (progressCol < 0) progressCol = i;
                        }
                        case "reporttime" -> {
                            if (reportTimeCol < 0) reportTimeCol = i;
                        }
                        case "statuscode" -> {
                            if (statusCodeCol < 0) statusCodeCol = i;
                        }
                        case "executiontime" -> {
                            if (execTimeCol < 0) execTimeCol = i;
                        }
                        case "message" -> {
                            if (messageCol < 0) messageCol = i;
                        }
                        case "result" -> {
                            if (resultCol < 0) resultCol = i;
                        }
                        case QueryBuilderCommandStatusStore.PROJECTED_COMMAND_STREAM_ID_COLUMN -> {
                            if (cmdStreamIdCol < 0) cmdStreamIdCol = i;
                        }
                        case QueryBuilderCommandStatusStore.PROBE_ROW_COUNT_COLUMN -> {
                            if (probeRowsCol < 0) probeRowsCol = i;
                        }
                        default -> {
                        }
                    }
                }
            }
            return new CommandStatusColumns(
                    idCol, commandIdCol, progressCol, reportTimeCol,
                    statusCodeCol, execTimeCol, messageCol, resultCol, cmdStreamIdCol, probeRowsCol);
        }
    }

    /**
     * Lazy two-phase iterator for broad bounded {@code IS_NOT_EMPTY} queries:
     * runs the Phase-1 top-K thin-tuple probe on first consumption (releasing
     * the connection immediately) and delegates to the exact full-table
     * direct-join query only if the probe was truncated before reaching
     * {@code limit} matches.
     */
    static final class TopKProbeCommandStatusIterator implements Iterator<Entry<BigId, ICommandStatus>>, AutoCloseable {
        private final Supplier<Connection> connectionSupplier;
        private final ParameterizedQuery probeQuery;
        private final long probeLimit;
        private final ParameterizedQuery fallbackQuery;
        private final long limit;
        private final BiFunction<ResultSet, CommandStatusColumns, Entry<BigId, ICommandStatus>> rowMapper;

        private boolean initialized = false;
        private volatile boolean closed = false;
        private Iterator<Entry<BigId, ICommandStatus>> bufferedDelegate;
        private CommandStatusCursorIterator fallbackDelegate;

        TopKProbeCommandStatusIterator(
                Supplier<Connection> connectionSupplier,
                ParameterizedQuery probeQuery,
                long probeLimit,
                ParameterizedQuery fallbackQuery,
                long limit,
                BiFunction<ResultSet, CommandStatusColumns, Entry<BigId, ICommandStatus>> rowMapper) {
            this.connectionSupplier = connectionSupplier;
            this.probeQuery = probeQuery;
            this.probeLimit = probeLimit;
            this.fallbackQuery = fallbackQuery;
            this.limit = limit;
            this.rowMapper = rowMapper;
        }

        private void initializeIfNeeded() {
            if (initialized || closed) {
                return;
            }
            initialized = true;
            long[] observedProbeRows = {-1L};
            List<Entry<BigId, ICommandStatus>> collected = new ArrayList<>((int) Math.min(limit, 256L));
            try (CommandStatusCursorIterator probeIter = new CommandStatusCursorIterator(
                    connectionSupplier,
                    probeQuery,
                    limit,
                    0,
                    (rs, cols) -> {
                        if (observedProbeRows[0] < 0L && cols.probeRowsCol > 0) {
                            try {
                                long count = rs.getLong(cols.probeRowsCol);
                                if (!rs.wasNull()) {
                                    observedProbeRows[0] = count;
                                }
                            } catch (SQLException ignored) {
                            }
                        }
                        return rowMapper.apply(rs, cols);
                    },
                    null)) {
                while (!closed && probeIter.hasNext()) {
                    collected.add(probeIter.next());
                }
            }
            if (closed) {
                return;
            }
            boolean exhaustive = collected.size() >= limit
                    || (observedProbeRows[0] >= 0L && observedProbeRows[0] < probeLimit);
            if (exhaustive) {
                this.bufferedDelegate = collected.iterator();
            } else {
                this.fallbackDelegate = new CommandStatusCursorIterator(
                        connectionSupplier, fallbackQuery, limit, 0, rowMapper, null);
            }
        }

        @Override
        public boolean hasNext() {
            if (closed) {
                return false;
            }
            initializeIfNeeded();
            if (closed) {
                return false;
            }
            if (bufferedDelegate != null) {
                return bufferedDelegate.hasNext();
            }
            return fallbackDelegate != null && fallbackDelegate.hasNext();
        }

        @Override
        public Entry<BigId, ICommandStatus> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            if (bufferedDelegate != null) {
                return bufferedDelegate.next();
            }
            return fallbackDelegate.next();
        }

        @Override
        public void close() {
            closed = true;
            CommandStatusCursorIterator fb = fallbackDelegate;
            fallbackDelegate = null;
            bufferedDelegate = null;
            if (fb != null) {
                fb.close();
            }
        }
    }

    /**
     * JDBC iterator for command status rows supporting both cursor mode
     * ({@code fetchSize > 0}) and non-cursor parallel-query mode
     * ({@code fetchSize <= 0}).
     *
     * <p>When {@code fetchSize > 0}, switches the connection to
     * {@code autoCommit=false} and configures a PostgreSQL server-side portal
     * cursor so unbounded multi-year report scans stream in {@code O(1)} heap.
     * When {@code fetchSize <= 0}, leaves {@code autoCommit} and statement
     * {@code fetchSize} untouched so PostgreSQL can plan Parallel Seq Scans.
     * In both modes, guarantees idempotent reverse-order JDBC cleanup (closing
     * {@link ResultSet} and {@link PreparedStatement}, freeing any bound SQL
     * {@link Array}s, rolling back/restoring {@code autoCommit} when cursor
     * mode started a transaction, and closing {@link Connection}) on
     * exhaustion, explicit stream close, limit completion, or any exception.</p>
     */
    static final class CommandStatusCursorIterator implements Iterator<Entry<BigId, ICommandStatus>>, AutoCloseable {
        private final Supplier<Connection> connectionSupplier;
        private final ParameterizedQuery query;
        private final long limit;
        private final int fetchSize;
        private final BiFunction<ResultSet, CommandStatusColumns, Entry<BigId, ICommandStatus>> rowMapper;
        private final Predicate<ICommandStatus> valuePredicate;

        private final Object closeLock = new Object();
        private Connection connection;
        private boolean previousAutoCommit = true;
        private boolean transactionStarted = false;
        private PreparedStatement statement;
        private List<Array> boundArrays;
        private ResultSet resultSet;
        private CommandStatusColumns columns;

        private boolean opened = false;
        private volatile boolean closed = false;
        private long emittedCount = 0L;
        private Entry<BigId, ICommandStatus> nextEntry = null;

        CommandStatusCursorIterator(
                Supplier<Connection> connectionSupplier,
                ParameterizedQuery query,
                long limit,
                int fetchSize,
                BiFunction<ResultSet, CommandStatusColumns, Entry<BigId, ICommandStatus>> rowMapper,
                Predicate<ICommandStatus> valuePredicate) {
            this.connectionSupplier = connectionSupplier;
            this.query = query;
            this.limit = limit;
            this.fetchSize = fetchSize;
            this.rowMapper = rowMapper;
            this.valuePredicate = valuePredicate;
        }

        private void openIfNeeded() {
            if (opened || closed) {
                return;
            }
            opened = true;
            try {
                ConnectionManager.throwIfCancellableOperationCancelled();
                Connection conn = connectionSupplier.get();
                if (conn == null) {
                    throw new IllegalStateException("Connection supplier returned null");
                }
                synchronized (closeLock) {
                    if (closed) {
                        closeDetachedConnection(conn, false, true);
                        return;
                    }
                    this.connection = conn;
                }
                if (fetchSize > 0) {
                    boolean prevAutoCommit = conn.getAutoCommit();
                    conn.setAutoCommit(false);
                    synchronized (closeLock) {
                        if (closed) {
                            // close() already owns and closes this.connection
                            return;
                        }
                        this.previousAutoCommit = prevAutoCommit;
                        this.transactionStarted = true;
                    }
                }
                PreparedStatement stmt = conn.prepareStatement(
                        query.sql(),
                        ResultSet.TYPE_FORWARD_ONLY,
                        ResultSet.CONCUR_READ_ONLY);
                synchronized (closeLock) {
                    if (closed) {
                        closeDetachedStatement(stmt);
                        return;
                    }
                    this.statement = stmt;
                }
                if (fetchSize > 0) {
                    stmt.setFetchSize(fetchSize);
                }
                List<Array> arrays = query.bindWithArrays(conn, stmt);
                if (!arrays.isEmpty()) {
                    synchronized (closeLock) {
                        if (closed) {
                            freeDetachedArrays(arrays);
                            return;
                        }
                        this.boundArrays = arrays;
                    }
                }
                ResultSet rs = stmt.executeQuery();
                synchronized (closeLock) {
                    if (closed) {
                        closeDetachedResultSet(rs);
                        return;
                    }
                    this.resultSet = rs;
                }
                this.columns = CommandStatusColumns.fromMetaData(rs.getMetaData());
            } catch (RuntimeException e) {
                closeInternal(e);
                throw e;
            } catch (SQLException e) {
                RuntimeException wrapped = new RuntimeException("Failed to open command status cursor", e);
                closeInternal(wrapped);
                throw wrapped;
            } catch (Error e) {
                closeInternal(e);
                throw e;
            }
        }

        @Override
        public boolean hasNext() {
            if (nextEntry != null) {
                return true;
            }
            if (closed) {
                return false;
            }
            if (emittedCount >= limit) {
                close();
                return false;
            }
            openIfNeeded();
            ResultSet rs = this.resultSet;
            if (closed || rs == null) {
                return false;
            }
            try {
                while (rs.next()) {
                    ConnectionManager.throwIfCancellableOperationCancelled();
                    Entry<BigId, ICommandStatus> candidate = rowMapper.apply(rs, columns);
                    if (candidate != null && (valuePredicate == null || valuePredicate.test(candidate.getValue()))) {
                        nextEntry = candidate;
                        return true;
                    }
                }
                close();
                return false;
            } catch (RuntimeException e) {
                closeInternal(e);
                throw e;
            } catch (SQLException e) {
                RuntimeException wrapped = new RuntimeException("Failed while streaming command status rows", e);
                closeInternal(wrapped);
                throw wrapped;
            } catch (Error e) {
                closeInternal(e);
                throw e;
            }
        }

        @Override
        public Entry<BigId, ICommandStatus> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Entry<BigId, ICommandStatus> current = nextEntry;
            nextEntry = null;
            emittedCount++;
            if (emittedCount >= limit) {
                close();
            }
            return current;
        }

        @Override
        public void close() {
            closeInternal(null);
        }

        private void closeInternal(Throwable primaryError) {
            ResultSet rsToClose;
            PreparedStatement stmtToClose;
            List<Array> arraysToFree;
            Connection connToClose;
            boolean rollbackAndRestore;
            boolean autoCommitToRestore;
            synchronized (closeLock) {
                if (closed) {
                    return;
                }
                closed = true;
                nextEntry = null;
                rsToClose = this.resultSet;
                stmtToClose = this.statement;
                arraysToFree = this.boundArrays;
                connToClose = this.connection;
                rollbackAndRestore = this.transactionStarted;
                autoCommitToRestore = this.previousAutoCommit;
                this.resultSet = null;
                this.statement = null;
                this.boundArrays = null;
                this.connection = null;
                this.transactionStarted = false;
            }
            Throwable firstFailure = null;
            if (rsToClose != null) {
                try {
                    rsToClose.close();
                } catch (Throwable t) {
                    firstFailure = recordCloseFailure(primaryError, firstFailure, t);
                }
            }
            if (stmtToClose != null) {
                try {
                    stmtToClose.close();
                } catch (Throwable t) {
                    firstFailure = recordCloseFailure(primaryError, firstFailure, t);
                }
            }
            if (arraysToFree != null) {
                for (Array array : arraysToFree) {
                    try {
                        array.free();
                    } catch (Throwable t) {
                        firstFailure = recordCloseFailure(primaryError, firstFailure, t);
                    }
                }
            }
            if (connToClose != null) {
                if (rollbackAndRestore) {
                    try {
                        connToClose.rollback();
                    } catch (Throwable t) {
                        firstFailure = recordCloseFailure(primaryError, firstFailure, t);
                    }
                    try {
                        connToClose.setAutoCommit(autoCommitToRestore);
                    } catch (Throwable t) {
                        firstFailure = recordCloseFailure(primaryError, firstFailure, t);
                    }
                }
                try {
                    connToClose.close();
                } catch (Throwable t) {
                    firstFailure = recordCloseFailure(primaryError, firstFailure, t);
                }
            }
            if (primaryError == null && firstFailure != null) {
                logger.debug("Error closing command status cursor resources", firstFailure);
            }
        }

        private static Throwable recordCloseFailure(Throwable primaryError, Throwable firstFailure, Throwable failure) {
            if (primaryError != null) {
                primaryError.addSuppressed(failure);
                return firstFailure;
            }
            if (firstFailure == null) {
                return failure;
            }
            firstFailure.addSuppressed(failure);
            return firstFailure;
        }

        private static void closeDetachedResultSet(ResultSet rs) {
            try {
                rs.close();
            } catch (Throwable t) {
                logger.debug("Error closing detached command status result set", t);
            }
        }

        private static void closeDetachedStatement(PreparedStatement stmt) {
            try {
                stmt.close();
            } catch (Throwable t) {
                logger.debug("Error closing detached command status statement", t);
            }
        }

        private static void freeDetachedArrays(List<Array> arrays) {
            for (Array array : arrays) {
                try {
                    array.free();
                } catch (Throwable t) {
                    logger.debug("Error freeing detached command status SQL array", t);
                }
            }
        }

        private static void closeDetachedConnection(Connection conn, boolean rollbackAndRestore, boolean prevAutoCommit) {
            if (rollbackAndRestore) {
                try {
                    conn.rollback();
                } catch (Throwable t) {
                    logger.debug("Error rolling back detached command status connection", t);
                }
                try {
                    conn.setAutoCommit(prevAutoCommit);
                } catch (Throwable t) {
                    logger.debug("Error restoring autoCommit on detached command status connection", t);
                }
            }
            try {
                conn.close();
            } catch (Throwable t) {
                logger.debug("Error closing detached command status connection", t);
            }
        }
    }

    @Override
    public void commit() throws DataStoreException {}

    protected ICommandStreamInfo getContext(ICommandStatus status) {
        var cmdId = status.getCommandID();
        var cmdStreamId = cmdId != null ? commandStore.getCommandStreamId(cmdId) : null;
        if (cmdStreamId == null) {
            return null;
        }
        var cmdStreamKey = new CommandStreamKey(cmdStreamId);
        return commandStore.getCommandStreams().get(cmdStreamKey);
    }

    private PGobject serializeResultJson(ICommandStatus rec) throws SQLException, IOException {
        if (rec.getResult() == null) {
            return null;
        }
        ICommandResult result = rec.getResult();
        String objectAsJson;
        if (result.getInlineRecords() != null && !result.getInlineRecords().isEmpty()) {
            ICommandStreamInfo csInfo = getContext(rec);
            objectAsJson = csInfo != null
                    ? SerializerUtils.writeICommandResultJson(result, csInfo)
                    : SerializerUtils.writeICommandResultJson(result);
        } else {
            objectAsJson = SerializerUtils.writeICommandResultJson(result);
        }
        PGobject jsonObject = new PGobject();
        jsonObject.setType("json");
        jsonObject.setValue(objectAsJson);
        return jsonObject;
    }

    protected PGobject createPGObjectExecTime(TimeExtent timeExtent) throws SQLException {
        PGobject range = new PGobject();
        range.setType("tsrange");  // type PostgreSQL
        String startRangeValue;
        String endRangeValue;

        if (timeExtent == null) {
            startRangeValue = "-infinity";
            endRangeValue = "infinity";
        } else if (timeExtent.beginsNow()) {
            startRangeValue = "-infinity";
            endRangeValue = PostgisUtils.writeInstantToString(timeExtent.end(), false);
        } else if (timeExtent.endsNow()) {
            endRangeValue = "infinity";
            startRangeValue = PostgisUtils.writeInstantToString(timeExtent.begin(), false);
        } else {
            startRangeValue = PostgisUtils.writeInstantToString(timeExtent.begin(), false);
            endRangeValue = PostgisUtils.writeInstantToString(timeExtent.end(), false);
        }
        range.setValue("[\"" + startRangeValue + "\",\"" + endRangeValue + "\"]");
        return range;
    }

    @Override
    public BigId add(ICommandStatus rec) {
        final PGobject jsonObject;
        try {
            jsonObject = serializeResultJson(rec);
        } catch (Exception e) {
            throw new RuntimeException("Cannot insert command", e);
        }
        try (Connection connection1 = this.connectionManager.getConnection()) {
            try (PreparedStatement preparedStatement = connection1.prepareStatement(queryBuilder.insertCommandQuery(), Statement.RETURN_GENERATED_KEYS)) {
                // command ID
                preparedStatement.setLong(1, rec.getCommandID().getIdAsLong());

                // progress
                preparedStatement.setInt(2, rec.getProgress());

                // report time
                preparedStatement.setTimestamp(3, Timestamp.from(rec.getReportTime()));

                // status code
                preparedStatement.setString(4, String.valueOf(rec.getStatusCode()));

                // exec time
                if (rec.getExecutionTime() != null) {
                    preparedStatement.setObject(5, createPGObjectExecTime(rec.getExecutionTime()));
                } else {
                    preparedStatement.setNull(5, Types.OTHER);
                }

                // message
                if (rec.getMessage() != null) {
                    preparedStatement.setString(6,  rec.getMessage());
                } else {
                    preparedStatement.setNull(6, Types.VARCHAR);
                }

                // command result
                if (jsonObject != null) {
                    preparedStatement.setObject(7, jsonObject);
                } else {
                    preparedStatement.setNull(7, Types.OTHER);
                }

                int rows = preparedStatement.executeUpdate();
                if (rows > 0) {
                    try (ResultSet rs = preparedStatement.getGeneratedKeys()) {
                        long generatedKey = 0;
                        if (rs.next()) {
                            generatedKey = rs.getLong(1);
                        }
                        return BigId.fromLong(idScope, generatedKey);
                    }
                } else {
                    throw new RuntimeException("Cannot insert command ");
                }
            } catch (Exception e) {
                throw new RuntimeException("Cannot insert command", e);
            }
        } catch (Exception e) {
            throw new RuntimeException("Cannot insert command", e);
        }
    }

    public static Instant[] getInstantArray(PGobject pgRange) {
        String rangeStr = pgRange.getValue();
        String inner = rangeStr.substring(1, rangeStr.length() - 1);
        String[] parts = inner.split(",", 2);
        String startStr = parts[0].trim().replaceAll("\"","").replace(" ", "T");
        String endStr = parts[0].trim().replaceAll("\"","").replace(" ", "T");

        if (!startStr.endsWith("Z") &&  !endStr.endsWith("Z")) {
            startStr = startStr + "Z";
            endStr = endStr + "Z";
        }

        return new Instant[]{Instant.parse(startStr), Instant.parse(endStr)};
    }

    @Override
    public ICommandStatus get(Object o) {
        if (!(o instanceof BigId)) {
            throw new UnsupportedOperationException("Get operation is not supported with argument != BigId key, got=" + o.getClass());
        }
        BigId key = (BigId) o;
        CommandStatus.CommandStatusBuilder<?, ?> cmdStatusBuilder = null;
        long cmdId = 0L;
        String resultJson = null;
        try (Connection connection = this.connectionManager.getConnection();
             PreparedStatement preparedStatement = connection.prepareStatement(queryBuilder.selectByIdQuery())) {
            preparedStatement.setLong(1, key.getIdAsLong());
            try (ResultSet resultSet = preparedStatement.executeQuery()) {
                if (resultSet.next()) {
                    cmdStatusBuilder = new CommandStatus.Builder();

                    // command ID
                    cmdId = resultSet.getLong(String.valueOf(COMMAND_ID));
                    cmdStatusBuilder.withCommand(new BigIdLong(commandStore.idScope, cmdId));

                    // progress
                    int progress = resultSet.getInt("progress");
                    cmdStatusBuilder.withProgress(!resultSet.wasNull() ? progress : -1);

                    // required
                    Timestamp reportTime = resultSet.getTimestamp(String.valueOf(REPORT_TIME));
                    if (!resultSet.wasNull()) {
                        cmdStatusBuilder.withReportTime(reportTime.toInstant());
                    }

                    String statusCode = resultSet.getString(String.valueOf(STATUS_CODE));
                    if (!resultSet.wasNull()) {
                        cmdStatusBuilder.withStatusCode(ICommandStatus.CommandStatusCode.valueOf(statusCode));
                    }

                    PGobject pgRange = (PGobject) resultSet.getObject(String.valueOf(EXEC_TIME));
                    if (!resultSet.wasNull()) {
                        Instant[] execTime = getInstantArray(pgRange);
                        cmdStatusBuilder.withExecutionTime(TimeExtent.period(execTime[0], execTime[1]));
                    }

                    String message = resultSet.getString("message");
                    if (!resultSet.wasNull() && message != null && !message.isEmpty()) {
                        cmdStatusBuilder.withMessage(message);
                    }

                    String rawResult = resultSet.getString("result");
                    if (!resultSet.wasNull()) {
                        resultJson = rawResult;
                    }
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        if (cmdStatusBuilder == null) {
            return null;
        }
        if (resultJson != null && !resultJson.isBlank()) {
            try {
                ICommandResult cmdResult;
                BigId cmdStreamId = commandStore.getCommandStreamId(new BigIdLong(commandStore.idScope, cmdId));
                if (cmdStreamId != null) {
                    ICommandStreamInfo commandStreamInfo = commandStore.getCommandStreams().get(new CommandStreamKey(cmdStreamId));
                    cmdResult = SerializerUtils.readICommandResultJson(resultJson, commandStreamInfo);
                } else {
                    cmdResult = SerializerUtils.readICommandResultJson(resultJson);
                }
                cmdStatusBuilder.withResult(cmdResult);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
        return cmdStatusBuilder.build();
    }

    @Override
    public ICommandStatus put(BigId key, ICommandStatus rec) {
        ICommandStatus oldCommand = this.get(key);
        if (oldCommand == null)
            throw new UnsupportedOperationException("put can only be used to update existing entries");
        if ((oldCommand.getCommandID() != null && commandStore.isImmutableCommandId(oldCommand.getCommandID()))
                || (rec != null && rec.getCommandID() != null && commandStore.isImmutableCommandId(rec.getCommandID()))) {
            throw new UnsupportedOperationException(
                    "Adjudication status records are immutable and cannot be modified; append a new adjudication record instead");
        }

        try {
            PGobject jsonObject = serializeResultJson(rec);
            try (Connection connection = this.connectionManager.getConnection();
                 PreparedStatement preparedStatement = connection.prepareStatement(queryBuilder.updateByIdQuery())) {
                // command ID
                preparedStatement.setLong(1, rec.getCommandID().getIdAsLong());

                // progress
                preparedStatement.setInt(2, rec.getProgress());

                // report time
                preparedStatement.setTimestamp(3, Timestamp.from(rec.getReportTime()));

                // status code
                preparedStatement.setString(4, String.valueOf(rec.getStatusCode()));

                // exec time
                if (rec.getExecutionTime() != null) {
                    preparedStatement.setObject(5, createPGObjectExecTime(rec.getExecutionTime()));
                } else {
                    preparedStatement.setNull(5, Types.OTHER);
                }

                // message
                if (rec.getMessage() != null) {
                    preparedStatement.setString(6,  rec.getMessage());
                } else {
                    preparedStatement.setNull(6, Types.VARCHAR);
                }

                // command result
                if (jsonObject != null) {
                    preparedStatement.setObject(7, jsonObject);
                } else {
                    preparedStatement.setNull(7, Types.OTHER);
                }

                int rows = preparedStatement.executeUpdate();
                if (rows > 0) {
                    return rec;
                } else {
                    throw new RuntimeException("Cannot update command ");
                }
            }
        } catch (SQLException | IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public ICommandStatus remove(Object o) {
        if (!(o instanceof BigId)) {
            throw new UnsupportedOperationException("Remove operation is not supported with argument != BigId key, got=" + o.getClass());
        }
        BigId key = (BigId) o;
        ICommandStatus data = this.get(o);
        if (data != null && data.getCommandID() != null && commandStore.isImmutableCommandId(data.getCommandID())) {
            throw new UnsupportedOperationException(
                    "Adjudication status records are immutable and cannot be deleted");
        }
        try (Connection connection = this.connectionManager.getConnection()) {
            try (PreparedStatement preparedStatement = connection.prepareStatement(queryBuilder.removeByIdQuery())) {
                preparedStatement.setLong(1, key.getIdAsLong());
                preparedStatement.executeUpdate();
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        return data;
    }

    @Override
    public long removeEntries(CommandStatusFilter filter) {
        try (Stream<Entry<BigId, ICommandStatus>> matching = selectEntries(filter, Set.of(COMMAND_ID))) {
            if (matching.anyMatch(entry -> entry.getValue() != null
                    && entry.getValue().getCommandID() != null
                    && commandStore.isImmutableCommandId(entry.getValue().getCommandID()))) {
                throw new UnsupportedOperationException(
                        "Adjudication status records are immutable and cannot be deleted");
            }
        }
        try (Stream<BigId> keys = selectKeys(filter)) {
            return keys.filter(k -> remove(k) != null).count();
        }
    }

    @Override
    public boolean containsValue(Object value) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean containsKey(Object key) {
        return this.get(key) != null;
    }


    @Override
    public Set<Map.Entry<BigId, ICommandStatus>> entrySet() {
        CommandStatusFilter filter = new CommandStatusFilter.Builder().build();
        try (Stream<Entry<BigId, ICommandStatus>> entries = this.selectEntries(filter, new HashSet<>())) {
            return entries.collect(Collectors.toSet());
        }
    }

    public Collection<ICommandStatus> values() {
        return this.entrySet().stream().map(Map.Entry::getValue).collect(Collectors.toSet());
    }

    public Set<BigId> keySet() {
        return this.entrySet().stream().map(Map.Entry::getKey).collect(Collectors.toSet());
    }

    public void linkTo(ISystemDescStore systemDescStore) {
        super.linkTo(systemDescStore);
    }
    public void linkTo(ICommandStreamStore commandStreamStore) { super.linkTo(commandStreamStore); }
    public void linkTo(ICommandStore commandStore) {
        super.linkTo(commandStore);
    }
}
