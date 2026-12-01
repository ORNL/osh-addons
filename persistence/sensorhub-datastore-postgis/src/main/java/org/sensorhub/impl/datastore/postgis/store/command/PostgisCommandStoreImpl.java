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

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import net.opengis.swe.v20.DataBlock;
import org.postgresql.util.PGobject;
import org.sensorhub.api.command.CommandData;
import org.sensorhub.api.command.ICommandData;
import org.sensorhub.api.command.ICommandStreamInfo;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.DataStoreException;
import org.sensorhub.api.datastore.command.*;
import org.sensorhub.api.datastore.feature.IFoiStore;
import org.sensorhub.impl.datastore.postgis.IdProviderType;
import org.sensorhub.impl.datastore.postgis.store.PostgisStore;
import org.sensorhub.impl.datastore.postgis.builder.IteratorResultSet;
import org.sensorhub.impl.datastore.postgis.builder.ParameterizedQuery;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderCommandStore;
import org.sensorhub.impl.datastore.postgis.utils.SerializerUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.vast.data.DataBlockByte;

import java.sql.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.sensorhub.api.datastore.command.ICommandStore.CommandField.*;
import static org.sensorhub.api.datastore.obs.IObsStore.ObsField.FOI_ID;

public class PostgisCommandStoreImpl extends PostgisStore<QueryBuilderCommandStore> implements ICommandStore {
    private static final Logger logger = LoggerFactory.getLogger(PostgisCommandStoreImpl.class);
    public static final String IMMUTABLE_ADJUDICATION_CONTROL_NAME = "adjudicationControl";

    protected PostgisCommandStreamStoreImpl commandStreamStore;
    protected PostgisCommandStatusStore commandStatusStore;
    private static final int COMMAND_STREAM_CACHE_MAX_SIZE = 262_144;
    private final Cache<Long, BigId> commandStreamByCommandId = CacheBuilder.newBuilder()
            .maximumSize(COMMAND_STREAM_CACHE_MAX_SIZE)
            .expireAfterAccess(2, TimeUnit.HOURS)
            .build();
    private volatile boolean commandStreamCacheWarmed = false;

    public PostgisCommandStoreImpl(String url, String dbName, String login, String password,
                                   int idScope, IdProviderType dsIdProviderType, boolean useBatch) {
        super(idScope, dsIdProviderType, new QueryBuilderCommandStore(), useBatch);
        this.init(url, dbName, login, password);
    }

    public PostgisCommandStoreImpl(String url, String dbName, String login, String password, String dataStoreName,
                                   int idScope, IdProviderType dsIdProviderType, boolean useBatch) {
        super(idScope, dsIdProviderType, new QueryBuilderCommandStore(dataStoreName), useBatch);
        this.init(url, dbName, login, password);
    }

    protected void init(String url, String dbName, String login, String password) {
        super.init(url,dbName,login,password,new String[]{
                queryBuilder.createTableQuery(),
//                queryBuilder.createDataIndexQuery(),
                queryBuilder.createCommandStreamIndexQuery(),
                queryBuilder.createIssueTimeIndexQuery(),
                queryBuilder.createSenderIdIndexQuery(),
                queryBuilder.createFoidIdIndexQuery()
        });
        this.commandStreamStore = new PostgisCommandStreamStoreImpl(this, url, dbName,login,password,idScope,idProviderType,useBatch);
        this.commandStatusStore = new PostgisCommandStatusStore(this, url, dbName,login,password,idScope,idProviderType, useBatch);
        this.commandStatusStore.linkTo(commandStreamStore);
        this.commandStatusStore.linkTo(this);

        linkTo(commandStreamStore);
        linkTo(commandStatusStore);
        installAdjudicationImmutabilityTriggers();
    }

    protected void installAdjudicationImmutabilityTriggers() {
        String commandTable = queryBuilder.getStoreTableName();
        String streamTable = commandStreamStore.getDatastoreName();
        String statusTable = commandStatusStore.getDatastoreName();
        String commandGuardFn = sanitizeSqlIdentifier(commandTable + "_adj_immutable_guard_fn");
        String commandTrigger = sanitizeSqlIdentifier(commandTable + "_adj_immutable_guard_trg");
        String statusGuardFn = sanitizeSqlIdentifier(statusTable + "_adj_immutable_guard_fn");
        String statusTrigger = sanitizeSqlIdentifier(statusTable + "_adj_immutable_guard_trg");

        String commandFnSql = "CREATE OR REPLACE FUNCTION " + commandGuardFn + "() RETURNS trigger AS $$ "
                + "BEGIN "
                + "IF to_regclass('" + streamTable + "') IS NOT NULL AND EXISTS ("
                + "SELECT 1 FROM " + streamTable + " cs "
                + "WHERE cs.id = OLD." + COMMANDSTREAM_ID + " "
                + "AND cs.data->>'controlInputName' = '" + IMMUTABLE_ADJUDICATION_CONTROL_NAME + "'"
                + ") THEN "
                + "RAISE EXCEPTION 'Adjudication command records are immutable and cannot be modified or deleted'; "
                + "END IF; "
                + "IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; "
                + "RETURN NEW; "
                + "END; $$ LANGUAGE plpgsql";
        String commandTriggerSql = "DO $$ BEGIN "
                + "IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = '" + commandTrigger + "') THEN "
                + "CREATE TRIGGER " + commandTrigger + " BEFORE UPDATE OR DELETE ON " + commandTable
                + " FOR EACH ROW EXECUTE FUNCTION " + commandGuardFn + "(); "
                + "END IF; END $$";
        String statusFnSql = "CREATE OR REPLACE FUNCTION " + statusGuardFn + "() RETURNS trigger AS $$ "
                + "BEGIN "
                + "IF to_regclass('" + commandTable + "') IS NOT NULL "
                + "AND to_regclass('" + streamTable + "') IS NOT NULL AND EXISTS ("
                + "SELECT 1 FROM " + commandTable + " c "
                + "JOIN " + streamTable + " cs ON cs.id = c." + COMMANDSTREAM_ID + " "
                + "WHERE c.id = OLD." + ICommandStatusStore.CommandStatusField.COMMAND_ID + " "
                + "AND cs.data->>'controlInputName' = '" + IMMUTABLE_ADJUDICATION_CONTROL_NAME + "'"
                + ") THEN "
                + "RAISE EXCEPTION 'Adjudication status records are immutable and cannot be modified or deleted'; "
                + "END IF; "
                + "IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; "
                + "RETURN NEW; "
                + "END; $$ LANGUAGE plpgsql";
        String statusTriggerSql = "DO $$ BEGIN "
                + "IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = '" + statusTrigger + "') THEN "
                + "CREATE TRIGGER " + statusTrigger + " BEFORE UPDATE OR DELETE ON " + statusTable
                + " FOR EACH ROW EXECUTE FUNCTION " + statusGuardFn + "(); "
                + "END IF; END $$";

        try (Connection connection = this.connectionManager.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(commandFnSql);
            statement.execute(commandTriggerSql);
            statement.execute(statusFnSql);
            statement.execute(statusTriggerSql);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to install adjudication immutability triggers", e);
        }
    }

    private static String sanitizeSqlIdentifier(String raw) {
        String normalized = raw.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
        if (normalized.length() > 60) {
            normalized = normalized.substring(0, 48) + "_" + Integer.toHexString(raw.hashCode());
        }
        return normalized;
    }

    public boolean isImmutableCommandStream(BigId commandStreamId) {
        if (commandStreamId == null || commandStreamStore == null) {
            return false;
        }
        ICommandStreamInfo info = commandStreamStore.get(new CommandStreamKey(commandStreamId));
        return info != null && IMMUTABLE_ADJUDICATION_CONTROL_NAME.equals(info.getControlInputName());
    }

    public boolean isImmutableCommand(ICommandData command) {
        return command != null && isImmutableCommandStream(command.getCommandStreamID());
    }

    public BigId getCommandStreamId(BigId commandId) {
        if (commandId == null) {
            return null;
        }
        long internalId = commandId.getIdAsLong();
        BigId cached = commandStreamByCommandId.getIfPresent(internalId);
        if (cached != null) {
            return cached;
        }
        if (!commandStreamCacheWarmed) {
            warmCommandStreamCache();
            cached = commandStreamByCommandId.getIfPresent(internalId);
            if (cached != null) {
                return cached;
            }
        }
        String sql = "SELECT " + COMMANDSTREAM_ID + " FROM " + queryBuilder.getStoreTableName() + " WHERE id = ?";
        try (Connection connection = this.connectionManager.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, internalId);
            try (ResultSet rs = statement.executeQuery()) {
                if (rs.next()) {
                    long streamId = rs.getLong(1);
                    if (!rs.wasNull()) {
                        BigId resolved = BigId.fromLong(idScope, streamId);
                        commandStreamByCommandId.put(internalId, resolved);
                        return resolved;
                    }
                }
            }
            return null;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private synchronized void warmCommandStreamCache() {
        if (commandStreamCacheWarmed) {
            return;
        }
        String sql = "SELECT id, " + COMMANDSTREAM_ID
                + " FROM " + queryBuilder.getStoreTableName()
                + " ORDER BY id DESC LIMIT " + COMMAND_STREAM_CACHE_MAX_SIZE;
        Map<Long, BigId> internedStreams = new HashMap<>();
        try (Connection connection = this.connectionManager.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setFetchSize(2048);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    long cmdId = rs.getLong(1);
                    long streamId = rs.getLong(2);
                    if (!rs.wasNull()) {
                        BigId resolved = internedStreams.computeIfAbsent(
                                streamId, s -> BigId.fromLong(idScope, s));
                        commandStreamByCommandId.put(cmdId, resolved);
                    }
                }
            }
            commandStreamCacheWarmed = true;
        } catch (SQLException e) {
            logger.debug("Bulk command-stream cache warm skipped: {}", e.getMessage());
        }
    }

    public boolean isImmutableCommandId(BigId commandId) {
        if (commandId == null) {
            return false;
        }
        return isImmutableCommandStream(getCommandStreamId(commandId));
    }
    @Override
    public Stream<Entry<BigId, ICommandData>> selectEntries(CommandFilter filter, Set<CommandField> fields) {
        ParameterizedQuery query = queryBuilder.createParameterizedSelectEntriesQuery(filter, fields);
        if(logger.isDebugEnabled()) {
            logger.debug(query.sql());
        }
        IteratorResultSet<Entry<BigId, ICommandData>> iteratorResultSet =
                new IteratorResultSet<>(
                        query,
                        connectionManager,
                        filter.getLimit(),
                        (resultSet) -> resultSetToEntry(resultSet, fields),
                        (entry) -> (filter.getValuePredicate() == null || filter.getValuePredicate().test(entry.getValue())));
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iteratorResultSet, Spliterator.ORDERED), false);
    }

    private Entry<BigId, ICommandData> resultSetToEntry(ResultSet resultSet, Set<CommandField> fields) {
        try {
            BigId id = BigId.fromLong(idScope, resultSet.getLong("id"));
            CommandData.Builder commandDataBuilder = new CommandData.Builder();
            CommandData cmdData = null;

            // add id
            boolean noFields = fields != null && !fields.isEmpty();
            BigId commandStreamId = null;
            if (!noFields || fields.contains(COMMANDSTREAM_ID)) {
                long commandStreamIdAsLong = resultSet.getLong(String.valueOf(COMMANDSTREAM_ID));
                if (!resultSet.wasNull()) {
                    commandStreamId = BigId.fromLong(idScope, commandStreamIdAsLong);

                    commandDataBuilder = commandDataBuilder.withCommandStream(commandStreamId);
                }
            }

            if (!noFields || fields.contains(FOI_ID)) {
                long foiId = resultSet.getLong(String.valueOf(FOI_ID));
                if (!resultSet.wasNull()) {
                    commandDataBuilder = commandDataBuilder.withFoi(BigId.fromLong(idScope, foiId));
                }
            }
            // required
            Timestamp issueTimestamp = resultSet.getTimestamp(String.valueOf(ISSUE_TIME), UTC_LOCAL);
            if (!resultSet.wasNull()) {
                commandDataBuilder = commandDataBuilder.withIssueTime(issueTimestamp.toInstant());
            }

            if (!noFields || fields.contains(SENDER_ID)) {
                String senderId = resultSet.getString(String.valueOf(SENDER_ID));
                if(!resultSet.wasNull()) {
                    commandDataBuilder = commandDataBuilder.withSender(senderId);
                }
            }

            // get commandStream schema from commandStreamId
            if (commandStreamId != null) {
                ICommandStreamInfo commandStreamInfo = commandStreamStore.get(new CommandStreamKey(commandStreamId));
                DataBlock dataBlock = SerializerUtils.readDataBlockFromJson(commandStreamInfo.getRecordStructure(), resultSet.getString(String.valueOf(CommandField.PARAMETERS)));
                cmdData = commandDataBuilder.withParams(dataBlock).build();
            } else {
                // fake result
                cmdData = commandDataBuilder.withParams(new DataBlockByte()).build();
            }

            return Map.entry(id, cmdData);
        } catch (Exception ex) {
            throw new RuntimeException("Cannot parse resultSet to CommandData",ex);
        }
    }

    @Override
    public ICommandStreamStore getCommandStreams() {
        return this.commandStreamStore;
    }

    @Override
    public ICommandStatusStore getStatusReports() {
        return this.commandStatusStore;
    }

    @Override
    public BigId add(ICommandData cmd) {
        CommandStreamKey commandStreamKey = new CommandStreamKey(cmd.getCommandStreamID());
        ICommandStreamInfo commandStreamInfo = commandStreamStore.get(commandStreamKey);
        if (commandStreamInfo == null)
            throw new IllegalStateException("Unknown commandStream" + cmd.getCommandStreamID());

        PGobject jsonObject = new PGobject();
        jsonObject.setType("json");
        try {
            jsonObject.setValue(SerializerUtils.writeDataBlockToJson(commandStreamInfo.getRecordStructure(),
                    commandStreamInfo.getRecordEncoding(), cmd.getParams()));
        } catch (SQLException e) {
            throw new RuntimeException("Cannot insert command", e);
        }

        try (Connection connection1 = this.connectionManager.getConnection()) {
            try (PreparedStatement preparedStatement = connection1.prepareStatement(queryBuilder.insertCommandQuery(), Statement.RETURN_GENERATED_KEYS)) {

                // insert DataStreamId
                preparedStatement.setLong(1, commandStreamKey.getInternalID().getIdAsLong());

                // insert sendId if any
                if (cmd.getSenderID() != null && !cmd.getSenderID().isEmpty()) {
                    preparedStatement.setString(2, cmd.getSenderID());
                } else {
                    preparedStatement.setNull(2, Types.VARCHAR);
                }

                // insert foiId if any
                if (cmd.hasFoi()) {
                    preparedStatement.setLong(3, cmd.getFoiID().getIdAsLong());
                } else {
                    preparedStatement.setNull(3, Types.BIGINT);
                }

                // insert issueTime as timestamp
                if (cmd.getIssueTime() != null) {
                    preparedStatement.setTimestamp(4, Timestamp.from(cmd.getIssueTime()), UTC_LOCAL);
                } else {
                    preparedStatement.setNull(4, Types.TIMESTAMP_WITH_TIMEZONE);
                }

                preparedStatement.setObject(5, jsonObject);

                int rows = preparedStatement.executeUpdate();
                if (rows > 0) {
                    try (ResultSet rs = preparedStatement.getGeneratedKeys()) {
                        long generatedKey = 0;
                        if (rs.next()) {
                            generatedKey = rs.getLong(1);
                        }
                        commandStreamByCommandId.put(generatedKey, commandStreamKey.getInternalID());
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

    @Override
    public Stream<CommandStats> getStatistics(CommandStatsQuery query) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void linkTo(IFoiStore foiStore) {
        super.linkTo(foiStore);
    }

    @Override
    public ICommandData get(Object o) {
        if (!(o instanceof BigId)) {
            throw new UnsupportedOperationException("Get operation is not supported with argument != BigId key, got=" + o.getClass());
        }
        BigId key = (BigId) o;
        try (Connection connection = this.connectionManager.getConnection()) {
            try (PreparedStatement preparedStatement = connection.prepareStatement(queryBuilder.selectByIdQuery())) {
                preparedStatement.setLong(1, key.getIdAsLong());
                ResultSet resultSet = preparedStatement.executeQuery();
                if (resultSet.next()) {
                    CommandData.Builder cmdDataBuilder = new CommandData.Builder();

                    BigId commandStreamId = BigId.fromLong(idScope,resultSet.getLong(String.valueOf(COMMANDSTREAM_ID)));
                    commandStreamByCommandId.put(key.getIdAsLong(), commandStreamId);
                    cmdDataBuilder = cmdDataBuilder.withCommandStream(commandStreamId);

                    long foiId = resultSet.getLong(String.valueOf(FOI_ID));
                    if (!resultSet.wasNull()) {
                        cmdDataBuilder = cmdDataBuilder.withFoi(BigId.fromLong(idScope, foiId));
                    }

                    String senderId = resultSet.getString(String.valueOf(SENDER_ID));
                    if (!resultSet.wasNull()) {
                        cmdDataBuilder = cmdDataBuilder.withSender(senderId);
                    }

                    Timestamp issueTimestamp = resultSet.getTimestamp(String.valueOf(ISSUE_TIME), UTC_LOCAL);
                    if (!resultSet.wasNull()) {
                        cmdDataBuilder = cmdDataBuilder.withIssueTime(issueTimestamp.toInstant());
                    }

                    // get datastream schema from datastreamId
                    ICommandStreamInfo commandStreamInfo = commandStreamStore.get(new CommandStreamKey(commandStreamId));
                    DataBlock dataBlock = SerializerUtils.readDataBlockFromJson(commandStreamInfo.getRecordStructure(), resultSet.getString(String.valueOf(CommandField.PARAMETERS)));
                    return cmdDataBuilder.withParams(dataBlock).build();
                } else {
                    return null;
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public ICommandData put(BigId key, ICommandData value) {
        ICommandData oldCommand = this.get(key);
        if (oldCommand == null)
            throw new UnsupportedOperationException("put can only be used to update existing entries");
        if (isImmutableCommand(oldCommand) || isImmutableCommand(value)) {
            throw new UnsupportedOperationException(
                    "Adjudication command records are immutable and cannot be modified; append a new adjudication record instead");
        }

        try (Connection connection = this.connectionManager.getConnection()) {
            try (PreparedStatement preparedStatement = connection.prepareStatement(queryBuilder.updateByIdQuery())) {
                preparedStatement.setLong(1, value.getCommandStreamID().getIdAsLong());
                preparedStatement.setString(2, value.getSenderID());

                if(value.hasFoi()) {
                    preparedStatement.setLong(3, value.getFoiID().getIdAsLong());
                } else {
                    preparedStatement.setNull(3, Types.BIGINT);
                }

                if (value.getIssueTime() != null) {
                    preparedStatement.setTimestamp(4, Timestamp.from(value.getIssueTime()), UTC_LOCAL);
                } else {
                    preparedStatement.setNull(4, Types.TIMESTAMP_WITH_TIMEZONE);
                }

                // insert DataBlock
                PGobject jsonObject = new PGobject();
                jsonObject.setType("json");
                ICommandStreamInfo commandStreamInfo = commandStreamStore.get(new CommandStreamKey(value.getCommandStreamID()));
                jsonObject.setValue(SerializerUtils.writeDataBlockToJson(commandStreamInfo.getRecordStructure(),
                        commandStreamInfo.getRecordEncoding(), value.getParams()));

                preparedStatement.setObject(5, jsonObject);
                preparedStatement.setLong(6, key.getIdAsLong());

                int rows = preparedStatement.executeUpdate();
                if (rows > 0) {
                    commandStreamByCommandId.put(key.getIdAsLong(), value.getCommandStreamID());
                    return value;
                } else {
                    throw new RuntimeException("Cannot insert obs ");
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public ICommandData remove(Object o) {
        if (!(o instanceof BigId)) {
            throw new UnsupportedOperationException("Remove operation is not supported with argument != BigId key, got=" + o.getClass());
        }
        BigId key = (BigId) o;
        ICommandData data = this.get(o);
        if (isImmutableCommand(data)) {
            throw new UnsupportedOperationException(
                    "Adjudication command records are immutable and cannot be deleted");
        }
        try (Connection connection = this.connectionManager.getConnection()) {
            try (PreparedStatement preparedStatement = connection.prepareStatement(queryBuilder.removeByIdQuery())) {
                preparedStatement.setLong(1, key.getIdAsLong());
                preparedStatement.executeUpdate();
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        commandStreamByCommandId.invalidate(key.getIdAsLong());
        return data;
    }

    @Override
    public long removeEntries(CommandFilter filter) {
        try (Stream<Entry<BigId, ICommandData>> matching = selectEntries(filter, Set.of(COMMANDSTREAM_ID))) {
            if (matching.anyMatch(entry -> isImmutableCommand(entry.getValue()))) {
                throw new UnsupportedOperationException(
                        "Adjudication command records are immutable and cannot be deleted");
            }
        }
        long removed = ICommandStore.super.removeEntries(filter);
        commandStreamByCommandId.invalidateAll();
        return removed;
    }

    public static final int DEFAULT_TRANSIENT_COMMAND_PURGE_BATCH_LIMIT = 5_000;

    /**
     * Prunes transient non-adjudication command and status records (such as
     * bulk {@code fileControl} N42 uploads, {@code hlsControl} camera stream
     * toggles, report/stats requests, and relay control commands) older than
     * {@code cutoff} in bounded batches while preserving all immutable
     * {@code adjudicationControl} audit records and avoiding {@code ACCESS EXCLUSIVE}
     * locks on the command tables.
     */
    public int purgeCompletedTransientCommandsBefore(java.time.Instant cutoff) {
        return purgeCompletedTransientCommandsBefore(cutoff, DEFAULT_TRANSIENT_COMMAND_PURGE_BATCH_LIMIT);
    }

    public int purgeCompletedTransientCommandsBefore(java.time.Instant cutoff, int maxBatchSize) {
        if (cutoff == null || maxBatchSize <= 0 || commandStreamStore == null || commandStatusStore == null) {
            return 0;
        }
        String commandTable = queryBuilder.getStoreTableName();
        String streamTable = commandStreamStore.getDatastoreName();
        String statusTable = commandStatusStore.getDatastoreName();
        String selectTransientStreamsSql = "SELECT id FROM " + streamTable
                + " WHERE COALESCE(data->>'controlInputName', '') <> '" + IMMUTABLE_ADJUDICATION_CONTROL_NAME + "'";
        // Materialize the transient stream subset first so PostgreSQL uses cmd_commandstream_idx
        // rather than scanning hundreds of thousands of immutable adjudication rows via cmd_issue_time_idx.
        String selectCandidatesSql = "WITH transient AS MATERIALIZED ("
                + "  SELECT c.id, c." + ISSUE_TIME
                + "  FROM " + commandTable + " c"
                + "  WHERE c." + COMMANDSTREAM_ID + " = ANY (?::bigint[])"
                + "    AND c." + ISSUE_TIME + " < ?"
                + ") SELECT id FROM transient ORDER BY " + ISSUE_TIME + " ASC, id ASC LIMIT ?";
        String deleteStatusSql = "DELETE FROM " + statusTable
                + " WHERE " + ICommandStatusStore.CommandStatusField.COMMAND_ID + " = ANY (?::bigint[])";
        String deleteCommandSql = "DELETE FROM " + commandTable
                + " WHERE id = ANY (?::bigint[])";
        int deletedCommands = 0;
        try (Connection connection = this.connectionManager.getConnection()) {
            List<Long> transientStreamIds = new ArrayList<>();
            try (PreparedStatement streamStmt = connection.prepareStatement(selectTransientStreamsSql);
                 ResultSet rs = streamStmt.executeQuery()) {
                while (rs.next()) {
                    transientStreamIds.add(rs.getLong(1));
                }
            }
            if (transientStreamIds.isEmpty()) {
                return 0;
            }
            Timestamp cutoffTs = Timestamp.from(cutoff);
            List<Long> candidateIds = new ArrayList<>();
            java.sql.Array transientStreamArray = connection.createArrayOf(
                    "bigint", transientStreamIds.toArray(new Long[0]));
            try (PreparedStatement selectStmt = connection.prepareStatement(selectCandidatesSql)) {
                selectStmt.setArray(1, transientStreamArray);
                selectStmt.setTimestamp(2, cutoffTs, UTC_LOCAL);
                selectStmt.setInt(3, maxBatchSize);
                try (ResultSet rs = selectStmt.executeQuery()) {
                    while (rs.next()) {
                        candidateIds.add(rs.getLong(1));
                    }
                }
            } finally {
                transientStreamArray.free();
            }
            if (candidateIds.isEmpty()) {
                return 0;
            }
            java.sql.Array idArray = connection.createArrayOf("bigint", candidateIds.toArray(new Long[0]));
            try {
                try (PreparedStatement statusStmt = connection.prepareStatement(deleteStatusSql)) {
                    statusStmt.setArray(1, idArray);
                    statusStmt.executeUpdate();
                }
                try (PreparedStatement cmdStmt = connection.prepareStatement(deleteCommandSql)) {
                    cmdStmt.setArray(1, idArray);
                    deletedCommands = cmdStmt.executeUpdate();
                }
            } finally {
                idArray.free();
            }
            // Non-blocking VACUUM (ANALYZE, PARALLEL 0) reclaims dead tuples for reuse without
            // acquiring ACCESS EXCLUSIVE locks or allocating >64 MiB /dev/shm DSM segments.
            if (deletedCommands >= 50) {
                boolean oldAutoCommit = connection.getAutoCommit();
                if (!oldAutoCommit) {
                    connection.setAutoCommit(true);
                }
                try (Statement vacuum = connection.createStatement()) {
                    vacuum.execute("VACUUM (ANALYZE, PARALLEL 0) " + statusTable);
                    vacuum.execute("VACUUM (ANALYZE, PARALLEL 0) " + commandTable);
                } finally {
                    if (!oldAutoCommit) {
                        connection.setAutoCommit(false);
                    }
                }
            }
        } catch (SQLException e) {
            logger.warn("Failed to purge transient commands older than {}", cutoff, e);
        }
        if (deletedCommands > 0) {
            commandStreamByCommandId.invalidateAll();
        }
        return deletedCommands;
    }

    @Override
    public void clear() {
        try {
            super.clear();
        } finally {
            commandStreamByCommandId.invalidateAll();
        }
    }

    @Override
    public void commit() throws DataStoreException {

    }

    @Override
    public boolean containsKey(Object key) {
        return this.get(key) != null;
    }


    @Override
    public Set<Entry<BigId, ICommandData>> entrySet() {
        CommandFilter commandFilter = new CommandFilter.Builder().build();
        return this.selectEntries(commandFilter, new HashSet<>()).collect(Collectors.toSet());
    }

    public Collection<ICommandData> values() {
        return this.entrySet().stream().map(Map.Entry::getValue).collect(Collectors.toSet());
    }

    public Set<BigId> keySet() {
        Set<Entry<BigId, ICommandData>> res = this.entrySet();
        return res.stream().map(Map.Entry::getKey).collect(Collectors.toSet());
    }
}
