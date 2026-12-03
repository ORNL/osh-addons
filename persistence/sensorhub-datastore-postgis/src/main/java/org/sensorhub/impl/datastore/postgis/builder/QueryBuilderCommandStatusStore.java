/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.builder;

import org.sensorhub.api.command.ICommandStatus;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.command.CommandFilter;
import org.sensorhub.api.datastore.command.CommandStatusFilter;
import org.sensorhub.api.datastore.command.CommandStreamFilter;
import org.sensorhub.api.datastore.command.ICommandStatusStore;
import org.sensorhub.api.datastore.command.ICommandStore;
import org.sensorhub.impl.datastore.postgis.builder.filter.command.SelectCommandStatusFilterQuery;
import org.sensorhub.impl.datastore.postgis.builder.query.command.SelectEntriesCommandStatusQuery;
import org.sensorhub.impl.datastore.postgis.utils.PostgisUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.sensorhub.api.datastore.command.ICommandStatusStore.CommandStatusField.*;

public class QueryBuilderCommandStatusStore extends QueryBuilder {
    public final static String COMMAND_TABLE_NAME = "commandstatus";
    public static final String PROJECTED_COMMAND_STREAM_ID_COLUMN = SelectCommandStatusFilterQuery.COMMAND_STREAM_ID_ALIAS;

    protected static final String PROGRESS = "progress";
    protected static final String MESSAGE = "message";
    protected static final String RESULT = "result";

    public QueryBuilderCommandStatusStore() {
        super(COMMAND_TABLE_NAME);
    }

    protected QueryBuilderCommandStatusStore(String tableName) {
        super(tableName);
    }

    @Override
    public String createTableQuery() {
        return "CREATE TABLE "+this.getStoreTableName()+
                " (" +
                "id BIGSERIAL PRIMARY KEY,"+
                COMMAND_ID+" BIGINT, "+
                PROGRESS+" INT, "+
                REPORT_TIME+" TIMESTAMP, "+
                STATUS_CODE+" VARCHAR, "+
                EXEC_TIME+" tsrange, "+
                MESSAGE+" VARCHAR, "+
                RESULT+" json"+
                ")";
    }

    public String createCommandReportTimeIndexQuery() {
        return "CREATE INDEX IF NOT EXISTS " + getStoreTableName() +
                "_cmd_report_idx ON " + getStoreTableName() + " (commandid, reportTime DESC)";
    }

    public String insertCommandQuery() {
        return "INSERT INTO "+this.getStoreTableName()+" " +
                "(commandid, progress, reportTime, statusCode, executionTime, message, result) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?)";
    }

    public String updateByIdQuery() {
        return "UPDATE "+this.getStoreTableName()+" SET "+
                COMMAND_ID+" = ?, " +
                PROGRESS+" = ?, " +
                REPORT_TIME+" = ?, " +
                STATUS_CODE+" = ?, " +
                EXEC_TIME+" = ?, " +
                MESSAGE+" = ?, " +
                RESULT+" = ?, " +
                "WHERE id = ?";
    }

    public String createSelectEntriesQuery(CommandStatusFilter filter, Set<ICommandStatusStore.CommandStatusField> fields) {
        return createParameterizedSelectEntriesQuery(filter, fields).sql();
    }

    public ParameterizedQuery createParameterizedSelectEntriesQuery(CommandStatusFilter filter, Set<ICommandStatusStore.CommandStatusField> fields) {
        SelectEntriesCommandStatusQuery.Builder builder = new SelectEntriesCommandStatusQuery.Builder()
                .tableName(this.getStoreTableName())
                .linkTo(this.systemStore)
                .linkTo(this.commandStreamStore)
                .linkTo(this.commandStore)
                .withFields(fields)
                .withStatusFilter(filter);
        if (filter != null && filter.getValuePredicate() == null && filter.getLimit() >= 0) {
            builder.withLimit(filter.getLimit());
        }
        return builder.build().toParameterizedQuery();
    }

    public ParameterizedQuery createParameterizedSelectKeysQuery(CommandStatusFilter filter) {
        SelectEntriesCommandStatusQuery.Builder builder = new SelectEntriesCommandStatusQuery.Builder()
                .tableName(this.getStoreTableName())
                .linkTo(this.systemStore)
                .linkTo(this.commandStreamStore)
                .linkTo(this.commandStore)
                .withOnlyId()
                .withStatusFilter(filter);
        if (filter != null && filter.getValuePredicate() == null && filter.getLimit() >= 0) {
            builder.withLimit(filter.getLimit());
        }
        return builder.build().toParameterizedQuery();
    }

    public ParameterizedQuery createParameterizedSelectEntriesCountQuery(CommandStatusFilter filter) {
        SelectEntriesCommandStatusQuery.Builder builder = new SelectEntriesCommandStatusQuery.Builder()
                .tableName(this.getStoreTableName())
                .linkTo(this.systemStore)
                .linkTo(this.commandStreamStore)
                .linkTo(this.commandStore)
                .withFields(null)
                .withStatusFilter(filter);
        if (filter != null && filter.getValuePredicate() == null && filter.getLimit() >= 0) {
            builder.withLimit(filter.getLimit());
        }
        return builder.build().toParameterizedCountQuery();
    }

    /**
     * Builds a zero-index SQL pushdown query that evaluates {@code commandstatus}
     * predicates and {@code (cs.result::text COLLATE "C") ILIKE ?} inside a
     * {@code MATERIALIZED} CTE before joining {@code command} on {@code c.id = cs.commandID},
     * projecting {@code c.commandStreamID AS _oscar_cmd_stream_id} for N+1-free
     * result deserialization.
     *
     * <p>Returns {@code null} whenever {@code filter} includes clauses that must
     * fall back to the general {@link #createParameterizedSelectEntriesQuery} path
     * (such as {@code latest}/{@code current} temporal filters, {@code senderID},
     * nested system/status filters, or command value predicates).</p>
     */
    public ParameterizedQuery createParameterizedSelectEntriesMatchingResultTextQuery(
            CommandStatusFilter filter,
            String ilikePattern,
            boolean orderedNewestFirst,
            long sqlLimit) {
        if (filter == null || ilikePattern == null || ilikePattern.isEmpty()) {
            return null;
        }
        TemporalFilter reportTime = filter.getReportTime();
        if (reportTime != null && (reportTime.isLatestTime() || reportTime.isCurrentTime()
                || reportTime.getMin() == null || reportTime.getMax() == null)) {
            return null;
        }
        TemporalFilter executionTime = filter.getExecutionTime();
        if (executionTime != null && (executionTime.isLatestTime() || executionTime.isCurrentTime()
                || executionTime.getMin() == null || executionTime.getMax() == null)) {
            return null;
        }

        String commandTableName = this.commandStore != null ? this.commandStore.getDatastoreName() : null;
        CommandFilter commandFilter = filter.getCommandFilter();
        Long[] commandStreamIds = null;
        Long[] commandIds = null;
        TemporalFilter issueTime = null;
        if (commandFilter != null) {
            if (commandTableName == null || commandTableName.isBlank()) {
                return null;
            }
            if ((commandFilter.getSenderIDs() != null && !commandFilter.getSenderIDs().isEmpty())
                    || commandFilter.getStatusFilter() != null
                    || commandFilter.getValuePredicate() != null
                    || commandFilter.getLimit() < Long.MAX_VALUE) {
                return null;
            }
            issueTime = commandFilter.getIssueTime();
            if (issueTime != null && (issueTime.isLatestTime() || issueTime.isCurrentTime()
                    || issueTime.getMin() == null || issueTime.getMax() == null)) {
                return null;
            }
            if (commandFilter.getInternalIDs() != null) {
                if (commandFilter.getInternalIDs().isEmpty()) {
                    return null;
                }
                commandIds = commandFilter.getInternalIDs().stream()
                        .map(BigId::getIdAsLong)
                        .toArray(Long[]::new);
            }
            CommandStreamFilter csFilter = commandFilter.getCommandStreamFilter();
            if (csFilter != null) {
                if (csFilter.getSystemFilter() != null
                        || csFilter.getCommandFilter() != null
                        || (csFilter.getControlInputNames() != null && !csFilter.getControlInputNames().isEmpty())
                        || (csFilter.getTaskableProperties() != null && !csFilter.getTaskableProperties().isEmpty())
                        || csFilter.getValidTimeFilter() != null
                        || csFilter.getFullTextFilter() != null
                        || csFilter.getValuePredicate() != null
                        || csFilter.getLimit() < Long.MAX_VALUE
                        || csFilter.getInternalIDs() == null
                        || csFilter.getInternalIDs().isEmpty()) {
                    return null;
                }
                commandStreamIds = csFilter.getInternalIDs().stream()
                        .map(BigId::getIdAsLong)
                        .toArray(Long[]::new);
            }
        }

        List<Object> params = new ArrayList<>();
        List<String> cteConditions = new ArrayList<>();

        if (commandIds != null) {
            cteConditions.add("cs." + COMMAND_ID + " = ANY (?::bigint[])");
            params.add(new ParameterizedQuery.BigIntArray(commandIds));
        }
        Set<ICommandStatus.CommandStatusCode> statusCodes = filter.getStatusCodes();
        if (statusCodes != null && !statusCodes.isEmpty()) {
            String placeholders = IntStream.range(0, statusCodes.size())
                    .mapToObj(i -> "?")
                    .collect(Collectors.joining(","));
            cteConditions.add("cs." + STATUS_CODE + " IN (" + placeholders + ")");
            for (ICommandStatus.CommandStatusCode code : statusCodes) {
                params.add(code.name());
            }
        }
        if (reportTime != null) {
            cteConditions.add("cs." + REPORT_TIME + " IS NOT NULL");
            cteConditions.add("cs." + REPORT_TIME + " BETWEEN ?::timestamp AND ?::timestamp");
            params.add(PostgisUtils.checkAndGetValidInstant(reportTime.getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(reportTime.getMax()));
        }
        if (executionTime != null) {
            cteConditions.add("cs." + EXEC_TIME + " IS NOT NULL");
            cteConditions.add("cs." + EXEC_TIME + " "
                    + PostgisUtils.getOperator(executionTime.getOperator())
                    + " tsrange(?::timestamp, ?::timestamp, '[]')");
            params.add(PostgisUtils.checkAndGetValidInstant(executionTime.getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(executionTime.getMax()));
        }
        cteConditions.add("cs." + RESULT + " IS NOT NULL");
        cteConditions.add("(cs." + RESULT + "::text COLLATE \"C\") ILIKE ?");
        params.add(ilikePattern);

        StringBuilder sql = new StringBuilder();
        sql.append("WITH matched_cs AS MATERIALIZED (SELECT cs.* FROM ")
                .append(this.getStoreTableName())
                .append(" cs WHERE ")
                .append(String.join(" AND ", cteConditions))
                .append(") ");

        boolean hasCommandTable = commandTableName != null && !commandTableName.isBlank();
        if (hasCommandTable) {
            sql.append("SELECT cs.*, c.")
                    .append(ICommandStore.CommandField.COMMANDSTREAM_ID)
                    .append(" AS ")
                    .append(PROJECTED_COMMAND_STREAM_ID_COLUMN)
                    .append(" FROM matched_cs cs ")
                    .append(commandFilter != null ? "INNER JOIN " : "LEFT JOIN ")
                    .append(commandTableName)
                    .append(" c ON c.id = cs.")
                    .append(COMMAND_ID);
        } else {
            sql.append("SELECT cs.* FROM matched_cs cs");
        }

        List<String> outerConditions = new ArrayList<>();
        if (commandStreamIds != null) {
            outerConditions.add("c." + ICommandStore.CommandField.COMMANDSTREAM_ID + " = ANY (?::bigint[])");
            params.add(new ParameterizedQuery.BigIntArray(commandStreamIds));
        }
        if (issueTime != null) {
            outerConditions.add("c." + ICommandStore.CommandField.ISSUE_TIME + " BETWEEN ?::timestamp AND ?::timestamp");
            params.add(PostgisUtils.checkAndGetValidInstant(issueTime.getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(issueTime.getMax()));
        }
        if (!outerConditions.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", outerConditions));
        }
        if (orderedNewestFirst) {
            sql.append(" ORDER BY cs.").append(REPORT_TIME).append(" DESC, cs.id DESC");
        }
        if (sqlLimit > 0L && sqlLimit < Long.MAX_VALUE) {
            sql.append(" LIMIT ?");
            params.add(sqlLimit);
        }
        return new ParameterizedQuery(sql.toString(), Collections.unmodifiableList(params));
    }
}
