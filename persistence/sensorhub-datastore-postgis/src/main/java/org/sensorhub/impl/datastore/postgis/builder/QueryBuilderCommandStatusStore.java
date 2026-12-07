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
    public static final String PROBE_ROW_COUNT_COLUMN = "_oscar_probe_rows";
    public static final int MAX_JSON_FIELD_NAME_LENGTH = 64;
    static final int TOP_K_PROBE_MAX_SQL_LIMIT = 2_000;
    static final int TOP_K_PROBE_MIN_COMMAND_STREAMS = 8;
    private static final long TOP_K_PROBE_MIN_ISSUE_SPAN_SECONDS = 30L * 86_400L;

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

    public static boolean isValidJsonFieldName(String jsonFieldName) {
        if (jsonFieldName == null
                || jsonFieldName.isEmpty()
                || jsonFieldName.length() > MAX_JSON_FIELD_NAME_LENGTH) {
            return false;
        }
        for (int i = 0; i < jsonFieldName.length(); i++) {
            char c = jsonFieldName.charAt(i);
            boolean valid = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '_';
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    private record PushdownFilterCriteria(
            String commandTableName,
            boolean hasCommandFilter,
            Long[] commandIds,
            Long[] commandStreamIds,
            TemporalFilter reportTime,
            TemporalFilter executionTime,
            TemporalFilter issueTime,
            Set<ICommandStatus.CommandStatusCode> statusCodes) {}

    private PushdownFilterCriteria extractPushdownFilterCriteria(CommandStatusFilter filter) {
        if (filter == null) {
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
        return new PushdownFilterCriteria(
                commandTableName,
                commandFilter != null,
                commandIds,
                commandStreamIds,
                reportTime,
                executionTime,
                issueTime,
                filter.getStatusCodes());
    }

    private static void appendStatusTablePredicates(
            PushdownFilterCriteria criteria,
            List<String> conditions,
            List<Object> params) {
        if (criteria.commandIds() != null) {
            conditions.add("cs." + COMMAND_ID + " = ANY (?::bigint[])");
            params.add(new ParameterizedQuery.BigIntArray(criteria.commandIds()));
        }
        Set<ICommandStatus.CommandStatusCode> statusCodes = criteria.statusCodes();
        if (statusCodes != null && !statusCodes.isEmpty()) {
            String placeholders = IntStream.range(0, statusCodes.size())
                    .mapToObj(i -> "?")
                    .collect(Collectors.joining(","));
            conditions.add("cs." + STATUS_CODE + " IN (" + placeholders + ")");
            for (ICommandStatus.CommandStatusCode code : statusCodes) {
                params.add(code.name());
            }
        }
        TemporalFilter reportTime = criteria.reportTime();
        if (reportTime != null) {
            conditions.add("cs." + REPORT_TIME + " IS NOT NULL");
            conditions.add("cs." + REPORT_TIME + " BETWEEN ?::timestamp AND ?::timestamp");
            params.add(PostgisUtils.checkAndGetValidInstant(reportTime.getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(reportTime.getMax()));
        }
        TemporalFilter executionTime = criteria.executionTime();
        if (executionTime != null) {
            conditions.add("cs." + EXEC_TIME + " IS NOT NULL");
            conditions.add("cs." + EXEC_TIME + " "
                    + PostgisUtils.getOperator(executionTime.getOperator())
                    + " tsrange(?::timestamp, ?::timestamp, '[]')");
            params.add(PostgisUtils.checkAndGetValidInstant(executionTime.getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(executionTime.getMax()));
        }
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
        PushdownFilterCriteria criteria = extractPushdownFilterCriteria(filter);
        if (criteria == null) {
            return null;
        }

        List<Object> params = new ArrayList<>();
        List<String> cteConditions = new ArrayList<>();
        appendStatusTablePredicates(criteria, cteConditions, params);
        cteConditions.add("cs." + RESULT + " IS NOT NULL");
        cteConditions.add("(cs." + RESULT + "::text COLLATE \"C\") ILIKE ?");
        params.add(ilikePattern);

        StringBuilder sql = new StringBuilder();
        sql.append("WITH matched_cs AS MATERIALIZED (SELECT cs.* FROM ")
                .append(this.getStoreTableName())
                .append(" cs WHERE ")
                .append(String.join(" AND ", cteConditions))
                .append(") ");

        String commandTableName = criteria.commandTableName();
        boolean hasCommandTable = commandTableName != null && !commandTableName.isBlank();
        if (hasCommandTable) {
            sql.append("SELECT cs.*, c.")
                    .append(ICommandStore.CommandField.COMMANDSTREAM_ID)
                    .append(" AS ")
                    .append(PROJECTED_COMMAND_STREAM_ID_COLUMN)
                    .append(" FROM matched_cs cs ")
                    .append(criteria.hasCommandFilter() ? "INNER JOIN " : "LEFT JOIN ")
                    .append(commandTableName)
                    .append(" c ON c.id = cs.")
                    .append(COMMAND_ID);
        } else {
            sql.append("SELECT cs.* FROM matched_cs cs");
        }

        List<String> outerConditions = new ArrayList<>();
        if (criteria.commandStreamIds() != null) {
            outerConditions.add("c." + ICommandStore.CommandField.COMMANDSTREAM_ID + " = ANY (?::bigint[])");
            params.add(new ParameterizedQuery.BigIntArray(criteria.commandStreamIds()));
        }
        if (criteria.issueTime() != null) {
            outerConditions.add("c." + ICommandStore.CommandField.ISSUE_TIME + " BETWEEN ?::timestamp AND ?::timestamp");
            params.add(PostgisUtils.checkAndGetValidInstant(criteria.issueTime().getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(criteria.issueTime().getMax()));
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

    /**
     * Builds a zero-index SQL pushdown query that selects {@code commandstatus}
     * rows whose JSON {@code result} contains a non-blank value for
     * {@code jsonFieldName} either under {@code inlineRecords[0].<field>} or at
     * top level {@code <field>}.
     *
     * <p>Unlike {@link #createParameterizedSelectEntriesMatchingResultTextQuery},
     * non-empty JSON field scans can match a large fraction of the table
     * (e.g., {@code ~79%} of 10-year adjudications), so this query intentionally
     * avoids a {@code MATERIALIZED} CTE (which would spill hundreds of megabytes
     * to disk). Joining {@code command} directly lets PostgreSQL stream a
     * parallel top-N heapsort with zero temp spill for site-wide searches, use
     * {@code command_commandstream_idx} for single-lane filters, and use
     * {@code command_issue_time_idx} for bounded time windows—while guaranteeing
     * {@code LIMIT} is always applied <em>after</em> joining and filtering
     * {@code command.commandStreamID} and {@code command.issueTime}.</p>
     *
     * <p>Uses standard {@code ->}/{@code ->>} JSON operators with JDBC
     * positional parameters (no string interpolation of {@code jsonFieldName}
     * and no raw {@code ?} JSONB existence operators).</p>
     */
    public ParameterizedQuery createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
            CommandStatusFilter filter,
            String jsonFieldName,
            boolean orderedNewestFirst,
            long sqlLimit) {
        if (filter == null || !isValidJsonFieldName(jsonFieldName)) {
            return null;
        }
        PushdownFilterCriteria criteria = extractPushdownFilterCriteria(filter);
        if (criteria == null) {
            return null;
        }

        List<Object> params = new ArrayList<>();
        List<String> conditions = new ArrayList<>();
        appendStatusTablePredicates(criteria, conditions, params);

        String escapedKeyForLike = jsonFieldName.replace("_", "\\_");
        conditions.add("cs." + RESULT + " IS NOT NULL");
        conditions.add("(cs." + RESULT + "::text COLLATE \"C\") LIKE ?");
        params.add("%\"" + escapedKeyForLike + "\"%");
        conditions.add("COALESCE("
                + "NULLIF(btrim(cs." + RESULT + "->'inlineRecords'->0->>?::text, E' \\t\\r\\n'), ''), "
                + "NULLIF(btrim(cs." + RESULT + "->>?::text, E' \\t\\r\\n'), '')"
                + ") IS NOT NULL");
        params.add(jsonFieldName);
        params.add(jsonFieldName);

        return buildDirectJoinPushdownQuery(criteria, conditions, params, orderedNewestFirst, sqlLimit);
    }

    /**
     * Builds a zero-index Phase-1 top-K thin-tuple probe for broad multi-lane
     * bounded {@code IS_NOT_EMPTY} searches ({@code sqlLimit <= 2000}).
     *
     * <p>Rather than parsing {@code result::json} on all 500k+ rows and probing
     * {@code cmd_pkey} hundreds of thousands of times before applying
     * {@code ORDER BY ... LIMIT ?}, the inner CTE performs a parallel
     * top-{@code probeLimit} heapsort over only the 24-byte
     * {@code (id, commandID, reportTime)} tuple (zero JSON parsing, zero disk
     * spill) and joins {@code cmd} and {@code commandstatus} via primary-key
     * lookups only for the leading candidates until {@code sqlLimit} matches are
     * found. Projects {@code (SELECT count(*) FROM recent_cs) AS _oscar_probe_rows}
     * so callers can distinguish table exhaustion from probe truncation and fall
     * back seamlessly to {@link #createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery}
     * whenever fewer than {@code sqlLimit} matches exist within the leading
     * {@code probeLimit} rows.</p>
     *
     * <p>Returns {@code null} for selective filters (explicit {@code commandIds},
     * fewer than 8 command streams, or narrow {@code issueTime} windows under 30
     * days) where existing {@code cmd} indexes already outperform a full
     * {@code commandstatus} thin scan.</p>
     */
    public ParameterizedQuery createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
            CommandStatusFilter filter,
            String jsonFieldName,
            boolean orderedNewestFirst,
            long sqlLimit,
            long probeLimit) {
        if (filter == null
                || !isValidJsonFieldName(jsonFieldName)
                || sqlLimit <= 0L
                || sqlLimit > TOP_K_PROBE_MAX_SQL_LIMIT
                || probeLimit < sqlLimit) {
            return null;
        }
        PushdownFilterCriteria criteria = extractPushdownFilterCriteria(filter);
        if (criteria == null || !isBroadScanForTopKProbe(criteria)) {
            return null;
        }

        List<Object> params = new ArrayList<>();
        List<String> cteConditions = new ArrayList<>();
        appendStatusTablePredicates(criteria, cteConditions, params);
        cteConditions.add("cs." + RESULT + " IS NOT NULL");

        String orderDir = orderedNewestFirst ? "DESC" : "ASC";
        StringBuilder sql = new StringBuilder();
        sql.append("WITH recent_cs AS (SELECT cs.id, cs.")
                .append(COMMAND_ID)
                .append(", cs.")
                .append(REPORT_TIME)
                .append(" FROM ")
                .append(this.getStoreTableName())
                .append(" cs WHERE ")
                .append(String.join(" AND ", cteConditions))
                .append(" ORDER BY cs.").append(REPORT_TIME).append(' ').append(orderDir)
                .append(", cs.id ").append(orderDir)
                .append(" LIMIT ?) ");
        params.add(probeLimit);

        String commandTableName = criteria.commandTableName();
        boolean hasCommandTable = commandTableName != null && !commandTableName.isBlank();
        if (hasCommandTable) {
            sql.append("SELECT cs.*, c.")
                    .append(ICommandStore.CommandField.COMMANDSTREAM_ID)
                    .append(" AS ")
                    .append(PROJECTED_COMMAND_STREAM_ID_COLUMN)
                    .append(", (SELECT count(*) FROM recent_cs) AS ")
                    .append(PROBE_ROW_COUNT_COLUMN)
                    .append(" FROM recent_cs o ")
                    .append(criteria.hasCommandFilter() ? "INNER JOIN " : "LEFT JOIN ")
                    .append(commandTableName)
                    .append(" c ON c.id = o.")
                    .append(COMMAND_ID)
                    .append(" INNER JOIN ")
                    .append(this.getStoreTableName())
                    .append(" cs ON cs.id = o.id");
        } else {
            sql.append("SELECT cs.*, (SELECT count(*) FROM recent_cs) AS ")
                    .append(PROBE_ROW_COUNT_COLUMN)
                    .append(" FROM recent_cs o INNER JOIN ")
                    .append(this.getStoreTableName())
                    .append(" cs ON cs.id = o.id");
        }

        List<String> outerConditions = new ArrayList<>();
        if (criteria.commandStreamIds() != null) {
            outerConditions.add("c." + ICommandStore.CommandField.COMMANDSTREAM_ID + " = ANY (?::bigint[])");
            params.add(new ParameterizedQuery.BigIntArray(criteria.commandStreamIds()));
        }
        if (criteria.issueTime() != null) {
            outerConditions.add("c." + ICommandStore.CommandField.ISSUE_TIME + " BETWEEN ?::timestamp AND ?::timestamp");
            params.add(PostgisUtils.checkAndGetValidInstant(criteria.issueTime().getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(criteria.issueTime().getMax()));
        }
        String escapedKeyForLike = jsonFieldName.replace("_", "\\_");
        outerConditions.add("(cs." + RESULT + "::text COLLATE \"C\") LIKE ?");
        params.add("%\"" + escapedKeyForLike + "\"%");
        outerConditions.add("COALESCE("
                + "NULLIF(btrim(cs." + RESULT + "->'inlineRecords'->0->>?::text, E' \\t\\r\\n'), ''), "
                + "NULLIF(btrim(cs." + RESULT + "->>?::text, E' \\t\\r\\n'), '')"
                + ") IS NOT NULL");
        params.add(jsonFieldName);
        params.add(jsonFieldName);

        sql.append(" WHERE ").append(String.join(" AND ", outerConditions));
        sql.append(" ORDER BY o.").append(REPORT_TIME).append(' ').append(orderDir)
                .append(", o.id ").append(orderDir);
        sql.append(" LIMIT ?");
        params.add(sqlLimit);
        return new ParameterizedQuery(sql.toString(), Collections.unmodifiableList(params));
    }

    private static boolean isBroadScanForTopKProbe(PushdownFilterCriteria criteria) {
        if (criteria.commandIds() != null) {
            return false;
        }
        if (criteria.commandStreamIds() != null
                && criteria.commandStreamIds().length < TOP_K_PROBE_MIN_COMMAND_STREAMS) {
            return false;
        }
        TemporalFilter issueTime = criteria.issueTime();
        if (issueTime != null && isNarrowTemporalRange(issueTime, TOP_K_PROBE_MIN_ISSUE_SPAN_SECONDS)) {
            return false;
        }
        return true;
    }

    private static boolean isNarrowTemporalRange(TemporalFilter tf, long minBroadSpanSeconds) {
        if (tf == null || tf.getMin() == null || tf.getMax() == null) {
            return false;
        }
        long minEpoch = tf.getMin().getEpochSecond();
        long maxEpoch = tf.getMax().getEpochSecond();
        if (maxEpoch <= minEpoch) {
            return true;
        }
        // Avoid signed overflow when min == Instant.MIN or max == Instant.MAX.
        if (maxEpoch > 0 && minEpoch < Long.MIN_VALUE + maxEpoch) {
            return false;
        }
        return (maxEpoch - minEpoch) < minBroadSpanSeconds;
    }

    /**
     * Builds a zero-index SQL pushdown query that selects {@code commandstatus}
     * rows whose JSON {@code result} field {@code jsonFieldName} (either under
     * {@code inlineRecords[0].<field>} or at top level {@code <field>}) matches
     * both a fast separator-tolerant {@code ILIKE} prefilter and an exact
     * alphanumeric-stripped {@code regexp_replace(..., '[^A-Za-z0-9]', '', 'g') ILIKE ?}
     * substring predicate.
     *
     * <p>Unlike {@link #createParameterizedSelectEntriesMatchingResultTextQuery},
     * predicates target only the extracted JSON field rather than the full JSON
     * payload (eliminating false positives when short tokens match unrelated JSON
     * keys such as {@code occupancyObsId} or {@code inlineRecords}), and
     * intentionally omit a {@code MATERIALIZED} CTE so PostgreSQL can stream a
     * zero-spill parallel scan with direct {@code command} join and outer
     * {@code ORDER BY ... LIMIT ?} evaluated strictly <em>after</em> joining and
     * filtering {@code command.commandStreamID} and {@code command.issueTime}.</p>
     *
     * <p>Uses standard {@code ->}/{@code ->>} JSON operators with JDBC
     * positional parameters (no string interpolation of {@code jsonFieldName}
     * or search patterns, and no raw {@code ?} JSONB existence operators).</p>
     */
    public ParameterizedQuery createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
            CommandStatusFilter filter,
            String jsonFieldName,
            String ilikeSeparatorPattern,
            String normalizedSubstringPattern,
            boolean orderedNewestFirst,
            long sqlLimit) {
        if (filter == null
                || !isValidJsonFieldName(jsonFieldName)
                || ilikeSeparatorPattern == null || ilikeSeparatorPattern.isEmpty()
                || normalizedSubstringPattern == null || normalizedSubstringPattern.isEmpty()) {
            return null;
        }
        PushdownFilterCriteria criteria = extractPushdownFilterCriteria(filter);
        if (criteria == null) {
            return null;
        }

        List<Object> params = new ArrayList<>();
        List<String> conditions = new ArrayList<>();
        appendStatusTablePredicates(criteria, conditions, params);

        String escapedKeyForLike = jsonFieldName.replace("_", "\\_");
        conditions.add("cs." + RESULT + " IS NOT NULL");
        conditions.add("(cs." + RESULT + "::text COLLATE \"C\") LIKE ?");
        params.add("%\"" + escapedKeyForLike + "\"%");

        String fieldExpr = "COALESCE(cs." + RESULT + "->'inlineRecords'->0->>?::text, cs." + RESULT + "->>?::text, '')";
        // Guard the per-row JSON parser behind a byte-wise COLLATE "C" ILIKE check
        // anchored at the target JSON key (plus a literal backslash-u escape check for
        // Unicode-escaped JSON strings) so 96%+ of non-matching commandstatus rows
        // are rejected in C without invoking PostgreSQL's text-JSON lexer.
        conditions.add("CASE WHEN ((cs." + RESULT + "::text COLLATE \"C\") ILIKE ?"
                + " OR (cs." + RESULT + "::text COLLATE \"C\") LIKE ? ESCAPE '!')"
                + " THEN (" + fieldExpr + " ILIKE ?"
                + " AND regexp_replace(" + fieldExpr + ", '[^A-Za-z0-9]', '', 'g') ILIKE ?)"
                + " ELSE false END");
        params.add("%\"" + escapedKeyForLike + "\"" + ilikeSeparatorPattern);
        params.add("%\\u%");
        params.add(jsonFieldName);
        params.add(jsonFieldName);
        params.add(ilikeSeparatorPattern);
        params.add(jsonFieldName);
        params.add(jsonFieldName);
        params.add(normalizedSubstringPattern);

        return buildDirectJoinPushdownQuery(criteria, conditions, params, orderedNewestFirst, sqlLimit);
    }

    private ParameterizedQuery buildDirectJoinPushdownQuery(
            PushdownFilterCriteria criteria,
            List<String> conditions,
            List<Object> params,
            boolean orderedNewestFirst,
            long sqlLimit) {
        String commandTableName = criteria.commandTableName();
        boolean hasCommandTable = commandTableName != null && !commandTableName.isBlank();

        if (criteria.commandStreamIds() != null) {
            conditions.add("c." + ICommandStore.CommandField.COMMANDSTREAM_ID + " = ANY (?::bigint[])");
            params.add(new ParameterizedQuery.BigIntArray(criteria.commandStreamIds()));
        }
        if (criteria.issueTime() != null) {
            conditions.add("c." + ICommandStore.CommandField.ISSUE_TIME + " BETWEEN ?::timestamp AND ?::timestamp");
            params.add(PostgisUtils.checkAndGetValidInstant(criteria.issueTime().getMin()));
            params.add(PostgisUtils.checkAndGetValidInstant(criteria.issueTime().getMax()));
        }

        StringBuilder sql = new StringBuilder();
        if (hasCommandTable) {
            sql.append("SELECT cs.*, c.")
                    .append(ICommandStore.CommandField.COMMANDSTREAM_ID)
                    .append(" AS ")
                    .append(PROJECTED_COMMAND_STREAM_ID_COLUMN)
                    .append(" FROM ")
                    .append(this.getStoreTableName())
                    .append(" cs ")
                    .append(criteria.hasCommandFilter() ? "INNER JOIN " : "LEFT JOIN ")
                    .append(commandTableName)
                    .append(" c ON c.id = cs.")
                    .append(COMMAND_ID);
        } else {
            sql.append("SELECT cs.* FROM ")
                    .append(this.getStoreTableName())
                    .append(" cs");
        }
        sql.append(" WHERE ").append(String.join(" AND ", conditions));
        if (orderedNewestFirst) {
            sql.append(" ORDER BY cs.").append(REPORT_TIME).append(" DESC, cs.id DESC");
        } else {
            sql.append(" ORDER BY cs.").append(REPORT_TIME).append(" ASC, cs.id ASC");
        }
        if (sqlLimit > 0L && sqlLimit < Long.MAX_VALUE) {
            sql.append(" LIMIT ?");
            params.add(sqlLimit);
        }
        return new ParameterizedQuery(sql.toString(), Collections.unmodifiableList(params));
    }
}
