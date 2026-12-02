/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.builder.filter.command;

import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.command.CommandFilter;
import org.sensorhub.api.datastore.command.CommandStatusFilter;
import org.sensorhub.api.datastore.command.ICommandStore;
import org.sensorhub.impl.datastore.postgis.builder.generator.SelectFilterQueryGenerator;
import org.sensorhub.impl.datastore.postgis.utils.PostgisUtils;
import org.vast.util.Asserts;

import java.util.List;

public class SelectCommandStatusFilterQuery extends BaseCommandStatusFilterQuery<SelectFilterQueryGenerator> {
    public static final String COMMAND_STREAM_ID_ALIAS = "_oscar_cmd_stream_id";

    public SelectCommandStatusFilterQuery(String tableName, SelectFilterQueryGenerator filterQueryGenerator) {
        super(tableName, filterQueryGenerator);
    }

    public SelectFilterQueryGenerator build(CommandStatusFilter filter) {
        filterQueryGenerator = super.build(filter);
        projectCommandStreamIdIfApplicable();
        return filterQueryGenerator;
    }

    /**
     * Projects {@code <commandTable>.commandStreamID AS _oscar_cmd_stream_id} onto
     * root {@code commandstatus} entry queries so status result deserialization
     * avoids per-row N+1 lookups against the command store. Reuses an existing
     * {@code INNER JOIN} when a {@link CommandFilter} joined the command table,
     * adds a projection-only {@code LEFT JOIN} only when {@code result} is in the
     * selected columns, and omits the projection on key-only ({@code SELECT id})
     * and non-root joined queries.
     */
    public void projectCommandStreamIdIfApplicable() {
        if (this.commandTableName == null || this.commandTableName.isBlank()) {
            return;
        }
        if (this.tableName == null || !this.tableName.equals(this.filterQueryGenerator.getTableName())) {
            return;
        }
        List<String> selectFields = this.filterQueryGenerator.getSelectFields();
        if (isKeyOnlySelect(selectFields)) {
            return;
        }
        boolean commandTableAlreadyJoined = this.filterQueryGenerator.hasInnerJoinOnTable(this.commandTableName);
        boolean includesResult = selectFields != null && (selectFields.isEmpty()
                || selectFields.contains("*")
                || selectFields.stream().anyMatch(f -> "result".equalsIgnoreCase(f)));
        if (!commandTableAlreadyJoined && !includesResult) {
            return;
        }
        if (!commandTableAlreadyJoined) {
            this.filterQueryGenerator.addProjectionLeftJoin(
                    this.commandTableName + " ON (" + this.tableName + ".commandID)::bigint = " + this.commandTableName + ".id");
        }
        this.filterQueryGenerator.addSelectExpression(
                this.commandTableName + "." + ICommandStore.CommandField.COMMANDSTREAM_ID + " AS " + COMMAND_STREAM_ID_ALIAS);
    }

    private static boolean isKeyOnlySelect(List<String> selectFields) {
        return selectFields != null
                && selectFields.size() == 1
                && "id".equalsIgnoreCase(selectFields.get(0));
    }

    protected void handleReportTimeFilter(TemporalFilter temporalFilter) {
        if (temporalFilter != null) {
            addCondition(this.tableName+".reportTime IS NOT NULL");
            if (temporalFilter.isLatestTime()) {
                filterQueryGenerator.addDistinct(this.tableName+".commandID");
                filterQueryGenerator.addDistinct(this.tableName+".reportTime");
                filterQueryGenerator.addOrderBy(this.tableName+".commandID");
                filterQueryGenerator.addOrderBy(this.tableName+".reportTime DESC ");
            } else {
                String min = PostgisUtils.checkAndGetValidInstant(temporalFilter.getMin());
                String max = PostgisUtils.checkAndGetValidInstant(temporalFilter.getMax());

                String sb = tableName + ".reportTime BETWEEN ?::timestamp AND ?::timestamp";
                addCondition(sb);
                addParameter(min);
                addParameter(max);
            }
        }
    }

    protected void handleExecutionTimeFilter(TemporalFilter temporalFilter) {
        if (temporalFilter != null) {
            addCondition(this.tableName+".executionTime IS NOT NULL");
            if (temporalFilter.isLatestTime()) {
                filterQueryGenerator.addDistinct(this.tableName+".commandID");
                filterQueryGenerator.addDistinct(this.tableName+".executionTime");
                filterQueryGenerator.addOrderBy(this.tableName+".commandID");
                filterQueryGenerator.addOrderBy(this.tableName+".executionTime DESC ");
            } else {
                String min = PostgisUtils.checkAndGetValidInstant(temporalFilter.getMin());
                String max = PostgisUtils.checkAndGetValidInstant(temporalFilter.getMax());

                String sb = tableName + ".executionTime "
                        + PostgisUtils.getOperator(temporalFilter.getOperator())
                        + " tsrange(?::timestamp, ?::timestamp, '[]')";
                addCondition(sb);
                addParameter(min);
                addParameter(max);
            }
        }
    }

    protected void handleLatest() {
        filterQueryGenerator.addDistinct(this.tableName+".commandID");
        filterQueryGenerator.addDistinct(this.tableName+".reportTime");
        filterQueryGenerator.addOrderBy(this.tableName+".commandID");
        filterQueryGenerator.addOrderBy(this.tableName+".reportTime DESC ");
    }

    protected void handleCommandFilter(CommandFilter commandFilter) {
        if(commandFilter != null) {
            // create join
            Asserts.checkNotNull(this.commandTableName, "Command table name should not be null");
            this.filterQueryGenerator.addInnerJoin(this.commandTableName+" ON ("+this.tableName+".commandID)::bigint = "+this.commandTableName+".id");
            SelectCommandFilterQuery commandFilterQuery = new SelectCommandFilterQuery(this.commandTableName, filterQueryGenerator);
            commandFilterQuery.setCommandStatusTableName(this.tableName);
            commandFilterQuery.setCommandStreamTableName(this.commandStreamTableName);
            this.filterQueryGenerator = commandFilterQuery.build(commandFilter);
        }
    }
}
