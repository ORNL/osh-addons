/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.builder.filter;

import org.sensorhub.api.common.BigId;
import org.sensorhub.impl.datastore.postgis.builder.generator.FilterQueryGenerator;

import java.util.SortedSet;
import java.util.stream.Collectors;

public abstract class FilterQuery<F extends FilterQueryGenerator> {
    protected String commandStreamTableName;
    protected String commandStatusTableName;
    protected String commandTableName;
    protected String sysDescTableName;
    protected String dataStreamTableName;
    protected String foiTableName;
    protected String obsTableName;

    protected String tableName;

    protected F filterQueryGenerator;

    protected FilterQuery(String tableName, F filterQueryGenerator) {
        this.tableName = tableName;
        this.filterQueryGenerator = filterQueryGenerator;
    }

    protected void handleInternalIDs(SortedSet<BigId> ids) {
        if (ids != null && !ids.isEmpty()) {
            String operator = "IN";
            if(ids.size() == 1) {
                operator = "=";
            }
            addCondition(this.tableName+".id "+operator+" (" + placeholders(ids.size()) + ")");
            ids.forEach(bigId -> addParameter(bigId.getIdAsLong()));
        }
    }

    protected void handleParentInternalIDs(SortedSet<BigId> ids) {
        if (ids != null && !ids.isEmpty()) {
            addCondition(this.tableName + ".parentId IN (" + placeholders(ids.size()) + ")");
            ids.forEach(bigId -> addParameter(bigId.getIdAsLong()));
        }
    }

    protected void addParentUidCondition(String uidExpr, SortedSet<String> uniqueIds) {
        if (uniqueIds != null && !uniqueIds.isEmpty()) {
            if (uniqueIds.size() == 1) {
                addCondition(uidExpr + " = ?");
                addParameter(uniqueIds.first());
            } else {
                addCondition(uidExpr + " IN (" + placeholders(uniqueIds.size()) + ")");
                uniqueIds.forEach(this::addParameter);
            }
        }
    }

    protected void addJoin(String join) {
        filterQueryGenerator.addJoin(join);
    }

    protected void addCondition(String condition) {
        filterQueryGenerator.addCondition(condition);
    }

    protected void addParameter(Object parameter) {
        filterQueryGenerator.addParameter(parameter);
    }

    protected String placeholders(int count) {
        return java.util.stream.IntStream.range(0, count)
                .mapToObj(i -> "?")
                .collect(Collectors.joining(","));
    }

    public void setCommandStreamTableName(String commandStreamTableName) {
        this.commandStreamTableName = commandStreamTableName;
    }

    public void setCommandStatusTableName(String commandStatusTableName) {
        this.commandStatusTableName = commandStatusTableName;
    }

    public void setCommandTableName(String commandTableName) {
        this.commandTableName = commandTableName;
    }

    public void setSysDescTableName(String sysDescTableName) {
        this.sysDescTableName = sysDescTableName;
    }

    public void setDataStreamTableName(String dataStreamTableName) {
        this.dataStreamTableName = dataStreamTableName;
    }

    public void setFoiTableName(String foiTableName) {
        this.foiTableName = foiTableName;
    }

    public void setObsTableName(String obsTableName) {
        this.obsTableName = obsTableName;
    }

}
