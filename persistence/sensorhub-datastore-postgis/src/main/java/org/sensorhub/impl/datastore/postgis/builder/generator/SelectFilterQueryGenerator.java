/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.builder.generator;

import org.sensorhub.impl.datastore.postgis.builder.ParameterizedQuery;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class SelectFilterQueryGenerator extends FilterQueryGenerator {
    protected List<String> orderBy;
    protected List<String> groupBy;
    protected List<String> distinct;
    protected List<String> innerJoin;
    protected List<String> prioritizedInnerJoins;
    protected List<String> extraSelectExpressions;
    protected List<String> projectionLeftJoins;
    protected boolean parentTableOnly;

    public String getTableName() {
        return this.tableName;
    }

    public List<String> getSelectFields() {
        return this.selectFields;
    }

    public void setParentTableOnly(boolean parentTableOnly) {
        this.parentTableOnly = parentTableOnly;
    }

    private String fromClause() {
        return (this.parentTableOnly ? " FROM ONLY " : " FROM ") + this.tableName;
    }

    public String toQuery() {
        StringBuilder sb = new StringBuilder();
        if (selectFields != null) {
            // filters fields or *
            sb.append("SELECT ");
            if (distinct != null && !distinct.isEmpty()) {
                sb.append("DISTINCT on (").append(this.distinct.stream().collect(Collectors.joining(","))).append(")");
            }

            // to get count and use it with LIMIT and OFFSET
            if (this.selectFields != null && !this.selectFields.isEmpty()) {
                sb.append(selectFields.stream().map(fieldName -> this.tableName+"."+fieldName).collect(Collectors.joining(",")));
            } else {
                sb.append(" ").append(this.tableName).append(".* ");
            }
            if (this.extraSelectExpressions != null && !this.extraSelectExpressions.isEmpty()) {
                sb.append(", ").append(String.join(", ", this.extraSelectExpressions));
            }

            sb.append(fromClause());
        }
        if (this.prioritizedInnerJoins != null && !this.prioritizedInnerJoins.isEmpty()) {
            sb.append(" INNER JOIN ");
            sb.append(this.prioritizedInnerJoins.stream().collect(Collectors.joining(" INNER JOIN ")));
        }
        if (this.joins != null && !this.joins.isEmpty()) {
            sb.append(" JOIN ");
            sb.append(this.joins.stream().collect(Collectors.joining(" JOIN ")));
        }
        if (this.innerJoin != null && !this.innerJoin.isEmpty()) {
            // add Inner join and its corresponding conditions
            sb.append(" INNER JOIN ");
            sb.append(this.innerJoin.stream().collect(Collectors.joining(" INNER JOIN ")));
        }
        if (this.selectFields != null && this.projectionLeftJoins != null && !this.projectionLeftJoins.isEmpty()) {
            sb.append(" LEFT JOIN ");
            sb.append(String.join(" LEFT JOIN ", this.projectionLeftJoins));
        }
        // check WHERE clause
        if (this.addConditions != null && !this.addConditions.isEmpty()) {
            sb.append(" WHERE ");
            sb.append(this.addConditions.stream().collect(Collectors.joining(" AND ")));
        }
        if (this.orConditions != null && !this.orConditions.isEmpty()) {
            if (addConditions == null || addConditions.isEmpty()) {
                sb.append(" WHERE ");
            }
            sb.append(this.orConditions.stream().collect(Collectors.joining(" OR ")));
        }
        if (this.groupBy != null && !this.groupBy.isEmpty()) {
            sb.append(" GROUP BY ");
            sb.append(this.groupBy.stream().collect(Collectors.joining(", ")));
        }

        if (this.orderBy != null && !this.orderBy.isEmpty()) {
            sb.append(" ORDER BY ");
            sb.append(this.orderBy.stream().collect(Collectors.joining(", ")));
        }
        if (this.limit >= 0) {
            sb.append(" LIMIT ").append(this.limit);
        }

        return sb.toString();
    }

    public String toCountQuery() {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT COUNT(*)");
        sb.append(fromClause());

        if (this.prioritizedInnerJoins != null && !this.prioritizedInnerJoins.isEmpty()) {
            sb.append(" INNER JOIN ");
            sb.append(this.prioritizedInnerJoins.stream().collect(Collectors.joining(" INNER JOIN ")));
        }
        if (this.joins != null && !this.joins.isEmpty()) {
            sb.append(" JOIN ");
            sb.append(this.joins.stream().collect(Collectors.joining(" JOIN ")));
        }
        if (this.innerJoin != null && !this.innerJoin.isEmpty()) {
            // add Inner join and its corresponding conditions
            sb.append(" INNER JOIN ");
            sb.append(this.innerJoin.stream().collect(Collectors.joining(" INNER JOIN ")));
        }
        // check WHERE clause
        if (this.addConditions != null && !this.addConditions.isEmpty()) {
            sb.append(" WHERE ");
            sb.append(this.addConditions.stream().collect(Collectors.joining(" AND ")));
        }
        if (this.orConditions != null && !this.orConditions.isEmpty()) {
            if (addConditions == null || addConditions.isEmpty()) {
                sb.append(" WHERE ");
            }
            sb.append(this.orConditions.stream().collect(Collectors.joining(" OR ")));
        }
        if (this.groupBy != null && !this.groupBy.isEmpty()) {
            sb.append(" GROUP BY ");
            sb.append(this.groupBy.stream().collect(Collectors.joining(", ")));
        }
        if (this.limit >= 0) {
            sb.append(" LIMIT ").append(this.limit);
        }

        return sb.toString();
    }

    public ParameterizedQuery toParameterizedCountQuery() {
        return new ParameterizedQuery(toCountQuery(), getParameters());
    }


    private void checkGroupBy() {
        if (this.groupBy == null) {
            this.groupBy = new ArrayList<>();
        }
    }

    private void checkOrderBy() {
        if (this.orderBy == null) {
            this.orderBy = new ArrayList<>();
        }
    }

    private void checkDistinct() {
        if (this.distinct == null) {
            this.distinct = new ArrayList<>();
        }
    }

    public void addDistinct(String distinct) {
        this.checkDistinct();
        this.distinct.add(distinct);
    }

    public void addGroupBy(String groupBy) {
        this.checkGroupBy();
        this.groupBy.add(groupBy);
    }

    public void addOrderBy(String orderBy) {
        this.checkOrderBy();
        this.orderBy.add(orderBy);
    }

    /**
     * Removes presentation-only ordering for callers that apply their own
     * stable outer order (for example a keyset page or an aggregate metadata
     * scan). A composed filter can also use {@code DISTINCT ON} to select the
     * current/latest version of a related resource; PostgreSQL requires that
     * selection's ordering to remain inside the subquery, so it is retained.
     */
    public void clearPresentationOrderBy() {
        if (distinct == null || distinct.isEmpty())
            this.orderBy = null;
    }

    public void addInnerJoin(String innerJoin) {
        this.checkInnerJoin();
        this.innerJoin.add(innerJoin);
    }

    public void addPrioritizedInnerJoin(String innerJoin) {
        if (this.prioritizedInnerJoins == null) {
            this.prioritizedInnerJoins = new ArrayList<>();
        }
        this.prioritizedInnerJoins.add(innerJoin);
    }

    /**
     * Appends a raw projection expression to {@link #toQuery()} (never emitted
     * by {@link #toCountQuery()}). Duplicate expressions are ignored.
     */
    public void addSelectExpression(String expression) {
        if (expression == null || expression.isBlank()) {
            return;
        }
        if (this.extraSelectExpressions == null) {
            this.extraSelectExpressions = new ArrayList<>();
        }
        if (!this.extraSelectExpressions.contains(expression)) {
            this.extraSelectExpressions.add(expression);
        }
    }

    /**
     * Appends a projection-only {@code LEFT JOIN} clause to {@link #toQuery()}
     * (omitted from {@link #toCountQuery()} so count queries avoid unnecessary
     * lookup joins). Duplicate clauses are ignored.
     */
    public void addProjectionLeftJoin(String leftJoin) {
        if (leftJoin == null || leftJoin.isBlank()) {
            return;
        }
        if (this.projectionLeftJoins == null) {
            this.projectionLeftJoins = new ArrayList<>();
        }
        if (!this.projectionLeftJoins.contains(leftJoin)) {
            this.projectionLeftJoins.add(leftJoin);
        }
    }

    /**
     * Clears any projection-only select expressions and {@code LEFT JOIN}s
     * (used for key-only {@code SELECT id} queries or before recomputing
     * projections once selected fields are finalized).
     */
    public void clearProjections() {
        this.extraSelectExpressions = null;
        this.projectionLeftJoins = null;
    }

    /**
     * Returns whether an existing {@code JOIN} or {@code INNER JOIN} clause
     * already references {@code table} as its leading table token.
     */
    public boolean hasInnerJoinOnTable(String table) {
        if (table == null || table.isBlank()) {
            return false;
        }
        return containsTableJoin(this.prioritizedInnerJoins, table)
                || containsTableJoin(this.joins, table)
                || containsTableJoin(this.innerJoin, table);
    }

    private static boolean containsTableJoin(List<String> joinClauses, String table) {
        if (joinClauses == null || joinClauses.isEmpty()) {
            return false;
        }
        int tableLen = table.length();
        for (String clause : joinClauses) {
            if (clause == null) {
                continue;
            }
            String trimmed = clause.trim();
            if (trimmed.equalsIgnoreCase(table)) {
                return true;
            }
            if (trimmed.length() > tableLen
                    && trimmed.regionMatches(true, 0, table, 0, tableLen)
                    && Character.isWhitespace(trimmed.charAt(tableLen))) {
                return true;
            }
        }
        return false;
    }

    protected void checkInnerJoin() {
        if (this.innerJoin == null) {
            this.innerJoin = new ArrayList<>();
        }
    }
}
