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

import org.sensorhub.api.datastore.RangeFilter;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.feature.FeatureFilterBase;
import org.sensorhub.api.datastore.feature.IFeatureStoreBase;
import org.sensorhub.impl.datastore.postgis.utils.PostgisUtils;
import org.vast.ogc.gml.IFeature;

import java.util.Set;

import static org.sensorhub.api.datastore.feature.IFeatureStoreBase.FeatureField.GEOMETRY;
import static org.sensorhub.api.datastore.feature.IFeatureStoreBase.FeatureField.VALID_TIME;

public abstract class QueryBuilderBaseFeatureStore<V extends IFeature,VF extends IFeatureStoreBase.FeatureField,
        F extends FeatureFilterBase<? super V>> extends QueryBuilder {

    public final static String EXTENT_COLUMN_NAME = "bextent";

    public QueryBuilderBaseFeatureStore(String tableName) {
        super(tableName);
    }

    public String createTableQuery() {
        // NOTE: do not use JSONB because we need to keep order to the properties for geoGSON
        // see: https://www.postgresql.org/docs/current/datatype-json.html
        return "CREATE TABLE " + this.getStoreTableName() +
                " (id BIGSERIAL," +
                " parentId bigint,"+
                GEOMETRY +" GEOMETRY, "+
                VALID_TIME +" tsrange,"+
                "data JSONB)";
    }

    public String insertFeatureQuery() {
        return "INSERT INTO "+this.getStoreTableName()+" (parentId,"+GEOMETRY+", "+VALID_TIME+", data) VALUES (?,?,?,?)";
    }

    public String insertFeatureByIdQuery() {
        return insertFeatureByIdPreparedQuery();
    }

    public String insertFeatureByIdPreparedQuery() {
        return "INSERT INTO " + this.getStoreTableName() +
                " (id, parentId, " + GEOMETRY + ", " + VALID_TIME + ", data) " +
                "VALUES (?::int8, ?::int8, ST_GeomFromWKB(?::bytea), ?::tsrange, ?::jsonb)";
    }

    public String selectByPrimaryKeyQuery() {
        return "SELECT data FROM " + this.getStoreTableName() + " WHERE id = ? AND lower(" + this.getStoreTableName() + ".validTime) = ?::timestamp";
    }

    public String existsByIdQuery() {
        return "SELECT EXISTS(SELECT 1 from "+this.getStoreTableName()+" WHERE id = ?)";
    }

    /**
     * Returns the stable parent relationship for a feature ID. A feature can have several
     * temporal versions, but every version is required to keep the same parent; ordering by the
     * newest version also makes this work for an ID whose description is no longer current.
     */
    public String selectParentByIdQuery() {
        return "SELECT parentid FROM " + this.getStoreTableName() +
                " WHERE id = ? ORDER BY lower(validTime) DESC LIMIT 1";
    }

    public String existsByUidQuery() {
        return "SELECT EXISTS(SELECT 1 from "+this.getStoreTableName()+" WHERE (data->'properties'->>'uid') = ?)";
    }
    public String updateByIdQuery() {
        return "UPDATE "+this.getStoreTableName()+" SET "+GEOMETRY+" = ?, " +VALID_TIME+" = ?, " +
                "data = ?  " +
                "WHERE id = ?";
    }

    public String addOrUpdateByIdQuery() {
        return addOrUpdateByIdPreparedQuery();
    }

    public String addOrUpdateByIdPreparedQuery() {
        return this.insertFeatureByIdPreparedQuery() +
                " ON CONFLICT ((data->'properties'->>'uid'), " + VALID_TIME + ") DO " +
                "UPDATE SET " + GEOMETRY + " = EXCLUDED." + GEOMETRY + ", " +
                VALID_TIME + " = EXCLUDED." + VALID_TIME + ", data = EXCLUDED.data";
    }

    public String selectExtentQuery() {
        return "SELECT ST_Extent("+GEOMETRY+") as "+EXTENT_COLUMN_NAME+" FROM "+this.getStoreTableName();
    }

    public String selectUidQuery() {
        return "SELECT count(*) as uidCount FROM "+this.getStoreTableName()+" where data->'properties'->>'uid' = ? LIMIT 1";
    }

    public String selectLastVersionByUidQuery(String uid, String timestamp) {
        return selectLastVersionByUidQuery() ;
    }

    public String selectLastVersionByUidQuery() {
        return "SELECT DISTINCT ON (id) id,validTime,parentid " +
                "FROM " + this.getStoreTableName() + " WHERE (data->'properties'->>'uid') = ? " +
                "AND validTime " +
                PostgisUtils.getOperator(RangeFilter.RangeOp.CONTAINS) +
                " ?::timestamp order by id, lower(validTime) DESC";
    }

    public String selectLastVersionByIdQuery(long id, String timestamp) {
        return selectLastVersionByIdQuery();
    }

    public String selectLastVersionByIdQuery() {
        return "SELECT id,validTime,parentid "+
                "FROM "+this.getStoreTableName()+" WHERE id = ? AND " +
                this.getStoreTableName()+".validTime " +
                PostgisUtils.getOperator(RangeFilter.RangeOp.CONTAINS) +
                " ?::timestamp "+
                "order by lower(validTime) ASC";
    }

    public String countFeatureQuery() {
        return "SELECT COUNT(DISTINCT data->'properties'->>'uid') AS recordsCount FROM " + this.getStoreTableName();
    }

    public String removeByPrimaryKeyQuery() {
        return "DELETE FROM "+this.getStoreTableName()+" WHERE id = ? AND  lower("+this.getStoreTableName()+".validTime)::timestamp =  ?::timestamp";
    }

    public String removeByTimeRangeQuery(TemporalFilter temporalFilter) {
        return "DELETE FROM "+this.getStoreTableName()+" WHERE validTime "+ PostgisUtils.getOperator(temporalFilter) +" ?";
    }

    public String createUidUniqueIndexQuery() {
        return "CREATE UNIQUE INDEX "+this.getStoreTableName()+"_feature_uid_idx ON "+this.getStoreTableName()+" " +
                "((data->'properties'->>'uid'), "+VALID_TIME+")";
    }
    public String createValidTimeIndexQuery() {
        return "CREATE INDEX "+this.getStoreTableName()+"_feature_valid_time_0_idx ON "+this.getStoreTableName()+ " using GIST (validTime)";
    }

    public String createIdIndexQuery() {
        return "CREATE INDEX "+this.getStoreTableName()+"_feature_id_idx ON "+this.getStoreTableName()+" (id)";
    }

    public String createTrigramExtensionQuery() {
        return "CREATE EXTENSION IF NOT EXISTS pg_trgm";
    }

    public String createTrigramDescriptionFullTextIndexQuery() {
        return "CREATE INDEX "+this.getStoreTableName()+"_feature_desc_full_text_datastream_idx ON  "+this.getStoreTableName()+" USING GIN ((data->'properties'->>'description') gin_trgm_ops)";
    }

    public String createTrigramUidFullTextIndexQuery() {
        return "CREATE INDEX "+this.getStoreTableName()+"_feature_uid_full_text_datastream_idx ON  "+this.getStoreTableName()+" USING GIN ((data->'properties'->>'uid') gin_trgm_ops)";
    }

    public abstract String createSelectEntriesQuery(F filter, Set<VF> fields);

    public abstract ParameterizedQuery createParameterizedSelectEntriesQuery(F filter, Set<VF> fields);

    public abstract String createRemoveEntriesQuery(F filter);

    public abstract ParameterizedQuery createParameterizedRemoveEntriesQuery(F filter);

}
