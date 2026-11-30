/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.builder.filter.feature;

import org.sensorhub.api.datastore.feature.FeatureFilter;
import org.sensorhub.api.datastore.system.SystemFilter;
import org.sensorhub.impl.datastore.postgis.builder.generator.RemoveFilterQueryGenerator;

import java.util.stream.Collectors;

public class RemoveSystemWithDescFilterQuery extends BaseSystemWithDescFilterQuery<RemoveFilterQueryGenerator> {

    public RemoveSystemWithDescFilterQuery(String tableName, RemoveFilterQueryGenerator filterQueryGenerator) {
        super(tableName, filterQueryGenerator);
    }

    @Override
    protected void handleParentFilter(FeatureFilter parentFilter) {
        throw new UnsupportedOperationException();
    }

    protected void handleParentFilter(SystemFilter parentFilter) {
        if (parentFilter != null) {
            handleParentInternalIDs(parentFilter.getInternalIDs());
            if (parentFilter.getUniqueIDs() != null && !parentFilter.getUniqueIDs().isEmpty()) {
                this.filterQueryGenerator.addUsing(this.tableName);
                addParentUidCondition(this.tableName + ".data->'properties'->>'uid'", parentFilter.getUniqueIDs());
            }
        }
    }
}
