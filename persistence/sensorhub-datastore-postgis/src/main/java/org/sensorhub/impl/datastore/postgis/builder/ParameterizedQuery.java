package org.sensorhub.impl.datastore.postgis.builder;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public record ParameterizedQuery(String sql, List<Object> parameters) {
    /**
     * Typed marker for {@code bigint[]} JDBC array bind parameters so streaming
     * callers can allocate via {@link Connection#createArrayOf(String, Object[])}
     * and deterministically call {@link Array#free()} on cursor close or error.
     */
    public record BigIntArray(Long[] values) {
        public BigIntArray {
            values = values != null ? values.clone() : new Long[0];
        }

        @Override
        public Long[] values() {
            return values.clone();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof BigIntArray that && Arrays.equals(this.values, that.values);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(values);
        }
    }

    public void bind(PreparedStatement preparedStatement) throws SQLException {
        for (int i = 0; i < parameters.size(); i++) {
            Object param = parameters.get(i);
            if (param instanceof BigIntArray) {
                throw new IllegalStateException(
                        "BigIntArray parameters require bindWithArrays(Connection, PreparedStatement) so JDBC Arrays are freed");
            }
            preparedStatement.setObject(i + 1, param);
        }
    }

    public List<Array> bindWithArrays(Connection connection, PreparedStatement preparedStatement) throws SQLException {
        List<Array> created = null;
        try {
            for (int i = 0; i < parameters.size(); i++) {
                Object param = parameters.get(i);
                if (param instanceof BigIntArray bigIntArray) {
                    Array sqlArray = connection.createArrayOf("bigint", bigIntArray.values());
                    if (created == null) {
                        created = new ArrayList<>(2);
                    }
                    created.add(sqlArray);
                    preparedStatement.setArray(i + 1, sqlArray);
                } else {
                    preparedStatement.setObject(i + 1, param);
                }
            }
            return created != null ? created : List.of();
        } catch (SQLException | RuntimeException | Error e) {
            if (created != null) {
                for (Array array : created) {
                    try {
                        array.free();
                    } catch (Throwable freeFailure) {
                        e.addSuppressed(freeFailure);
                    }
                }
            }
            throw e;
        }
    }
}
