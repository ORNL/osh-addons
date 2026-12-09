/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.
 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.store.obs;

import org.junit.Assume;
import org.junit.Test;
import org.postgresql.PGStatement;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.DataStreamInfo;
import org.sensorhub.api.data.IDataStreamInfo;
import org.sensorhub.api.data.IObsData;
import org.sensorhub.api.datastore.obs.ObsFilter;
import org.sensorhub.api.feature.FeatureId;
import org.sensorhub.impl.datastore.postgis.IdProviderType;
import org.sensorhub.impl.datastore.postgis.archive.UtcJdbcTime;
import org.sensorhub.impl.datastore.postgis.builder.ParameterizedQuery;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderObsStore;
import org.sensorhub.impl.datastore.postgis.connection.ConnectionManager;
import org.vast.data.TextEncodingImpl;
import org.vast.swe.SWEHelper;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TestObservationKeysetIterator {
    private static final String BASE = "SELECT obs.phenomenontime,obs.id FROM obs WHERE datastreamid=?";

    @Test
    public void firstPageHasStableAscendingOrderAndNoOffset() {
        String sql = ObservationKeysetIterator.pageSql(BASE, false, null, false);

        assertEquals("SELECT page.* FROM (" + BASE + ") page " +
                "ORDER BY page.phenomenontime ASC NULLS FIRST, page.id ASC LIMIT ?", sql);
        assertFalse(sql.contains("OFFSET"));
    }

    @Test
    public void nullTimeContinuationFinishesNullsThenMovesToTimedRows() {
        String sql = ObservationKeysetIterator.pageSql(BASE, true, null, false);

        assertTrue(sql.contains("page.phenomenontime IS NULL AND page.id>?"));
        assertTrue(sql.contains("OR page.phenomenontime IS NOT NULL"));
        assertFalse(sql.contains("OFFSET"));
    }

    @Test
    public void timedContinuationUsesDirectionAndStableIdTieBreak() {
        Instant cursor = Instant.parse("2026-01-01T00:00:00Z");
        String ascending = ObservationKeysetIterator.pageSql(BASE, true, cursor, false);
        String descending = ObservationKeysetIterator.pageSql(BASE, true, cursor, true);

        assertTrue(ascending.contains("page.phenomenontime>?"));
        assertTrue(descending.contains("page.phenomenontime<?"));
        assertTrue(ascending.contains("page.phenomenontime=? AND page.id>?"));
        assertTrue(descending.endsWith(
                "ORDER BY page.phenomenontime DESC NULLS FIRST, page.id ASC LIMIT ?"));
    }

    @Test
    public void variableKeysetPagesDisableServerPreparePromotion() throws Exception {
        AtomicInteger threshold = new AtomicInteger(Integer.MIN_VALUE);
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(
                TestObservationKeysetIterator.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class, PGStatement.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("unwrap")) {
                        assertEquals(PGStatement.class, args[0]);
                        return proxy;
                    }
                    if (method.getName().equals("setPrepareThreshold")) {
                        threshold.set((Integer) args[0]);
                        return null;
                    }
                    throw new AssertionError("Unexpected proxy method: " + method.getName());
                });

        ObservationKeysetIterator.disableGenericPlanPromotion(statement);

        assertEquals(0, threshold.get());
    }

    @Test
    public void minResultTimeBoundExtractsConcreteLowerBoundsAndSkipsLatestOrUnbounded() {
        Instant lower = Instant.parse("2026-11-04T01:04:36.850Z");
        Instant upper = Instant.parse("2026-11-04T01:04:45.883Z");

        org.junit.Assert.assertNull(OscarTieredObsStore.minResultTimeBound(null));
        org.junit.Assert.assertNull(OscarTieredObsStore.minResultTimeBound(
                new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                        .withPhenomenonTimeDuring(lower, upper)
                        .build()));
        org.junit.Assert.assertNull(OscarTieredObsStore.minResultTimeBound(
                new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                        .withLatestResult()
                        .build()));
        org.junit.Assert.assertNull(OscarTieredObsStore.minResultTimeBound(
                new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                        .withResultTime(new org.sensorhub.api.datastore.TemporalFilter.Builder()
                                .withAllTimes()
                                .build())
                        .build()));
        org.junit.Assert.assertNull(OscarTieredObsStore.minResultTimeBound(
                new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                        .withResultTime(new org.sensorhub.api.datastore.TemporalFilter.Builder()
                                .withRange(Instant.MIN, upper)
                                .build())
                        .build()));

        assertEquals(lower, OscarTieredObsStore.minResultTimeBound(
                new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                        .withResultTimeDuring(lower, upper)
                        .build()));
        assertEquals(lower, OscarTieredObsStore.minResultTimeBound(
                new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                        .withResultTime(new org.sensorhub.api.datastore.TemporalFilter.Builder()
                                .withSingleValue(lower)
                                .build())
                        .build()));
        org.junit.Assert.assertNotNull(OscarTieredObsStore.minResultTimeBound(
                new org.sensorhub.api.datastore.obs.ObsFilter.Builder()
                        .withResultTime(new org.sensorhub.api.datastore.TemporalFilter.Builder()
                                .withCurrentTime()
                                .build())
                        .build()));
    }

    @Test
    public void sparsePostFilterCrossesTwentyThousandEqualAndNullTimestampsBothDirections()
            throws Exception {
        Assume.assumeTrue("OSCAR_IT_ARCHIVE_DIR enables the disposable PostgreSQL probe",
                System.getenv("OSCAR_IT_ARCHIVE_DIR") != null);
        String table = "codex_keyset_it_" + UUID.randomUUID().toString().replace("-", "");
        int rowCount = 20_005;
        long equalIdBase = 100_000L;
        long equalFoiBase = 200_000L;
        long nullIdBase = 300_000L;
        long nullFoiBase = 400_000L;
        Instant equalTime = Instant.parse("2026-02-01T00:00:00Z");

        try (Connection setup = directConnection(); Statement statement = setup.createStatement()) {
            statement.execute("CREATE TABLE " + table +
                    " (id bigint PRIMARY KEY, foiid bigint NOT NULL, phenomenontime timestamp)");
            insertRows(setup, table, equalIdBase, equalFoiBase, equalTime, rowCount);
            insertRows(setup, table, nullIdBase, nullFoiBase, null, rowCount);
        }

        ConnectionManager manager = new ConnectionManager(
                "localhost:5432", "gis", "postgres", "postgres");
        try {
            for (boolean descending : List.of(false, true)) {
                assertSparseRows(manager, table, "phenomenontime IS NOT NULL", descending,
                        Set.of(equalFoiBase + 1, equalFoiBase + rowCount),
                        List.of(equalIdBase + 1, equalIdBase + rowCount));
                assertSparseRows(manager, table, "phenomenontime IS NULL", descending,
                        Set.of(nullFoiBase + 1, nullFoiBase + rowCount),
                        List.of(nullIdBase + 1, nullIdBase + rowCount));
            }
        } finally {
            manager.close();
            try (Connection cleanup = directConnection(); Statement statement = cleanup.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS " + table);
            }
        }
    }

    private static void insertRows(Connection connection, String table, long idBase, long foiBase,
                                   Instant phenomenonTime, int rowCount) throws Exception {
        String sql = "INSERT INTO " + table +
                " SELECT ? + series, ? + series, ? FROM generate_series(1, ?) series";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, idBase);
            statement.setLong(2, foiBase);
            if (phenomenonTime == null)
                statement.setTimestamp(3, null);
            else
                UtcJdbcTime.setInstant(statement, 3, phenomenonTime);
            statement.setInt(4, rowCount);
            assertEquals(rowCount, statement.executeUpdate());
        }
    }

    private static void assertSparseRows(ConnectionManager manager, String table, String condition,
                                         boolean descending, Set<Long> matchingFois,
                                         List<Long> expectedIds) {
        ParameterizedQuery query = new ParameterizedQuery(
                "SELECT id,foiid,phenomenontime FROM " + table + " WHERE " + condition,
                List.of());
        List<Long> actualIds = new ArrayList<>();
        try (ObservationKeysetIterator<Row> rows = new ObservationKeysetIterator<>(
                query, manager, 20_000, 2, descending,
                TestObservationKeysetIterator::readRow,
                row -> matchingFois.contains(row.foiId()), true)) {
            while (rows.hasNext())
                actualIds.add(rows.next().id());
        }
        assertEquals(expectedIds, actualIds);
    }

    private static Row readRow(ResultSet result) {
        try {
            return new Row(result.getLong("id"), result.getLong("foiid"),
                    UtcJdbcTime.getInstant(result, "phenomenontime"));
        } catch (SQLException error) {
            throw new IllegalStateException(error);
        }
    }

    private static Connection directConnection() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:postgresql://localhost:5432/gis", "postgres", "postgres");
    }

    private record Row(long id, long foiId, Instant phenomenonTime) {}

    @Test
    public void concurrentlyDeletedDatastreamRowsAreSkippedWithoutNpeAcrossLatestSelectAndGet() throws Exception {
        SWEHelper fac = new SWEHelper();
        var recordStruct = fac.createRecord()
                .name("status")
                .addField("time", fac.createTime().asSamplingTimeIsoUTC())
                .addField("value", fac.createCount())
                .build();
        IDataStreamInfo liveStreamInfo = new DataStreamInfo.Builder()
                .withName("status")
                .withRecordDescription(recordStruct)
                .withRecordEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(BigId.fromLong(1, 10L), "urn:osh:system:test:lane1"))
                .build();
        IDataStreamInfo nullStructStreamInfo = (IDataStreamInfo) Proxy.newProxyInstance(
                IDataStreamInfo.class.getClassLoader(),
                new Class<?>[]{IDataStreamInfo.class},
                (proxy, method, args) -> "getRecordStructure".equals(method.getName()) ? null : null);

        Instant t1 = Instant.parse("2026-10-01T12:00:00Z");
        Instant t2 = Instant.parse("2026-10-01T12:00:05Z");
        Instant t3 = Instant.parse("2026-10-01T12:00:10Z");
        String validJson = "{\"time\":\"2026-10-01T12:00:05Z\",\"value\":42}";

        List<FakeObsRow> mixedRows = List.of(
                new FakeObsRow(1L, 999L, t1, t1, validJson), // concurrently deleted datastream (getDataStreamInfo == null)
                new FakeObsRow(2L, 100L, t2, t2, validJson), // live datastream
                new FakeObsRow(3L, 888L, t3, t3, validJson)  // datastream with null recordStructure
        );

        Map<Long, IDataStreamInfo> streamsById = new HashMap<>();
        streamsById.put(100L, liveStreamInfo);
        streamsById.put(888L, nullStructStreamInfo);
        // 999L is intentionally absent to simulate concurrent deletion

        // 1. selectEntries with resultTime=latest skips concurrently deleted / null-schema datastreams without NPE
        //    and still returns the surviving live datastream observation.
        FakeObsStore mixedStore = new FakeObsStore(mixedRows, streamsById);
        ObsFilter latestFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(1, 999L), BigId.fromLong(1, 100L), BigId.fromLong(1, 888L))
                .withLatestResult()
                .build();
        List<Map.Entry<BigId, IObsData>> latestEntries;
        try (Stream<Map.Entry<BigId, IObsData>> s = mixedStore.selectEntries(latestFilter)) {
            latestEntries = s.toList();
        }
        assertEquals("Only the live datastream observation must be emitted", 1, latestEntries.size());
        assertEquals(2L, latestEntries.get(0).getKey().getIdAsLong());
        assertEquals(100L, latestEntries.get(0).getValue().getDataStreamID().getIdAsLong());
        assertEquals(42, latestEntries.get(0).getValue().getResult().getIntValue(1));

        // 2. Polling resultTime=latest exclusively for a concurrently deleted datastream returns empty stream (no NPE).
        FakeObsStore deletedOnlyStore = new FakeObsStore(
                List.of(new FakeObsRow(10L, 999L, t1, t1, validJson)), Map.of());
        ObsFilter deletedOnlyFilter = new ObsFilter.Builder()
                .withDataStreams(BigId.fromLong(1, 999L))
                .withLatestResult()
                .build();
        try (Stream<Map.Entry<BigId, IObsData>> s = deletedOnlyStore.selectEntries(deletedOnlyFilter)) {
            assertTrue("Deleted-datastream latest poll must return empty stream without NPE",
                    s.toList().isEmpty());
        }

        // 3. Point lookup get(BigId) for an observation whose datastream was deleted returns null (no NPE).
        assertNull("get(BigId) must return null without NPE when datastream is missing",
                deletedOnlyStore.get(BigId.fromLong(1, 10L)));
        assertNull("get(BigId) must return null without NPE when recordStructure is null",
                new FakeObsStore(List.of(new FakeObsRow(11L, 888L, t3, t3, validJson)), streamsById)
                        .get(BigId.fromLong(1, 11L)));
        IObsData livePoint = new FakeObsStore(
                List.of(new FakeObsRow(12L, 100L, t2, t2, validJson)), streamsById)
                .get(BigId.fromLong(1, 12L));
        assertNotNull(livePoint);
        assertEquals(42, livePoint.getResult().getIntValue(1));

        // 4. ObservationKeysetIterator skips null parsed entries without passing null to predicate and keeps paging.
        AtomicInteger predicateNullCalls = new AtomicInteger();
        AtomicInteger pageCalls = new AtomicInteger();
        List<List<FakeObsRow>> pages = List.of(
                List.of(new FakeObsRow(1L, 999L, t1, t1, validJson), new FakeObsRow(2L, 999L, t2, t2, validJson)),
                List.of(new FakeObsRow(3L, 100L, t3, t3, validJson))
        );
        try (ObservationKeysetIterator<Map.Entry<BigId, IObsData>> iter = new ObservationKeysetIterator<>(
                new ParameterizedQuery("SELECT * FROM obs", List.of()),
                () -> fakeObsConnection(pages.get(Math.min(pageCalls.getAndIncrement(), pages.size() - 1))),
                2, 2, 10L, false,
                rs -> mixedStore.resultSetToEntry(rs, null),
                entry -> {
                    if (entry == null) {
                        predicateNullCalls.incrementAndGet();
                        throw new AssertionError("Predicate must never receive null skipped entries");
                    }
                    return true;
                },
                false)) {
            List<Map.Entry<BigId, IObsData>> collected = new ArrayList<>();
            while (iter.hasNext()) {
                collected.add(iter.next());
            }
            assertEquals(1, collected.size());
            assertEquals(3L, collected.get(0).getKey().getIdAsLong());
            assertEquals(0, predicateNullCalls.get());
            assertEquals(2, pageCalls.get());
        }
    }

    private record FakeObsRow(long id, long dataStreamId, Instant phenomenonTime, Instant resultTime, String resultJson) {}

    private static final class FakeObsStore extends PostgisObsStoreImpl {
        private final List<FakeObsRow> rows;
        private final Map<Long, IDataStreamInfo> streamsById;

        FakeObsStore(List<FakeObsRow> rows, Map<Long, IDataStreamInfo> streamsById) {
            super(1, IdProviderType.SEQUENTIAL, new QueryBuilderObsStore("obs"), false);
            this.rows = rows;
            this.streamsById = streamsById;
        }

        @Override
        protected IDataStreamInfo getDataStreamInfo(BigId dataStreamId) {
            if (dataStreamId == null)
                return null;
            return streamsById.get(dataStreamId.getIdAsLong());
        }

        @Override
        protected Connection openReadConnection() {
            return fakeObsConnection(rows);
        }
    }

    private static Connection fakeObsConnection(List<FakeObsRow> rows) {
        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(
                TestObservationKeysetIterator.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class, PGStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "unwrap" -> proxy;
                    case "setPrepareThreshold", "setLong", "setInt", "setObject", "setArray",
                         "setTimestamp", "setString", "close" -> null;
                    case "executeQuery" -> fakeObsResultSet(rows);
                    default -> throw new UnsupportedOperationException("PreparedStatement." + method.getName());
                });
        return (Connection) Proxy.newProxyInstance(
                TestObservationKeysetIterator.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "prepareStatement" -> ps;
                    case "setReadOnly", "close" -> null;
                    case "createArrayOf" -> Proxy.newProxyInstance(
                            java.sql.Array.class.getClassLoader(),
                            new Class<?>[]{java.sql.Array.class},
                            (ap, am, aargs) -> "free".equals(am.getName()) ? null : args[1]);
                    default -> throw new UnsupportedOperationException("Connection." + method.getName());
                });
    }

    private static ResultSet fakeObsResultSet(List<FakeObsRow> rows) {
        AtomicInteger idx = new AtomicInteger(-1);
        AtomicBoolean wasNull = new AtomicBoolean(false);
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "next":
                            return idx.incrementAndGet() < rows.size();
                        case "wasNull":
                            return wasNull.get();
                        case "close":
                            return null;
                        case "getLong": {
                            FakeObsRow r = rows.get(idx.get());
                            String col = String.valueOf(args[0]).toLowerCase(java.util.Locale.ROOT);
                            if ("id".equals(col)) {
                                wasNull.set(false);
                                return r.id();
                            }
                            if ("datastreamid".equals(col)) {
                                wasNull.set(false);
                                return r.dataStreamId();
                            }
                            if ("foiid".equals(col)) {
                                wasNull.set(true);
                                return 0L;
                            }
                            throw new SQLException("Unexpected getLong column: " + col);
                        }
                        case "getTimestamp": {
                            FakeObsRow r = rows.get(idx.get());
                            String col = String.valueOf(args[0]).toLowerCase(java.util.Locale.ROOT);
                            Instant ts = "resulttime".equals(col) ? r.resultTime() : r.phenomenonTime();
                            wasNull.set(ts == null);
                            return ts == null ? null : Timestamp.from(ts);
                        }
                        case "getString": {
                            FakeObsRow r = rows.get(idx.get());
                            String col = String.valueOf(args[0]).toLowerCase(java.util.Locale.ROOT);
                            if ("result".equals(col)) {
                                wasNull.set(r.resultJson() == null);
                                return r.resultJson();
                            }
                            throw new SQLException("Unexpected getString column: " + col);
                        }
                        default:
                            throw new UnsupportedOperationException("ResultSet." + method.getName());
                    }
                });
    }
}
