/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis;

import org.junit.Test;
import org.sensorhub.api.command.CommandData;
import org.sensorhub.api.command.CommandResult;
import org.sensorhub.api.command.CommandStatus;
import org.sensorhub.api.command.CommandStreamInfo;
import org.sensorhub.api.command.ICommandResult;
import org.sensorhub.api.command.ICommandStatus;
import org.sensorhub.api.command.ICommandStreamInfo;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.TemporalFilter;
import org.sensorhub.api.datastore.command.CommandFilter;
import org.sensorhub.api.datastore.command.CommandStatusFilter;
import org.sensorhub.api.datastore.command.ICommandStatusStore;
import org.sensorhub.api.datastore.command.ICommandStore;
import org.sensorhub.api.datastore.command.ICommandStreamStore;
import org.sensorhub.api.feature.FeatureId;
import org.sensorhub.impl.datastore.postgis.builder.ParameterizedQuery;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderCommandStatusStore;
import org.sensorhub.impl.datastore.postgis.builder.QueryBuilderCommandStore;
import org.sensorhub.impl.datastore.postgis.builder.query.command.SelectEntriesCommandStatusQuery;
import org.sensorhub.impl.datastore.postgis.store.PostgisStore;
import org.sensorhub.impl.datastore.postgis.store.command.PostgisCommandStatusStore;
import org.sensorhub.impl.datastore.postgis.store.command.PostgisCommandStoreImpl;
import org.sensorhub.impl.datastore.postgis.store.command.PostgisCommandStreamStoreImpl;
import org.sensorhub.impl.datastore.postgis.utils.SerializerUtils;
import org.vast.data.TextEncodingImpl;
import org.vast.swe.SWEHelper;

import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.sensorhub.api.datastore.command.ICommandStatusStore.CommandStatusField.COMMAND_ID;

public class PostgisCommandStatusStreamingTest {

    private static final int ID_SCOPE = 1;
    private static final long STREAM_ID = 42L;

    private static ICommandStreamStore stubCommandStreamStore(String tableName) {
        return (ICommandStreamStore) Proxy.newProxyInstance(
                ICommandStreamStore.class.getClassLoader(),
                new Class<?>[]{ICommandStreamStore.class},
                (proxy, method, args) -> {
                    if ("getDatastoreName".equals(method.getName())) {
                        return tableName;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static ICommandStore stubCommandStore(String tableName) {
        return (ICommandStore) Proxy.newProxyInstance(
                ICommandStore.class.getClassLoader(),
                new Class<?>[]{ICommandStore.class},
                (proxy, method, args) -> {
                    if ("getDatastoreName".equals(method.getName())) {
                        return tableName;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static ICommandStatusStore stubCommandStatusStore(String tableName) {
        return (ICommandStatusStore) Proxy.newProxyInstance(
                ICommandStatusStore.class.getClassLoader(),
                new Class<?>[]{ICommandStatusStore.class},
                (proxy, method, args) -> {
                    if ("getDatastoreName".equals(method.getName())) {
                        return tableName;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static QueryBuilderCommandStatusStore createLinkedStatusBuilder() {
        QueryBuilderCommandStatusStore builder = new QueryBuilderCommandStatusStore("cmdstatus") {};
        builder.linkTo(stubCommandStreamStore("cmdstreams"));
        builder.linkTo(stubCommandStore("cmd"));
        return builder;
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = haystack.indexOf(needle, idx)) >= 0) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    @Test
    public void testSqlProjectsCommandStreamIdWithLeftJoinWhenNoCommandFilterAndResultSelected() {
        QueryBuilderCommandStatusStore builder = createLinkedStatusBuilder();

        // 1. fields == null, no CommandFilter -> LEFT JOIN + projection
        ParameterizedQuery allFields = builder.createParameterizedSelectEntriesQuery(
                new CommandStatusFilter.Builder().build(), null);
        String allSql = allFields.sql();
        assertTrue("Expected projected commandStreamID alias: " + allSql,
                allSql.contains("cmd.commandStreamID AS _oscar_cmd_stream_id"));
        assertTrue("Expected LEFT JOIN to command table: " + allSql,
                allSql.contains("LEFT JOIN cmd ON (cmdstatus.commandID)::bigint = cmd.id"));
        assertFalse("Must not add INNER JOIN when no CommandFilter is present: " + allSql,
                allSql.toUpperCase(Locale.ROOT).contains("INNER JOIN"));

        // 2. fields explicitly includes result, no CommandFilter -> LEFT JOIN + projection
        Set<ICommandStatusStore.CommandStatusField> resultFields = Set.of(
                COMMAND_ID,
                new ICommandStatusStore.CommandStatusField("result"));
        ParameterizedQuery explicitResult = builder.createParameterizedSelectEntriesQuery(
                new CommandStatusFilter.Builder().build(), resultFields);
        String explicitResultSql = explicitResult.sql();
        assertTrue("Expected projected commandStreamID alias when result field requested: " + explicitResultSql,
                explicitResultSql.contains("cmd.commandStreamID AS _oscar_cmd_stream_id"));
        assertTrue("Expected LEFT JOIN when result field requested without CommandFilter: " + explicitResultSql,
                explicitResultSql.contains("LEFT JOIN cmd ON (cmdstatus.commandID)::bigint = cmd.id"));

        // 3. fields omits result, no CommandFilter -> NO LEFT JOIN, NO projection
        ParameterizedQuery noResult = builder.createParameterizedSelectEntriesQuery(
                new CommandStatusFilter.Builder().build(), Set.of(COMMAND_ID));
        String noResultSql = noResult.sql();
        assertFalse("Must not project _oscar_cmd_stream_id when result not selected and cmd not joined: " + noResultSql,
                noResultSql.contains("_oscar_cmd_stream_id"));
        assertFalse("Must not add LEFT JOIN when result not selected: " + noResultSql,
                noResultSql.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));

        // 4. latestReport() DISTINCT ON without CommandFilter -> valid DISTINCT ON + LEFT JOIN + projection
        ParameterizedQuery latestNoCmd = builder.createParameterizedSelectEntriesQuery(
                new CommandStatusFilter.Builder().latestReport().build(), null);
        String latestSql = latestNoCmd.sql();
        assertTrue("Expected DISTINCT ON preserved: " + latestSql,
                latestSql.toUpperCase(Locale.ROOT).contains("DISTINCT ON (CMDSTATUS.COMMANDID,CMDSTATUS.REPORTTIME)"));
        assertTrue("Expected projected commandStreamID alias with DISTINCT ON: " + latestSql,
                latestSql.contains("cmd.commandStreamID AS _oscar_cmd_stream_id"));
        assertTrue("Expected LEFT JOIN with DISTINCT ON: " + latestSql,
                latestSql.contains("LEFT JOIN cmd ON (cmdstatus.commandID)::bigint = cmd.id"));
        assertTrue("Expected ORDER BY preserved with DISTINCT ON: " + latestSql,
                latestSql.contains("ORDER BY cmdstatus.commandID, cmdstatus.reportTime DESC"));
    }

    @Test
    public void testSqlProjectsCommandStreamIdReusingInnerJoinWhenCommandFilterPresent() {
        QueryBuilderCommandStatusStore builder = createLinkedStatusBuilder();

        CommandStatusFilter withCommandFilter = new CommandStatusFilter.Builder()
                .withCommands(new CommandFilter.Builder()
                        .withInternalIDs(BigId.fromLong(ID_SCOPE, 100L))
                        .build())
                .build();

        // 1. fields == null + CommandFilter -> reuses INNER JOIN cmd, zero LEFT JOIN, single join to cmd
        ParameterizedQuery qAll = builder.createParameterizedSelectEntriesQuery(withCommandFilter, null);
        String sqlAll = qAll.sql();
        assertTrue("Expected projected commandStreamID alias: " + sqlAll,
                sqlAll.contains("cmd.commandStreamID AS _oscar_cmd_stream_id"));
        assertTrue("Expected INNER JOIN cmd: " + sqlAll,
                sqlAll.contains("INNER JOIN cmd ON (cmdstatus.commandID)::bigint = cmd.id"));
        assertFalse("Must not emit duplicate LEFT JOIN when INNER JOIN cmd exists: " + sqlAll,
                sqlAll.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));
        assertEquals("Command table must be joined exactly once: " + sqlAll,
                1, countOccurrences(sqlAll, "JOIN cmd ON"));

        // 2. fields = Set.of(COMMAND_ID) + CommandFilter -> projects _oscar_cmd_stream_id reusing existing INNER JOIN
        ParameterizedQuery qCmdId = builder.createParameterizedSelectEntriesQuery(
                withCommandFilter, Set.of(COMMAND_ID));
        String sqlCmdId = qCmdId.sql();
        assertTrue("Expected projected alias when CommandFilter already joined cmd: " + sqlCmdId,
                sqlCmdId.contains("cmd.commandStreamID AS _oscar_cmd_stream_id"));
        assertFalse("Must not emit LEFT JOIN when INNER JOIN cmd exists: " + sqlCmdId,
                sqlCmdId.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));

        // 3. latestReport() DISTINCT ON + CommandFilter
        CommandStatusFilter latestWithCmd = new CommandStatusFilter.Builder()
                .withReportTime(new TemporalFilter.Builder().withLatestTime().build())
                .withCommands(new CommandFilter.Builder()
                        .withInternalIDs(BigId.fromLong(ID_SCOPE, 100L))
                        .build())
                .build();
        ParameterizedQuery qLatest = builder.createParameterizedSelectEntriesQuery(latestWithCmd, null);
        String sqlLatest = qLatest.sql();
        assertTrue("Expected DISTINCT ON preserved: " + sqlLatest,
                sqlLatest.toUpperCase(Locale.ROOT).contains("DISTINCT ON"));
        assertTrue("Expected projected alias with DISTINCT ON + CommandFilter: " + sqlLatest,
                sqlLatest.contains("cmd.commandStreamID AS _oscar_cmd_stream_id"));
        assertFalse("Must not emit LEFT JOIN when CommandFilter joined cmd: " + sqlLatest,
                sqlLatest.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));
        assertEquals(1, countOccurrences(sqlLatest, "JOIN cmd ON"));
    }

    @Test
    public void testSqlOmitsProjectionOnCountKeyOnlyAndReverseCommandJoinQueries() {
        QueryBuilderCommandStatusStore builder = createLinkedStatusBuilder();
        ICommandStreamStore csStore = stubCommandStreamStore("cmdstreams");
        ICommandStore cmdStore = stubCommandStore("cmd");

        CommandStatusFilter noCmdFilter = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .build();
        CommandStatusFilter withCmdFilter = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withCommands(new CommandFilter.Builder()
                        .withInternalIDs(BigId.fromLong(ID_SCOPE, 77L))
                        .build())
                .build();

        // 1. COUNT(*) without CommandFilter -> no projection, no LEFT JOIN
        ParameterizedQuery countNoCmd = builder.createParameterizedSelectEntriesCountQuery(noCmdFilter);
        String countNoCmdSql = countNoCmd.sql();
        assertTrue(countNoCmdSql.startsWith("SELECT COUNT(*) FROM cmdstatus"));
        assertFalse("COUNT(*) must never project _oscar_cmd_stream_id: " + countNoCmdSql,
                countNoCmdSql.contains("_oscar_cmd_stream_id"));
        assertFalse("COUNT(*) without CommandFilter must not add LEFT JOIN: " + countNoCmdSql,
                countNoCmdSql.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));

        // 2. COUNT(*) with CommandFilter -> keeps INNER JOIN, no projection, no LEFT JOIN
        ParameterizedQuery countWithCmd = builder.createParameterizedSelectEntriesCountQuery(withCmdFilter);
        String countWithCmdSql = countWithCmd.sql();
        assertTrue(countWithCmdSql.startsWith("SELECT COUNT(*) FROM cmdstatus INNER JOIN cmd ON"));
        assertFalse(countWithCmdSql.contains("_oscar_cmd_stream_id"));
        assertFalse(countWithCmdSql.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));

        // 3. Key-only (SELECT id) without CommandFilter -> no projection, no LEFT JOIN
        ParameterizedQuery keysNoCmd = builder.createParameterizedSelectKeysQuery(noCmdFilter);
        String keysNoCmdSql = keysNoCmd.sql();
        assertTrue("Key-only query must select only id: " + keysNoCmdSql,
                keysNoCmdSql.startsWith("SELECT cmdstatus.id FROM cmdstatus"));
        assertFalse(keysNoCmdSql.contains("_oscar_cmd_stream_id"));
        assertFalse(keysNoCmdSql.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));

        // 4. Key-only (SELECT id) WITH CommandFilter -> keeps INNER JOIN, no projection
        ParameterizedQuery keysWithCmd = builder.createParameterizedSelectKeysQuery(withCmdFilter);
        String keysWithCmdSql = keysWithCmd.sql();
        assertTrue("Key-only query with CommandFilter must select only id: " + keysWithCmdSql,
                keysWithCmdSql.startsWith("SELECT cmdstatus.id FROM cmdstatus INNER JOIN cmd ON"));
        assertFalse("Key-only query must never project _oscar_cmd_stream_id: " + keysWithCmdSql,
                keysWithCmdSql.contains("_oscar_cmd_stream_id"));
        assertFalse(keysWithCmdSql.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));

        // 5. Key-only via SelectEntriesCommandStatusQuery.Builder with withStatusFilter called BEFORE withOnlyId
        String reversedOnlyIdSql = new SelectEntriesCommandStatusQuery.Builder()
                .tableName("cmdstatus")
                .linkTo(csStore)
                .linkTo(cmdStore)
                .withStatusFilter(withCmdFilter)
                .withOnlyId()
                .build()
                .toQuery();
        assertTrue(reversedOnlyIdSql.startsWith("SELECT cmdstatus.id FROM cmdstatus INNER JOIN cmd ON"));
        assertFalse(reversedOnlyIdSql.contains("_oscar_cmd_stream_id"));

        // 6. Reverse join: CommandFilter querying command table with nested CommandStatusFilter
        QueryBuilderCommandStore cmdBuilder = new QueryBuilderCommandStore("cmd");
        cmdBuilder.linkTo(csStore);
        cmdBuilder.linkTo(stubCommandStatusStore("cmdstatus"));
        CommandFilter reverseFilter = new CommandFilter.Builder()
                .withStatus(new CommandStatusFilter.Builder()
                        .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                        .build())
                .build();
        String reverseSql = cmdBuilder.createParameterizedSelectEntriesQuery(reverseFilter, null).sql();
        assertFalse("Command query joining commandstatus must not inject _oscar_cmd_stream_id: " + reverseSql,
                reverseSql.contains("_oscar_cmd_stream_id"));
        assertFalse("Command query joining commandstatus must not inject LEFT JOIN: " + reverseSql,
                reverseSql.toUpperCase(Locale.ROOT).contains("LEFT JOIN"));

        // 7. LIMIT pushdown: pushed when valuePredicate == null, omitted when valuePredicate != null
        String boundedNoPredSql = builder.createParameterizedSelectEntriesQuery(
                new CommandStatusFilter.Builder().withLimit(25L).build(), null).sql();
        assertTrue("Expected SQL LIMIT 25 when no Java valuePredicate: " + boundedNoPredSql,
                boundedNoPredSql.endsWith("LIMIT 25"));

        String boundedWithPredSql = builder.createParameterizedSelectEntriesQuery(
                new CommandStatusFilter.Builder()
                        .withLimit(25L)
                        .withValuePredicate(status -> true)
                        .build(),
                null).sql();
        assertFalse("SQL must omit LIMIT when Java valuePredicate is present: " + boundedWithPredSql,
                boundedWithPredSql.toUpperCase(Locale.ROOT).contains("LIMIT"));
    }

    @Test
    public void testCursorStreamingOver2500RowsWithFetchSize1000AndZeroNPlusOneLookups() throws Exception {
        int totalRows = 2_600;
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();
        List<FakeStatusRow> rows = createStatusRows(totalRows, streamInfo, true, -1);

        RecordingJdbcHarness harness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore store = new TestableCommandStatusStore(harness, streamInfo);

        Stream<Map.Entry<BigId, ICommandStatus>> stream =
                store.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null);
        // Lazy open: connection is not borrowed until iteration begins
        assertEquals(0, harness.connectionsOpened.get());

        Iterator<Map.Entry<BigId, ICommandStatus>> it = stream.iterator();
        List<Map.Entry<BigId, ICommandStatus>> consumed = new ArrayList<>(totalRows);
        for (int i = 0; i < 50; i++) {
            assertTrue(it.hasNext());
            consumed.add(it.next());
        }
        // Incremental streaming proof: only 50 rows pulled so far, NOT all 2,600 buffered upfront
        assertEquals(50, harness.rsNextCalls.get());
        assertEquals(1, harness.connectionsOpened.get());
        assertEquals(ResultSet.TYPE_FORWARD_ONLY, harness.preparedResultSetType.get());
        assertEquals(ResultSet.CONCUR_READ_ONLY, harness.preparedResultSetConcurrency.get());
        assertEquals(PostgisStore.STREAM_FETCH_SIZE, harness.fetchSizeSet.get());
        assertTrue("autoCommit=false must be set before executeQuery", harness.autoCommitFalseBeforeExecute.get());
        assertTrue("fetchSize must be set before executeQuery", harness.fetchSizeBeforeExecute.get());

        // Drain remaining rows without explicitly closing stream (tests exhaustion auto-close)
        while (it.hasNext()) {
            consumed.add(it.next());
        }

        assertEquals(totalRows, consumed.size());
        assertEquals(totalRows + 1, harness.rsNextCalls.get());
        assertEquals("ResultSetMetaData must be inspected once per cursor, not per row",
                1, harness.metaDataCalls.get());
        assertEquals("Zero N+1 getCommandStreamId lookups when _oscar_cmd_stream_id is projected",
                0, store.fallbackStreamIdLookups.get());

        // Verify inline result DataBlock deserialized properly on first, middle, and last row
        assertInlineFeedback(consumed.get(0).getValue(), "feedback-1");
        assertInlineFeedback(consumed.get(1_299).getValue(), "feedback-1300");
        assertInlineFeedback(consumed.get(totalRows - 1).getValue(), "feedback-" + totalRows);

        // Verify exact reverse-order resource cleanup and autoCommit restoration
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                harness.closeEvents);

        // Verify explicit stream.close() afterwards is strictly idempotent
        stream.close();
        stream.close();
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                harness.closeEvents);
    }

    @Test
    public void testEarlyTerminationLimitAndFindFirstCloseCursorCleanly() throws Exception {
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();
        List<FakeStatusRow> rows = createStatusRows(2_600, streamInfo, true, -1);

        // 1. Stream.limit(5) with try-with-resources closes connection after reading only 5 rows
        RecordingJdbcHarness limitHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore limitStore = new TestableCommandStatusStore(limitHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> firstFive;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     limitStore.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null)) {
            firstFive = s.limit(5).toList();
        }
        assertEquals(5, firstFive.size());
        assertEquals(5, limitHarness.rsNextCalls.get());
        assertEquals(0, limitStore.fallbackStreamIdLookups.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                limitHarness.closeEvents);

        // 2. Stream.findFirst() with try-with-resources reads only 1 row and closes cleanly
        RecordingJdbcHarness firstHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore firstStore = new TestableCommandStatusStore(firstHarness, streamInfo);
        Optional<Map.Entry<BigId, ICommandStatus>> first;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     firstStore.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null)) {
            first = s.findFirst();
        }
        assertTrue(first.isPresent());
        assertEquals(1L, first.get().getKey().getIdAsLong());
        assertEquals(1, firstHarness.rsNextCalls.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                firstHarness.closeEvents);

        // 3. filter.withLimit(5) combined with Java valuePredicate (accepting every 3rd row)
        //    streams until 5 matching entries are emitted and auto-closes even without try-with-resources
        RecordingJdbcHarness predHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore predStore = new TestableCommandStatusStore(predHarness, streamInfo);
        CommandStatusFilter predFilter = new CommandStatusFilter.Builder()
                .withLimit(5L)
                .withValuePredicate(status -> status.getCommandID().getIdAsLong() % 3L == 0L)
                .build();
        List<Map.Entry<BigId, ICommandStatus>> predMatched = predStore.selectEntries(predFilter, (Set<ICommandStatusStore.CommandStatusField>) null).toList();
        assertEquals(5, predMatched.size());
        assertEquals(List.of(3L, 6L, 9L, 12L, 15L),
                predMatched.stream().map(e -> e.getValue().getCommandID().getIdAsLong()).toList());
        assertEquals(15, predHarness.rsNextCalls.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                predHarness.closeEvents);

        // 4. filter.withLimit(0) short-circuits without borrowing a connection
        RecordingJdbcHarness zeroHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore zeroStore = new TestableCommandStatusStore(zeroHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> empty = zeroStore.selectEntries(
                new CommandStatusFilter.Builder().withLimit(0L).build(), (Set<ICommandStatusStore.CommandStatusField>) null).toList();
        assertTrue(empty.isEmpty());
        assertEquals(0, zeroHarness.connectionsOpened.get());
    }

    @Test
    public void testFallbackCommandStreamLookupOnlyWhenProjectedColumnAbsentOrNull() throws Exception {
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();

        // Subcase A: _oscar_cmd_stream_id column absent from ResultSetMetaData -> falls back per row
        List<FakeStatusRow> rowsNoCol = createStatusRows(3, streamInfo, false, -1);
        RecordingJdbcHarness harnessNoCol = new RecordingJdbcHarness(rowsNoCol, false, true);
        TestableCommandStatusStore storeNoCol = new TestableCommandStatusStore(harnessNoCol, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> resultsNoCol =
                storeNoCol.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null).toList();
        assertEquals(3, resultsNoCol.size());
        assertEquals(3, storeNoCol.fallbackStreamIdLookups.get());
        assertInlineFeedback(resultsNoCol.get(1).getValue(), "feedback-2");

        // Subcase B: _oscar_cmd_stream_id column present, NULL only on row index 1 (second row)
        List<FakeStatusRow> rowsOneNull = createStatusRows(3, streamInfo, true, 1);
        RecordingJdbcHarness harnessOneNull = new RecordingJdbcHarness(rowsOneNull, true, true);
        TestableCommandStatusStore storeOneNull = new TestableCommandStatusStore(harnessOneNull, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> resultsOneNull =
                storeOneNull.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null).toList();
        assertEquals(3, resultsOneNull.size());
        assertEquals("Fallback lookup must fire ONLY for the single row with NULL _oscar_cmd_stream_id",
                1, storeOneNull.fallbackStreamIdLookups.get());
        assertInlineFeedback(resultsOneNull.get(0).getValue(), "feedback-1");
        assertInlineFeedback(resultsOneNull.get(1).getValue(), "feedback-2");
        assertInlineFeedback(resultsOneNull.get(2).getValue(), "feedback-3");
    }

    @Test
    public void testExceptionDuringSetupOrIterationClosesResourcesAndRestoresAutoCommit() throws Exception {
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();
        List<FakeStatusRow> rows = createStatusRows(10, streamInfo, true, -1);

        // Subcase A: SQLException on executeQuery -> statement closed, rollback, autoCommit restored, conn closed
        RecordingJdbcHarness execFailHarness = new RecordingJdbcHarness(rows, true, true);
        execFailHarness.failOnExecuteQuery = new SQLException("simulated executeQuery failure");
        TestableCommandStatusStore execFailStore = new TestableCommandStatusStore(execFailHarness, streamInfo);
        assertThrows(RuntimeException.class, () ->
                execFailStore.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null).toList());
        assertEquals(
                List.of("stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                execFailHarness.closeEvents);

        // Subcase B: SQLException mid-iteration on rs.next() -> full reverse-order cleanup
        RecordingJdbcHarness nextFailHarness = new RecordingJdbcHarness(rows, true, true);
        nextFailHarness.failOnRsNextAtCall = 3;
        TestableCommandStatusStore nextFailStore = new TestableCommandStatusStore(nextFailHarness, streamInfo);
        assertThrows(RuntimeException.class, () ->
                nextFailStore.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null).toList());
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                nextFailHarness.closeEvents);

        // Subcase C: RuntimeException thrown by valuePredicate -> full reverse-order cleanup
        RecordingJdbcHarness predFailHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore predFailStore = new TestableCommandStatusStore(predFailHarness, streamInfo);
        CommandStatusFilter throwingPredFilter = new CommandStatusFilter.Builder()
                .withValuePredicate(status -> {
                    if (status.getCommandID().getIdAsLong() == 2L) {
                        throw new IllegalStateException("predicate boom");
                    }
                    return true;
                })
                .build();
        assertThrows(IllegalStateException.class, () ->
                predFailStore.selectEntries(throwingPredFilter, (Set<ICommandStatusStore.CommandStatusField>) null).toList());
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                predFailHarness.closeEvents);

        // Subcase D: Connection starting with autoCommit=false restores autoCommit=false on close
        RecordingJdbcHarness nonAutoHarness = new RecordingJdbcHarness(rows.subList(0, 2), true, false);
        TestableCommandStatusStore nonAutoStore = new TestableCommandStatusStore(nonAutoHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> two =
                nonAutoStore.selectEntries(new CommandStatusFilter.Builder().build(), (Set<ICommandStatusStore.CommandStatusField>) null).toList();
        assertEquals(2, two.size());
        assertEquals(
                List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(false)", "conn.close"),
                nonAutoHarness.closeEvents);
    }

    @Test
    public void testResultTextPushdownSqlGenerationAndFallbackGuards() {
        QueryBuilderCommandStatusStore builder = createLinkedStatusBuilder();
        Instant t1 = Instant.parse("2025-01-01T00:00:00Z");
        Instant t2 = Instant.parse("2026-01-01T00:00:00Z");

        // 1. Full pushdown with statusCode, reportTime, commandStreamIDs, issueTime, ordering, limit
        CommandStatusFilter fullFilter = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withReportTimeDuring(t1, t2)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(BigId.fromLong(ID_SCOPE, 42L), BigId.fromLong(ID_SCOPE, 43L))
                        .withIssueTimeDuring(t1, t2)
                        .build())
                .build();
        ParameterizedQuery q = builder.createParameterizedSelectEntriesMatchingResultTextQuery(
                fullFilter, "%E%G%H%U%3%9%7%2%6%9%4%", true, 250L);
        assertNotNull(q);
        String sql = q.sql();
        assertFalse("Must NOT use MATERIALIZED CTE (prevents PG temp-disk spill): " + sql,
                sql.toUpperCase(Locale.ROOT).contains("MATERIALIZED"));
        assertTrue("Expected direct INNER JOIN on cmd_pkey: " + sql,
                sql.contains("FROM cmdstatus cs INNER JOIN cmd c ON c.id = cs.commandID"));
        assertTrue("Expected COLLATE \"C\" ILIKE pushdown: " + sql,
                sql.contains("(cs.result::text COLLATE \"C\") ILIKE ?"));
        assertTrue("Expected projected commandStreamID alias: " + sql,
                sql.contains("c.commandStreamID AS _oscar_cmd_stream_id"));
        assertTrue("Expected commandStreamID ANY array filter: " + sql,
                sql.contains("c.commandStreamID = ANY (?::bigint[])"));
        assertTrue("Expected newest-first ordering: " + sql,
                sql.contains("ORDER BY cs.reportTime DESC, cs.id DESC"));
        assertTrue("Expected parameterized LIMIT: " + sql, sql.endsWith("LIMIT ?"));
        assertEquals("Every '?' placeholder must map 1:1 to a JDBC parameter: " + sql,
                countOccurrences(sql, "?"), q.parameters().size());
        assertTrue(q.parameters().contains("%E%G%H%U%3%9%7%2%6%9%4%"));
        assertTrue(q.parameters().contains(new ParameterizedQuery.BigIntArray(new Long[]{42L, 43L})));
        assertEquals(250L, q.parameters().get(q.parameters().size() - 1));

        // 2. Without CommandFilter -> direct LEFT JOIN + projection, no ORDER BY / LIMIT
        ParameterizedQuery noCmd = builder.createParameterizedSelectEntriesMatchingResultTextQuery(
                new CommandStatusFilter.Builder().build(), "%A%B%", false, Long.MAX_VALUE);
        assertNotNull(noCmd);
        assertFalse("Must NOT emit MATERIALIZED CTE without CommandFilter: " + noCmd.sql(),
                noCmd.sql().toUpperCase(Locale.ROOT).contains("MATERIALIZED"));
        assertTrue(noCmd.sql().contains("LEFT JOIN cmd c ON c.id = cs.commandID"));
        assertFalse(noCmd.sql().contains("ORDER BY"));
        assertFalse(noCmd.sql().contains("LIMIT"));

        // 3. Unsupported filters return null so caller falls back cleanly to selectEntries
        assertNull(builder.createParameterizedSelectEntriesMatchingResultTextQuery(
                new CommandStatusFilter.Builder().latestReport().build(), "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingResultTextQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withSenderIDs("op1").build())
                        .build(), "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingResultTextQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withSystems(BigId.fromLong(ID_SCOPE, 9L)).build())
                        .build(), "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingResultTextQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withValuePredicate(c -> true).build())
                        .build(), "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingResultTextQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withCommandStreams(Collections.emptyList()).build())
                        .build(), "%A%", true, 10L));
    }

    @Test
    public void testResultTextPushdownFreesJdbcArraysAndFallsBackOnInvalidTokens() throws Exception {
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();
        List<FakeStatusRow> rows = createStatusRows(5, streamInfo, true, -1);

        CommandStatusFilter streamScoped = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(BigId.fromLong(ID_SCOPE, STREAM_ID))
                        .build())
                .build();

        // 1. Valid lowercase/padded token uses direct-join pushdown (no MATERIALIZED CTE) in non-cursor
        //    parallel mode (fetchSize=0, autoCommit untouched), binds %E%G%H%U%1%, and frees JDBC Array cleanly
        RecordingJdbcHarness okHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore okStore = new TestableCommandStatusStore(okHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> matched;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     okStore.selectEntriesMatchingResultText(streamScoped, "  eghu1  ", true, 3)) {
            matched = s.toList();
        }
        assertEquals(3, matched.size());
        assertFalse("Result-text pushdown must not emit MATERIALIZED CTE: " + okHarness.lastSql.get(),
                okHarness.lastSql.get().toUpperCase(Locale.ROOT).contains("MATERIALIZED"));
        assertTrue("Result-text pushdown must use direct join + COLLATE \"C\" ILIKE: " + okHarness.lastSql.get(),
                okHarness.lastSql.get().contains("(cs.result::text COLLATE \"C\") ILIKE ?"));
        assertTrue(okHarness.boundParameters.contains("%E%G%H%U%1%"));
        assertEquals("Non-cursor pushdown must not toggle autoCommit", 0, okHarness.setAutoCommitCalls.get());
        assertFalse("autoCommit must remain true before executeQuery for Parallel Seq Scan",
                okHarness.autoCommitFalseBeforeExecute.get());
        assertEquals("Non-cursor pushdown must not set cursor fetchSize > 0", 0, okHarness.setFetchSizeCalls.get());
        assertEquals(-1, okHarness.fetchSizeSet.get());
        assertEquals(1, okHarness.arraysCreated.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "array.free", "conn.close"),
                okHarness.closeEvents);

        // 1b. Early termination (findFirst + try-with-resources) in non-cursor mode frees array and closes connection
        RecordingJdbcHarness earlyHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore earlyStore = new TestableCommandStatusStore(earlyHarness, streamInfo);
        Optional<Map.Entry<BigId, ICommandStatus>> firstMatch;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     earlyStore.selectEntriesMatchingResultText(streamScoped, "EGHU1", true, 5)) {
            firstMatch = s.findFirst();
        }
        assertTrue(firstMatch.isPresent());
        assertEquals(1, earlyHarness.rsNextCalls.get());
        assertEquals(0, earlyHarness.setAutoCommitCalls.get());
        assertEquals(0, earlyHarness.setFetchSizeCalls.get());
        assertEquals(1, earlyHarness.arraysCreated.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "array.free", "conn.close"),
                earlyHarness.closeEvents);

        // 2. Exception during executeQuery still frees allocated JDBC Array and closes connection cleanly
        RecordingJdbcHarness errHarness = new RecordingJdbcHarness(rows, true, true);
        errHarness.failOnExecuteQuery = new SQLException("boom");
        TestableCommandStatusStore errStore = new TestableCommandStatusStore(errHarness, streamInfo);
        assertThrows(RuntimeException.class, () ->
                errStore.selectEntriesMatchingResultText(streamScoped, "EGHU1", true, 5).toList());
        assertEquals(0, errHarness.setAutoCommitCalls.get());
        assertEquals(0, errHarness.setFetchSizeCalls.get());
        assertEquals(1, errHarness.arraysCreated.get());
        assertEquals(
                List.of("stmt.close", "array.free", "conn.close"),
                errHarness.closeEvents);

        // 2b. Exception mid-iteration on rs.next() in non-cursor mode still closes rs, stmt, array, and conn
        RecordingJdbcHarness nextErrHarness = new RecordingJdbcHarness(rows, true, true);
        nextErrHarness.failOnRsNextAtCall = 2;
        TestableCommandStatusStore nextErrStore = new TestableCommandStatusStore(nextErrHarness, streamInfo);
        assertThrows(RuntimeException.class, () ->
                nextErrStore.selectEntriesMatchingResultText(streamScoped, "EGHU1", true, 5).toList());
        assertEquals(0, nextErrHarness.setAutoCommitCalls.get());
        assertEquals(0, nextErrHarness.setFetchSizeCalls.get());
        assertEquals(1, nextErrHarness.arraysCreated.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "array.free", "conn.close"),
                nextErrHarness.closeEvents);

        // 3. Invalid tokens (null, blank, non-alnum separator, >64 chars) fall back to standard cursor selectEntries
        for (String badToken : new String[]{null, "", "   ", "EGHU-3972", "EGHU 3972", "A".repeat(65)}) {
            RecordingJdbcHarness fbHarness = new RecordingJdbcHarness(rows, true, true);
            TestableCommandStatusStore fbStore = new TestableCommandStatusStore(fbHarness, streamInfo);
            List<Map.Entry<BigId, ICommandStatus>> fbRows =
                    fbStore.selectEntriesMatchingResultText(streamScoped, badToken, true, 2).toList();
            assertEquals("Fallback must not truncate via maxRows before caller token check", 5, fbRows.size());
            assertFalse("Fallback must use standard selectEntries SQL, not pushdown ILIKE: " + fbHarness.lastSql.get(),
                    fbHarness.lastSql.get().contains("COLLATE \"C\""));
            assertEquals(0, fbHarness.arraysCreated.get());
            assertTrue("Fallback selectEntries must retain cursor autoCommit=false",
                    fbHarness.autoCommitFalseBeforeExecute.get());
            assertEquals("Fallback selectEntries must retain cursor STREAM_FETCH_SIZE",
                    PostgisStore.STREAM_FETCH_SIZE, fbHarness.fetchSizeSet.get());
            assertEquals(
                    List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                    fbHarness.closeEvents);
        }
    }

    @Test
    public void testCommandStatusBrinIndexDdlAndUpgradeExecution() throws Exception {
        QueryBuilderCommandStatusStore defaultBuilder = new QueryBuilderCommandStatusStore();
        assertEquals(
                "CREATE INDEX IF NOT EXISTS commandstatus_reporttime_brin_idx ON commandstatus "
                        + "USING brin (reporttime) WITH (pages_per_range = 32)",
                defaultBuilder.createReportTimeBrinIndexQuery());

        List<String> executedDdls = new ArrayList<>();
        java.sql.Statement ddlStmt = (java.sql.Statement) Proxy.newProxyInstance(
                java.sql.Statement.class.getClassLoader(),
                new Class<?>[]{java.sql.Statement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "execute" -> {
                        executedDdls.add((String) args[0]);
                        yield false;
                    }
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        Connection ddlConn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> ddlStmt;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                });

        TestableCommandStatusStore store = new TestableCommandStatusStore(
                new RecordingJdbcHarness(List.of(), true, true), createTestCommandStreamInfo());
        store.runEnsureLookupIndexes(ddlConn);

        assertEquals(2, executedDdls.size());
        assertEquals(
                "CREATE INDEX IF NOT EXISTS cmdstatus_cmd_report_idx ON cmdstatus (commandid, reportTime DESC)",
                executedDdls.get(0));
        assertEquals(
                "CREATE INDEX IF NOT EXISTS cmdstatus_reporttime_brin_idx ON cmdstatus "
                        + "USING brin (reporttime) WITH (pages_per_range = 32)",
                executedDdls.get(1));
    }

    @Test
    public void testNonEmptyJsonFieldPushdownSqlGenerationAndFallbackGuards() {
        QueryBuilderCommandStatusStore builder = createLinkedStatusBuilder();
        Instant t1 = Instant.parse("2025-01-01T00:00:00Z");
        Instant t2 = Instant.parse("2026-01-01T00:00:00Z");

        // 1. Full direct-join pushdown (no MATERIALIZED CTE so 400k+ matching rows never spill to disk)
        CommandStatusFilter fullFilter = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withReportTimeDuring(t1, t2)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(BigId.fromLong(ID_SCOPE, 42L), BigId.fromLong(ID_SCOPE, 43L))
                        .withIssueTimeDuring(t1, t2)
                        .build())
                .build();
        ParameterizedQuery q = builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                fullFilter, "vehicleId", true, 25L);
        assertNotNull(q);
        String sql = q.sql();
        assertFalse("Must not use MATERIALIZED CTE for high-selectivity non-empty scans: " + sql,
                sql.toUpperCase(Locale.ROOT).contains("MATERIALIZED"));
        assertTrue("Expected direct INNER JOIN on cmd_pkey: " + sql,
                sql.contains("FROM cmdstatus cs INNER JOIN cmd c ON c.id = cs.commandID"));
        assertTrue("Expected projected commandStreamID alias: " + sql,
                sql.contains("c.commandStreamID AS _oscar_cmd_stream_id"));
        assertTrue("Expected fast COLLATE \"C\" LIKE prefilter: " + sql,
                sql.contains("(cs.result::text COLLATE \"C\") LIKE ?"));
        assertTrue("Expected parameterized inlineRecords[0] + top-level non-blank JSON check: " + sql,
                sql.contains("COALESCE(NULLIF(btrim(cs.result->'inlineRecords'->0->>?::text, E' \\t\\r\\n'), ''), "
                        + "NULLIF(btrim(cs.result->>?::text, E' \\t\\r\\n'), '')) IS NOT NULL"));
        assertFalse("Must never interpolate jsonFieldName directly into SQL: " + sql,
                sql.contains("vehicleId"));
        assertTrue("Expected commandStreamID ANY filter in WHERE before LIMIT: " + sql,
                sql.contains("c.commandStreamID = ANY (?::bigint[])"));
        assertTrue("Expected newest-first ordering: " + sql,
                sql.contains("ORDER BY cs.reportTime DESC, cs.id DESC"));
        assertTrue("Expected outer parameterized LIMIT: " + sql, sql.endsWith("LIMIT ?"));
        assertTrue("LIMIT must appear strictly after commandStreamID filter: " + sql,
                sql.indexOf("c.commandStreamID = ANY") < sql.lastIndexOf("LIMIT ?"));
        assertTrue(q.parameters().contains("%\"vehicleId\"%"));
        assertEquals(2L, q.parameters().stream().filter("vehicleId"::equals).count());
        assertTrue(q.parameters().contains(new ParameterizedQuery.BigIntArray(new Long[]{42L, 43L})));
        assertEquals(25L, q.parameters().get(q.parameters().size() - 1));

        // 2. Underscore in field name escapes LIKE wildcard while binding raw field name to ->>
        ParameterizedQuery underscoreQ = builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                new CommandStatusFilter.Builder().build(), "vehicle_id", false, Long.MAX_VALUE);
        assertNotNull(underscoreQ);
        assertTrue("Expected LEFT JOIN without CommandFilter: " + underscoreQ.sql(),
                underscoreQ.sql().contains("LEFT JOIN cmd c ON c.id = cs.commandID"));
        assertTrue("Expected oldest-first ASC ordering when orderedNewestFirst=false: " + underscoreQ.sql(),
                underscoreQ.sql().endsWith("ORDER BY cs.reportTime ASC, cs.id ASC"));
        assertFalse("Must omit LIMIT when unbounded: " + underscoreQ.sql(),
                underscoreQ.sql().contains("LIMIT"));
        assertTrue(underscoreQ.parameters().contains("%\"vehicle\\_id\"%"));
        assertEquals(2L, underscoreQ.parameters().stream().filter("vehicle_id"::equals).count());

        // 3. Invalid jsonFieldName values return null
        for (String badField : new String[]{
                null, "", " ", " vehicleId", "vehicleId ", "vehicle-id", "vehicle.id",
                "vehicle'id", "vehicle\"id", "a".repeat(65)}) {
            assertNull("Expected null for invalid jsonFieldName: " + badField,
                    builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(fullFilter, badField, true, 25L));
        }
        // Boundary: 64-char valid identifier succeeds
        assertNotNull(builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                fullFilter, "A".repeat(64), true, 25L));

        // 4. Unsupported filter clauses return null so caller falls back cleanly
        assertNull(builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                new CommandStatusFilter.Builder().latestReport().build(), "vehicleId", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withSenderIDs("op1").build())
                        .build(), "vehicleId", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withSystems(BigId.fromLong(ID_SCOPE, 9L)).build())
                        .build(), "vehicleId", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withValuePredicate(c -> true).build())
                        .build(), "vehicleId", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withCommandStreams(Collections.emptyList()).build())
                        .build(), "vehicleId", true, 10L));
    }

    @Test
    public void testNonEmptyJsonFieldPushdownNonCursorModeArrayCleanupAndFallbacks() throws Exception {
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();
        List<FakeStatusRow> rows = createStatusRows(5, streamInfo, true, -1);

        CommandStatusFilter streamScoped = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(BigId.fromLong(ID_SCOPE, STREAM_ID))
                        .build())
                .build();

        // 1. Valid field executes in non-cursor parallel mode (fetchSize=0, autoCommit untouched) and frees Array
        RecordingJdbcHarness okHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore okStore = new TestableCommandStatusStore(okHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> matched;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     okStore.selectEntriesWithNonEmptyJsonField(streamScoped, "vehicleId", true, 3)) {
            matched = s.toList();
        }
        assertEquals(3, matched.size());
        assertFalse(okHarness.lastSql.get().contains("MATERIALIZED"));
        assertTrue(okHarness.boundParameters.contains("%\"vehicleId\"%"));
        assertEquals(0, okHarness.setAutoCommitCalls.get());
        assertFalse(okHarness.autoCommitFalseBeforeExecute.get());
        assertEquals(0, okHarness.setFetchSizeCalls.get());
        assertEquals(1, okHarness.arraysCreated.get());
        assertEquals(List.of("rs.close", "stmt.close", "array.free", "conn.close"), okHarness.closeEvents);

        // 2. filter.withLimit(0L) short-circuits without borrowing a connection
        RecordingJdbcHarness zeroHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore zeroStore = new TestableCommandStatusStore(zeroHarness, streamInfo);
        CommandStatusFilter zeroFilter = new CommandStatusFilter.Builder().withLimit(0L).build();
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     zeroStore.selectEntriesWithNonEmptyJsonField(zeroFilter, "vehicleId", true, 25)) {
            assertTrue(s.toList().isEmpty());
        }
        assertEquals(0, zeroHarness.connectionsOpened.get());

        // 3. Exception during executeQuery still frees JDBC Array and closes connection
        RecordingJdbcHarness errHarness = new RecordingJdbcHarness(rows, true, true);
        errHarness.failOnExecuteQuery = new SQLException("boom");
        TestableCommandStatusStore errStore = new TestableCommandStatusStore(errHarness, streamInfo);
        assertThrows(RuntimeException.class, () ->
                errStore.selectEntriesWithNonEmptyJsonField(streamScoped, "vehicleId", true, 5).toList());
        assertEquals(1, errHarness.arraysCreated.get());
        assertEquals(List.of("stmt.close", "array.free", "conn.close"), errHarness.closeEvents);

        // 4. Invalid jsonFieldName falls back cleanly to standard cursor selectEntries without maxRows truncation
        for (String badField : new String[]{null, "", "  ", "vehicle-id", "vehicleId;", "A".repeat(65)}) {
            RecordingJdbcHarness fbHarness = new RecordingJdbcHarness(rows, true, true);
            TestableCommandStatusStore fbStore = new TestableCommandStatusStore(fbHarness, streamInfo);
            List<Map.Entry<BigId, ICommandStatus>> fbRows;
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         fbStore.selectEntriesWithNonEmptyJsonField(streamScoped, badField, true, 2)) {
                fbRows = s.toList();
            }
            assertEquals("Fallback must not truncate via maxRows", 5, fbRows.size());
            assertFalse(fbHarness.lastSql.get().contains("NULLIF"));
            assertTrue(fbHarness.autoCommitFalseBeforeExecute.get());
            assertEquals(PostgisStore.STREAM_FETCH_SIZE, fbHarness.fetchSizeSet.get());
            assertEquals(
                    List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                    fbHarness.closeEvents);
        }
    }

    @Test
    public void testNonEmptyJsonFieldTopKProbeSqlGenerationAndSelectivityGuards() {
        QueryBuilderCommandStatusStore builder = createLinkedStatusBuilder();
        Instant t1 = Instant.parse("2025-01-01T00:00:00Z");
        Instant t2 = Instant.parse("2026-01-01T00:00:00Z");

        // 1. Broad site-wide query (no CommandFilter) -> emits zero-index thin-tuple Top-K probe CTE
        CommandStatusFilter siteWide = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .build();
        ParameterizedQuery siteWideProbe = builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                siteWide, "vehicleId", true, 201L, 4096L);
        assertNotNull(siteWideProbe);
        String swSql = siteWideProbe.sql();
        assertTrue("Expected thin-tuple recent_cs CTE: " + swSql,
                swSql.startsWith("WITH recent_cs AS (SELECT cs.id, cs.commandID, cs.reportTime FROM cmdstatus cs"));
        assertFalse("Top-K probe must never use MATERIALIZED: " + swSql,
                swSql.toUpperCase(Locale.ROOT).contains("MATERIALIZED"));
        assertTrue("Expected _oscar_probe_rows projection: " + swSql,
                swSql.contains("(SELECT count(*) FROM recent_cs) AS _oscar_probe_rows"));
        assertTrue("Expected LEFT JOIN when no CommandFilter: " + swSql,
                swSql.contains("LEFT JOIN cmd c ON c.id = o.commandID"));
        assertEquals("Every '?' placeholder must map 1:1 to a JDBC parameter (zero bare JSONB '?'): " + swSql,
                countOccurrences(swSql, "?"), siteWideProbe.parameters().size());
        assertFalse("Must never interpolate jsonFieldName into SQL: " + swSql, swSql.contains("vehicleId"));
        assertTrue(siteWideProbe.parameters().contains(4096L));
        assertEquals(201L, siteWideProbe.parameters().get(siteWideProbe.parameters().size() - 1));

        // 2. Broad 8-stream multi-year filter + ASC order -> emits INNER JOIN Top-K probe query
        List<BigId> eightStreams = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            eightStreams.add(BigId.fromLong(ID_SCOPE, 100L + i));
        }
        CommandStatusFilter eightStreamBroad = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(eightStreams)
                        .withIssueTimeDuring(t1, t2)
                        .build())
                .build();
        ParameterizedQuery multiLaneProbe = builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                eightStreamBroad, "vehicleId", false, 201L, 4096L);
        assertNotNull(multiLaneProbe);
        assertTrue(multiLaneProbe.sql().contains("INNER JOIN cmd c ON c.id = o.commandID"));
        assertTrue(multiLaneProbe.sql().contains("c.commandStreamID = ANY (?::bigint[])"));
        assertTrue(multiLaneProbe.sql().contains("ORDER BY o.reportTime ASC, o.id ASC LIMIT ?"));
        assertEquals(countOccurrences(multiLaneProbe.sql(), "?"), multiLaneProbe.parameters().size());

        // 3. Unbounded Instant.MIN..Instant.MAX issueTime does not overflow signed epoch arithmetic
        CommandStatusFilter unboundedIssue = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(eightStreams)
                        .withIssueTimeDuring(Instant.MIN, Instant.MAX)
                        .build())
                .build();
        assertNotNull("Instant.MIN..Instant.MAX must be treated as broad without overflow",
                builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                        unboundedIssue, "vehicleId", true, 50L, 4096L));

        // 4. Selective filters and oversized limits return null so direct-join path runs
        List<BigId> sevenStreams = eightStreams.subList(0, 7);
        assertNull("Fewer than 8 command streams must skip Top-K probe",
                builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                        new CommandStatusFilter.Builder()
                                .withCommands(new CommandFilter.Builder().withCommandStreams(sevenStreams).build())
                                .build(), "vehicleId", true, 50L, 4096L));
        assertNull("Explicit commandIds must skip Top-K probe",
                builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                        new CommandStatusFilter.Builder()
                                .withCommands(new CommandFilter.Builder().withInternalIDs(BigId.fromLong(ID_SCOPE, 99L)).build())
                                .build(), "vehicleId", true, 50L, 4096L));
        assertNull("Narrow issueTime (< 30 days) must skip Top-K probe",
                builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                        new CommandStatusFilter.Builder()
                                .withCommands(new CommandFilter.Builder()
                                        .withCommandStreams(eightStreams)
                                        .withIssueTimeDuring(t1, t1.plus(7, ChronoUnit.DAYS))
                                        .build())
                                .build(), "vehicleId", true, 50L, 4096L));
        assertNull("sqlLimit > 2000 must skip Top-K probe",
                builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                        siteWide, "vehicleId", true, 2001L, 4096L));
        assertNull("Unbounded sqlLimit must skip Top-K probe",
                builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                        siteWide, "vehicleId", true, Long.MAX_VALUE, 4096L));
        assertNull("Invalid field name must return null",
                builder.createParameterizedSelectEntriesWithNonEmptyJsonFieldTopKProbeQuery(
                        siteWide, "bad-field!", true, 50L, 4096L));
    }

    @Test
    public void testNonEmptyJsonFieldTopKProbePhaseOneHitExhaustiveAndSparseFallback() throws Exception {
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();
        List<FakeStatusRow> rows = createStatusRows(6, streamInfo, true, -1);

        List<BigId> eightStreams = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            eightStreams.add(BigId.fromLong(ID_SCOPE, STREAM_ID + i));
        }
        CommandStatusFilter broadFilter = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withCommands(new CommandFilter.Builder().withCommandStreams(eightStreams).build())
                .build();

        // Case A: Phase-1 hit (matched == limit == 3, _oscar_probe_rows = 4096) -> 1 query only, zero fallback!
        RecordingJdbcHarness hitHarness = RecordingJdbcHarness.withQueuedResponses(true, true,
                new RecordingJdbcHarness.QueryResponse(rows.subList(0, 3), 4096L));
        TestableCommandStatusStore hitStore = new TestableCommandStatusStore(hitHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> hitMatched;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     hitStore.selectEntriesWithNonEmptyJsonField(broadFilter, "vehicleId", true, 3)) {
            hitMatched = s.toList();
        }
        assertEquals(3, hitMatched.size());
        assertEquals("Phase-1 hit must execute only 1 SQL query", 1, hitHarness.connectionsOpened.get());
        assertTrue("Phase-1 must use recent_cs Top-K probe CTE", hitHarness.executedSqls.get(0).contains("WITH recent_cs AS"));
        assertEquals(List.of("rs.close", "stmt.close", "array.free", "conn.close"), hitHarness.closeEvents);

        // Case B: Phase-1 exhaustive (matched == 2 < limit == 10, _oscar_probe_rows == 500 < 4096) -> 1 query only!
        RecordingJdbcHarness exhaustiveHarness = RecordingJdbcHarness.withQueuedResponses(true, true,
                new RecordingJdbcHarness.QueryResponse(rows.subList(0, 2), 500L));
        TestableCommandStatusStore exhaustiveStore = new TestableCommandStatusStore(exhaustiveHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> exhMatched;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     exhaustiveStore.selectEntriesWithNonEmptyJsonField(broadFilter, "vehicleId", true, 10)) {
            exhMatched = s.toList();
        }
        assertEquals(2, exhMatched.size());
        assertEquals("Exhaustive Phase-1 (< probeLimit) must not trigger Phase-2 fallback",
                1, exhaustiveHarness.connectionsOpened.get());
        assertEquals(List.of("rs.close", "stmt.close", "array.free", "conn.close"), exhaustiveHarness.closeEvents);

        // Case C: Phase-1 sparse truncation (matched == 2 < limit == 5, _oscar_probe_rows == 4096) -> Phase-2 fallback!
        RecordingJdbcHarness fallbackHarness = RecordingJdbcHarness.withQueuedResponses(true, true,
                new RecordingJdbcHarness.QueryResponse(rows.subList(0, 2), 4096L),
                new RecordingJdbcHarness.QueryResponse(rows.subList(0, 5), null));
        TestableCommandStatusStore fallbackStore = new TestableCommandStatusStore(fallbackHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> fbMatched;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     fallbackStore.selectEntriesWithNonEmptyJsonField(broadFilter, "vehicleId", true, 5)) {
            fbMatched = s.toList();
        }
        assertEquals(5, fbMatched.size());
        assertEquals("Sparse Phase-1 truncation must seamlessly execute Phase-2 fallback",
                2, fallbackHarness.connectionsOpened.get());
        assertTrue(fallbackHarness.executedSqls.get(0).contains("WITH recent_cs AS"));
        assertFalse("Phase-2 fallback must execute direct-join query without recent_cs CTE",
                fallbackHarness.executedSqls.get(1).contains("recent_cs"));
        assertEquals(2, fallbackHarness.arraysCreated.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "array.free", "conn.close",
                        "rs.close", "stmt.close", "array.free", "conn.close"),
                fallbackHarness.closeEvents);

        // Case D: Phase-1 returns 0 rows (observedProbeRows == -1) -> safely falls back to Phase-2
        RecordingJdbcHarness zeroPhase1Harness = RecordingJdbcHarness.withQueuedResponses(true, true,
                new RecordingJdbcHarness.QueryResponse(List.of(), 4096L),
                new RecordingJdbcHarness.QueryResponse(List.of(), null));
        TestableCommandStatusStore zeroPhase1Store = new TestableCommandStatusStore(zeroPhase1Harness, streamInfo);
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     zeroPhase1Store.selectEntriesWithNonEmptyJsonField(broadFilter, "vehicleId", true, 5)) {
            assertTrue(s.toList().isEmpty());
        }
        assertEquals(2, zeroPhase1Harness.connectionsOpened.get());
        assertEquals(
                List.of("rs.close", "stmt.close", "array.free", "conn.close",
                        "rs.close", "stmt.close", "array.free", "conn.close"),
                zeroPhase1Harness.closeEvents);

        // Case E: Early termination (findFirst) after Phase-1 hit closes cleanly with 1 query
        RecordingJdbcHarness earlyHarness = RecordingJdbcHarness.withQueuedResponses(true, true,
                new RecordingJdbcHarness.QueryResponse(rows.subList(0, 3), 4096L));
        TestableCommandStatusStore earlyStore = new TestableCommandStatusStore(earlyHarness, streamInfo);
        Optional<Map.Entry<BigId, ICommandStatus>> first;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     earlyStore.selectEntriesWithNonEmptyJsonField(broadFilter, "vehicleId", true, 3)) {
            first = s.findFirst();
        }
        assertTrue(first.isPresent());
        assertEquals(1, earlyHarness.connectionsOpened.get());
        assertEquals(List.of("rs.close", "stmt.close", "array.free", "conn.close"), earlyHarness.closeEvents);
    }

    @Test
    public void testSelectEntriesWithNonEmptyJsonFieldAgainstRealPostgres() throws Exception {
        String pgHostPort = "localhost:5432";
        String pgDb = "gis";
        String pgUser = "postgres";
        String pgPass = "postgres";
        String cmdTable = "test_cmd_nonempty_json_pushdown";

        PostgisCommandStoreImpl cmdStore = new PostgisCommandStoreImpl(
                pgHostPort, pgDb, pgUser, pgPass, cmdTable, ID_SCOPE, IdProviderType.UID_HASH, false);
        PostgisCommandStreamStoreImpl streamStore = (PostgisCommandStreamStoreImpl) cmdStore.getCommandStreams();
        PostgisCommandStatusStore statusStore = (PostgisCommandStatusStore) cmdStore.getStatusReports();
        try {
            SWEHelper fac = new SWEHelper();
            var paramDesc = fac.createRecord()
                    .name("adjudicationControl")
                    .addField("feedback", fac.createText())
                    .build();
            var adjResDesc = fac.createRecord()
                    .name("result")
                    .addField("vehicleId", fac.createText())
                    .addField("feedback", fac.createText())
                    .build();
            var reportResDesc = fac.createRecord()
                    .name("result")
                    .addField("reportType", fac.createText())
                    .addField("summary", fac.createText())
                    .build();

            BigId lane1Stream = streamStore.add(new CommandStreamInfo.Builder()
                    .withName("adjudicationControl")
                    .withRecordDescription(paramDesc)
                    .withRecordEncoding(new TextEncodingImpl())
                    .withResultDescription(adjResDesc)
                    .withResultEncoding(new TextEncodingImpl())
                    .withSystem(new FeatureId(BigId.fromLong(ID_SCOPE, 201L), "urn:osh:system:lane:nonempty-lane-1"))
                    .build()).getInternalID();
            BigId lane2Stream = streamStore.add(new CommandStreamInfo.Builder()
                    .withName("adjudicationControl")
                    .withRecordDescription(paramDesc)
                    .withRecordEncoding(new TextEncodingImpl())
                    .withResultDescription(adjResDesc)
                    .withResultEncoding(new TextEncodingImpl())
                    .withSystem(new FeatureId(BigId.fromLong(ID_SCOPE, 202L), "urn:osh:system:lane:nonempty-lane-2"))
                    .build()).getInternalID();
            BigId reportStream = streamStore.add(new CommandStreamInfo.Builder()
                    .withName("reportControl")
                    .withRecordDescription(paramDesc)
                    .withRecordEncoding(new TextEncodingImpl())
                    .withResultDescription(reportResDesc)
                    .withResultEncoding(new TextEncodingImpl())
                    .withSystem(new FeatureId(BigId.fromLong(ID_SCOPE, 203L), "urn:osh:system:site:nonempty-report"))
                    .build()).getInternalID();

            var paramsBlock = paramDesc.createDataBlock();
            paramsBlock.setStringValue(0, "p");

            // Spread timestamps across distinct days so reportTime scoping is timezone-agnostic
            Instant baseDay = Instant.parse("2025-01-10T12:00:00Z");

            // --- Lane 1 populated rows (older than all 10 Lane 2 rows) ---
            BigId lane1Old = addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay, ICommandStatus.CommandStatusCode.COMPLETED, "MSCU1000001", "lane1 oldest");
            BigId lane1Mid = addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay.plus(10, ChronoUnit.DAYS), ICommandStatus.CommandStatusCode.COMPLETED, "EGHU2000002", "lane1 middle");
            BigId lane1New = addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay.plus(20, ChronoUnit.DAYS), ICommandStatus.CommandStatusCode.COMPLETED, "CMAU3000003", "lane1 newest inline");

            // Lane 1 flat top-level vehicleId row (newest populated row on Lane 1)
            BigId cmdLane1Flat = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(30, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            BigId lane1Flat = insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdLane1Flat, baseDay.plus(30, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"vehicleId\":\"  FLAT9876543  \",\"feedback\":\"flat top-level\"}");

            // --- Lane 1 non-matching rows (newer than Lane 1 populated rows, must all be excluded) ---
            // 1. Compact empty "vehicleId":""
            BigId cmdCompactEmpty = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(40, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdCompactEmpty, baseDay.plus(40, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"vehicleId\":\"\",\"feedback\":\"compact empty\"}]}");

            // 2. Spaced empty "vehicleId" : ""
            BigId cmdSpacedEmpty = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(41, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdSpacedEmpty, baseDay.plus(41, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"vehicleId\" : \"\", \"feedback\" : \"spaced empty\"}]}");

            // 3. Whitespace-only "vehicleId": "   " and tabs/newlines " \t\r\n "
            BigId cmdSpacesOnly = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(42, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdSpacesOnly, baseDay.plus(42, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"vehicleId\": \"   \", \"feedback\": \"spaces only\"}]}");

            BigId cmdTabNewlineOnly = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(43, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdTabNewlineOnly, baseDay.plus(43, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"vehicleId\": \" \\t\\r\\n \", \"feedback\": \"ws only\"}]}");

            // 4. Null value "vehicleId": null
            BigId cmdNullVal = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(44, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdNullVal, baseDay.plus(44, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"vehicleId\": null, \"feedback\": \"null vehicle\"}]}");

            // 5. Key name mentioned only inside another string while vehicleId is empty
            BigId cmdKeyInFeedback = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(45, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdKeyInFeedback, baseDay.plus(45, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"vehicleId\":\"\",\"feedback\":\"literal \\\"vehicleId\\\" mention\"}]}");

            // 6. SQL NULL result column
            BigId cmdSqlNullResult = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(46, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            statusStore.add(new CommandStatus.Builder()
                    .withCommand(cmdSqlNullResult)
                    .withReportTime(baseDay.plus(46, ChronoUnit.DAYS).plusSeconds(5))
                    .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                    .build());

            // 7. Missing "vehicleId" key on report command stream
            BigId cmdReport = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(reportStream).withSender("op1")
                    .withIssueTime(baseDay.plus(47, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            var reportBlock = reportResDesc.createDataBlock();
            reportBlock.setStringValue(0, "MONTHLY");
            reportBlock.setStringValue(1, "report completed without vehicleId");
            statusStore.add(new CommandStatus.Builder()
                    .withCommand(cmdReport)
                    .withReportTime(baseDay.plus(47, ChronoUnit.DAYS).plusSeconds(5))
                    .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withResult(CommandResult.withData(reportBlock))
                    .build());

            // 8. Non-COMPLETED (ACCEPTED) status with populated vehicleId (newest timestamp overall)
            BigId lane1Accepted = addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay.plus(200, ChronoUnit.DAYS), ICommandStatus.CommandStatusCode.ACCEPTED, "ACPT9999999", "accepted only");

            // --- 10 newer site-wide populated rows on Lane 2 (days +60 .. +69) ---
            List<BigId> lane2Populated = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                Instant ts = baseDay.plus(60 + i, ChronoUnit.DAYS);
                lane2Populated.add(addStatusWithVehicle(cmdStore, statusStore, lane2Stream, paramsBlock, adjResDesc,
                        ts, ICommandStatus.CommandStatusCode.COMPLETED, "LANE2V000" + i, "lane2 #" + i));
            }

            CommandStatusFilter completedAll = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .build();

            // A. Site-wide orderedNewestFirst=true with maxRows=2 returns 2 newest matching rows across streams
            List<Map.Entry<BigId, ICommandStatus>> top2SiteWide;
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(completedAll, "vehicleId", true, 2)) {
                top2SiteWide = s.toList();
            }
            assertEquals(List.of(lane2Populated.get(9), lane2Populated.get(8)),
                    top2SiteWide.stream().map(Map.Entry::getKey).toList());
            assertEquals("LANE2V0009",
                    top2SiteWide.get(0).getValue().getResult().getInlineRecords().iterator().next().getStringValue(0));

            // B. Site-wide orderedNewestFirst=false with maxRows=2 returns 2 oldest matching rows
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(completedAll, "vehicleId", false, 2)) {
                assertEquals(List.of(lane1Old, lane1Mid), s.map(Map.Entry::getKey).toList());
            }

            // C. CRITICAL INVARIANT: Per-lane commandStreamFilter(lane1Stream) + maxRows=2
            //    even though the 10 newest site-wide rows belong to lane2Stream, MUST still
            //    return the 2 newest matching rows belonging to lane1Stream (LIMIT applied AFTER join!).
            CommandStatusFilter lane1Completed = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withCommands(new CommandFilter.Builder()
                            .withCommandStreams(lane1Stream)
                            .build())
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(lane1Completed, "vehicleId", true, 2)) {
                assertEquals(List.of(lane1Flat, lane1New), s.map(Map.Entry::getKey).toList());
            }

            // D. Unbounded maxRows=0 on lane1Completed returns exact 4 populated rows (3 inline + 1 flat)
            //    and excludes compact empty, spaced empty, spaces-only, tab/newline, null, fake-text, and NULL result.
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(lane1Completed, "vehicleId", true, 0)) {
                assertEquals(List.of(lane1Flat, lane1New, lane1Mid, lane1Old),
                        s.map(Map.Entry::getKey).toList());
            }

            // E. Unbounded maxRows=0 across all streams returns exact 14 populated COMPLETED rows
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(completedAll, "vehicleId", true, 0)) {
                assertEquals(14L, s.count());
            }

            // F. Time-range filter (reportTime) captures only lane1Mid and lane1New
            CommandStatusFilter reportRange = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withReportTimeDuring(baseDay.plus(5, ChronoUnit.DAYS), baseDay.plus(25, ChronoUnit.DAYS))
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(reportRange, "vehicleId", true, 10)) {
                assertEquals(List.of(lane1New, lane1Mid), s.map(Map.Entry::getKey).toList());
            }

            // F2. issueTime range + commandStreamFilter scoping captures only lane1New and lane1Flat
            CommandStatusFilter issueRange = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withCommands(new CommandFilter.Builder()
                            .withCommandStreams(lane1Stream, lane2Stream)
                            .withIssueTimeDuring(baseDay.plus(15, ChronoUnit.DAYS), baseDay.plus(35, ChronoUnit.DAYS))
                            .build())
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(issueRange, "vehicleId", true, 10)) {
                assertEquals(List.of(lane1Flat, lane1New), s.map(Map.Entry::getKey).toList());
            }

            // F3. Direct command internalID scoping matches flat top-level JSON row cleanly
            CommandStatusFilter singleCmdFilter = new CommandStatusFilter.Builder()
                    .withCommands(cmdLane1Flat)
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(singleCmdFilter, "vehicleId", true, 10)) {
                assertEquals(List.of(lane1Flat), s.map(Map.Entry::getKey).toList());
            }

            // G. statusCodes filter: ACCEPTED returns only lane1Accepted; unfiltered returns lane1Accepted first
            CommandStatusFilter acceptedOnly = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.ACCEPTED)
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(acceptedOnly, "vehicleId", true, 10)) {
                assertEquals(List.of(lane1Accepted), s.map(Map.Entry::getKey).toList());
            }
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(null, "vehicleId", true, 2)) {
                assertEquals(List.of(lane1Accepted, lane2Populated.get(9)),
                        s.map(Map.Entry::getKey).toList());
            }

            // H. valuePredicate combined with maxRows evaluates predicate before applying maxRows
            CommandStatusFilter withPred = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withValuePredicate(st -> st.getResult() != null
                            && st.getResult().getInlineRecords() != null
                            && "MSCU1000001".equals(st.getResult().getInlineRecords().iterator().next().getStringValue(0)))
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(withPred, "vehicleId", true, 1)) {
                assertEquals(List.of(lane1Old), s.map(Map.Entry::getKey).toList());
            }

            // I. Invalid jsonFieldName falls back cleanly to selectEntries(effectiveFilter)
            CommandStatusFilter lane2Completed = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withCommands(new CommandFilter.Builder()
                            .withCommandStreams(lane2Stream)
                            .build())
                    .build();
            long expectedLane2Total;
            try (Stream<Map.Entry<BigId, ICommandStatus>> s = statusStore.selectEntries(lane2Completed)) {
                expectedLane2Total = s.count();
            }
            assertEquals(10L, expectedLane2Total);
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(lane2Completed, "bad-field!", true, 2)) {
                assertEquals(expectedLane2Total, s.count());
            }

            // J. filter.withLimit(0L) returns empty stream
            CommandStatusFilter zeroLimit = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withLimit(0L)
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(zeroLimit, "vehicleId", true, 25)) {
                assertEquals(0L, s.count());
            }

            // K. Broad 8-stream multi-lane filter exercises the real Phase-1 Top-K probe query against PostgreSQL
            List<BigId> broadEightStreams = new ArrayList<>();
            broadEightStreams.add(lane1Stream);
            broadEightStreams.add(lane2Stream);
            for (int i = 0; i < 6; i++) {
                broadEightStreams.add(BigId.fromLong(ID_SCOPE, 900_000L + i));
            }
            CommandStatusFilter broadEightFilter = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withCommands(new CommandFilter.Builder()
                            .withCommandStreams(broadEightStreams)
                            .build())
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(broadEightFilter, "vehicleId", true, 3)) {
                assertEquals(List.of(lane2Populated.get(9), lane2Populated.get(8), lane2Populated.get(7)),
                        s.map(Map.Entry::getKey).toList());
            }
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(broadEightFilter, "vehicleId", false, 2)) {
                assertEquals(List.of(lane1Old, lane1Mid), s.map(Map.Entry::getKey).toList());
            }
            // Exhaustive (< probeLimit) broad 8-stream returns all 14 matching rows without truncation
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesWithNonEmptyJsonField(broadEightFilter, "vehicleId", true, 100)) {
                assertEquals(14L, s.count());
            }
        } finally {
            try {
                statusStore.drop();
            } finally {
                try {
                    statusStore.close();
                } catch (Throwable ignored) {
                }
            }
            try {
                streamStore.drop();
            } finally {
                try {
                    streamStore.close();
                } catch (Throwable ignored) {
                }
            }
            try {
                cmdStore.drop();
            } finally {
                try {
                    cmdStore.close();
                } catch (Throwable ignored) {
                }
            }
        }
    }

    @Test
    public void testNormalizedJsonFieldPushdownSqlGenerationAndFallbackGuards() {
        QueryBuilderCommandStatusStore builder = createLinkedStatusBuilder();
        Instant t1 = Instant.parse("2025-01-01T00:00:00Z");
        Instant t2 = Instant.parse("2026-01-01T00:00:00Z");

        // 1. Full direct-join pushdown (no MATERIALIZED CTE, parameterized jsonFieldName and patterns)
        CommandStatusFilter fullFilter = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withReportTimeDuring(t1, t2)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(BigId.fromLong(ID_SCOPE, 42L), BigId.fromLong(ID_SCOPE, 43L))
                        .withIssueTimeDuring(t1, t2)
                        .build())
                .build();
        ParameterizedQuery q = builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                fullFilter, "vehicleId", "%O%L%U%0%", "%OLU0%", true, 25L);
        assertNotNull(q);
        String sql = q.sql();
        assertFalse("Must not use MATERIALIZED CTE: " + sql,
                sql.toUpperCase(Locale.ROOT).contains("MATERIALIZED"));
        assertTrue("Expected direct INNER JOIN on cmd_pkey: " + sql,
                sql.contains("FROM cmdstatus cs INNER JOIN cmd c ON c.id = cs.commandID"));
        assertTrue("Expected projected commandStreamID alias: " + sql,
                sql.contains("c.commandStreamID AS _oscar_cmd_stream_id"));
        assertTrue("Expected fast COLLATE \"C\" LIKE prefilter: " + sql,
                sql.contains("(cs.result::text COLLATE \"C\") LIKE ?"));
        assertTrue("Expected CASE WHEN COLLATE \"C\" ILIKE + Unicode escape short-circuit before JSON parsing: " + sql,
                sql.contains("CASE WHEN ((cs.result::text COLLATE \"C\") ILIKE ? OR (cs.result::text COLLATE \"C\") LIKE ? ESCAPE '!') THEN ("));
        String expectedFieldExpr =
                "COALESCE(cs.result->'inlineRecords'->0->>?::text, cs.result->>?::text, '')";
        assertTrue("Expected separator-tolerant ILIKE prefilter on extracted JSON field: " + sql,
                sql.contains(expectedFieldExpr + " ILIKE ?"));
        assertTrue("Expected alphanumeric-stripped regexp_replace ILIKE filter on extracted JSON field: " + sql,
                sql.contains("regexp_replace(" + expectedFieldExpr + ", '[^A-Za-z0-9]', '', 'g') ILIKE ?"));
        assertFalse("Must never interpolate jsonFieldName directly into SQL: " + sql,
                sql.contains("vehicleId"));
        assertFalse("Must never interpolate search token directly into SQL: " + sql,
                sql.contains("OLU0"));
        assertEquals("Every '?' placeholder in SQL must map 1:1 to a JDBC parameter (zero raw JSONB '?' operators): " + sql,
                countOccurrences(sql, "?"), q.parameters().size());
        assertTrue("Expected commandStreamID ANY filter in WHERE before LIMIT: " + sql,
                sql.contains("c.commandStreamID = ANY (?::bigint[])"));
        assertTrue("Expected issueTime filter: " + sql,
                sql.contains("c.issueTime BETWEEN ?::timestamp AND ?::timestamp"));
        assertTrue("Expected newest-first ordering: " + sql,
                sql.contains("ORDER BY cs.reportTime DESC, cs.id DESC"));
        assertTrue("Expected outer parameterized LIMIT: " + sql, sql.endsWith("LIMIT ?"));
        assertTrue("LIMIT must appear strictly after commandStreamID filter: " + sql,
                sql.indexOf("c.commandStreamID = ANY") < sql.lastIndexOf("LIMIT ?"));
        assertTrue(q.parameters().contains("%\"vehicleId\"%"));
        assertTrue(q.parameters().contains("%\"vehicleId\"%O%L%U%0%"));
        assertTrue(q.parameters().contains("%\\u%"));
        assertEquals(4L, q.parameters().stream().filter("vehicleId"::equals).count());
        assertTrue(q.parameters().contains("%O%L%U%0%"));
        assertTrue(q.parameters().contains("%OLU0%"));
        assertTrue(q.parameters().contains(new ParameterizedQuery.BigIntArray(new Long[]{42L, 43L})));
        assertEquals(25L, q.parameters().get(q.parameters().size() - 1));

        // 2. Underscore in field name escapes LIKE wildcard while binding raw field name to ->>
        ParameterizedQuery underscoreQ = builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                new CommandStatusFilter.Builder().build(), "vehicle_id", "%A%1%", "%A1%", false, Long.MAX_VALUE);
        assertNotNull(underscoreQ);
        assertTrue("Expected LEFT JOIN without CommandFilter: " + underscoreQ.sql(),
                underscoreQ.sql().contains("LEFT JOIN cmd c ON c.id = cs.commandID"));
        assertTrue("Expected oldest-first ASC ordering when orderedNewestFirst=false: " + underscoreQ.sql(),
                underscoreQ.sql().endsWith("ORDER BY cs.reportTime ASC, cs.id ASC"));
        assertFalse("Must omit LIMIT when unbounded: " + underscoreQ.sql(),
                underscoreQ.sql().contains("LIMIT"));
        assertEquals(countOccurrences(underscoreQ.sql(), "?"), underscoreQ.parameters().size());
        assertTrue(underscoreQ.parameters().contains("%\"vehicle\\_id\"%"));
        assertEquals(4L, underscoreQ.parameters().stream().filter("vehicle_id"::equals).count());

        // 3. Invalid jsonFieldName, patterns, or null filter return null
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                null, "vehicleId", "%O%L%U%0%", "%OLU0%", true, 25L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                fullFilter, "vehicleId", null, "%OLU0%", true, 25L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                fullFilter, "vehicleId", "", "%OLU0%", true, 25L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                fullFilter, "vehicleId", "%O%L%U%0%", null, true, 25L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                fullFilter, "vehicleId", "%O%L%U%0%", "", true, 25L));
        for (String badField : new String[]{
                null, "", " ", " vehicleId", "vehicleId ", "vehicle-id", "vehicle.id",
                "vehicle'id", "vehicle\"id", "a".repeat(65)}) {
            assertNull("Expected null for invalid jsonFieldName: " + badField,
                    builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                            fullFilter, badField, "%O%L%U%0%", "%OLU0%", true, 25L));
        }
        // Boundary: 64-char valid identifier succeeds
        assertNotNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                fullFilter, "A".repeat(64), "%O%L%U%0%", "%OLU0%", true, 25L));

        // 4. Unsupported filter clauses return null so caller falls back cleanly
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                new CommandStatusFilter.Builder().latestReport().build(), "vehicleId", "%A%", "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withSenderIDs("op1").build())
                        .build(), "vehicleId", "%A%", "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withSystems(BigId.fromLong(ID_SCOPE, 9L)).build())
                        .build(), "vehicleId", "%A%", "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withValuePredicate(c -> true).build())
                        .build(), "vehicleId", "%A%", "%A%", true, 10L));
        assertNull(builder.createParameterizedSelectEntriesMatchingNormalizedJsonFieldQuery(
                new CommandStatusFilter.Builder()
                        .withCommands(new CommandFilter.Builder().withCommandStreams(Collections.emptyList()).build())
                        .build(), "vehicleId", "%A%", "%A%", true, 10L));
    }

    @Test
    public void testNormalizedJsonFieldPushdownNonCursorModeArrayCleanupAndFallbacks() throws Exception {
        ICommandStreamInfo streamInfo = createTestCommandStreamInfo();
        List<FakeStatusRow> rows = createStatusRows(5, streamInfo, true, -1);

        CommandStatusFilter streamScoped = new CommandStatusFilter.Builder()
                .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                .withCommands(new CommandFilter.Builder()
                        .withCommandStreams(BigId.fromLong(ID_SCOPE, STREAM_ID))
                        .build())
                .build();

        // 1. Valid field + padded lowercase token executes in non-cursor parallel mode (fetchSize=0, autoCommit untouched)
        RecordingJdbcHarness okHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore okStore = new TestableCommandStatusStore(okHarness, streamInfo);
        List<Map.Entry<BigId, ICommandStatus>> matched;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     okStore.selectEntriesMatchingNormalizedJsonField(streamScoped, "vehicleId", "  olu0  ", true, 3)) {
            matched = s.toList();
        }
        assertEquals(3, matched.size());
        assertFalse(okHarness.lastSql.get().contains("MATERIALIZED"));
        assertTrue(okHarness.lastSql.get().contains("regexp_replace("));
        assertTrue(okHarness.boundParameters.contains("%\"vehicleId\"%"));
        assertTrue(okHarness.boundParameters.contains("%O%L%U%0%"));
        assertTrue(okHarness.boundParameters.contains("%OLU0%"));
        assertEquals(0, okHarness.setAutoCommitCalls.get());
        assertFalse(okHarness.autoCommitFalseBeforeExecute.get());
        assertEquals(0, okHarness.setFetchSizeCalls.get());
        assertEquals(-1, okHarness.fetchSizeSet.get());
        assertEquals(1, okHarness.arraysCreated.get());
        assertEquals(List.of("rs.close", "stmt.close", "array.free", "conn.close"), okHarness.closeEvents);

        // 1b. Early termination (findFirst + try-with-resources) frees JDBC Array and closes connection
        RecordingJdbcHarness earlyHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore earlyStore = new TestableCommandStatusStore(earlyHarness, streamInfo);
        Optional<Map.Entry<BigId, ICommandStatus>> firstMatch;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     earlyStore.selectEntriesMatchingNormalizedJsonField(streamScoped, "vehicleId", "OLU0", false, 5)) {
            firstMatch = s.findFirst();
        }
        assertTrue(firstMatch.isPresent());
        assertEquals(1, earlyHarness.rsNextCalls.get());
        assertTrue(earlyHarness.lastSql.get().contains("ORDER BY cs.reportTime ASC, cs.id ASC"));
        assertEquals(0, earlyHarness.setAutoCommitCalls.get());
        assertEquals(0, earlyHarness.setFetchSizeCalls.get());
        assertEquals(1, earlyHarness.arraysCreated.get());
        assertEquals(List.of("rs.close", "stmt.close", "array.free", "conn.close"), earlyHarness.closeEvents);

        // 2. filter.withLimit(0L) short-circuits without borrowing a connection
        RecordingJdbcHarness zeroHarness = new RecordingJdbcHarness(rows, true, true);
        TestableCommandStatusStore zeroStore = new TestableCommandStatusStore(zeroHarness, streamInfo);
        CommandStatusFilter zeroFilter = new CommandStatusFilter.Builder().withLimit(0L).build();
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     zeroStore.selectEntriesMatchingNormalizedJsonField(zeroFilter, "vehicleId", "OLU0", true, 25)) {
            assertTrue(s.toList().isEmpty());
        }
        assertEquals(0, zeroHarness.connectionsOpened.get());

        // 3. Exception during executeQuery still frees JDBC Array and closes connection
        RecordingJdbcHarness errHarness = new RecordingJdbcHarness(rows, true, true);
        errHarness.failOnExecuteQuery = new SQLException("boom");
        TestableCommandStatusStore errStore = new TestableCommandStatusStore(errHarness, streamInfo);
        assertThrows(RuntimeException.class, () ->
                errStore.selectEntriesMatchingNormalizedJsonField(streamScoped, "vehicleId", "OLU0", true, 5).toList());
        assertEquals(1, errHarness.arraysCreated.get());
        assertEquals(List.of("stmt.close", "array.free", "conn.close"), errHarness.closeEvents);

        // 3b. Exception mid-iteration on rs.next() closes rs, stmt, frees array, closes conn
        RecordingJdbcHarness nextErrHarness = new RecordingJdbcHarness(rows, true, true);
        nextErrHarness.failOnRsNextAtCall = 2;
        TestableCommandStatusStore nextErrStore = new TestableCommandStatusStore(nextErrHarness, streamInfo);
        assertThrows(RuntimeException.class, () ->
                nextErrStore.selectEntriesMatchingNormalizedJsonField(streamScoped, "vehicleId", "OLU0", true, 5).toList());
        assertEquals(1, nextErrHarness.arraysCreated.get());
        assertEquals(List.of("rs.close", "stmt.close", "array.free", "conn.close"), nextErrHarness.closeEvents);

        // 4. Invalid jsonFieldName falls back cleanly to standard cursor selectEntries without maxRows truncation
        for (String badField : new String[]{null, "", "  ", "vehicle-id", "vehicleId;", "A".repeat(65)}) {
            RecordingJdbcHarness fbHarness = new RecordingJdbcHarness(rows, true, true);
            TestableCommandStatusStore fbStore = new TestableCommandStatusStore(fbHarness, streamInfo);
            List<Map.Entry<BigId, ICommandStatus>> fbRows;
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         fbStore.selectEntriesMatchingNormalizedJsonField(streamScoped, badField, "OLU0", true, 2)) {
                fbRows = s.toList();
            }
            assertEquals("Fallback must not truncate via maxRows", 5, fbRows.size());
            assertFalse(fbHarness.lastSql.get().contains("regexp_replace"));
            assertTrue(fbHarness.autoCommitFalseBeforeExecute.get());
            assertEquals(PostgisStore.STREAM_FETCH_SIZE, fbHarness.fetchSizeSet.get());
            assertEquals(
                    List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                    fbHarness.closeEvents);
        }

        // 5. Invalid normalizedAlnumToken falls back cleanly to standard cursor selectEntries without maxRows truncation
        for (String badToken : new String[]{null, "", "   ", "OLU-0", "OLU 0", "A".repeat(65)}) {
            RecordingJdbcHarness fbHarness = new RecordingJdbcHarness(rows, true, true);
            TestableCommandStatusStore fbStore = new TestableCommandStatusStore(fbHarness, streamInfo);
            List<Map.Entry<BigId, ICommandStatus>> fbRows;
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         fbStore.selectEntriesMatchingNormalizedJsonField(streamScoped, "vehicleId", badToken, true, 2)) {
                fbRows = s.toList();
            }
            assertEquals("Fallback must not truncate via maxRows", 5, fbRows.size());
            assertFalse(fbHarness.lastSql.get().contains("regexp_replace"));
            assertTrue(fbHarness.autoCommitFalseBeforeExecute.get());
            assertEquals(PostgisStore.STREAM_FETCH_SIZE, fbHarness.fetchSizeSet.get());
            assertEquals(
                    List.of("rs.close", "stmt.close", "conn.rollback", "conn.setAutoCommit(true)", "conn.close"),
                    fbHarness.closeEvents);
        }
    }

    @Test
    public void testSelectEntriesMatchingNormalizedJsonFieldAgainstRealPostgres() throws Exception {
        String pgHostPort = "localhost:5432";
        String pgDb = "gis";
        String pgUser = "postgres";
        String pgPass = "postgres";
        String cmdTable = "test_cmd_norm_json_field_pushdown";

        PostgisCommandStoreImpl cmdStore = new PostgisCommandStoreImpl(
                pgHostPort, pgDb, pgUser, pgPass, cmdTable, ID_SCOPE, IdProviderType.UID_HASH, false);
        PostgisCommandStreamStoreImpl streamStore = (PostgisCommandStreamStoreImpl) cmdStore.getCommandStreams();
        PostgisCommandStatusStore statusStore = (PostgisCommandStatusStore) cmdStore.getStatusReports();
        try {
            SWEHelper fac = new SWEHelper();
            var paramDesc = fac.createRecord()
                    .name("adjudicationControl")
                    .addField("feedback", fac.createText())
                    .build();
            var adjResDesc = fac.createRecord()
                    .name("result")
                    .addField("vehicleId", fac.createText())
                    .addField("feedback", fac.createText())
                    .build();
            var reportResDesc = fac.createRecord()
                    .name("result")
                    .addField("reportType", fac.createText())
                    .addField("summary", fac.createText())
                    .build();

            BigId lane1Stream = streamStore.add(new CommandStreamInfo.Builder()
                    .withName("adjudicationControl")
                    .withRecordDescription(paramDesc)
                    .withRecordEncoding(new TextEncodingImpl())
                    .withResultDescription(adjResDesc)
                    .withResultEncoding(new TextEncodingImpl())
                    .withSystem(new FeatureId(BigId.fromLong(ID_SCOPE, 301L), "urn:osh:system:lane:norm-lane-1"))
                    .build()).getInternalID();
            BigId lane2Stream = streamStore.add(new CommandStreamInfo.Builder()
                    .withName("adjudicationControl")
                    .withRecordDescription(paramDesc)
                    .withRecordEncoding(new TextEncodingImpl())
                    .withResultDescription(adjResDesc)
                    .withResultEncoding(new TextEncodingImpl())
                    .withSystem(new FeatureId(BigId.fromLong(ID_SCOPE, 302L), "urn:osh:system:lane:norm-lane-2"))
                    .build()).getInternalID();
            BigId reportStream = streamStore.add(new CommandStreamInfo.Builder()
                    .withName("reportControl")
                    .withRecordDescription(paramDesc)
                    .withRecordEncoding(new TextEncodingImpl())
                    .withResultDescription(reportResDesc)
                    .withResultEncoding(new TextEncodingImpl())
                    .withSystem(new FeatureId(BigId.fromLong(ID_SCOPE, 303L), "urn:osh:system:site:norm-report"))
                    .build()).getInternalID();

            var paramsBlock = paramDesc.createDataBlock();
            paramsBlock.setStringValue(0, "p");

            Instant baseDay = Instant.parse("2025-03-01T12:00:00Z");

            // --- Lane 1 matching rows (should match token "OLU0") ---
            BigId lane1MatchHyphenSpace = addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay, ICommandStatus.CommandStatusCode.COMPLETED, "OOLU 037348-6", "container match 1");
            BigId lane1MatchMixedSeps = addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay.plus(10, ChronoUnit.DAYS), ICommandStatus.CommandStatusCode.COMPLETED, "o-o_l/u 099999", "container match 2");

            // Lane 1 flat top-level vehicleId row (newest matching row on Lane 1)
            BigId cmdLane1Flat = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(20, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            BigId lane1MatchFlat = insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdLane1Flat, baseDay.plus(20, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"vehicleId\":\"  oolu-012345-7  \",\"occupancyObsId\":\"occ-1\",\"feedback\":\"flat match\"}");

            // --- Lane 1 false-positive rows (MUST ALL BE REJECTED for token "OLU0") ---
            // 1. Realistic adjudication payload whose JSON keys/other fields contain "occupancyObsId",
            //    "inlineRecords", "secondaryInspectionStatus", "user", "0", AND even "OOLU 037348-6" in feedback,
            //    but whose vehicleId does NOT match "OLU0" (the exact 98.9% false-positive bottleneck!).
            BigId cmdKeyFalsePos = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(30, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdKeyFalsePos, baseDay.plus(30, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"occupancyObsId\":\"occ-100\",\"secondaryInspectionStatus\":\"cleared\","
                            + "\"user\":\"operator0\",\"vehicleId\":\"MSCU 999888-1\","
                            + "\"feedback\":\"unrelated OOLU 037348-6 mention in notes\"}]}");

            // 2. Non-contiguous characters in vehicleId ("OXLU 012345" passes ILIKE '%O%L%U%0%' prefilter
            //    but MUST be rejected by regexp_replace(..., '[^A-Za-z0-9]', '', 'g') ILIKE '%OLU0%').
            addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay.plus(31, ChronoUnit.DAYS), ICommandStatus.CommandStatusCode.COMPLETED,
                    "OXLU 012345", "non-contiguous prefilter trap");

            // 3. Empty / null vehicleId alongside matching keys and feedback
            BigId cmdEmptyVehicle = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(32, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdEmptyVehicle, baseDay.plus(32, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"occupancyObsId\":\"0\",\"vehicleId\":\"\",\"feedback\":\"OOLU 037348-6\"}]}");

            BigId cmdNullVehicle = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(33, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdNullVehicle, baseDay.plus(33, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"occupancyObsId\":\"0\",\"vehicleId\":null,\"feedback\":\"OOLU 037348-6\"}]}");

            // 4. SQL NULL result column
            BigId cmdSqlNullResult = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(34, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            statusStore.add(new CommandStatus.Builder()
                    .withCommand(cmdSqlNullResult)
                    .withReportTime(baseDay.plus(34, ChronoUnit.DAYS).plusSeconds(5))
                    .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                    .build());

            // 5. Report stream missing vehicleId key even though summary contains "OOLU 037348-6"
            BigId cmdReport = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(reportStream).withSender("op1")
                    .withIssueTime(baseDay.plus(35, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            var reportBlock = reportResDesc.createDataBlock();
            reportBlock.setStringValue(0, "MONTHLY");
            reportBlock.setStringValue(1, "OOLU 037348-6 summary");
            statusStore.add(new CommandStatus.Builder()
                    .withCommand(cmdReport)
                    .withReportTime(baseDay.plus(35, ChronoUnit.DAYS).plusSeconds(5))
                    .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withResult(CommandResult.withData(reportBlock))
                    .build());

            // 6. Non-COMPLETED (ACCEPTED) status with matching vehicleId (newest timestamp overall)
            BigId lane1AcceptedMatch = addStatusWithVehicle(cmdStore, statusStore, lane1Stream, paramsBlock, adjResDesc,
                    baseDay.plus(200, ChronoUnit.DAYS), ICommandStatus.CommandStatusCode.ACCEPTED,
                    "OOLU 088888-8", "accepted match");

            // --- 5 newer site-wide matching rows on Lane 2 (days +60 .. +64) ---
            List<BigId> lane2Matches = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                Instant ts = baseDay.plus(60 + i, ChronoUnit.DAYS);
                lane2Matches.add(addStatusWithVehicle(cmdStore, statusStore, lane2Stream, paramsBlock, adjResDesc,
                        ts, ICommandStatus.CommandStatusCode.COMPLETED, "OOLU 05550" + i, "lane2 match #" + i));
            }

            CommandStatusFilter completedAll = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .build();

            // A. Site-wide orderedNewestFirst=true with maxRows=2 returns 2 newest matching rows across streams
            List<Map.Entry<BigId, ICommandStatus>> top2SiteWide;
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(completedAll, "vehicleId", "OLU0", true, 2)) {
                top2SiteWide = s.toList();
            }
            assertEquals(List.of(lane2Matches.get(4), lane2Matches.get(3)),
                    top2SiteWide.stream().map(Map.Entry::getKey).toList());
            assertEquals("OOLU 055504",
                    top2SiteWide.get(0).getValue().getResult().getInlineRecords().iterator().next().getStringValue(0));

            // B. Site-wide orderedNewestFirst=false with maxRows=2 returns 2 oldest matching rows
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(completedAll, "vehicleId", "  olu0  ", false, 2)) {
                assertEquals(List.of(lane1MatchHyphenSpace, lane1MatchMixedSeps), s.map(Map.Entry::getKey).toList());
            }

            // C. Per-lane commandStreamFilter(lane1Stream) + maxRows=2 returns 2 newest Lane 1 matches
            //    even though 5 newer matching rows belong to lane2Stream (LIMIT evaluated AFTER join/filter!)
            CommandStatusFilter lane1Completed = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withCommands(new CommandFilter.Builder()
                            .withCommandStreams(lane1Stream)
                            .build())
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(lane1Completed, "vehicleId", "OLU0", true, 2)) {
                assertEquals(List.of(lane1MatchFlat, lane1MatchMixedSeps), s.map(Map.Entry::getKey).toList());
            }

            // D. Unbounded maxRows=0 on lane1Completed returns ONLY the 3 genuine matches and ZERO false positives
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(lane1Completed, "vehicleId", "OLU0", true, 0)) {
                assertEquals(List.of(lane1MatchFlat, lane1MatchMixedSeps, lane1MatchHyphenSpace),
                        s.map(Map.Entry::getKey).toList());
            }

            // E. Unbounded maxRows=0 site-wide returns exact 8 matching COMPLETED rows (3 Lane 1 + 5 Lane 2)
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(completedAll, "vehicleId", "OLU0", true, 0)) {
                assertEquals(8L, s.count());
            }

            // F. reportTime range, issueTime range, and direct commandId scoping
            CommandStatusFilter reportRange = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withReportTimeDuring(baseDay.plus(5, ChronoUnit.DAYS), baseDay.plus(25, ChronoUnit.DAYS))
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(reportRange, "vehicleId", "OLU0", true, 10)) {
                assertEquals(List.of(lane1MatchFlat, lane1MatchMixedSeps), s.map(Map.Entry::getKey).toList());
            }

            CommandStatusFilter issueRange = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withCommands(new CommandFilter.Builder()
                            .withCommandStreams(lane1Stream, lane2Stream)
                            .withIssueTimeDuring(baseDay.minus(1, ChronoUnit.DAYS), baseDay.plus(15, ChronoUnit.DAYS))
                            .build())
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(issueRange, "vehicleId", "OLU0", true, 10)) {
                assertEquals(List.of(lane1MatchMixedSeps, lane1MatchHyphenSpace), s.map(Map.Entry::getKey).toList());
            }

            CommandStatusFilter singleCmdFilter = new CommandStatusFilter.Builder()
                    .withCommands(cmdLane1Flat)
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(singleCmdFilter, "vehicleId", "OLU0", true, 10)) {
                assertEquals(List.of(lane1MatchFlat), s.map(Map.Entry::getKey).toList());
            }

            // G. statusCodes filter and null filter
            CommandStatusFilter acceptedOnly = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.ACCEPTED)
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(acceptedOnly, "vehicleId", "OLU0", true, 10)) {
                assertEquals(List.of(lane1AcceptedMatch), s.map(Map.Entry::getKey).toList());
            }
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(null, "vehicleId", "OLU0", true, 2)) {
                assertEquals(List.of(lane1AcceptedMatch, lane2Matches.get(4)),
                        s.map(Map.Entry::getKey).toList());
            }

            // H. valuePredicate combined with maxRows evaluates predicate before applying maxRows
            CommandStatusFilter withPred = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withValuePredicate(st -> st.getResult() != null
                            && st.getResult().getInlineRecords() != null
                            && "OOLU 037348-6".equals(st.getResult().getInlineRecords().iterator().next().getStringValue(0)))
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(withPred, "vehicleId", "OLU0", true, 1)) {
                assertEquals(List.of(lane1MatchHyphenSpace), s.map(Map.Entry::getKey).toList());
            }

            // I. Invalid jsonFieldName and invalid token fall back cleanly to selectEntries(effectiveFilter)
            CommandStatusFilter lane2Completed = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withCommands(new CommandFilter.Builder()
                            .withCommandStreams(lane2Stream)
                            .build())
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(lane2Completed, "bad-field!", "OLU0", true, 2)) {
                assertEquals(5L, s.count());
            }
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(lane2Completed, "vehicleId", "OLU-0", true, 2)) {
                assertEquals(5L, s.count());
            }

            // J. filter.withLimit(0L) returns empty stream
            CommandStatusFilter zeroLimit = new CommandStatusFilter.Builder()
                    .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withLimit(0L)
                    .build();
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(zeroLimit, "vehicleId", "OLU0", true, 25)) {
                assertEquals(0L, s.count());
            }

            // K. Unicode-escaped JSON string value bypasses raw-text ILIKE guard via backslash-u guard and matches cleanly
            BigId cmdUnicodeEscaped = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(lane1Stream).withSender("op1")
                    .withIssueTime(baseDay.plus(90, ChronoUnit.DAYS)).withParams(paramsBlock).build());
            BigId unicodeEscapedMatch = insertRawStatusRow(pgHostPort, pgDb, pgUser, pgPass, statusStore.getDatastoreName(),
                    cmdUnicodeEscaped, baseDay.plus(90, ChronoUnit.DAYS).plusSeconds(5),
                    ICommandStatus.CommandStatusCode.COMPLETED,
                    "{\"inlineRecords\":[{\"vehicleId\":\"\\u004f\\u004c\\u00550999\",\"feedback\":\"unicode escape\"}]}");
            try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                         statusStore.selectEntriesMatchingNormalizedJsonField(completedAll, "vehicleId", "OLU0", true, 2)) {
                assertEquals(List.of(unicodeEscapedMatch, lane2Matches.get(4)),
                        s.map(Map.Entry::getKey).toList());
            }
        } finally {
            try {
                statusStore.drop();
            } finally {
                try {
                    statusStore.close();
                } catch (Throwable ignored) {
                }
            }
            try {
                streamStore.drop();
            } finally {
                try {
                    streamStore.close();
                } catch (Throwable ignored) {
                }
            }
            try {
                cmdStore.drop();
            } finally {
                try {
                    cmdStore.close();
                } catch (Throwable ignored) {
                }
            }
        }
    }

    private static BigId addStatusWithVehicle(
            PostgisCommandStoreImpl cmdStore,
            PostgisCommandStatusStore statusStore,
            BigId streamId,
            net.opengis.swe.v20.DataBlock paramsBlock,
            net.opengis.swe.v20.DataComponent resDesc,
            Instant issueTime,
            ICommandStatus.CommandStatusCode statusCode,
            String vehicleId,
            String feedback) {
        BigId cmdId = cmdStore.add(new CommandData.Builder()
                .withCommandStream(streamId)
                .withSender("op1")
                .withIssueTime(issueTime)
                .withParams(paramsBlock)
                .build());
        var resBlock = resDesc.createDataBlock();
        resBlock.setStringValue(0, vehicleId);
        resBlock.setStringValue(1, feedback);
        return statusStore.add(new CommandStatus.Builder()
                .withCommand(cmdId)
                .withReportTime(issueTime.plusSeconds(5))
                .withStatusCode(statusCode)
                .withResult(CommandResult.withData(resBlock))
                .build());
    }

    private static BigId insertRawStatusRow(
            String pgHostPort,
            String pgDb,
            String pgUser,
            String pgPass,
            String statusTableName,
            BigId commandId,
            Instant reportTime,
            ICommandStatus.CommandStatusCode statusCode,
            String rawJson) throws SQLException {
        String jdbcUrl = "jdbc:postgresql://" + pgHostPort + "/" + pgDb;
        try (Connection conn = DriverManager.getConnection(jdbcUrl, pgUser, pgPass);
             PreparedStatement stmt = conn.prepareStatement(
                     "INSERT INTO " + statusTableName
                             + " (commandID, progress, reportTime, statusCode, message, result) "
                             + "VALUES (?, 100, ?, ?, '', ?::json) RETURNING id")) {
            stmt.setLong(1, commandId.getIdAsLong());
            stmt.setTimestamp(2, Timestamp.from(reportTime));
            stmt.setString(3, statusCode.name());
            stmt.setString(4, rawJson);
            try (ResultSet rs = stmt.executeQuery()) {
                assertTrue(rs.next());
                return BigId.fromLong(ID_SCOPE, rs.getLong(1));
            }
        }
    }

    private static ICommandStreamInfo createTestCommandStreamInfo() {
        SWEHelper fac = new SWEHelper();
        var paramDesc = fac.createRecord()
                .name("adjudicationControl")
                .addField("feedback", fac.createText())
                .build();
        var resDesc = fac.createRecord()
                .name("result")
                .addField("username", fac.createText())
                .addField("feedback", fac.createText())
                .build();
        return new CommandStreamInfo.Builder()
                .withName("adjudicationControl")
                .withRecordDescription(paramDesc)
                .withRecordEncoding(new TextEncodingImpl())
                .withResultDescription(resDesc)
                .withResultEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(BigId.fromLong(ID_SCOPE, 2L), "urn:osh:system:lane:test-stream"))
                .build();
    }

    private static List<FakeStatusRow> createStatusRows(
            int count,
            ICommandStreamInfo streamInfo,
            boolean includeProjectedStreamId,
            int nullProjectedStreamIdIndex) throws Exception {
        List<FakeStatusRow> rows = new ArrayList<>(count);
        Instant base = Instant.parse("2026-06-01T00:00:00Z");
        for (int i = 0; i < count; i++) {
            long rowId = i + 1L;
            var block = streamInfo.getResultStructure().createDataBlock();
            block.setStringValue(0, "operator1");
            block.setStringValue(1, "feedback-" + rowId);
            String json = SerializerUtils.writeICommandResultJson(CommandResult.withData(block), streamInfo);
            Long projectedStreamId = (!includeProjectedStreamId || i == nullProjectedStreamIdIndex)
                    ? null
                    : STREAM_ID;
            rows.add(new FakeStatusRow(
                    rowId,
                    rowId,
                    100,
                    Timestamp.from(base.plusSeconds(rowId)),
                    ICommandStatus.CommandStatusCode.COMPLETED.name(),
                    "msg-" + rowId,
                    json,
                    projectedStreamId));
        }
        return rows;
    }

    private static void assertInlineFeedback(ICommandStatus status, String expectedFeedback) {
        ICommandResult result = status.getResult();
        assertNotNull("Expected deserialized command result", result);
        assertNotNull("Expected inline records", result.getInlineRecords());
        assertFalse("Expected non-empty inline records", result.getInlineRecords().isEmpty());
        assertEquals(expectedFeedback, result.getInlineRecords().iterator().next().getStringValue(1));
    }

    private record FakeStatusRow(
            long id,
            long commandId,
            int progress,
            Timestamp reportTime,
            String statusCode,
            String message,
            String resultJson,
            Long projectedCommandStreamId) {}

    private static final class TestableCommandStatusStore extends PostgisCommandStatusStore {
        private final RecordingJdbcHarness harness;
        private final ICommandStreamInfo streamInfo;
        final AtomicInteger fallbackStreamIdLookups = new AtomicInteger();

        TestableCommandStatusStore(RecordingJdbcHarness harness, ICommandStreamInfo streamInfo) {
            super(null, ID_SCOPE, IdProviderType.SEQUENTIAL, createLinkedStatusBuilder(), false);
            this.harness = harness;
            this.streamInfo = streamInfo;
        }

        @Override
        protected Connection openCursorConnection() {
            return harness.openConnection();
        }

        @Override
        protected BigId resolveCommandStreamIdFallback(BigId commandId) {
            fallbackStreamIdLookups.incrementAndGet();
            return BigId.fromLong(ID_SCOPE, STREAM_ID);
        }

        @Override
        protected ICommandStreamInfo resolveCommandStreamInfo(BigId commandStreamId) {
            if (commandStreamId != null && commandStreamId.getIdAsLong() == STREAM_ID) {
                return streamInfo;
            }
            return null;
        }

        @Override
        protected int commandStreamIdScope() {
            return ID_SCOPE;
        }

        void runEnsureLookupIndexes(Connection connection) throws SQLException {
            ensureLookupIndexes(connection);
        }
    }

    private static final class RecordingJdbcHarness {
        record QueryResponse(List<FakeStatusRow> rows, Long probeRowCount) {}

        private final List<FakeStatusRow> rows;
        private final java.util.Deque<QueryResponse> queuedResponses;
        private final boolean includeProjectedCol;
        private final boolean initialAutoCommit;

        SQLException failOnExecuteQuery;
        int failOnRsNextAtCall = -1;

        final AtomicInteger connectionsOpened = new AtomicInteger();
        final AtomicInteger preparedResultSetType = new AtomicInteger(-1);
        final AtomicInteger preparedResultSetConcurrency = new AtomicInteger(-1);
        final AtomicInteger setAutoCommitCalls = new AtomicInteger();
        final AtomicInteger setFetchSizeCalls = new AtomicInteger();
        final AtomicInteger fetchSizeSet = new AtomicInteger(-1);
        final AtomicBoolean autoCommitFalseBeforeExecute = new AtomicBoolean();
        final AtomicBoolean fetchSizeBeforeExecute = new AtomicBoolean();
        final AtomicInteger metaDataCalls = new AtomicInteger();
        final AtomicInteger rsNextCalls = new AtomicInteger();
        final AtomicInteger arraysCreated = new AtomicInteger();
        final AtomicReference<String> lastSql = new AtomicReference<>();
        final List<String> executedSqls = new ArrayList<>();
        final List<Object> boundParameters = new ArrayList<>();
        final List<String> closeEvents = new ArrayList<>();

        RecordingJdbcHarness(List<FakeStatusRow> rows, boolean includeProjectedCol, boolean initialAutoCommit) {
            this.rows = rows;
            this.queuedResponses = null;
            this.includeProjectedCol = includeProjectedCol;
            this.initialAutoCommit = initialAutoCommit;
        }

        private RecordingJdbcHarness(boolean includeProjectedCol, boolean initialAutoCommit, QueryResponse... responses) {
            this.rows = List.of();
            this.queuedResponses = new java.util.ArrayDeque<>(List.of(responses));
            this.includeProjectedCol = includeProjectedCol;
            this.initialAutoCommit = initialAutoCommit;
        }

        static RecordingJdbcHarness withQueuedResponses(
                boolean includeProjectedCol, boolean initialAutoCommit, QueryResponse... responses) {
            return new RecordingJdbcHarness(includeProjectedCol, initialAutoCommit, responses);
        }

        Connection openConnection() {
            connectionsOpened.incrementAndGet();
            AtomicBoolean autoCommit = new AtomicBoolean(initialAutoCommit);
            AtomicBoolean executeCalled = new AtomicBoolean(false);
            AtomicBoolean connClosed = new AtomicBoolean(false);
            QueryResponse activeResponse = queuedResponses != null
                    ? queuedResponses.pollFirst()
                    : new QueryResponse(rows, null);
            List<FakeStatusRow> activeRows = activeResponse != null ? activeResponse.rows() : List.of();
            Long probeRowCount = activeResponse != null ? activeResponse.probeRowCount() : null;

            List<String> columnLabels = new ArrayList<>(List.of(
                    "id", "commandid", "progress", "reporttime", "statuscode", "executiontime", "message", "result"));
            if (includeProjectedCol) {
                columnLabels.add("_oscar_cmd_stream_id");
            }
            if (probeRowCount != null) {
                columnLabels.add(QueryBuilderCommandStatusStore.PROBE_ROW_COUNT_COLUMN);
            }
            int probeColIdx = probeRowCount != null ? columnLabels.size() : -1;

            ResultSetMetaData metaData = (ResultSetMetaData) Proxy.newProxyInstance(
                    ResultSetMetaData.class.getClassLoader(),
                    new Class<?>[]{ResultSetMetaData.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getColumnCount" -> columnLabels.size();
                        case "getColumnLabel", "getColumnName" -> columnLabels.get((Integer) args[0] - 1);
                        default -> throw new UnsupportedOperationException(method.getName());
                    });

            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (connProxy, method, args) -> switch (method.getName()) {
                        case "getAutoCommit" -> autoCommit.get();
                        case "setAutoCommit" -> {
                            boolean value = (Boolean) args[0];
                            setAutoCommitCalls.incrementAndGet();
                            autoCommit.set(value);
                            if (executeCalled.get() || connClosed.get() || closeEvents.contains("stmt.close")) {
                                closeEvents.add("conn.setAutoCommit(" + value + ")");
                            }
                            yield null;
                        }
                        case "prepareStatement" -> {
                            String sqlText = (String) args[0];
                            lastSql.set(sqlText);
                            executedSqls.add(sqlText);
                            if (args.length >= 3) {
                                preparedResultSetType.set((Integer) args[1]);
                                preparedResultSetConcurrency.set((Integer) args[2]);
                            }
                            yield createPreparedStatement(metaData, autoCommit, executeCalled, activeRows, probeRowCount, probeColIdx);
                        }
                        case "createArrayOf" -> {
                            arraysCreated.incrementAndGet();
                            yield (Array) Proxy.newProxyInstance(
                                    Array.class.getClassLoader(),
                                    new Class<?>[]{Array.class},
                                    (arrProxy, arrMethod, arrArgs) -> switch (arrMethod.getName()) {
                                        case "free" -> {
                                            closeEvents.add("array.free");
                                            yield null;
                                        }
                                        case "getArray" -> args[1];
                                        default -> throw new UnsupportedOperationException(arrMethod.getName());
                                    });
                        }
                        case "rollback" -> {
                            closeEvents.add("conn.rollback");
                            yield null;
                        }
                        case "close" -> {
                            connClosed.set(true);
                            closeEvents.add("conn.close");
                            yield null;
                        }
                        case "isClosed" -> connClosed.get();
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }

        private PreparedStatement createPreparedStatement(
                ResultSetMetaData metaData,
                AtomicBoolean autoCommit,
                AtomicBoolean executeCalled,
                List<FakeStatusRow> activeRows,
                Long probeRowCount,
                int probeColIdx) {
            AtomicBoolean stmtClosed = new AtomicBoolean(false);
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[]{PreparedStatement.class},
                    (stmtProxy, method, args) -> switch (method.getName()) {
                        case "setFetchSize" -> {
                            setFetchSizeCalls.incrementAndGet();
                            fetchSizeSet.set((Integer) args[0]);
                            yield null;
                        }
                        case "setObject" -> {
                            boundParameters.add(args[1]);
                            yield null;
                        }
                        case "setArray" -> {
                            boundParameters.add(args[1]);
                            yield null;
                        }
                        case "executeQuery" -> {
                            executeCalled.set(true);
                            autoCommitFalseBeforeExecute.set(!autoCommit.get());
                            fetchSizeBeforeExecute.set(fetchSizeSet.get() == PostgisStore.STREAM_FETCH_SIZE);
                            if (failOnExecuteQuery != null) {
                                throw failOnExecuteQuery;
                            }
                            yield createResultSet(metaData, activeRows, probeRowCount, probeColIdx);
                        }
                        case "close" -> {
                            stmtClosed.set(true);
                            closeEvents.add("stmt.close");
                            yield null;
                        }
                        case "isClosed" -> stmtClosed.get();
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }

        private ResultSet createResultSet(
                ResultSetMetaData metaData,
                List<FakeStatusRow> activeRows,
                Long probeRowCount,
                int probeColIdx) {
            AtomicInteger cursorIndex = new AtomicInteger(-1);
            AtomicBoolean wasNull = new AtomicBoolean(false);
            AtomicBoolean rsClosed = new AtomicBoolean(false);

            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[]{ResultSet.class},
                    (rsProxy, method, args) -> {
                        switch (method.getName()) {
                            case "getMetaData":
                                metaDataCalls.incrementAndGet();
                                return metaData;
                            case "next": {
                                int call = rsNextCalls.incrementAndGet();
                                if (failOnRsNextAtCall > 0 && call == failOnRsNextAtCall) {
                                    throw new SQLException("simulated rs.next failure at call " + call);
                                }
                                int nextIdx = cursorIndex.incrementAndGet();
                                return nextIdx < activeRows.size();
                            }
                            case "wasNull":
                                return wasNull.get();
                            case "close":
                                rsClosed.set(true);
                                closeEvents.add("rs.close");
                                return null;
                            case "isClosed":
                                return rsClosed.get();
                            case "getLong": {
                                FakeStatusRow row = activeRows.get(cursorIndex.get());
                                int col = (Integer) args[0];
                                if (col == 1) {
                                    wasNull.set(false);
                                    return row.id();
                                } else if (col == 2) {
                                    wasNull.set(false);
                                    return row.commandId();
                                } else if (col == 9 && includeProjectedCol) {
                                    if (row.projectedCommandStreamId() == null) {
                                        wasNull.set(true);
                                        return 0L;
                                    }
                                    wasNull.set(false);
                                    return row.projectedCommandStreamId();
                                } else if (col == probeColIdx && probeRowCount != null) {
                                    wasNull.set(false);
                                    return probeRowCount;
                                }
                                throw new SQLException("Unexpected getLong column index: " + col);
                            }
                            case "getInt": {
                                FakeStatusRow row = activeRows.get(cursorIndex.get());
                                int col = (Integer) args[0];
                                if (col == 3) {
                                    wasNull.set(false);
                                    return row.progress();
                                }
                                throw new SQLException("Unexpected getInt column index: " + col);
                            }
                            case "getTimestamp": {
                                FakeStatusRow row = activeRows.get(cursorIndex.get());
                                int col = (Integer) args[0];
                                if (col == 4) {
                                    wasNull.set(row.reportTime() == null);
                                    return row.reportTime();
                                }
                                throw new SQLException("Unexpected getTimestamp column index: " + col);
                            }
                            case "getString": {
                                FakeStatusRow row = activeRows.get(cursorIndex.get());
                                int col = (Integer) args[0];
                                if (col == 5) {
                                    wasNull.set(row.statusCode() == null);
                                    return row.statusCode();
                                } else if (col == 7) {
                                    wasNull.set(row.message() == null);
                                    return row.message();
                                } else if (col == 8) {
                                    wasNull.set(row.resultJson() == null);
                                    return row.resultJson();
                                }
                                throw new SQLException("Unexpected getString column index: " + col);
                            }
                            case "getObject": {
                                int col = (Integer) args[0];
                                if (col == 6) {
                                    wasNull.set(true);
                                    return null;
                                }
                                throw new SQLException("Unexpected getObject column index: " + col);
                            }
                            default:
                                throw new UnsupportedOperationException(method.getName());
                        }
                    });
        }
    }
}
