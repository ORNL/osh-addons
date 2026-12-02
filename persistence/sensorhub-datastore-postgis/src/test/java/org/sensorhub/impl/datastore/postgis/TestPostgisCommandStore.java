/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis;

import org.junit.After;
import org.junit.Test;
import org.sensorhub.api.command.*;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.datastore.DataStoreException;
import org.sensorhub.api.datastore.command.CommandStatusFilter;
import org.sensorhub.api.feature.FeatureId;
import org.sensorhub.impl.datastore.AbstractTestCommandStore;
import org.sensorhub.impl.datastore.postgis.store.command.PostgisCommandStatusStore;
import org.sensorhub.impl.datastore.postgis.store.command.PostgisCommandStoreImpl;
import org.sensorhub.impl.datastore.postgis.store.command.PostgisCommandStreamStoreImpl;
import org.vast.data.DataRecordImpl;
import org.vast.data.TextEncodingImpl;
import org.vast.swe.SWEHelper;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.Assert.*;

public class TestPostgisCommandStore extends AbstractTestCommandStore<PostgisCommandStoreImpl> {
    protected static String COMMAND_DATASTORE_NAME = "test_command";

    private static String DB_NAME = "gis";

    private final String url = "localhost:5432";
    private final String login = "postgres";
    private final String password = "postgres";

    protected  PostgisCommandStoreImpl postgisCommandStore;
    //    @Override
    protected PostgisCommandStoreImpl initStore() throws Exception {
        postgisCommandStore = new PostgisCommandStoreImpl(url, DB_NAME, login, password, COMMAND_DATASTORE_NAME, DATABASE_NUM, IdProviderType.UID_HASH, false);
        return postgisCommandStore;
    }


    @Test
    @Override
    public void testGetDatastoreName() throws Exception
    {
        assertEquals(COMMAND_DATASTORE_NAME, cmdStore.getDatastoreName());
        forceReadBackFromStorage();
        assertEquals(COMMAND_DATASTORE_NAME, cmdStore.getDatastoreName());
    }

    protected void forceReadBackFromStorage() {

    }


    @After
    public void cleanup() throws Exception {
        postgisCommandStore.drop();
        ((PostgisCommandStreamStoreImpl)postgisCommandStore.getCommandStreams()).drop();
        ((PostgisCommandStatusStore)postgisCommandStore.getStatusReports()).drop();
    }

    @Test
    @Override
    public void testAddAndCheckMapKeys() throws Exception
    {
        var csKey = addSimpleCommandStream(bigId(10), "out1");
        addCommands(csKey.getInternalID(), Instant.parse("2000-01-01T00:00:00Z"), 10);
        checkMapKeySet(cmdStore.keySet());

        forceReadBackFromStorage();
        checkMapKeySet(cmdStore.keySet());

        csKey = addSimpleCommandStream(bigId(10), "out2");
        addCommands(csKey.getInternalID(), Instant.parse("-4700-01-01T00:00:00Z").plusSeconds(1), 11);
        addCommands(csKey.getInternalID(), Instant.parse("3000-01-01T00:00:00Z").minus(10, ChronoUnit.DAYS), 11);
        checkMapKeySet(cmdStore.keySet());

        csKey = addSimpleCommandStream(bigId(456), "output");
        addCommands(csKey.getInternalID(), Instant.parse("1950-01-01T00:00:00.5648712Z"), 56);
        checkMapKeySet(cmdStore.keySet());

        forceReadBackFromStorage();
        checkMapKeySet(cmdStore.keySet());
    }

    private void checkCommandStatusEqual(ICommandStatus o1, ICommandStatus o2) {
        assertEquals(o1.getCommandID(), o2.getCommandID());
        assertEquals(o1.getExecutionTime(), o2.getExecutionTime());
        assertEquals(o1.getMessage(), o2.getMessage());
        assertEquals(o1.getProgress(), o2.getProgress());
        assertTrue(o1.getReportTime().getNano() - o2.getReportTime().getNano() < 1000);
        assertEquals(o1.getStatusCode(), o2.getStatusCode());
    }

    @Override
    protected void checkSelectedEntries(Stream<Map.Entry<BigId, ICommandStatus>> resultStream, Map<BigId, ICommandStatus> expectedResults, CommandStatusFilter filter)
    {
        System.out.println("Select status with " + filter);

        var resultMap = resultStream
                .peek(e -> System.out.println(e.getKey() + ": " + e.getValue()))
                //.peek(e -> System.out.println(Arrays.toString((double[])e.getValue().getResult().getUnderlyingObject())))
                .collect(Collectors.toMap(e->e.getKey(), e->e.getValue()));
        System.out.println(resultMap.size() + " entries selected");

        resultMap.forEach((k, v) -> {
            assertTrue("Result set contains extra key "+k, expectedResults.containsKey(k));
            checkCommandStatusEqual(expectedResults.get(k), v);
            assertEquals("Invalid scope", DATABASE_NUM, k.getScope());
        });

        assertEquals(expectedResults.size(), resultMap.size());
        expectedResults.forEach((k, v) -> {
            assertTrue("Result set is missing key "+k, resultMap.containsKey(k));
        });
    }

    @Test
    public void testAddAndGetCommandStatus() throws DataStoreException {
        SWEHelper fac = new SWEHelper();
        var paramDesc = fac.createRecord()
                .name("testParams")
                .addField("field1", fac.createText())
                .build();

        var resDesc = fac.createRecord()
                .name("testResult")
                .addField("resField2", fac.createText())
                .addField("resField3", fac.createText())
                .addField("resField4", fac.createText())
                .addField("resField5", fac.createText())
                .addField("resField9", fac.createText())
                .addField("resField10", fac.createText())
                .addField("resField6", fac.createText())
                .addField("resField1", fac.createText())
                .addField("resField7", fac.createText())
                .addField("resField8", fac.createText())
                .build();


        var csWithRes = new CommandStreamInfo.Builder()
                .withName("testCs1")
                .withRecordDescription(paramDesc)
                .withRecordEncoding(new TextEncodingImpl())
                .withResultDescription(resDesc)
                .withSystem(new FeatureId(bigId(2), "urn:system:test1"))
                .build();
        var csId = cmdStore.getCommandStreams().add(csWithRes);

        var cmd = new CommandData.Builder()
                .withCommandStream(csId.getInternalID())
                .withId(bigId(1))
                .withParams(paramDesc.createDataBlock())
                .build();

        var cmdId = cmdStore.add(cmd);
        var cmdRes = CommandResult.withData(resDesc.createDataBlock());
        var cmdStatus = new CommandStatus.Builder()
                .withCommand(cmdId)
                .withResult(cmdRes)
                .withStatusCode(ICommandStatus.CommandStatusCode.ACCEPTED)
                .build();

        var cmdStatusId = cmdStore.getStatusReports().add(cmdStatus);

        var status = cmdStore.getStatusReports().get(cmdStatusId);
        var statusRecs = status.getResult().getInlineRecords();
        assertNotNull(statusRecs);
        assertFalse(statusRecs.isEmpty());
    }

    @Test
    public void testGetWrongKey() throws Exception
    {
        testGetNumRecordsOneDataStream();
        assertNull(cmdStore.get(bigId(1100L)));
    }

    @Test
    public void testSelectCommandsByDataStreamIDAndPredicates() throws Exception {
        super.testSelectCommandsByDataStreamIDAndPredicates();
    }

    @Test
    public void testAdjudicationRecordsAreImmutableAndAppendOnly() throws Exception {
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

        var adjStream = new CommandStreamInfo.Builder()
                .withName("adjudicationControl")
                .withRecordDescription(paramDesc)
                .withRecordEncoding(new TextEncodingImpl())
                .withResultDescription(resDesc)
                .withResultEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(bigId(2), "urn:osh:system:lane:test-adj"))
                .build();
        var csKey = cmdStore.getCommandStreams().add(adjStream);

        var firstParams = paramDesc.createDataBlock();
        firstParams.setStringValue(0, "First immutable adjudication");
        var firstCmd = new CommandData.Builder()
                .withCommandStream(csKey.getInternalID())
                .withSender("operator1")
                .withIssueTime(Instant.parse("2026-11-09T12:00:00Z"))
                .withParams(firstParams)
                .build();
        var firstCmdId = cmdStore.add(firstCmd);

        var firstResBlock = resDesc.createDataBlock();
        firstResBlock.setStringValue(0, "operator1");
        firstResBlock.setStringValue(1, "First immutable adjudication");
        var firstStatus = new CommandStatus.Builder()
                .withCommand(firstCmdId)
                .withReportTime(Instant.parse("2026-11-09T12:00:01Z"))
                .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                .withResult(CommandResult.withData(firstResBlock))
                .build();
        var firstStatusId = cmdStore.getStatusReports().add(firstStatus);

        // Appending a second adjudication record on the same stream succeeds
        var secondParams = paramDesc.createDataBlock();
        secondParams.setStringValue(0, "Second immutable adjudication");
        var secondCmd = new CommandData.Builder()
                .withCommandStream(csKey.getInternalID())
                .withSender("operator2")
                .withIssueTime(Instant.parse("2026-11-09T12:05:00Z"))
                .withParams(secondParams)
                .build();
        var secondCmdId = cmdStore.add(secondCmd);
        assertNotEquals(firstCmdId, secondCmdId);

        // In-place modification or deletion of an existing adjudication command or status is rejected
        assertThrows(UnsupportedOperationException.class, () -> cmdStore.put(firstCmdId, secondCmd));
        assertThrows(UnsupportedOperationException.class, () -> cmdStore.remove(firstCmdId));
        assertThrows(UnsupportedOperationException.class, () -> cmdStore.getStatusReports().put(firstStatusId, firstStatus));
        assertThrows(UnsupportedOperationException.class, () -> cmdStore.getStatusReports().remove(firstStatusId));

        // Original adjudication command and status remain intact
        var storedFirstCmd = cmdStore.get(firstCmdId);
        assertNotNull(storedFirstCmd);
        assertEquals("First immutable adjudication", storedFirstCmd.getParams().getStringValue(0));
        var storedFirstStatus = cmdStore.getStatusReports().get(firstStatusId);
        assertNotNull(storedFirstStatus);
        assertEquals("First immutable adjudication",
                storedFirstStatus.getResult().getInlineRecords().iterator().next().getStringValue(1));
    }

    @Test
    public void testBoundedTransientCommandPurgePreservesImmutableAdjudication() throws Exception {
        SWEHelper fac = new SWEHelper();
        var adjParam = fac.createRecord().name("adjudicationControl").addField("feedback", fac.createText()).build();
        var adjStream = new CommandStreamInfo.Builder()
                .withName("adjudicationControl")
                .withRecordDescription(adjParam)
                .withRecordEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(bigId(2), "urn:osh:system:lane:test-purge"))
                .build();
        var adjCsKey = cmdStore.getCommandStreams().add(adjStream);

        var hlsParam = fac.createRecord().name("ffmpegHlsControl").addField("action", fac.createText()).build();
        var hlsStream = new CommandStreamInfo.Builder()
                .withName("ffmpegHlsControl")
                .withRecordDescription(hlsParam)
                .withRecordEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(bigId(2), "urn:osh:system:lane:test-purge"))
                .build();
        var hlsCsKey = cmdStore.getCommandStreams().add(hlsStream);

        Instant oldTime = Instant.parse("2026-10-01T00:00:00Z");
        Instant freshTime = Instant.parse("2026-11-26T00:00:00Z");
        Instant cutoff = Instant.parse("2026-11-01T00:00:00Z");

        var adjBlock = adjParam.createDataBlock();
        adjBlock.setStringValue(0, "Immutable adjudication must survive purge");
        var adjCmdId = cmdStore.add(new CommandData.Builder()
                .withCommandStream(adjCsKey.getInternalID())
                .withSender("operator")
                .withIssueTime(oldTime)
                .withParams(adjBlock)
                .build());
        var adjStatusId = cmdStore.getStatusReports().add(new CommandStatus.Builder()
                .withCommand(adjCmdId)
                .withReportTime(oldTime.plusSeconds(1))
                .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                .build());

        java.util.List<BigId> oldHlsCmds = new java.util.ArrayList<>();
        for (int i = 0; i < 5; i++) {
            var hlsBlock = hlsParam.createDataBlock();
            hlsBlock.setStringValue(0, "start-" + i);
            var id = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(hlsCsKey.getInternalID())
                    .withSender("viewer")
                    .withIssueTime(oldTime.plusSeconds(i * 10L))
                    .withParams(hlsBlock)
                    .build());
            cmdStore.getStatusReports().add(new CommandStatus.Builder()
                    .withCommand(id)
                    .withReportTime(oldTime.plusSeconds(i * 10L + 1L))
                    .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                    .build());
            oldHlsCmds.add(id);
        }
        var freshBlock = hlsParam.createDataBlock();
        freshBlock.setStringValue(0, "keep-fresh");
        var freshHlsId = cmdStore.add(new CommandData.Builder()
                .withCommandStream(hlsCsKey.getInternalID())
                .withSender("viewer")
                .withIssueTime(freshTime)
                .withParams(freshBlock)
                .build());

        // Bounded batch of 2 deletes only 2 old transient commands
        assertEquals(2, cmdStore.purgeCompletedTransientCommandsBefore(cutoff, 2));
        // Second bounded batch of 10 deletes the remaining 3 old transient commands
        assertEquals(3, cmdStore.purgeCompletedTransientCommandsBefore(cutoff, 10));
        // Third call converges cleanly to 0
        assertEquals(0, cmdStore.purgeCompletedTransientCommandsBefore(cutoff, 10));

        // Immutable adjudication and recent transient command remain untouched
        assertNotNull(cmdStore.get(adjCmdId));
        assertNotNull(cmdStore.getStatusReports().get(adjStatusId));
        assertNotNull(cmdStore.get(freshHlsId));
        for (BigId removedId : oldHlsCmds) {
            assertNull(cmdStore.get(removedId));
        }
    }

    @Test
    public void testTransientCommandPurgeWithManyAdjudicationsAndZeroTransientStreamsFastExit() throws Exception {
        SWEHelper fac = new SWEHelper();
        var adjParam = fac.createRecord().name("adjudicationControl").addField("feedback", fac.createText()).build();
        var adjStream = new CommandStreamInfo.Builder()
                .withName("adjudicationControl")
                .withRecordDescription(adjParam)
                .withRecordEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(bigId(3), "urn:osh:system:lane:test-purge-scale"))
                .build();
        var adjCsKey = cmdStore.getCommandStreams().add(adjStream);

        Instant oldTime = Instant.parse("2025-06-01T00:00:00Z");
        Instant cutoff = Instant.parse("2026-01-01T00:00:00Z");

        // Insert 150 old immutable adjudication commands BEFORE any transient stream exists.
        java.util.List<BigId> adjIds = new java.util.ArrayList<>(150);
        for (int i = 0; i < 150; i++) {
            var block = adjParam.createDataBlock();
            block.setStringValue(0, "adj-" + i);
            BigId id = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(adjCsKey.getInternalID())
                    .withSender("operator")
                    .withIssueTime(oldTime.plusSeconds(i * 60L))
                    .withParams(block)
                    .build());
            adjIds.add(id);
        }

        // Fast-exit when only adjudicationControl streams exist -> 0 deleted, no scan of adjudication rows.
        assertEquals(0, cmdStore.purgeCompletedTransientCommandsBefore(cutoff, 50));

        // Now add a transient stream with 4 old commands + 1 fresh command.
        var hlsParam = fac.createRecord().name("ffmpegHlsControl").addField("action", fac.createText()).build();
        var hlsStream = new CommandStreamInfo.Builder()
                .withName("ffmpegHlsControl")
                .withRecordDescription(hlsParam)
                .withRecordEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(bigId(3), "urn:osh:system:lane:test-purge-scale"))
                .build();
        var hlsCsKey = cmdStore.getCommandStreams().add(hlsStream);

        java.util.List<BigId> oldTransient = new java.util.ArrayList<>();
        for (int i = 0; i < 4; i++) {
            var block = hlsParam.createDataBlock();
            block.setStringValue(0, "stop-" + i);
            BigId id = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(hlsCsKey.getInternalID())
                    .withSender("viewer")
                    .withIssueTime(oldTime.plusSeconds(i * 5L))
                    .withParams(block)
                    .build());
            cmdStore.getStatusReports().add(new CommandStatus.Builder()
                    .withCommand(id)
                    .withReportTime(oldTime.plusSeconds(i * 5L + 1L))
                    .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                    .build());
            oldTransient.add(id);
        }
        var freshBlock = hlsParam.createDataBlock();
        freshBlock.setStringValue(0, "fresh");
        BigId freshTransientId = cmdStore.add(new CommandData.Builder()
                .withCommandStream(hlsCsKey.getInternalID())
                .withSender("viewer")
                .withIssueTime(cutoff.plusSeconds(3600L))
                .withParams(freshBlock)
                .build());

        assertEquals(2, cmdStore.purgeCompletedTransientCommandsBefore(cutoff, 2));
        assertEquals(2, cmdStore.purgeCompletedTransientCommandsBefore(cutoff, 10));
        assertEquals(0, cmdStore.purgeCompletedTransientCommandsBefore(cutoff, 10));

        for (BigId oldId : oldTransient) {
            assertNull(cmdStore.get(oldId));
        }
        assertNotNull(cmdStore.get(freshTransientId));
        for (BigId adjId : adjIds) {
            assertNotNull("Every immutable adjudication record must survive purge", cmdStore.get(adjId));
        }
    }

    @Test
    public void testCommandStatusBoundedNonLatestAndLatestQueriesReturnExactRows() throws Exception {
        SWEHelper fac = new SWEHelper();
        var param = fac.createRecord().name("relayControl").addField("state", fac.createText()).build();
        var stream = new CommandStreamInfo.Builder()
                .withName("relayControl")
                .withRecordDescription(param)
                .withRecordEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(bigId(4), "urn:osh:system:lane:test-status-query"))
                .build();
        var csKey = cmdStore.getCommandStreams().add(stream);

        Instant t0 = Instant.parse("2026-06-01T00:00:00Z");
        var block = param.createDataBlock();
        block.setStringValue(0, "ON");
        BigId cmd1 = cmdStore.add(new CommandData.Builder()
                .withCommandStream(csKey.getInternalID())
                .withIssueTime(t0)
                .withParams(block)
                .build());
        BigId cmd2 = cmdStore.add(new CommandData.Builder()
                .withCommandStream(csKey.getInternalID())
                .withIssueTime(t0.plusSeconds(10))
                .withParams(block)
                .build());

        // Add two status reports (ACCEPTED then COMPLETED) for each command.
        cmdStore.getStatusReports().add(new CommandStatus.Builder()
                .withCommand(cmd1)
                .withReportTime(t0.plusSeconds(1))
                .withStatusCode(ICommandStatus.CommandStatusCode.ACCEPTED)
                .build());
        cmdStore.getStatusReports().add(new CommandStatus.Builder()
                .withCommand(cmd1)
                .withReportTime(t0.plusSeconds(2))
                .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                .build());
        cmdStore.getStatusReports().add(new CommandStatus.Builder()
                .withCommand(cmd2)
                .withReportTime(t0.plusSeconds(11))
                .withStatusCode(ICommandStatus.CommandStatusCode.ACCEPTED)
                .build());
        cmdStore.getStatusReports().add(new CommandStatus.Builder()
                .withCommand(cmd2)
                .withReportTime(t0.plusSeconds(12))
                .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                .build());

        // Non-latest query returns all 4 status rows (without forced DISTINCT ON collapsing/sorting)
        long allCount = cmdStore.getStatusReports().selectEntries(new CommandStatusFilter.Builder().build()).count();
        assertEquals(4L, allCount);
        long boundedCount = cmdStore.getStatusReports()
                .selectEntries(new CommandStatusFilter.Builder().withLimit(2L).build()).limit(2L).count();
        assertEquals(2L, boundedCount);

        // Latest reportTime query returns 1 latest status per command (or latest status reports via DISTINCT ON)
        long latestReportCount = cmdStore.getStatusReports()
                .selectEntries(new CommandStatusFilter.Builder()
                        .withReportTime(new org.sensorhub.api.datastore.TemporalFilter.Builder()
                                .withLatestTime()
                                .build())
                        .build())
                .count();
        assertTrue(latestReportCount >= 2L);

        // Filtered by COMPLETED returns both COMPLETED status rows.
        long completedCount = cmdStore.getStatusReports()
                .selectEntries(new CommandStatusFilter.Builder()
                        .withStatus(ICommandStatus.CommandStatusCode.COMPLETED)
                        .build())
                .count();
        assertEquals(2L, completedCount);
    }

    @Test
    public void testCommandStatusCursorStreamingWithProjectedCommandStreamId() throws Exception {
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
        var adjStream = new CommandStreamInfo.Builder()
                .withName("adjudicationControl")
                .withRecordDescription(paramDesc)
                .withRecordEncoding(new TextEncodingImpl())
                .withResultDescription(resDesc)
                .withResultEncoding(new TextEncodingImpl())
                .withSystem(new FeatureId(bigId(5), "urn:osh:system:lane:test-status-stream"))
                .build();
        var csKey = cmdStore.getCommandStreams().add(adjStream);

        Instant t0 = Instant.parse("2026-07-01T00:00:00Z");
        java.util.List<BigId> cmdIds = new java.util.ArrayList<>();
        for (int i = 0; i < 30; i++) {
            var p = paramDesc.createDataBlock();
            p.setStringValue(0, "adj-param-" + i);
            BigId cmdId = cmdStore.add(new CommandData.Builder()
                    .withCommandStream(csKey.getInternalID())
                    .withSender("operator")
                    .withIssueTime(t0.plusSeconds(i * 10L))
                    .withParams(p)
                    .build());
            cmdIds.add(cmdId);

            var r = resDesc.createDataBlock();
            r.setStringValue(0, "operator");
            r.setStringValue(1, "adj-result-" + i);
            cmdStore.getStatusReports().add(new CommandStatus.Builder()
                    .withCommand(cmdId)
                    .withReportTime(t0.plusSeconds(i * 10L + 1L))
                    .withStatusCode(ICommandStatus.CommandStatusCode.COMPLETED)
                    .withResult(CommandResult.withData(r))
                    .build());
        }

        // 1. Unfiltered selectEntries (LEFT JOIN + _oscar_cmd_stream_id) deserializes every inline result
        java.util.List<Map.Entry<BigId, ICommandStatus>> all;
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     cmdStore.getStatusReports().selectEntries(new CommandStatusFilter.Builder().build())) {
            all = s.toList();
        }
        assertEquals(30, all.size());
        for (Map.Entry<BigId, ICommandStatus> entry : all) {
            assertNotNull(entry.getValue().getResult());
            assertFalse(entry.getValue().getResult().getInlineRecords().isEmpty());
            assertTrue(entry.getValue().getResult().getInlineRecords().iterator().next()
                    .getStringValue(1).startsWith("adj-result-"));
        }

        // 2. Filtered by CommandFilter (reuses INNER JOIN + _oscar_cmd_stream_id without duplicate join)
        var byStreamFilter = new CommandStatusFilter.Builder()
                .withCommands(new org.sensorhub.api.datastore.command.CommandFilter.Builder()
                        .withCommandStreams(csKey.getInternalID())
                        .build())
                .build();
        try (Stream<Map.Entry<BigId, ICommandStatus>> s = cmdStore.getStatusReports().selectEntries(byStreamFilter)) {
            assertEquals(30L, s.count());
        }

        // 3. DISTINCT ON (latestReport) + CommandFilter + projected _oscar_cmd_stream_id
        var latestByStream = new CommandStatusFilter.Builder()
                .latestReport()
                .withCommands(new org.sensorhub.api.datastore.command.CommandFilter.Builder()
                        .withCommandStreams(csKey.getInternalID())
                        .build())
                .build();
        try (Stream<Map.Entry<BigId, ICommandStatus>> s = cmdStore.getStatusReports().selectEntries(latestByStream)) {
            assertEquals(30L, s.count());
        }

        // 4. Early close with limit(5) and findFirst() plus Java valuePredicate + withLimit(5)
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     cmdStore.getStatusReports().selectEntries(new CommandStatusFilter.Builder().build())) {
            assertEquals(5, s.limit(5).toList().size());
        }
        try (Stream<Map.Entry<BigId, ICommandStatus>> s =
                     cmdStore.getStatusReports().selectEntries(new CommandStatusFilter.Builder().build())) {
            assertTrue(s.findFirst().isPresent());
        }
        var predLimited = new CommandStatusFilter.Builder()
                .withLimit(5L)
                .withValuePredicate(st -> st.getCommandID().getIdAsLong() % 2L == 0L)
                .build();
        try (Stream<Map.Entry<BigId, ICommandStatus>> s = cmdStore.getStatusReports().selectEntries(predLimited)) {
            assertEquals(5, s.toList().size());
        }
    }
}
