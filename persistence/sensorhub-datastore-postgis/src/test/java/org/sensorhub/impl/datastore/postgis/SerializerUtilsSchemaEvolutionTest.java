/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2026 Oak Ridge National Laboratory. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import net.opengis.swe.v20.DataBlock;
import net.opengis.swe.v20.DataComponent;
import org.junit.Test;
import org.sensorhub.impl.datastore.postgis.utils.SerializerUtils;
import org.vast.data.TextEncodingImpl;
import org.vast.swe.SWEBuilders;
import org.vast.swe.SWEHelper;

import static org.junit.Assert.*;

public class SerializerUtilsSchemaEvolutionTest {

    /**
     * Builds the full EMLAnalysisOutput SWE DataRecord schema (19 fields, including
     * variable-size {@code sources} array controlled by {@code sourceCountId}).
     */
    private static DataComponent createFullEmlAnalysisSchema() {
        SWEHelper fac = new SWEHelper();

        SWEBuilders.DataRecordBuilder sourceRecord = fac.createRecord()
                .addField("sourceType", fac.createCategory()
                        .addAllowedValues("NONE", "NonEmitting", "NORM", "Threat"))
                .addField("classifierUsed", fac.createText())
                .addField("xLocation1", fac.createQuantity())
                .addField("xLocation2", fac.createQuantity())
                .addField("yLocation", fac.createQuantity())
                .addField("zLocation", fac.createQuantity())
                .addField("probabilityNonEmitting", fac.createQuantity())
                .addField("probabilityNORM", fac.createQuantity())
                .addField("probabilityThreat", fac.createQuantity());

        return fac.createRecord()
                .name("emlAnalysis")
                .addField("result", fac.createCategory()
                        .addAllowedValues("NONE", "INVESTIGATE", "RELEASE"))
                .addField("investigativeProbability", fac.createQuantity())
                .addField("releaseProbability", fac.createQuantity())
                .addField("gammaAlert", fac.createBoolean())
                .addField("neutronAlert", fac.createBoolean())
                .addField("vehicleClass", fac.createQuantity())
                .addField("vehicleLength", fac.createQuantity())
                .addField("yellowLightMessage", fac.createText())
                .addField("sourceCount", fac.createCount().id("sourceCountId"))
                .addField("sources", fac.createArray()
                        .withVariableSize("sourceCountId")
                        .withElement("source", sourceRecord))
                .addField("overallSourceType", fac.createCategory()
                        .addAllowedValues("NONE", "NonEmitting", "NORM", "Threat"))
                .addField("overallClassifierUsed", fac.createText())
                .addField("overallXLocation1", fac.createQuantity())
                .addField("overallXLocation2", fac.createQuantity())
                .addField("overallYLocation", fac.createQuantity())
                .addField("overallZLocation", fac.createQuantity())
                .addField("overallProbabilityNonEmitting", fac.createQuantity())
                .addField("overallProbabilityNORM", fac.createQuantity())
                .addField("overallProbabilityThreat", fac.createQuantity())
                .build();
    }

    private static DataBlock assertDirectMatchesLegacyAndPublic(DataComponent schema, String json, String label) {
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();

        DataBlock direct = SerializerUtils.tryDirectDecode(schema, root);
        assertNotNull("Expected direct fast-path decode to succeed for " + label, direct);

        DataBlock legacy = SerializerUtils.readDataBlockFromJsonLegacy(schema.copy(), root);
        assertNotNull("Expected legacy decode to succeed for " + label, legacy);
        assertEquals("Atom count mismatch for " + label, legacy.getAtomCount(), direct.getAtomCount());

        var encoding = new TextEncodingImpl();
        String directRoundTrip = SerializerUtils.writeDataBlockToJson(schema.copy(), encoding, direct);
        String legacyRoundTrip = SerializerUtils.writeDataBlockToJson(schema.copy(), encoding, legacy);
        assertEquals("Round-trip JSON mismatch between direct and legacy for " + label,
                JsonParser.parseString(legacyRoundTrip),
                JsonParser.parseString(directRoundTrip));

        DataBlock viaPublic = SerializerUtils.readDataBlockFromJson(schema, json);
        String publicRoundTrip = SerializerUtils.writeDataBlockToJson(schema.copy(), encoding, viaPublic);
        assertEquals("Round-trip JSON mismatch between public API and legacy for " + label,
                JsonParser.parseString(legacyRoundTrip),
                JsonParser.parseString(publicRoundTrip));

        return direct;
    }

    private static void assertAllPathsReject(DataComponent schema, String json, String label) {
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        assertNull("tryDirectDecode must reject " + label,
                SerializerUtils.tryDirectDecode(schema, root));
        try {
            SerializerUtils.readDataBlockFromJsonLegacy(schema.copy(), root);
            fail("readDataBlockFromJsonLegacy must reject " + label);
        } catch (RuntimeException expected) {
            // expected
        }
        try {
            SerializerUtils.readDataBlockFromJson(schema, json);
            fail("readDataBlockFromJson must reject " + label);
        } catch (RuntimeException expected) {
            // expected
        }
    }

    @Test
    public void testLegacyEmlAnalysisArchivedJsonDecodesIdenticallyAcrossDirectAndLegacy() {
        DataComponent schema = createFullEmlAnalysisSchema();
        // Exact archived JSON row captured during 10-year soak testing (2026-11-30)
        String legacyRowJson = """
                {"result":"RELEASE","sources":[],"gammaAlert":false,"sourceCount":0,"neutronAlert":false,"vehicleClass":1.0,"vehicleLength":8.66,"overallSourceType":"NonEmitting","releaseProbability":0.9950,"samplingTime":"2026-11-30T00:28:36Z"}
                """;

        DataBlock decoded = assertDirectMatchesLegacyAndPublic(schema, legacyRowJson, "archived 2026-11-30 emlAnalysis");
        assertEquals(18, decoded.getAtomCount());
        assertEquals("RELEASE", decoded.getStringValue(0));
        assertTrue(Double.isNaN(decoded.getDoubleValue(1)));
        assertEquals(0.995, decoded.getDoubleValue(2), 1e-9);
        assertFalse(decoded.getBooleanValue(3));
        assertFalse(decoded.getBooleanValue(4));
        assertEquals(1.0, decoded.getDoubleValue(5), 1e-9);
        assertEquals(8.66, decoded.getDoubleValue(6), 1e-9);
        assertEquals("", decoded.getStringValue(7));
        assertEquals(0, decoded.getIntValue(8));
        assertEquals("NonEmitting", decoded.getStringValue(9));
        assertEquals("", decoded.getStringValue(10));
        for (int idx = 11; idx <= 17; idx++) {
            assertTrue("Expected NaN default at overall field index " + idx,
                    Double.isNaN(decoded.getDoubleValue(idx)));
        }
    }

    @Test
    public void testPartialSchemaEvolutionOnlyYellowLightMessageMissing() {
        DataComponent schema = createFullEmlAnalysisSchema();
        String partialJson = """
                {
                    "result": "INVESTIGATE",
                    "investigativeProbability": 0.875,
                    "releaseProbability": 0.125,
                    "gammaAlert": true,
                    "neutronAlert": false,
                    "vehicleClass": 2.0,
                    "vehicleLength": 14.2,
                    "sourceCount": 1,
                    "sources": [
                        {
                            "sourceType": "NORM",
                            "xLocation1": 3.5,
                            "probabilityNORM": 0.91
                        }
                    ],
                    "overallSourceType": "NORM",
                    "overallClassifierUsed": "ernie-v2",
                    "overallXLocation1": 3.5,
                    "overallXLocation2": 4.1,
                    "overallYLocation": 0.2,
                    "overallZLocation": 1.4,
                    "overallProbabilityNonEmitting": 0.05,
                    "overallProbabilityNORM": 0.91,
                    "overallProbabilityThreat": 0.04
                }
                """;

        DataBlock decoded = assertDirectMatchesLegacyAndPublic(schema, partialJson, "partial emlAnalysis");
        assertEquals(27, decoded.getAtomCount());
        assertEquals("INVESTIGATE", decoded.getStringValue(0));
        assertEquals(0.875, decoded.getDoubleValue(1), 1e-9);
        assertEquals(0.125, decoded.getDoubleValue(2), 1e-9);
        assertTrue(decoded.getBooleanValue(3));
        assertFalse(decoded.getBooleanValue(4));
        assertEquals(2.0, decoded.getDoubleValue(5), 1e-9);
        assertEquals(14.2, decoded.getDoubleValue(6), 1e-9);
        assertEquals("", decoded.getStringValue(7));
        assertEquals(1, decoded.getIntValue(8));
        // Source element 0 (with schema-evolution defaults for omitted source subfields)
        assertEquals("NORM", decoded.getStringValue(9));
        assertEquals("", decoded.getStringValue(10));
        assertEquals(3.5, decoded.getDoubleValue(11), 1e-9);
        assertTrue(Double.isNaN(decoded.getDoubleValue(12)));
        assertEquals(0.91, decoded.getDoubleValue(16), 1e-9);
        // Overall fields after variable-size array
        assertEquals("NORM", decoded.getStringValue(18));
        assertEquals("ernie-v2", decoded.getStringValue(19));
        assertEquals(0.04, decoded.getDoubleValue(26), 1e-9);
    }

    @Test
    public void testMissingBothVariableSizeCountAndArrayDefaultsToEmpty() {
        DataComponent schema = createFullEmlAnalysisSchema();
        String missingCountAndArrayJson = """
                {
                    "result": "RELEASE",
                    "releaseProbability": 0.99,
                    "gammaAlert": false,
                    "neutronAlert": false,
                    "vehicleClass": 1.0,
                    "vehicleLength": 6.5,
                    "overallSourceType": "NonEmitting"
                }
                """;

        DataBlock decoded = assertDirectMatchesLegacyAndPublic(
                schema, missingCountAndArrayJson, "missing both sourceCount and sources");
        assertEquals(18, decoded.getAtomCount());
        assertEquals("RELEASE", decoded.getStringValue(0));
        assertEquals(0, decoded.getIntValue(8));
        assertEquals("NonEmitting", decoded.getStringValue(9));

        // Also test nested variable-size array (DataBlockList backing) when both outer count and array are missing
        SWEHelper fac = new SWEHelper();
        DataComponent nestedVarSchema = fac.createRecord()
                .name("nestedVar")
                .addField("id", fac.createText())
                .addField("groupCount", fac.createCount().id("GRP_CNT"))
                .addField("groups", fac.createArray()
                        .withVariableSize("GRP_CNT")
                        .withElement("group", fac.createRecord()
                                .addField("tag", fac.createText())
                                .addField("itemCount", fac.createCount().id("ITEM_CNT"))
                                .addField("items", fac.createArray()
                                        .withVariableSize("ITEM_CNT")
                                        .withElement("item", fac.createText()))))
                .addField("tailFlag", fac.createBoolean())
                .build();

        DataBlock nestedDecoded = assertDirectMatchesLegacyAndPublic(
                nestedVarSchema, "{\"id\":\"evt-99\"}", "nested DataBlockList missing count and array");
        assertEquals(3, nestedDecoded.getAtomCount());
        assertEquals("evt-99", nestedDecoded.getStringValue(0));
        assertEquals(0, nestedDecoded.getIntValue(1));
        assertFalse(nestedDecoded.getBooleanValue(2));
    }

    @Test
    public void testMissingVariableSizeArrayWithNonZeroCountMustFail() {
        DataComponent schema = createFullEmlAnalysisSchema();
        String missingArrayNonZeroCount = """
                {
                    "result": "INVESTIGATE",
                    "releaseProbability": 0.1,
                    "gammaAlert": true,
                    "neutronAlert": false,
                    "vehicleClass": 1.0,
                    "vehicleLength": 10.0,
                    "sourceCount": 2,
                    "overallSourceType": "Threat"
                }
                """;
        assertAllPathsReject(schema, missingArrayNonZeroCount, "sourceCount=2 with missing sources");

        String nullArrayNonZeroCount = """
                {
                    "result": "INVESTIGATE",
                    "releaseProbability": 0.1,
                    "gammaAlert": true,
                    "neutronAlert": false,
                    "vehicleClass": 1.0,
                    "vehicleLength": 10.0,
                    "sourceCount": 2,
                    "sources": null,
                    "overallSourceType": "Threat"
                }
                """;
        assertAllPathsReject(schema, nullArrayNonZeroCount, "sourceCount=2 with null sources");
    }

    @Test
    public void testMissingFixedSizeArrayMustFail() {
        SWEHelper fac = new SWEHelper();
        DataComponent fixedArraySchema = fac.createRecord()
                .name("fixedRec")
                .addField("label", fac.createText())
                .addField("counts", fac.createArray()
                        .withFixedSize(3)
                        .withElement("c", fac.createCount().build()))
                .build();

        assertAllPathsReject(fixedArraySchema, "{\"label\":\"ok\"}", "missing fixed-size array");
        assertAllPathsReject(fixedArraySchema, "{\"label\":\"ok\",\"counts\":null}", "null fixed-size array");
    }

    @Test
    public void testUnrelatedAndEmptyJsonObjectsRejectedAgainstNonEmptyRecord() {
        DataComponent emlSchema = createFullEmlAnalysisSchema();
        assertAllPathsReject(emlSchema, "{\"foo\":\"bar\"}", "unrelated JSON against emlAnalysis");
        assertAllPathsReject(emlSchema, "{}", "empty JSON object against emlAnalysis");

        SWEHelper fac = new SWEHelper();
        DataComponent vecSchema = fac.createVector()
                .name("loc")
                .addCoordinate("lat", fac.createQuantity())
                .addCoordinate("lon", fac.createQuantity())
                .build();
        assertAllPathsReject(vecSchema, "{\"foo\":\"bar\"}", "unrelated JSON against Vector");
        assertAllPathsReject(vecSchema, "{}", "empty JSON object against Vector");
    }

    @Test
    public void testStrictTypeValidationStillRejectsWrongTypesWhenPresent() {
        SWEHelper fac = new SWEHelper();
        DataComponent schema = fac.createRecord()
                .name("strictRec")
                .addField("anchor", fac.createText())
                .addField("flag", fac.createBoolean())
                .addField("count", fac.createCount())
                .addField("qty", fac.createQuantity())
                .addField("isoTime", fac.createTime().asSamplingTimeIsoUTC())
                .addField("epochTime", fac.createTime().uomCode("s"))
                .addField("nested", fac.createRecord()
                        .addField("x", fac.createQuantity()))
                .build();

        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"flag\":\"false\"}", "string for Boolean");
        assertNull("tryDirectDecode must strictly reject numeric string for Count",
                SerializerUtils.tryDirectDecode(schema,
                        JsonParser.parseString("{\"anchor\":\"ok\",\"count\":\"0\"}").getAsJsonObject()));
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"count\":\"not-an-int\"}", "non-numeric string for Count");
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"count\":1.5}", "non-integer for Count");
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"qty\":\"not-a-num\"}", "string for Quantity");
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"qty\":true}", "boolean for Quantity");
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"isoTime\":12345}", "number for ISO Time");
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"isoTime\":\"not-an-iso-date\"}", "bad ISO Time");
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"epochTime\":\"bad\"}", "string for epoch Time");
        assertAllPathsReject(schema, "{\"anchor\":\"ok\",\"nested\":123}", "number for nested DataRecord");
        assertAllPathsReject(schema, "{\"anchor\":{}}", "object for Text");
    }

    @Test
    public void testExplicitJsonNullHandlingMatchesAcrossDirectAndLegacy() {
        SWEHelper fac = new SWEHelper();
        DataComponent schema = fac.createRecord()
                .name("nullableRec")
                .addField("anchor", fac.createText())
                .addField("qty", fac.createQuantity())
                .addField("isoTime", fac.createTime().asSamplingTimeIsoUTC())
                .addField("epochTime", fac.createTime().uomCode("s"))
                .addField("flag", fac.createBoolean())
                .addField("itemCount", fac.createCount().id("ITEMS"))
                .addField("items", fac.createArray()
                        .withVariableSize("ITEMS")
                        .withElement("it", fac.createText()))
                .addField("note", fac.createText())
                .addField("cat", fac.createCategory())
                .addField("sub", fac.createRecord()
                        .addField("s", fac.createText())
                        .addField("v", fac.createQuantity()))
                .build();

        String jsonWithNulls = """
                {
                    "anchor": "present",
                    "qty": null,
                    "isoTime": null,
                    "epochTime": null,
                    "flag": null,
                    "itemCount": null,
                    "items": null,
                    "note": null,
                    "cat": null,
                    "sub": null
                }
                """;

        DataBlock decoded = assertDirectMatchesLegacyAndPublic(schema, jsonWithNulls, "explicit JsonNull fields");
        assertEquals("present", decoded.getStringValue(0));
        assertTrue(Double.isNaN(decoded.getDoubleValue(1)));
        assertTrue(Double.isNaN(decoded.getDoubleValue(2)));
        assertTrue(Double.isNaN(decoded.getDoubleValue(3)));
        assertFalse(decoded.getBooleanValue(4));
        assertEquals(0, decoded.getIntValue(5));
        assertNull(decoded.getStringValue(6));
        assertNull(decoded.getStringValue(7));
        assertEquals("", decoded.getStringValue(8));
        assertTrue(Double.isNaN(decoded.getDoubleValue(9)));
    }

    @Test
    public void testNestedRecordVectorAndRpmMessageAliasesWithSafetyGuards() {
        SWEHelper fac = new SWEHelper();
        DataComponent schema = fac.createRecord()
                .name("nestedAndRpm")
                .addField("rpmMessage", fac.createText())
                .addField("loc", fac.createVector()
                        .addCoordinate("lat", fac.createQuantity())
                        .addCoordinate("lon", fac.createQuantity()))
                .addField("meta", fac.createRecord()
                        .addField("tag", fac.createText())
                        .addField("score", fac.createQuantity()))
                .build();

        // Legacy rapiscanMessage alias alone satisfies safety guard; missing Vector & nested DataRecord take defaults
        DataBlock decoded = assertDirectMatchesLegacyAndPublic(
                schema, "{\"rapiscanMessage\":\"LEGACY_PAYLOAD\"}", "rpmMessage alias with missing nested records");
        assertEquals("LEGACY_PAYLOAD", decoded.getStringValue(0));
        assertTrue(Double.isNaN(decoded.getDoubleValue(1)));
        assertTrue(Double.isNaN(decoded.getDoubleValue(2)));
        assertEquals("", decoded.getStringValue(3));
        assertTrue(Double.isNaN(decoded.getDoubleValue(4)));

        // Present nested DataRecord with zero matching fields must still be rejected
        assertAllPathsReject(schema,
                "{\"rpmMessage\":\"OK\",\"meta\":{\"bogus\":42}}",
                "nested DataRecord with zero matching fields");

        // Nested DataRecord containing a fixed-size array cannot be defaulted when omitted
        DataComponent nestedFixedSchema = fac.createRecord()
                .name("outerWithFixedNested")
                .addField("id", fac.createText())
                .addField("nested", fac.createRecord()
                        .addField("arr", fac.createArray()
                                .withFixedSize(2)
                                .withElement("v", fac.createQuantity())))
                .build();
        assertAllPathsReject(nestedFixedSchema,
                "{\"id\":\"evt-1\"}",
                "missing nested DataRecord containing fixed-size array");
    }

    @Test
    public void testLegacyPathQuantityRangeAndDataChoiceWithMissingAddedFields() {
        SWEHelper fac = new SWEHelper();

        // 1. Schema with QuantityRange (declines direct path) missing newly added scalar fields
        DataComponent rangeSchema = fac.createRecord()
                .name("rangeWithAddedFields")
                .addField("bounds", fac.createQuantityRange())
                .addField("addedText", fac.createText())
                .addField("addedQty", fac.createQuantity())
                .addField("addedFlag", fac.createBoolean())
                .addField("addedCount", fac.createCount())
                .addField("addedIsoTime", fac.createTime().asSamplingTimeIsoUTC())
                .addField("addedEpochTime", fac.createTime().uomCode("s"))
                .build();

        String rangeJson = "{\"bounds\":[1.5, 9.5]}";
        JsonObject rangeObj = JsonParser.parseString(rangeJson).getAsJsonObject();
        assertNull("QuantityRange must use legacy path",
                SerializerUtils.tryDirectDecode(rangeSchema, rangeObj));

        DataBlock rangeDecoded = SerializerUtils.readDataBlockFromJson(rangeSchema, rangeJson);
        assertEquals(8, rangeDecoded.getAtomCount());
        assertEquals(1.5, rangeDecoded.getDoubleValue(0), 1e-9);
        assertEquals(9.5, rangeDecoded.getDoubleValue(1), 1e-9);
        assertEquals("", rangeDecoded.getStringValue(2));
        assertTrue(Double.isNaN(rangeDecoded.getDoubleValue(3)));
        assertFalse(rangeDecoded.getBooleanValue(4));
        assertEquals(0, rangeDecoded.getIntValue(5));
        assertTrue(Double.isNaN(rangeDecoded.getDoubleValue(6)));
        assertTrue(Double.isNaN(rangeDecoded.getDoubleValue(7)));

        // Unrelated JSON against legacy QuantityRange schema must still be rejected
        assertAllPathsReject(rangeSchema, "{\"foo\":\"bar\"}", "unrelated JSON against QuantityRange schema");

        // 2. Top-level DataChoice (declines direct path) whose selected DataRecord branch
        //    has unordered keys and is missing added Text/Quantity fields
        DataComponent choiceSchema = fac.createChoice()
                .name("choiceWithAddedFields")
                .addItem("alpha", fac.createRecord()
                        .addField("code", fac.createText())
                        .addField("addedNote", fac.createText())
                        .addField("addedWeight", fac.createQuantity())
                        .addField("score", fac.createQuantity()))
                .addItem("beta", fac.createQuantity())
                .build();

        String choiceJson = "{\"alpha\":{\"score\":42.5,\"code\":\"A1\"}}";
        JsonObject choiceObj = JsonParser.parseString(choiceJson).getAsJsonObject();
        assertNull("DataChoice must use legacy path",
                SerializerUtils.tryDirectDecode(choiceSchema, choiceObj));

        DataBlock choiceDecoded = SerializerUtils.readDataBlockFromJson(choiceSchema, choiceJson);
        assertEquals(0, choiceDecoded.getIntValue(0)); // choice index for "alpha"
        assertEquals("A1", choiceDecoded.getStringValue(1));
        assertEquals("", choiceDecoded.getStringValue(2));
        assertTrue(Double.isNaN(choiceDecoded.getDoubleValue(3)));
        assertEquals(42.5, choiceDecoded.getDoubleValue(4), 1e-9);

        // Unrelated JSON inside selected DataChoice record branch must still be rejected
        assertAllPathsReject(choiceSchema, "{\"alpha\":{\"foo\":\"bar\"}}",
                "unrelated JSON inside DataChoice record branch");
    }
}
