/***************************** BEGIN LICENSE BLOCK ***************************

 The contents of this file are subject to the Mozilla Public License, v. 2.0.
 If a copy of the MPL was not distributed with this file, You can obtain one
 at http://mozilla.org/MPL/2.0/.

 Software distributed under the License is distributed on an "AS IS" basis,
 WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
 for the specific language governing rights and limitations under the License.

 Copyright (C) 2023 Georobotix. All Rights Reserved.

 ******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.datastore.postgis.utils;

import com.google.common.base.Strings;
import com.google.gson.*;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.JsonWriter;
import net.opengis.swe.v20.*;
import org.sensorhub.api.command.*;
import org.sensorhub.api.common.BigId;
import org.sensorhub.api.data.DataStreamInfo;
import org.sensorhub.api.data.IDataStreamInfo;
import org.sensorhub.api.feature.FeatureId;
import org.sensorhub.impl.datastore.DataStoreFiltersTypeAdapterFactory;
import org.sensorhub.impl.datastore.postgis.RuntimeTypeAdapterFactory;
import org.sensorhub.impl.service.consys.SWECommonUtils;
import org.vast.cdm.common.DataStreamWriter;
import org.vast.data.DataBlockList;
import org.vast.ogc.gml.GeoJsonBindings;
import org.vast.ogc.gml.IFeature;
import org.vast.sensorML.SMLJsonBindings;
import org.vast.swe.AbstractDataWriter;
import org.vast.swe.BinaryDataWriter;
import org.vast.swe.SWEJsonBindings;
import org.vast.swe.fast.JsonDataParserGson;
import org.vast.swe.fast.JsonDataWriterGson;
import org.vast.util.DateTimeFormat;
import org.vast.util.TimeExtent;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.sensorhub.impl.datastore.postgis.utils.PostgisUtils.MAX_INSTANT;
import static org.sensorhub.impl.datastore.postgis.utils.PostgisUtils.MIN_INSTANT;

public abstract class SerializerUtils {

    static final GsonBuilder builder = new GsonBuilder()
            .setLenient()
            .setPrettyPrinting()
            .disableHtmlEscaping()
            .serializeSpecialFloatingPointValues()
            .registerTypeAdapter(BigId.class, new BigIdTypeAdapter())
            .setFieldNamingStrategy(new DataStoreFiltersTypeAdapterFactory.FieldNamingStrategy())
            .registerTypeAdapterFactory(new RuntimeTypeAdapterFactory<>(Object.class, "objClass"))
            .setExclusionStrategies(new DataStreamExclusionStrategy());

//    public static final Gson Gson = builder.create();

    private static final  ThreadLocal<GeoJsonBindings> geoJsonBindings = ThreadLocal.withInitial(() -> new GeoJsonBindings(true));
    private static final  ThreadLocal<SWEJsonBindings> sweJsonBindings = ThreadLocal.withInitial(() -> new SWEJsonBindings(false));

    private static final  ThreadLocal<SMLJsonBindings> smlJsonBindings  = ThreadLocal.withInitial(() -> new SMLJsonBindings(false));
    private static final  ThreadLocal<DateTimeFormat> dateTimeFormat = ThreadLocal.withInitial(DateTimeFormat::new);

    private static final int DIRECT_SCHEMA_UNSUPPORTED = 0;
    private static final int DIRECT_SCHEMA_FIXED = 1;
    private static final int DIRECT_SCHEMA_VAR_SIZE = 2;

    private SerializerUtils() {
    }

    public static String writeDataBlockToJson(DataComponent dataComponent, DataEncoding dataEncoding, DataBlock dataBlock) {
        DataStreamWriter dataWriter;
        if(dataEncoding instanceof BinaryEncoding) {
            dataWriter = new BinaryDataWriter();
        } else {
            dataWriter = new JsonDataWriterGson();
        }
        // set datastream schema
        dataWriter.setDataComponents(dataComponent);
        dataWriter.setDataEncoding(dataEncoding);
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream()) {
            dataWriter.setOutput(bos);
            dataWriter.write(dataBlock);
            dataWriter.flush();
            return bos.toString();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static String reorderJsonBySchema(DataComponent schema, JsonObject input) {
        JsonElement ordered = reorderBySchema(schema, input);
        return ordered.toString();
    }

    public static JsonElement reorderBySchema(DataComponent schema, JsonElement inputElement) {
        return reorderBySchema(schema, inputElement, new HashMap<>(4));
    }

    private static JsonElement reorderBySchema(DataComponent schema, JsonElement inputElement,
                                               Map<String, Integer> countsById) {
        if (inputElement == null || inputElement.isJsonNull())
            return JsonNull.INSTANCE;

        if (schema instanceof DataRecord || schema instanceof Vector) {
            if (!inputElement.isJsonObject())
                return inputElement.deepCopy();
            JsonObject inputObj = inputElement.getAsJsonObject();
            JsonObject orderedObj = new JsonObject();
            int count = schema.getComponentCount();
            if (count > 0 && !hasAnyMatchingSchemaField(schema, inputObj)) {
                return orderedObj;
            }

            for (int i = 0; i < count; i++) {
                DataComponent childSchema = schema.getComponent(i);
                String name = childSchema.getName();
                JsonElement childInput = resolveChildElement(inputObj, name);

                if (childInput == null) {
                    JsonElement defaultVal = createDefaultJsonValue(childSchema, countsById);
                    if (defaultVal != null) {
                        orderedObj.add(name, defaultVal);
                    }
                } else if (childInput.isJsonNull()) {
                    if (childSchema instanceof Text || childSchema instanceof Category
                            || (childSchema instanceof Time time && time.isIsoTime())) {
                        orderedObj.add(name, JsonNull.INSTANCE);
                    } else {
                        JsonElement defaultVal = createDefaultJsonValue(childSchema, countsById);
                        orderedObj.add(name, defaultVal != null ? defaultVal : JsonNull.INSTANCE);
                    }
                } else {
                    JsonElement orderedChild = reorderBySchema(childSchema, childInput, countsById);
                    orderedObj.add(name, orderedChild);
                    recordCountIfApplicable(childSchema, childInput, countsById);
                }
            }

            return orderedObj;
        }

        if (schema instanceof DataArray dataArray) {
            if (!inputElement.isJsonArray())
                return inputElement.deepCopy();
            DataComponent elementSchema = dataArray.getElementType();

            JsonArray inputArray = inputElement.getAsJsonArray();
            JsonArray orderedArray = new JsonArray();

            for (JsonElement arrayItem : inputArray) {
                if (arrayItem == null || arrayItem.isJsonNull()) {
                    if (elementSchema instanceof Text || elementSchema instanceof Category
                            || (elementSchema instanceof Time time && time.isIsoTime())) {
                        orderedArray.add(JsonNull.INSTANCE);
                    } else {
                        JsonElement defaultVal = createDefaultJsonValue(elementSchema, countsById);
                        orderedArray.add(defaultVal != null ? defaultVal : JsonNull.INSTANCE);
                    }
                } else {
                    JsonElement orderedItem = reorderBySchema(elementSchema, arrayItem, countsById);
                    orderedArray.add(orderedItem);
                    recordCountIfApplicable(elementSchema, arrayItem, countsById);
                }
            }

            return orderedArray;
        }

        if (schema instanceof DataChoice dataChoice) {
            if (!inputElement.isJsonObject())
                return inputElement.deepCopy();
            JsonObject inputObj = inputElement.getAsJsonObject();
            if (inputObj.size() != 1)
                return inputElement.deepCopy();
            Map.Entry<String, JsonElement> entry = inputObj.entrySet().iterator().next();
            DataComponent selectedSchema = dataChoice.getComponent(entry.getKey());
            if (selectedSchema == null)
                return inputElement.deepCopy();
            JsonObject orderedChoice = new JsonObject();
            JsonElement itemVal = entry.getValue();
            if (itemVal == null || itemVal.isJsonNull()) {
                if (selectedSchema instanceof Text || selectedSchema instanceof Category
                        || (selectedSchema instanceof Time time && time.isIsoTime())) {
                    orderedChoice.add(entry.getKey(), JsonNull.INSTANCE);
                } else {
                    JsonElement defaultVal = createDefaultJsonValue(selectedSchema, countsById);
                    orderedChoice.add(entry.getKey(), defaultVal != null ? defaultVal : JsonNull.INSTANCE);
                }
            } else {
                orderedChoice.add(entry.getKey(), reorderBySchema(selectedSchema, itemVal, countsById));
            }
            return orderedChoice;
        }

        return inputElement.deepCopy();
    }

    private static JsonElement resolveChildElement(JsonObject obj, String name) {
        if (obj.has(name))
            return obj.get(name);
        if ("rpmMessage".equals(name)) {
            if (obj.has("rapiscanMessage"))
                return obj.get("rapiscanMessage");
            if (obj.has("aspectMessage"))
                return obj.get("aspectMessage");
        }
        return null;
    }

    private static boolean hasAnyMatchingSchemaField(DataComponent recordOrVector, JsonObject obj) {
        int count = recordOrVector.getComponentCount();
        for (int i = 0; i < count; i++) {
            String name = recordOrVector.getComponent(i).getName();
            if (resolveChildElement(obj, name) != null)
                return true;
        }
        return false;
    }

    private static void recordCountIfApplicable(DataComponent comp, JsonElement elem,
                                                Map<String, Integer> countsById) {
        if (!(comp instanceof Count count) || !count.isSetId() || countsById == null)
            return;
        if (elem != null && elem.isJsonPrimitive() && elem.getAsJsonPrimitive().isNumber()) {
            double d = elem.getAsDouble();
            int val = (int) d;
            if (Double.isFinite(d) && d == (double) val) {
                countsById.put(count.getId(), val);
                return;
            }
        }
        countsById.remove(count.getId());
    }

    private static JsonElement createDefaultJsonValue(DataComponent comp, Map<String, Integer> countsById) {
        if (comp instanceof Text || comp instanceof Category)
            return new JsonPrimitive("");
        if (comp instanceof net.opengis.swe.v20.Boolean)
            return new JsonPrimitive(false);
        if (comp instanceof Count count) {
            if (countsById != null && count.isSetId())
                countsById.put(count.getId(), 0);
            return new JsonPrimitive(0);
        }
        if (comp instanceof Quantity || comp instanceof Time)
            return new JsonPrimitive("NaN");
        if (comp instanceof RangeComponent && comp.getComponentCount() == 2) {
            JsonElement low = createDefaultJsonValue(comp.getComponent(0), countsById);
            JsonElement high = createDefaultJsonValue(comp.getComponent(1), countsById);
            if (low == null || high == null)
                return null;
            JsonArray rangeArr = new JsonArray(2);
            rangeArr.add(low);
            rangeArr.add(high);
            return rangeArr;
        }
        if (comp instanceof DataArray array && !(comp instanceof Matrix)) {
            if (!array.isVariableSize() || array.isImplicitSize())
                return null;
            Count sizeComp = array.getArraySizeComponent();
            if (sizeComp == null || !sizeComp.isSetId() || countsById == null)
                return null;
            Integer expected = countsById.get(sizeComp.getId());
            if (expected == null || expected != 0)
                return null;
            return new JsonArray();
        }
        if (comp instanceof DataRecord || comp instanceof Vector) {
            JsonObject defaultObj = new JsonObject();
            int count = comp.getComponentCount();
            for (int i = 0; i < count; i++) {
                DataComponent child = comp.getComponent(i);
                JsonElement childDefault = createDefaultJsonValue(child, countsById);
                if (childDefault == null)
                    return null;
                defaultObj.add(child.getName(), childDefault);
            }
            return defaultObj;
        }
        return null;
    }

    public static DataBlock readDataBlockFromJson(DataComponent dataComponent, String json) {
        // Parse raw JSON into a JsonObject once.
        JsonElement element = JsonParser.parseString(json);
        if (!element.isJsonObject()) {
            throw new IllegalArgumentException("Expected top-level JSON object for SWE parsing.");
        }
        JsonObject inputObj = element.getAsJsonObject();

        // Single-pass direct decode avoids deepCopy + JSON re-serialization + second parse
        // on all standard SWE record/vector/array/scalar schemas.
        DataBlock direct = tryDirectDecode(dataComponent, inputObj);
        if (direct != null) {
            return direct;
        }
        return readDataBlockFromJsonLegacy(dataComponent, inputObj);
    }

    /**
     * Populates a {@link DataBlock} directly from a parsed {@link JsonObject} in
     * a single pass without reordering, deep-copying, or re-serializing JSON.
     * Returns {@code null} for any unsupported SWE component type or structural
     * mismatch so callers fall back cleanly to {@link JsonDataParserGson}.
     */
    public static DataBlock tryDirectDecode(DataComponent schema, JsonObject root) {
        if (schema == null || root == null || !(schema instanceof DataRecord || schema instanceof Vector))
            return null;
        int schemaKind = classifyDirectSchema(schema);
        if (schemaKind == DIRECT_SCHEMA_UNSUPPORTED)
            return null;
        try {
            // Only copy the schema when variable-size arrays require updateSize()/setData()
            // so shared DataComponent schemas stay strictly thread-safe.
            DataComponent working = (schemaKind == DIRECT_SCHEMA_VAR_SIZE) ? schema.copy() : schema;
            DataBlock data = working.createDataBlock();
            if (schemaKind == DIRECT_SCHEMA_VAR_SIZE)
                working.setData(data);
            Map<String, Integer> countsById = (schemaKind == DIRECT_SCHEMA_VAR_SIZE) ? new HashMap<>(4) : null;
            int consumed = decodeComponentDirect(working, root, data, 0, countsById);
            if (consumed != data.getAtomCount())
                return null;
            return data;
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    public static DataBlock readDataBlockFromJsonLegacy(DataComponent dataComponent, JsonObject inputObj) {
        JsonDataParserGson jsonDataParserGson = new JsonDataParserGson();
        jsonDataParserGson.setDataComponents(dataComponent);

        // Reorder JSON so fields follow the DataComponent schema order
        JsonElement orderedElement = reorderBySchema(dataComponent, inputObj);
        String orderedJson = orderedElement.toString();

        // Parse the ordered JSON block
        try (ByteArrayInputStream bis = new ByteArrayInputStream(orderedJson.getBytes(StandardCharsets.UTF_8))) {
            jsonDataParserGson.setInput(bis);
            return jsonDataParserGson.parseNextBlock();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static int classifyDirectSchema(DataComponent comp) {
        if (comp instanceof DataRecord || comp instanceof Vector) {
            int kind = DIRECT_SCHEMA_FIXED;
            int count = comp.getComponentCount();
            for (int i = 0; i < count; i++) {
                int childKind = classifyDirectSchema(comp.getComponent(i));
                if (childKind == DIRECT_SCHEMA_UNSUPPORTED)
                    return DIRECT_SCHEMA_UNSUPPORTED;
                if (childKind == DIRECT_SCHEMA_VAR_SIZE)
                    kind = DIRECT_SCHEMA_VAR_SIZE;
            }
            return kind;
        }
        if (comp instanceof DataArray array && !(comp instanceof Matrix)) {
            if (array.isImplicitSize())
                return DIRECT_SCHEMA_UNSUPPORTED;
            int elemKind = classifyDirectSchema(array.getElementType());
            if (elemKind == DIRECT_SCHEMA_UNSUPPORTED)
                return DIRECT_SCHEMA_UNSUPPORTED;
            return (array.isVariableSize() || elemKind == DIRECT_SCHEMA_VAR_SIZE)
                    ? DIRECT_SCHEMA_VAR_SIZE
                    : DIRECT_SCHEMA_FIXED;
        }
        if (comp instanceof net.opengis.swe.v20.Boolean
                || comp instanceof Count
                || comp instanceof Quantity
                || comp instanceof Time
                || comp instanceof Text
                || comp instanceof Category) {
            return DIRECT_SCHEMA_FIXED;
        }
        return DIRECT_SCHEMA_UNSUPPORTED;
    }

    private static int decodeComponentDirect(DataComponent comp, JsonElement elem,
                                             DataBlock data, int index,
                                             Map<String, Integer> countsById) {
        if (comp instanceof DataRecord || comp instanceof Vector) {
            if (elem == null || !elem.isJsonObject())
                return -1;
            JsonObject obj = elem.getAsJsonObject();
            int count = comp.getComponentCount();
            if (count > 0 && !hasAnyMatchingSchemaField(comp, obj))
                return -1;
            for (int i = 0; i < count; i++) {
                DataComponent child = comp.getComponent(i);
                String name = child.getName();
                JsonElement childElem = resolveChildElement(obj, name);
                if (childElem == null) {
                    index = fillMissingDefaultDirect(child, data, index, countsById);
                } else if (childElem.isJsonNull()) {
                    if (child instanceof Text || child instanceof Category) {
                        data.setStringValue(index, null);
                        index = index + 1;
                    } else {
                        index = fillMissingDefaultDirect(child, data, index, countsById);
                    }
                } else {
                    index = decodeComponentDirect(child, childElem, data, index, countsById);
                }
                if (index < 0)
                    return -1;
            }
            return index;
        }
        if (comp instanceof DataArray array) {
            if (elem == null || !elem.isJsonArray())
                return -1;
            JsonArray jsonArray = elem.getAsJsonArray();
            int arraySize;
            if (array.isVariableSize()) {
                Count sizeComp = array.getArraySizeComponent();
                if (sizeComp == null || !sizeComp.isSetId() || countsById == null)
                    return -1;
                Integer expected = countsById.get(sizeComp.getId());
                if (expected == null || expected < 0 || expected != jsonArray.size())
                    return -1;
                arraySize = expected;
                array.updateSize(arraySize);
            } else {
                arraySize = array.getComponentCount();
                if (arraySize != jsonArray.size())
                    return -1;
            }
            DataComponent elementSchema = array.getElementType();
            if (array.isVariableSize() && array.hasData() && array.getData() instanceof DataBlockList arrayData) {
                int globalIdx = index;
                for (int i = 0; i < arraySize; i++) {
                    DataBlock itemData = arrayData.get(i);
                    elementSchema.setData(itemData);
                    int consumed = decodeArrayElementDirect(
                            elementSchema, jsonArray.get(i), itemData, 0, countsById);
                    if (consumed < 0)
                        return -1;
                    globalIdx += consumed;
                }
                data.updateAtomCount();
                return globalIdx;
            }
            for (int i = 0; i < arraySize; i++) {
                index = decodeArrayElementDirect(elementSchema, jsonArray.get(i), data, index, countsById);
                if (index < 0)
                    return -1;
            }
            return index;
        }
        if (comp instanceof net.opengis.swe.v20.Boolean) {
            if (elem == null || !elem.isJsonPrimitive())
                return -1;
            JsonPrimitive prim = elem.getAsJsonPrimitive();
            if (!prim.isBoolean())
                return -1;
            data.setBooleanValue(index, prim.getAsBoolean());
            return index + 1;
        }
        if (comp instanceof Count count) {
            if (elem == null || !elem.isJsonPrimitive())
                return -1;
            JsonPrimitive prim = elem.getAsJsonPrimitive();
            if (!prim.isNumber())
                return -1;
            double d = prim.getAsDouble();
            int val = (int) d;
            if (!Double.isFinite(d) || d != (double) val)
                return -1;
            data.setIntValue(index, val);
            if (countsById != null && count.isSetId())
                countsById.put(count.getId(), val);
            return index + 1;
        }
        if (comp instanceof Quantity) {
            Double val = parseSweDouble(elem);
            if (val == null)
                return -1;
            data.setDoubleValue(index, val);
            return index + 1;
        }
        if (comp instanceof Time time) {
            if (!time.isIsoTime()) {
                Double val = parseSweDouble(elem);
                if (val == null)
                    return -1;
                data.setDoubleValue(index, val);
                return index + 1;
            }
            double val;
            if (elem == null || elem.isJsonNull()) {
                val = Double.NaN;
            } else if (elem.isJsonPrimitive() && elem.getAsJsonPrimitive().isString()) {
                String str = elem.getAsString();
                if ("NaN".equals(str))
                    val = Double.NaN;
                else if ("+INF".equals(str) || "INF".equals(str))
                    val = Double.POSITIVE_INFINITY;
                else if ("-INF".equals(str))
                    val = Double.NEGATIVE_INFINITY;
                else {
                    try {
                        val = dateTimeFormat.get().parseIso(str);
                    } catch (Exception ignored) {
                        return -1;
                    }
                }
            } else {
                return -1;
            }
            data.setDoubleValue(index, val);
            return index + 1;
        }
        if (comp instanceof Text || comp instanceof Category) {
            if (elem == null || elem.isJsonNull()) {
                data.setStringValue(index, null);
                return index + 1;
            }
            if (elem.isJsonPrimitive()) {
                data.setStringValue(index, elem.getAsString());
                return index + 1;
            }
            return -1;
        }
        return -1;
    }

    private static int decodeArrayElementDirect(DataComponent elementSchema, JsonElement itemElem,
                                                DataBlock data, int index,
                                                Map<String, Integer> countsById) {
        if (itemElem == null)
            return -1;
        if (itemElem.isJsonNull()) {
            if (elementSchema instanceof Text || elementSchema instanceof Category) {
                data.setStringValue(index, null);
                return index + 1;
            }
            return fillMissingDefaultDirect(elementSchema, data, index, countsById);
        }
        return decodeComponentDirect(elementSchema, itemElem, data, index, countsById);
    }

    private static int fillMissingDefaultDirect(DataComponent comp, DataBlock data, int index,
                                                Map<String, Integer> countsById) {
        if (comp instanceof Text || comp instanceof Category) {
            data.setStringValue(index, "");
            return index + 1;
        }
        if (comp instanceof net.opengis.swe.v20.Boolean) {
            data.setBooleanValue(index, false);
            return index + 1;
        }
        if (comp instanceof Count count) {
            data.setIntValue(index, 0);
            if (countsById != null && count.isSetId())
                countsById.put(count.getId(), 0);
            return index + 1;
        }
        if (comp instanceof Quantity || comp instanceof Time) {
            data.setDoubleValue(index, Double.NaN);
            return index + 1;
        }
        if (comp instanceof DataArray array && !(comp instanceof Matrix)) {
            if (!array.isVariableSize() || array.isImplicitSize())
                return -1;
            Count sizeComp = array.getArraySizeComponent();
            if (sizeComp == null || !sizeComp.isSetId() || countsById == null)
                return -1;
            Integer expected = countsById.get(sizeComp.getId());
            if (expected == null || expected != 0)
                return -1;
            array.updateSize(0);
            if (array.hasData() && array.getData() instanceof DataBlockList)
                data.updateAtomCount();
            return index;
        }
        if (comp instanceof DataRecord || comp instanceof Vector) {
            int count = comp.getComponentCount();
            for (int i = 0; i < count; i++) {
                index = fillMissingDefaultDirect(comp.getComponent(i), data, index, countsById);
                if (index < 0)
                    return -1;
            }
            return index;
        }
        return -1;
    }

    private static Double parseSweDouble(JsonElement elem) {
        if (elem == null || !elem.isJsonPrimitive())
            return null;
        JsonPrimitive prim = elem.getAsJsonPrimitive();
        if (prim.isNumber())
            return prim.getAsDouble();
        if (prim.isString()) {
            String str = prim.getAsString();
            if ("NaN".equals(str))
                return Double.NaN;
            if ("+INF".equals(str) || "INF".equals(str))
                return Double.POSITIVE_INFINITY;
            if ("-INF".equals(str))
                return Double.NEGATIVE_INFINITY;
        }
        return null;
    }

    public static String writeIFeatureToJson(IFeature feature) throws IOException {
        try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
            try (var osw = new OutputStreamWriter(os, StandardCharsets.UTF_8)) {
                try (JsonWriter jsonWriter = new JsonWriter(osw)) {
                    jsonWriter.setLenient(true);
                    jsonWriter.setSerializeNulls(false);
                    jsonWriter.setIndent("  ");
                    // start writing
                    geoJsonBindings.get().writeFeature(jsonWriter, feature);
                    jsonWriter.flush();
                    return os.toString();
                }
            }
        }
    }

    public static IFeature readIFeatureFromJson(String json) throws IOException {
        try (var bis = new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8))) {
            try (var osr = new InputStreamReader(bis, StandardCharsets.UTF_8)) {
                try (JsonReader jsonReader = new JsonReader(osr)) {
                    jsonReader.setLenient(true);
                    return geoJsonBindings.get().readFeature(jsonReader);
                }
            }
        }
    }

    public static IDataStreamInfo readIDataStreamInfoFromJson(String json) throws IOException {
        StringReader stringReader = new StringReader(json);
        JsonReader jsonReader = new JsonReader(stringReader);

        DataStreamInfo.DataStreamInfoBuilder<DataStreamInfo.Builder, DataStreamInfo> dataStreamInfoBuilder =
                new DataStreamInfo.Builder().withName(SWECommonUtils.NO_NAME) // name will be set later
                        .withSystem(FeatureId.NULL_FEATURE); // System ID will be set later
        try {
            // read BEGIN_OBJECT only if not already read by caller
            // this happens when reading embedded schema and auto-detecting obs format
            if (jsonReader.peek() == JsonToken.BEGIN_OBJECT)
                jsonReader.beginObject();

            DataComponent resultStruct = null;
            String name = SWECommonUtils.NO_NAME;
            while (jsonReader.hasNext()) {
                var prop = jsonReader.nextName();

                if ("recordSchema".equals(prop)) {
                    resultStruct = sweJsonBindings.get().readDataComponent(jsonReader);
                } else if ("recordEncoding".equals(prop)) {
                    DataEncoding dataEncoding = sweJsonBindings.get().readEncoding(jsonReader);
                    dataStreamInfoBuilder = dataStreamInfoBuilder.withRecordEncoding(dataEncoding);
                } else if ("system@id".equals(prop)) {
                    dataStreamInfoBuilder = dataStreamInfoBuilder.withSystem(readSystemID(jsonReader));
                } else if ("outputName".equals(prop)) {
                    name = jsonReader.nextString();
                    dataStreamInfoBuilder = dataStreamInfoBuilder.withName(name);
                }  else if ("description".equals(prop)) {
                    dataStreamInfoBuilder = dataStreamInfoBuilder.withDescription(jsonReader.nextString());
                } else if ("validTime".equals(prop)) {
                    dataStreamInfoBuilder = dataStreamInfoBuilder.withValidTime(readTimeExtent(jsonReader));
                } else {
                    jsonReader.skipValue();
                }
            }
            jsonReader.endObject();
            if (resultStruct != null) {
                resultStruct.setName(name);
                dataStreamInfoBuilder = dataStreamInfoBuilder.withRecordDescription(resultStruct);
            }
        } catch (IOException | IllegalStateException e) {
            throw new IOException(e.getMessage());
        }

        return dataStreamInfoBuilder.build();
    }

    public static String writeIDataStreamInfoToJson(IDataStreamInfo dsInfo) throws IOException {
        try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
            try (var osw = new OutputStreamWriter(os, StandardCharsets.UTF_8)) {
                try (JsonWriter jsonWriter = new JsonWriter(osw)) {
                    jsonWriter.beginObject();
                    jsonWriter.setLenient(true);
                    jsonWriter.setSerializeNulls(false);
                    jsonWriter.setIndent("  ");
                    // start writing
                    jsonWriter.name("name").value(dsInfo.getName());
                    jsonWriter.name("outputName").value(dsInfo.getOutputName());

                    if (dsInfo.getSystemID() != null) {
                        SerializerUtils.writeSystemID(jsonWriter, "system@id", dsInfo.getSystemID());
                    }
                    if(dsInfo.getValidTime() != null) {
                        SerializerUtils.writeTimeExtent(jsonWriter,"validTime",dsInfo.getValidTime());
                    }
                    if (!Strings.isNullOrEmpty(dsInfo.getDescription())) {
                        jsonWriter.name("description").value(dsInfo.getDescription());
                    }

                    if (dsInfo.getRecordEncoding() != null) {
                        jsonWriter.name("recordEncoding");
                        sweJsonBindings.get().writeAbstractEncoding(jsonWriter, dsInfo.getRecordEncoding());
                    }

                    jsonWriter.name("recordSchema");
                    sweJsonBindings.get().writeDataComponent(jsonWriter, dsInfo.getRecordStructure(), false);
                    jsonWriter.endObject();
                    jsonWriter.flush();
                    return os.toString();
                } catch (Exception e) {
                    throw new IOException("Error writing SWE Common record structure", e);
                }
            }
        }
    }

    public static ICommandStreamInfo readICommandStreamInfoFromJson(String json) throws IOException {
        StringReader stringReader = new StringReader(json);
        JsonReader jsonReader = new JsonReader(stringReader);

        CommandStreamInfo.CommandStreamInfoBuilder<CommandStreamInfo.Builder, CommandStreamInfo> commandStreamInfoBuilder =
                new CommandStreamInfo.Builder().withName(SWECommonUtils.NO_NAME) // name will be set later
                        .withSystem(FeatureId.NULL_FEATURE); // System ID will be set later
        try {
            // read BEGIN_OBJECT only if not already read by caller
            // this happens when reading embedded schema and auto-detecting obs format
            if (jsonReader.peek() == JsonToken.BEGIN_OBJECT)
                jsonReader.beginObject();

            String name = SWECommonUtils.NO_NAME;
            while (jsonReader.hasNext()) {
                var prop = jsonReader.nextName();

                if ("recordSchema".equals(prop)) {
                    DataComponent recordStruct = sweJsonBindings.get().readDataComponent(jsonReader);
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withRecordDescription(recordStruct);
                } else if ("recordEncoding".equals(prop)) {
                    DataEncoding dataEncoding = sweJsonBindings.get().readEncoding(jsonReader);
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withRecordEncoding(dataEncoding);
                } else if ("resultSchema".equals(prop)) {
                    DataComponent resultStruct = sweJsonBindings.get().readDataComponent(jsonReader);
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withResultDescription(resultStruct);
                } else if ("resultEncoding".equals(prop)) {
                    DataEncoding dataEncoding = sweJsonBindings.get().readEncoding(jsonReader);
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withResultEncoding(dataEncoding);
                } else if ("system@id".equals(prop)) {
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withSystem(readSystemID(jsonReader));
                } else if ("name".equals(prop)) {
                    name = jsonReader.nextString();
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withName(name);
                } else if ("description".equals(prop)) {
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withDescription(jsonReader.nextString());
                } else if ("validTime".equals(prop)) {
                    commandStreamInfoBuilder = commandStreamInfoBuilder.withValidTime(readTimeExtent(jsonReader));
                } else {
                    jsonReader.skipValue();
                }
            }
            jsonReader.endObject();
        } catch (IOException | IllegalStateException e) {
            throw new IOException(e.getMessage());
        }

        return commandStreamInfoBuilder.build();
    }

    public static String writeICommandStreamInfoToJson(ICommandStreamInfo commandStreamInfo) throws IOException {
        try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
            try (var osw = new OutputStreamWriter(os, StandardCharsets.UTF_8)) {
                try (JsonWriter jsonWriter = new JsonWriter(osw)) {
                    jsonWriter.beginObject();
                    jsonWriter.setLenient(true);
                    jsonWriter.setSerializeNulls(false);
                    jsonWriter.setIndent("  ");
                    // start writing
                    jsonWriter.name("name").value(commandStreamInfo.getName());
                    jsonWriter.name("controlInputName").value(commandStreamInfo.getControlInputName());

                    if (commandStreamInfo.getSystemID() != null) {
                        SerializerUtils.writeSystemID(jsonWriter, "system@id", commandStreamInfo.getSystemID());
                    }
                    if(commandStreamInfo.getValidTime() != null) {
                        SerializerUtils.writeTimeExtent(jsonWriter,"validTime",commandStreamInfo.getValidTime());
                    }
                    if (!Strings.isNullOrEmpty(commandStreamInfo.getDescription())) {
                        jsonWriter.name("description").value(commandStreamInfo.getDescription());
                    }

                    if (commandStreamInfo.getResultEncoding() != null) {
                        jsonWriter.name("resultEncoding");
                        sweJsonBindings.get().writeAbstractEncoding(jsonWriter, commandStreamInfo.getResultEncoding());
                    }

                    if (commandStreamInfo.getResultStructure() != null) {
                        jsonWriter.name("resultSchema");
                        sweJsonBindings.get().writeDataComponent(jsonWriter, commandStreamInfo.getResultStructure(), false, commandStreamInfo.getResultStructure().getName());
                    }

                    if (commandStreamInfo.getRecordEncoding() != null) {
                        jsonWriter.name("recordEncoding");
                        sweJsonBindings.get().writeAbstractEncoding(jsonWriter, commandStreamInfo.getRecordEncoding());
                    }

                    jsonWriter.name("recordSchema");
                    sweJsonBindings.get().writeDataComponent(jsonWriter, commandStreamInfo.getRecordStructure(), false, commandStreamInfo.getRecordStructure().getName());
                    jsonWriter.endObject();
                    jsonWriter.flush();
                    return os.toString();
                } catch (Exception e) {
                    throw new IOException("Error writing SWE Common record structure", e);
                }
            }
        }
    }

    protected static void writeICommandResult(JsonWriter jsonWriter, ICommandResult commandResult) throws IOException {
        writeICommandResult(jsonWriter, commandResult, null);
    }

    protected static void writeICommandResult(JsonWriter jsonWriter, ICommandResult commandResult, ICommandStreamInfo commandStreamInfo) throws IOException {
        jsonWriter.beginObject();

        if (commandResult.getDataStreamIDs() != null) {
            jsonWriter.name("datastreamRefs");
            jsonWriter.beginArray();
            for (var dsId: commandResult.getDataStreamIDs()) {
                jsonWriter.beginObject();
                writeBigId(jsonWriter, "datastream@id", dsId);
                jsonWriter.endObject();
            }
            jsonWriter.endArray();
        }

        if (commandResult.getObservationIDs() != null) {
            jsonWriter.name("observationRefs");
            jsonWriter.beginArray();
            for (var obsId: commandResult.getObservationIDs()) {
                jsonWriter.beginObject();
                writeBigId(jsonWriter, "observation@id", obsId);
                jsonWriter.endObject();
            }
            jsonWriter.endArray();
        }

        if (commandResult.getInlineRecords() != null && commandStreamInfo != null) {
            jsonWriter.name("inlineRecords");
            jsonWriter.beginArray();
            for (var inlineRecord: commandResult.getInlineRecords()) {
                jsonWriter.jsonValue(writeDataBlockToJson(commandStreamInfo.getResultStructure(), commandStreamInfo.getResultEncoding(), inlineRecord));
            }
            jsonWriter.endArray();
        }

        jsonWriter.endObject();
    }

    public static String writeICommandResultJson(ICommandResult commandResult, ICommandStreamInfo csInfo) throws IOException {
        try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
            try (var osw = new OutputStreamWriter(os, StandardCharsets.UTF_8)) {
                try (JsonWriter jsonWriter = new JsonWriter(osw)) {
                    writeICommandResult(jsonWriter, commandResult, csInfo);
                    jsonWriter.flush();
                    return os.toString();
                }
            }
        } catch (Exception e) {
            throw new IOException("Error writing ICommandResult", e);
        }
    }

    public static String writeICommandResultJson(ICommandResult commandResult) throws IOException {
        return writeICommandResultJson(commandResult, null);
    }

    protected static ICommandResult readICommandResult(JsonReader jsonReader, ICommandStreamInfo csInfo) throws IOException {
        List<BigId> dataStreamIds = null;
        List<BigId> obsIds = null;
        List<DataBlock> inlineRecords = null;

        jsonReader.beginObject();
        while (jsonReader.hasNext()) {
            switch (jsonReader.nextName()) {
                case "datastreamRefs":
                    dataStreamIds = new ArrayList<>();
                    jsonReader.beginArray();
                    while(jsonReader.hasNext()) {
                        jsonReader.beginObject();
                        jsonReader.nextName();
                        dataStreamIds.add(readBigId(jsonReader));
                        jsonReader.endObject();
                    }
                    jsonReader.endArray();
                    break;
                case "observationRefs":
                    obsIds = new ArrayList<>();
                    jsonReader.beginArray();
                    while (jsonReader.hasNext()) {
                        jsonReader.beginObject();
                        jsonReader.nextName();
                        obsIds.add(readBigId(jsonReader));
                        jsonReader.endObject();
                    }
                    jsonReader.endArray();
                    break;
                case "inlineRecords":
                    if (csInfo == null) {
                        jsonReader.skipValue();
                        break;
                    }
                    JsonDataParserGson parser = new JsonDataParserGson(jsonReader);
                    inlineRecords = new ArrayList<>();
                    jsonReader.beginArray();
                    while (jsonReader.hasNext()) {
                        parser.setDataComponents(csInfo.getResultStructure());
                        inlineRecords.add(parser.parseNextBlock());
                    }
                    jsonReader.endArray();
                    break;
                default:
                    jsonReader.skipValue();
                    break;
            }
        }
        jsonReader.endObject();

        if (dataStreamIds != null && !dataStreamIds.isEmpty()) {
            return CommandResult.withDatastreams(dataStreamIds);
        } else if (obsIds != null && !obsIds.isEmpty()) {
            return CommandResult.withObservations(obsIds);
        } else if (inlineRecords != null && !inlineRecords.isEmpty()) {
            return CommandResult.withData(inlineRecords);
        }
        return null;
    }

    public static ICommandResult readICommandResultJson(String json,  ICommandStreamInfo csInfo) throws IOException {
        StringReader stringReader = new StringReader(json);
        JsonReader jsonReader = new JsonReader(stringReader);
        return readICommandResult(jsonReader, csInfo);
    }

    public static ICommandResult readICommandResultJson(String json) throws IOException {
        return readICommandResultJson(json, null);
    }

    protected static void writeBigId(JsonWriter jsonWriter, String nodeName, BigId bigId) throws IOException {
        if(nodeName != null) {
            jsonWriter.name(nodeName);
        }
        jsonWriter.beginObject();
        jsonWriter.name("scope").value(bigId.getScope());
        jsonWriter.name("id").value(bigId.getIdAsLong());
        jsonWriter.endObject();
    }

    protected static void writeSystemID(JsonWriter jsonWriter, String nodeName, FeatureId systemId) throws IOException {
        jsonWriter.name(nodeName);
        jsonWriter.beginObject();
        jsonWriter.name("uniqueID").value(systemId.getUniqueID());
        writeBigId(jsonWriter, "internalID", systemId.getInternalID());
        jsonWriter.endObject();
    }

    protected static BigId readBigId(JsonReader jsonReader) throws IOException {
        long id = 0L;
        int scope = 0;
        jsonReader.beginObject();
        while (jsonReader.hasNext()) {
            switch (jsonReader.nextName()) {
                case "scope":
                    scope = jsonReader.nextInt();
                    break;
                case "id":
                    id = jsonReader.nextLong();
                    break;
            }
        }
        jsonReader.endObject();
        return BigId.fromLong(scope, id);
    }

    protected static FeatureId readSystemID(JsonReader jsonReader) throws IOException {
        BigId internalID = null;
        String uniqueID = null;
        jsonReader.beginObject();
        while (jsonReader.hasNext()) {
            switch (jsonReader.nextName()) {
                case "uniqueID":
                    uniqueID = jsonReader.nextString();
                    break;
                case "internalID":
                    internalID = readBigId(jsonReader);
                    break;
            }
        }

        jsonReader.endObject();
        return new FeatureId(internalID, uniqueID);
    }

    public static String writeTimeExtent(TimeExtent timeExtent) throws IOException {

        try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
            try (var osw = new OutputStreamWriter(os, StandardCharsets.UTF_8)) {
                try (JsonWriter jsonWriter = new JsonWriter(osw)) {
                    jsonWriter.beginObject();
                    jsonWriter.setLenient(true);
                    jsonWriter.setSerializeNulls(false);
                    jsonWriter.setIndent("  ");

                    if(timeExtent.beginsNow()) {
                        jsonWriter.name("begin").value("-infinity");
                        jsonWriter.name("end").value(PostgisUtils.writeInstantToString(timeExtent.end(), false));
                    } else if(timeExtent.endsNow()) {
                        jsonWriter.name("begin").value(PostgisUtils.writeInstantToString(timeExtent.begin(), false));
                        jsonWriter.name("end").value("infinity");
                    } else  {
                        jsonWriter.name("begin").value(PostgisUtils.writeInstantToString(timeExtent.begin(), false));
                        jsonWriter.name("end").value(PostgisUtils.writeInstantToString(timeExtent.end(), false));
                    }

                    jsonWriter.endObject();
                    jsonWriter.flush();
                    return os.toString();
                }
            }
        }
    }

    public static void writeTimeExtent(JsonWriter jsonWriter, String nodeName, TimeExtent timeExtent) throws IOException {
        jsonWriter.name(nodeName);
        jsonWriter.beginObject();
        if(timeExtent.beginsNow()) {
            jsonWriter.name("begin").value("-infinity");
            jsonWriter.name("end").value(getValidPGInstant(timeExtent.end()).toString());
        } else if(timeExtent.endsNow()) {
            jsonWriter.name("begin").value(getValidPGInstant(timeExtent.begin()).toString());
            jsonWriter.name("end").value("infinity");
        } else  {
            jsonWriter.name("begin").value(getValidPGInstant(timeExtent.begin()).toString());
            jsonWriter.name("end").value(getValidPGInstant(timeExtent.end()).toString());
        }

        jsonWriter.endObject();

    }

    private static String getTimeExtent(JsonReader jsonReader) throws IOException {
        var timeExtentAsStr = jsonReader.nextString();
        if(timeExtentAsStr.equalsIgnoreCase("infinity") ||
                timeExtentAsStr.equalsIgnoreCase("-infinity")) {
            return "now";
        }
        return timeExtentAsStr;
    }
    public static TimeExtent readTimeExtent(JsonReader jsonReader) throws IOException {
        String begin = null;
        String end = null;

        jsonReader.beginObject();
        while (jsonReader.hasNext()) {
            switch (jsonReader.nextName()) {
                case "begin": {
                    begin = getTimeExtent(jsonReader);
                    break;
                }

                case "end":
                    end = getTimeExtent(jsonReader);
                    break;
            }
        }
        jsonReader.endObject();

        // check special values
        // beginsNow
        if(begin.equalsIgnoreCase("now")) {
            // begins Now
            return TimeExtent.beginNow(getValidPGInstant(Instant.parse(end)));
        } else if(end.equalsIgnoreCase("now")) {
            return TimeExtent.endNow(getValidPGInstant(Instant.parse(begin)));
        } else {
            // if begin > now(), use beginAt()
            Instant beginInstant = Instant.parse(begin);
            if(beginInstant.isAfter(Instant.now())) {
                return TimeExtent.beginAt(beginInstant);
            } else {
                Instant startInstant = Instant.parse(begin);
                Instant endInstant = Instant.parse(end);

                // Postgis has a limit, need to truncate the MAX value
                if(startInstant.equals(MAX_INSTANT)) {
                    startInstant = Instant.MAX;
                } else if(startInstant.equals(MIN_INSTANT)) {
                    startInstant = Instant.MIN;
                }

                if(endInstant.equals(MAX_INSTANT)) {
                    endInstant = Instant.MAX;
                } else if(endInstant.equals(MIN_INSTANT)) {
                    endInstant = Instant.MIN;
                }

                return TimeExtent.period(startInstant, endInstant);
            }
        }
    }

    public static Instant getValidPGInstant(Instant a) {
        if(a.getEpochSecond() > 0) {
            return a.isBefore(MAX_INSTANT) ? a : MAX_INSTANT;
        } else {
            return a.isAfter(MIN_INSTANT) ? a : MIN_INSTANT;
        }
    }
}