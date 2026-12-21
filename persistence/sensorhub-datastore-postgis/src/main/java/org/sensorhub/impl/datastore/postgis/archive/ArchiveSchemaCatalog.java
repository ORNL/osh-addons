package org.sensorhub.impl.datastore.postgis.archive;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.GZIPInputStream;

/**
 * Schema blob deduplication, batch schema reference resolution, and
 * SHA-256-verified {@code .schemas.json.gz} sidecar loading for {@link ArchiveCatalog}.
 */
final class ArchiveSchemaCatalog {
    private static final int SIDECAR_SCHEMA_CACHE_MAX_GENERATIONS = 64;

    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final TieredArchiveConfig resourceConfig;
    private final Set<String> persistedSchemaBlobHashes = ConcurrentHashMap.newKeySet();
    private final Map<UUID, Map<Long, ArchiveCatalog.SchemaReference>> sidecarSchemasCache =
            Collections.synchronizedMap(
                    new LinkedHashMap<>(SIDECAR_SCHEMA_CACHE_MAX_GENERATIONS, 0.75f, true) {
                        @Override
                        protected boolean removeEldestEntry(
                                Map.Entry<UUID, Map<Long, ArchiveCatalog.SchemaReference>> eldest) {
                            return size() > SIDECAR_SCHEMA_CACHE_MAX_GENERATIONS;
                        }
                    });

    ArchiveSchemaCatalog(
            SqlConnectionProvider connections,
            String storeKey,
            int idScope,
            TieredArchiveConfig resourceConfig) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
        this.resourceConfig = resourceConfig;
    }

    boolean isSchemaBlobPersisted(String schemaHash) {
        return persistedSchemaBlobHashes.contains(schemaHash);
    }

    Optional<String> schemaJson(UUID generationId, long dataStreamId) {
        try (Connection connection = connections.open()) {
            return schemaJson(connection, generationId, dataStreamId);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load archived datastream schema", e);
        }
    }

    Optional<String> schemaJson(Connection connection, UUID generationId, long dataStreamId)
            throws SQLException {
        return schemaReference(connection, generationId, dataStreamId)
                .map(ArchiveCatalog.SchemaReference::schemaJson);
    }

    Optional<ArchiveCatalog.SchemaReference> schemaReference(UUID generationId, long dataStreamId) {
        try (Connection connection = connections.open()) {
            return schemaReference(connection, generationId, dataStreamId);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot load archived datastream schema", e);
        }
    }

    Optional<ArchiveCatalog.SchemaReference> schemaReference(Connection connection, UUID generationId, long dataStreamId)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT schema.schema_sha256, COALESCE(schema.schema_json, blob.schema_json)::text " +
                        "FROM oscar_archive_schema schema " +
                        "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256=schema.schema_sha256 " +
                        "JOIN oscar_archive_generation generation ON generation.id=schema.generation_id " +
                        "WHERE schema.generation_id=? AND schema.datastream_id=? " +
                        "AND generation.store_key=? AND generation.id_scope=?")) {
            statement.setObject(1, generationId);
            statement.setLong(2, dataStreamId);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    String hash = result.getString(1);
                    String json = result.getString(2);
                    if (json != null) {
                        return Optional.of(new ArchiveCatalog.SchemaReference(
                                hash != null ? hash : ArchiveCatalogSqlSupport.computeSchemaSha256(json), json));
                    }
                }
            }
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT ss.schema_sha256s[pos], blob.schema_json::text " +
                        "FROM oscar_archive_generation g " +
                        "JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                        "CROSS JOIN LATERAL array_position(ss.datastream_ids, ?::bigint) AS pos " +
                        "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256 = ss.schema_sha256s[pos] " +
                        "WHERE g.id = ? AND g.store_key = ? AND g.id_scope = ? AND pos IS NOT NULL")) {
            statement.setLong(1, dataStreamId);
            statement.setObject(2, generationId);
            statement.setString(3, storeKey);
            statement.setInt(4, idScope);
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    String hash = result.getString(1);
                    String json = result.getString(2);
                    if (json != null) {
                        return Optional.of(new ArchiveCatalog.SchemaReference(
                                hash != null ? hash : ArchiveCatalogSqlSupport.computeSchemaSha256(json), json));
                    }
                }
            }
        }
        return Optional.ofNullable(loadSidecarSchemaMap(connection, generationId).get(dataStreamId));
    }

    /**
     * Batch-resolves {@code (generation_id, datastream_id) -> schema_sha256} and
     * omits {@code schema_json} text transfer for hashes already decoded by the caller.
     * Falls back to immutable {@code generation-<uuid>.schemas.json.gz} sidecars for
     * sparse {@code RAW_TELEMETRY} generations whose zero-signal rows are omitted from
     * {@code oscar_archive_schema}.
     */
    List<ArchiveCatalog.GenerationStreamSchemaRef> loadSchemaReferences(
            Collection<UUID> generationIds, Set<Long> dataStreams, Set<String> alreadyDecodedHashes) {
        if (generationIds == null || generationIds.isEmpty())
            return List.of();
        boolean filterStreams = dataStreams != null && !dataStreams.isEmpty();
        boolean hasKnownHashes = alreadyDecodedHashes != null && !alreadyDecodedHashes.isEmpty();
        String jsonProjection = hasKnownHashes
                ? "CASE WHEN schema.schema_sha256 IS NOT NULL AND schema.schema_sha256 = ANY (?::text[]) " +
                  "THEN NULL ELSE COALESCE(schema.schema_json, blob.schema_json)::text END"
                : "COALESCE(schema.schema_json, blob.schema_json)::text";
        String sql = "SELECT schema.generation_id, schema.datastream_id, schema.schema_sha256, " +
                jsonProjection + " " +
                "FROM oscar_archive_schema schema " +
                "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256=schema.schema_sha256 " +
                "JOIN oscar_archive_generation generation ON generation.id=schema.generation_id " +
                "WHERE schema.generation_id = ANY (?::uuid[]) " +
                (filterStreams ? "AND schema.datastream_id = ANY (?::bigint[]) " : "") +
                "AND generation.store_key=? AND generation.id_scope=?";
        List<ArchiveCatalog.GenerationStreamSchemaRef> refs = new ArrayList<>();
        Map<UUID, Set<Long>> foundByGen = new HashMap<>();
        try (Connection connection = connections.open()) {
            connection.setReadOnly(true);
            java.sql.Array knownHashesArray = hasKnownHashes
                    ? connection.createArrayOf("text", alreadyDecodedHashes.toArray(String[]::new))
                    : null;
            java.sql.Array genArray = connection.createArrayOf(
                    "uuid", generationIds.toArray(UUID[]::new));
            java.sql.Array streamArray = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int param = 1;
                if (knownHashesArray != null)
                    statement.setArray(param++, knownHashesArray);
                statement.setArray(param++, genArray);
                if (streamArray != null)
                    statement.setArray(param++, streamArray);
                statement.setString(param++, storeKey);
                statement.setInt(param, idScope);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        UUID genId = result.getObject(1, UUID.class);
                        long dsId = result.getLong(2);
                        String hash = result.getString(3);
                        String json = result.getString(4);
                        if (hash == null && json != null)
                            hash = ArchiveCatalogSqlSupport.computeSchemaSha256(json);
                        if (hash != null) {
                            refs.add(new ArchiveCatalog.GenerationStreamSchemaRef(genId, dsId, hash, json));
                            foundByGen.computeIfAbsent(genId, ignored -> new HashSet<>()).add(dsId);
                        }
                    }
                }
            } finally {
                if (knownHashesArray != null)
                    knownHashesArray.free();
                if (streamArray != null)
                    streamArray.free();
            }
            // Resolve sparse RAW_TELEMETRY schemas directly from deduplicated oscar_archive_stream_set +
            // oscar_archive_schema_blob in PostgreSQL (zero sidecar disk I/O during normal reads); fall
            // back to SHA-256-verified generation-<uuid>.schemas.json.gz only if any blob is missing.
            List<UUID> sidecarNeeded = new ArrayList<>();
            String streamSetJsonProj = hasKnownHashes
                    ? "CASE WHEN u.schema_sha256 = ANY (?::text[]) THEN NULL ELSE blob.schema_json::text END"
                    : "blob.schema_json::text";
            String streamSetSql = "SELECT g.id, u.ds_id, u.schema_sha256, " + streamSetJsonProj + ", " +
                    "(blob.schema_sha256 IS NOT NULL) " +
                    "FROM oscar_archive_generation g " +
                    "JOIN oscar_archive_stream_set ss ON ss.id = g.telemetry_stream_set_id " +
                    "CROSS JOIN LATERAL unnest(ss.datastream_ids, ss.schema_sha256s) AS u(ds_id, schema_sha256) " +
                    "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256 = u.schema_sha256 " +
                    "WHERE g.id = ANY (?::uuid[]) AND g.store_key=? AND g.id_scope=?" +
                    (filterStreams ? " AND u.ds_id = ANY (?::bigint[])" : "");
            java.sql.Array ssKnownArr = hasKnownHashes
                    ? connection.createArrayOf("text", alreadyDecodedHashes.toArray(String[]::new))
                    : null;
            java.sql.Array ssStreamArr = filterStreams
                    ? connection.createArrayOf("bigint", dataStreams.toArray(Long[]::new))
                    : null;
            try (PreparedStatement ssStmt = connection.prepareStatement(streamSetSql)) {
                int p = 1;
                if (ssKnownArr != null)
                    ssStmt.setArray(p++, ssKnownArr);
                ssStmt.setArray(p++, genArray);
                ssStmt.setString(p++, storeKey);
                ssStmt.setInt(p++, idScope);
                if (ssStreamArr != null)
                    ssStmt.setArray(p, ssStreamArr);
                try (ResultSet rs = ssStmt.executeQuery()) {
                    while (rs.next()) {
                        UUID genId = rs.getObject(1, UUID.class);
                        long dsId = rs.getLong(2);
                        String hash = rs.getString(3);
                        String json = rs.getString(4);
                        boolean blobExists = rs.getBoolean(5);
                        if (foundByGen.getOrDefault(genId, Set.of()).contains(dsId))
                            continue;
                        if (hash != null && (blobExists || (hasKnownHashes && alreadyDecodedHashes.contains(hash)))) {
                            refs.add(new ArchiveCatalog.GenerationStreamSchemaRef(genId, dsId, hash, json));
                            foundByGen.computeIfAbsent(genId, ignored -> new HashSet<>()).add(dsId);
                        } else if (!sidecarNeeded.contains(genId)) {
                            sidecarNeeded.add(genId);
                        }
                    }
                }
            } finally {
                ArchiveCatalogSqlSupport.freeQuietly(ssKnownArr);
                ArchiveCatalogSqlSupport.freeQuietly(ssStreamArr);
                genArray.free();
            }
            if (!sidecarNeeded.isEmpty()) {
                Map<UUID, Map<Long, ArchiveCatalog.SchemaReference>> sidecars = loadSidecarSchemaMaps(connection, sidecarNeeded);
                for (UUID genId : sidecarNeeded) {
                    Map<Long, ArchiveCatalog.SchemaReference> map = sidecars.getOrDefault(genId, Map.of());
                    Set<Long> found = foundByGen.getOrDefault(genId, Set.of());
                    if (filterStreams) {
                        for (Long dsId : dataStreams) {
                            if (found.contains(dsId))
                                continue;
                            ArchiveCatalog.SchemaReference ref = map.get(dsId);
                            if (ref != null) {
                                String json = hasKnownHashes && alreadyDecodedHashes.contains(ref.schemaSha256())
                                        ? null : ref.schemaJson();
                                refs.add(new ArchiveCatalog.GenerationStreamSchemaRef(genId, dsId, ref.schemaSha256(), json));
                            }
                        }
                    } else {
                        for (Map.Entry<Long, ArchiveCatalog.SchemaReference> entry : map.entrySet()) {
                            long dsId = entry.getKey();
                            if (found.contains(dsId))
                                continue;
                            ArchiveCatalog.SchemaReference ref = entry.getValue();
                            String json = hasKnownHashes && alreadyDecodedHashes.contains(ref.schemaSha256())
                                    ? null : ref.schemaJson();
                            refs.add(new ArchiveCatalog.GenerationStreamSchemaRef(genId, dsId, ref.schemaSha256(), json));
                        }
                    }
                }
            }
            return refs;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot batch-load archived datastream schemas", e);
        }
    }

    private Map<Long, ArchiveCatalog.SchemaReference> loadSidecarSchemaMap(Connection connection, UUID generationId)
            throws SQLException {
        if (generationId == null)
            return Map.of();
        Map<Long, ArchiveCatalog.SchemaReference> cached = sidecarSchemasCache.get(generationId);
        if (cached != null)
            return cached;
        return loadSidecarSchemaMaps(connection, List.of(generationId)).getOrDefault(generationId, Map.of());
    }

    private Map<UUID, Map<Long, ArchiveCatalog.SchemaReference>> loadSidecarSchemaMaps(
            Connection connection, Collection<UUID> generationIds) throws SQLException {
        Map<UUID, Map<Long, ArchiveCatalog.SchemaReference>> result = new HashMap<>();
        List<UUID> misses = new ArrayList<>();
        for (UUID genId : generationIds) {
            if (genId == null)
                continue;
            Map<Long, ArchiveCatalog.SchemaReference> cached = sidecarSchemasCache.get(genId);
            if (cached != null) {
                result.put(genId, cached);
            } else {
                misses.add(genId);
            }
        }
        if (misses.isEmpty())
            return result;
        if (resourceConfig == null || resourceConfig.rootDirectory == null || resourceConfig.rootDirectory.isBlank())
            return result;
        Path realRoot;
        try {
            realRoot = Path.of(resourceConfig.rootDirectory).toRealPath();
        } catch (IOException e) {
            return result;
        }
        Map<UUID, String[]> sidecarMetaByGen = new HashMap<>();
        java.sql.Array missArr = connection.createArrayOf("uuid", misses.toArray(UUID[]::new));
        try (PreparedStatement stmt = connection.prepareStatement(
                "SELECT o.generation_id, o.relative_path, o.sha256 " +
                        "FROM oscar_archive_object o " +
                        "JOIN oscar_archive_generation g ON g.id = o.generation_id " +
                        "WHERE o.generation_id = ANY (?::uuid[]) AND o.kind = 'DATASTREAM_SCHEMAS' " +
                        "AND o.state = 'ACTIVE' " +
                        "AND g.store_key = ? AND g.id_scope = ?")) {
            stmt.setArray(1, missArr);
            stmt.setString(2, storeKey);
            stmt.setInt(3, idScope);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    UUID genId = rs.getObject(1, UUID.class);
                    String rel = rs.getString(2);
                    String expectedSha = rs.getString(3);
                    if (genId != null && rel != null && !rel.isBlank()) {
                        sidecarMetaByGen.put(genId, new String[]{rel, expectedSha});
                    }
                }
            }
        } finally {
            ArchiveCatalogSqlSupport.freeQuietly(missArr);
        }
        for (Map.Entry<UUID, String[]> entry : sidecarMetaByGen.entrySet()) {
            UUID genId = entry.getKey();
            String rel = entry.getValue()[0];
            String expectedSha = entry.getValue()[1];
            Path readable = ArchiveCatalogSqlSupport.resolveReadableArchiveFile(realRoot, Path.of(rel));
            if (readable == null) {
                throw new IllegalStateException("Archive schema sidecar is missing or escapes archive root: " + rel);
            }
            Map<Long, ArchiveCatalog.SchemaReference> parsed = readSchemaSnapshotSidecar(readable, expectedSha);
            if (!parsed.isEmpty()) {
                sidecarSchemasCache.put(genId, parsed);
                result.put(genId, parsed);
            }
        }
        return result;
    }

    private static final int MAX_SIDECAR_SCHEMA_BYTES = 64 * 1024 * 1024;

    private static Map<Long, ArchiveCatalog.SchemaReference> readSchemaSnapshotSidecar(Path sidecarPath, String expectedSha256) {
        try {
            byte[] compressed;
            java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
            try (var rawIn = Files.newInputStream(sidecarPath);
                 var out = new java.io.ByteArrayOutputStream()) {
                byte[] buf = new byte[ArchiveExporter.SHA256_READ_BUFFER_BYTES];
                int read;
                int total = 0;
                while ((read = rawIn.read(buf)) >= 0) {
                    total += read;
                    if (total > MAX_SIDECAR_SCHEMA_BYTES) {
                        throw new IllegalStateException("Archive schema sidecar exceeds maximum allowed size: " + sidecarPath);
                    }
                    digest.update(buf, 0, read);
                    out.write(buf, 0, read);
                }
                compressed = out.toByteArray();
            }
            if (expectedSha256 != null && !expectedSha256.isBlank()) {
                String actualSha = java.util.HexFormat.of().formatHex(digest.digest());
                if (!expectedSha256.equalsIgnoreCase(actualSha)) {
                    throw new IllegalStateException("Archive schema sidecar checksum mismatch for " + sidecarPath +
                            ": expected " + expectedSha256 + " but found " + actualSha);
                }
            }
            try (var gzIn = new GZIPInputStream(new java.io.ByteArrayInputStream(compressed),
                         ArchiveExporter.SHA256_READ_BUFFER_BYTES);
                 var reader = new InputStreamReader(gzIn, StandardCharsets.UTF_8)) {
                JsonElement rootElem = JsonParser.parseReader(reader);
                if (rootElem == null || !rootElem.isJsonObject())
                    return Map.of();
                JsonArray arr = rootElem.getAsJsonObject().getAsJsonArray("schemas");
                if (arr == null || arr.isEmpty())
                    return Map.of();
                Map<Long, ArchiveCatalog.SchemaReference> map = new HashMap<>(arr.size() * 2);
                for (JsonElement elem : arr) {
                    if (!elem.isJsonObject())
                        continue;
                    JsonObject obj = elem.getAsJsonObject();
                    JsonElement dsElem = obj.get("dataStreamId");
                    JsonElement jsonElem = obj.get("json");
                    if (dsElem == null || !dsElem.isJsonPrimitive() || jsonElem == null || !jsonElem.isJsonPrimitive())
                        continue;
                    long dsId = dsElem.getAsLong();
                    String json = jsonElem.getAsString();
                    if (json != null && !json.isBlank()) {
                        map.put(dsId, new ArchiveCatalog.SchemaReference(ArchiveCatalogSqlSupport.computeSchemaSha256(json), json));
                    }
                }
                return Map.copyOf(map);
            }
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read archive schema sidecar: " + sidecarPath, e);
        }
    }

    void recordPersistedSchemaBlobHashes(Collection<String> hashes) {
        if (hashes == null || hashes.isEmpty() || persistedSchemaBlobHashes.size() >= 4096)
            return;
        for (String hash : hashes) {
            if (hash != null && persistedSchemaBlobHashes.size() < 4096)
                persistedSchemaBlobHashes.add(hash);
        }
    }

    /**
     * Inserts any uncached schema blobs in ascending {@code schemaSha256} order
     * before the caller locks {@code oscar_obs_overlay} rows, preserving the
     * global lock order required by concurrent legacy-schema migration.
     */
    void ensureSchemaBlobsPersisted(Connection connection,
                                           Map<String, String> schemaJsonByHash) throws SQLException {
        if (schemaJsonByHash == null || schemaJsonByHash.isEmpty())
            return;
        List<Map.Entry<String, String>> pending = schemaJsonByHash.entrySet().stream()
                .filter(entry -> entry.getKey() != null && entry.getValue() != null &&
                        !persistedSchemaBlobHashes.contains(entry.getKey()))
                .sorted(Map.Entry.comparingByKey())
                .toList();
        if (pending.isEmpty())
            return;
        try (PreparedStatement blob = connection.prepareStatement(
                "INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) VALUES (?, ?::jsonb) " +
                        "ON CONFLICT (schema_sha256) DO NOTHING")) {
            for (Map.Entry<String, String> entry : pending) {
                blob.setString(1, entry.getKey());
                blob.setString(2, entry.getValue());
                blob.addBatch();
            }
            blob.executeBatch();
        }
    }
}
