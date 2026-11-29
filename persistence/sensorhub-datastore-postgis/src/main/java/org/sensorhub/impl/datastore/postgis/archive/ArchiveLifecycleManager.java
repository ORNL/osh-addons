package org.sensorhub.impl.datastore.postgis.archive;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Verifies PostgreSQL/Parquet parity for {@code PARQUET_PRIMARY} archive
 * generations before whole-partition retirement in
 * {@link ImmutableObservationStageManager}.
 */
public final class ArchiveLifecycleManager {
    private static final int VERIFY_BATCH = 5_000;

    private final SqlConnectionProvider postgres;
    private final ArchiveCatalog catalog;
    private final TieredArchiveConfig config;
    private final String observationTable;
    private final Path root;

    public ArchiveLifecycleManager(SqlConnectionProvider postgres, ArchiveCatalog catalog, TieredArchiveConfig config,
                                   String observationTable) {
        this.postgres = postgres;
        this.catalog = catalog;
        this.config = config;
        this.observationTable = safeIdentifier(observationTable);
        this.root = Path.of(config.rootDirectory).toAbsolutePath().normalize();
    }

    public void maintain() {
        int verifyLimit = Math.max(16,
                Math.max(config.maximumVerificationsPerCycle, config.maximumStagePartitionsPerCycle));
        for (ArchiveGeneration generation : catalog.unverifiedGenerations(verifyLimit))
            verifyHotColdParity(generation);
    }

    public boolean verifyHotColdParity(ArchiveGeneration generation) {
        long actualRows = 0;
        try {
            Path parquet = verifiedArchiveObject(generation.objectPath(), generation.sha256());

            MessageDigest archiveDigest = MessageDigest.getInstance("SHA-256");
            MessageDigest hotDigest = MessageDigest.getInstance("SHA-256");
            byte[] fieldLengthBuffer = new byte[4];
            try (DuckDbResourcePolicy.Session duckSession = DuckDbResourcePolicy.open(config, "parity-verify")) {
                Path localParquet = ArchiveExporter.stageIfNeeded(
                        parquet, duckSession.operationDirectory(), "parity-verify.parquet");
                try (Connection pgConnection = postgres.open()) {
                    List<String> attachedChildren = ArchiveCatalog.attachedStageChildTablesOverlapping(
                            pgConnection, catalog.storeKey(), catalog.idScope(),
                            generation.start(), generation.end());
                    String fromClause = !attachedChildren.isEmpty()
                            ? ArchiveCatalog.stageChildrenFromClause(
                                    attachedChildren, "id, datastreamid, foiid, phenomenontime, resulttime, result")
                            : observationTable + " o";
                    String pgSql = "SELECT o.id, o.datastreamid, o.foiid, o.phenomenontime, o.resulttime, o.result::text FROM " +
                            fromClause + " WHERE o.id = ANY (?) ORDER BY o.id";
                    try (PreparedStatement pgStatement = pgConnection.prepareStatement(pgSql);
                         PreparedStatement archived = duckSession.connection().prepareStatement(
                                 "SELECT id_value, datastream_id, foi_id, phenomenon_time, result_time, result_json " +
                                         "FROM read_parquet('" + sqlLiteral(localParquet.toString()) + "') ORDER BY id_value");
                         ResultSet rows = archived.executeQuery()) {
                        List<RowFingerprint> batch = new ArrayList<>(VERIFY_BATCH);
                        while (rows.next()) {
                            batch.add(fromResult(rows));
                            actualRows++;
                            if (batch.size() == VERIFY_BATCH) {
                                compareBatch(pgConnection, pgStatement, batch, archiveDigest, hotDigest, fieldLengthBuffer);
                                batch.clear();
                            }
                        }
                        if (!batch.isEmpty())
                            compareBatch(pgConnection, pgStatement, batch, archiveDigest, hotDigest, fieldLengthBuffer);
                    }
                }
            }
            boolean success = actualRows == generation.rowCount() &&
                    MessageDigest.isEqual(archiveDigest.digest(), hotDigest.digest());
            catalog.recordVerification(generation.id(), "HOT_COLD_PARITY", success,
                    generation.rowCount(), actualRows, success ? "Exact IDs and canonical row digests match" : "Row digest mismatch");
            return success;
        } catch (Exception e) {
            catalog.recordVerification(generation.id(), "HOT_COLD_PARITY", false,
                    generation.rowCount(), actualRows, String.valueOf(e.getMessage()));
            return false;
        }
    }

    private void compareBatch(Connection pgConnection, PreparedStatement pgStatement,
                              List<RowFingerprint> archivedRows, MessageDigest archiveDigest,
                              MessageDigest hotDigest, byte[] fieldLengthBuffer) throws Exception {
        Long[] ids = new Long[archivedRows.size()];
        for (int i = 0; i < archivedRows.size(); i++)
            ids[i] = archivedRows.get(i).id();
        Map<Long, RowFingerprint> hotById = new HashMap<>(archivedRows.size() * 2);
        java.sql.Array idArray = pgConnection.createArrayOf("bigint", ids);
        try {
            pgStatement.setArray(1, idArray);
            try (ResultSet result = pgStatement.executeQuery()) {
                while (result.next()) {
                    RowFingerprint row = fromResult(result);
                    hotById.put(row.id(), row);
                }
            }
        } finally {
            try {
                idArray.free();
            } catch (Exception ignored) {
            }
        }
        for (RowFingerprint archived : archivedRows) {
            update(archiveDigest, archived, fieldLengthBuffer);
            RowFingerprint hot = hotById.get(archived.id());
            if (hot == null)
                throw new IllegalStateException("Hot row missing before parity receipt: " + archived.id());
            update(hotDigest, hot, fieldLengthBuffer);
        }
    }

    private Path verifiedArchiveObject(Path relative, String expectedSha256) throws Exception {
        Path object = resolveArchiveObject(root, relative);
        BasicFileAttributes before = readRegularFileAttributes(object);
        String actualSha256 = ArchiveExporter.sha256(object);
        BasicFileAttributes after = readRegularFileAttributes(object);
        if (!expectedSha256.equals(actualSha256) || !sameObject(before, after))
            throw new IllegalStateException("Verified archive object is missing or changed: " + object);
        return object;
    }

    static Path resolveArchiveObject(Path configuredRoot, Path relative) {
        if (relative.isAbsolute())
            throw new IllegalStateException("Archive object path must be relative");
        Path root = configuredRoot.toAbsolutePath().normalize();
        Path object = root.resolve(relative).normalize();
        if (!object.startsWith(root))
            throw new IllegalStateException("Archive object escapes archive root");
        try {
            Path realRoot = root.toRealPath();
            Path current = root;
            for (Path component : root.relativize(object)) {
                current = current.resolve(component);
                if (Files.isSymbolicLink(current))
                    throw new IllegalStateException("Archive object path contains a symbolic link: " + current);
            }
            Path realObject = object.toRealPath();
            if (!realObject.startsWith(realRoot))
                throw new IllegalStateException("Archive object resolves outside configured root");
            readRegularFileAttributes(realObject);
            return realObject;
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot resolve archive object " + object, e);
        }
    }

    private static BasicFileAttributes readRegularFileAttributes(Path object) throws Exception {
        BasicFileAttributes attributes = Files.readAttributes(
                object, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isRegularFile())
            throw new IllegalStateException("Cataloged archive object is not a regular file: " + object);
        return attributes;
    }

    private static boolean sameObject(BasicFileAttributes first, BasicFileAttributes second) {
        return first.size() == second.size() &&
                first.lastModifiedTime().equals(second.lastModifiedTime()) &&
                Objects.equals(first.fileKey(), second.fileKey());
    }

    private static RowFingerprint fromResult(ResultSet result) throws Exception {
        Long foi = result.getObject(3, Long.class);
        Instant phenomenon = UtcJdbcTime.getInstant(result, 4);
        Instant resultTime = UtcJdbcTime.getInstant(result, 5);
        return new RowFingerprint(result.getLong(1), result.getLong(2), foi,
                phenomenon, resultTime, result.getString(6));
    }

    private static void update(MessageDigest digest, RowFingerprint row, byte[] lenBuf) {
        field(digest, Long.toString(row.id()), lenBuf);
        field(digest, Long.toString(row.dataStreamId()), lenBuf);
        field(digest, row.foiId() == null ? null : Long.toString(row.foiId()), lenBuf);
        field(digest, row.phenomenonTime() == null ? null : row.phenomenonTime().toString(), lenBuf);
        field(digest, row.resultTime() == null ? null : row.resultTime().toString(), lenBuf);
        field(digest, row.resultJson(), lenBuf);
    }

    private static void field(MessageDigest digest, String value, byte[] lenBuf) {
        if (value == null) {
            lenBuf[0] = (byte) 0xFF;
            lenBuf[1] = (byte) 0xFF;
            lenBuf[2] = (byte) 0xFF;
            lenBuf[3] = (byte) 0xFF;
            digest.update(lenBuf, 0, 4);
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        int len = bytes.length;
        lenBuf[0] = (byte) (len >>> 24);
        lenBuf[1] = (byte) (len >>> 16);
        lenBuf[2] = (byte) (len >>> 8);
        lenBuf[3] = (byte) len;
        digest.update(lenBuf, 0, 4);
        digest.update(bytes);
    }

    private static String safeIdentifier(String identifier) {
        if (identifier == null || !identifier.matches("[A-Za-z_][A-Za-z0-9_]*"))
            throw new IllegalArgumentException("Unsafe SQL identifier: " + identifier);
        return identifier;
    }

    private static String sqlLiteral(String value) {
        return value.replace("'", "''");
    }

    private record RowFingerprint(long id, long dataStreamId, Long foiId, Instant phenomenonTime,
                                  Instant resultTime, String resultJson) {}
}
