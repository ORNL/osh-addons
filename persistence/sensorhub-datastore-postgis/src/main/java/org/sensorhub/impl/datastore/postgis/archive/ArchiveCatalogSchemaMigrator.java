package org.sensorhub.impl.datastore.postgis.archive;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DDL migration, autovacuum reloption tuning, and bloat-gated table maintenance
 * for {@link ArchiveCatalog}.
 */
final class ArchiveCatalogSchemaMigrator {
    private static final Logger LOG = LoggerFactory.getLogger(ArchiveCatalogSchemaMigrator.class);
    private static final int PREVIOUS_SCHEMA_VERSION = 4;
    private static final String PREVIOUS_SCHEMA_CHECKSUM =
            "sha256:7aa2b6dd22cbed4499eb9fb16966323bbf90d14bff4d35e03a1670868fb2f8e8";
    private static final long MIGRATION_LOCK = 0x4f5343415253544fL;

    private final SqlConnectionProvider connections;
    private final String storeKey;
    private final int idScope;
    private final TieredArchiveConfig resourceConfig;
    private final Runnable onMigrationCommitted;

    ArchiveCatalogSchemaMigrator(
            SqlConnectionProvider connections,
            String storeKey,
            int idScope,
            TieredArchiveConfig resourceConfig,
            Runnable onMigrationCommitted) {
        this.connections = connections;
        this.storeKey = storeKey;
        this.idScope = idScope;
        this.resourceConfig = resourceConfig;
        this.onMigrationCommitted = onMigrationCommitted;
    }

    void migrate() {
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            int migratedSchemaRows = 0;
            connection.setAutoCommit(false);
            try (Statement statement = connection.createStatement()) {
                statement.execute("SELECT pg_advisory_xact_lock(" + MIGRATION_LOCK + ")");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_storage_schema_version (" +
                        "version integer PRIMARY KEY, checksum text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())");
                int recordedMaxVersion = 0;
                try (ResultSet result = statement.executeQuery(
                        "SELECT max(version) FROM oscar_storage_schema_version")) {
                    if (result.next()) {
                        int newest = result.getInt(1);
                        if (!result.wasNull()) {
                            if (newest > ArchiveCatalog.SCHEMA_VERSION)
                                throw new IllegalStateException(
                                        "Storage schema version " + newest +
                                                " is newer than supported version " + ArchiveCatalog.SCHEMA_VERSION);
                            recordedMaxVersion = newest;
                        }
                    }
                }
                boolean upgradingToV5 = recordedMaxVersion < ArchiveCatalog.SCHEMA_VERSION;
                requireRecordedSchemaChecksum(connection, PREVIOUS_SCHEMA_VERSION,
                        PREVIOUS_SCHEMA_CHECKSUM);
                requireRecordedSchemaChecksum(connection, ArchiveCatalog.SCHEMA_VERSION, ArchiveCatalog.SCHEMA_CHECKSUM);
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_job (" +
                        "id uuid PRIMARY KEY, store_key text NOT NULL, id_scope integer NOT NULL, " +
                        "profile text NOT NULL, window_start timestamptz NOT NULL, " +
                        "window_end timestamptz NOT NULL, revision integer NOT NULL DEFAULT 1, state text NOT NULL, attempt integer NOT NULL DEFAULT 1, " +
                        "error text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now())");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_generation (" +
                        "id uuid PRIMARY KEY, job_id uuid NOT NULL REFERENCES oscar_archive_job(id), " +
                        "store_key text NOT NULL, id_scope integer NOT NULL, profile text NOT NULL, " +
                        "window_start timestamptz NOT NULL, window_end timestamptz NOT NULL, state text NOT NULL, " +
                        "object_path text NOT NULL, manifest_path text NOT NULL, sha256 text NOT NULL, row_count bigint NOT NULL, " +
                        "min_id bigint NOT NULL, max_id bigint NOT NULL, parity_verified boolean NOT NULL DEFAULT false, " +
                        "activated_at timestamptz NOT NULL DEFAULT now(), sealed_at timestamptz, " +
                        "max_result_time timestamptz, min_result_time timestamptz)");
                statement.execute("ALTER TABLE oscar_archive_job ADD COLUMN IF NOT EXISTS revision integer NOT NULL DEFAULT 1");
                statement.execute("ALTER TABLE oscar_archive_job ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                statement.execute("ALTER TABLE oscar_archive_job ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_archive_job ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_archive_job ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_stream_set (" +
                        "id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, " +
                        "stream_set_sha256 text NOT NULL UNIQUE, " +
                        "datastream_ids bigint[] NOT NULL, " +
                        "schema_sha256s text[] NOT NULL, " +
                        "CHECK (cardinality(datastream_ids) > 0 AND cardinality(datastream_ids) = cardinality(schema_sha256s)))");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS max_result_time timestamptz");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS min_result_time timestamptz");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS summary_backfill_flags smallint NOT NULL DEFAULT 0");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS telemetry_stream_set_id integer REFERENCES oscar_archive_stream_set(id)");
                statement.execute("ALTER TABLE oscar_archive_generation ADD COLUMN IF NOT EXISTS telemetry_summary_complete boolean NOT NULL DEFAULT false");
                // ModuleRegistry.loadAllModules enforces a 60-second datastore startup timeout.
                // On real multi-day/multi-year deployments (> 64 generations), defer multi-million-row
                // oscar_archive_schema backfills to bounded newest-first committed batches on
                // OscarTieredObsStore's background backfill thread so upgrades never timeout or crash-loop.
                int inlineLimit = inlineMigrationMaxGenerations;
                boolean tinyArchiveForInlineBackfill;
                try (PreparedStatement genCountProbe = connection.prepareStatement(
                        "SELECT count(*) <= ? FROM (SELECT 1 FROM oscar_archive_generation LIMIT ?) t")) {
                    genCountProbe.setInt(1, inlineLimit);
                    genCountProbe.setInt(2, inlineLimit + 1);
                    try (ResultSet rs = genCountProbe.executeQuery()) {
                        rs.next();
                        tinyArchiveForInlineBackfill = rs.getBoolean(1);
                    }
                }
                if (upgradingToV5 || tinyArchiveForInlineBackfill) {
                    statement.execute("UPDATE oscar_archive_generation SET min_result_time = LEAST(window_start, max_result_time) " +
                            "WHERE min_result_time IS NULL AND max_result_time IS NOT NULL");
                }
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_archive_generation ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_archive_generation ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_archive_job DROP CONSTRAINT IF EXISTS oscar_archive_job_profile_window_start_window_end_key");
                    statement.execute("ALTER TABLE oscar_archive_job DROP CONSTRAINT IF EXISTS oscar_archive_job_profile_window_start_window_end_revision_key");
                    statement.execute("ALTER TABLE oscar_archive_generation DROP CONSTRAINT IF EXISTS oscar_archive_generation_profile_window_start_window_end_key");
                    statement.execute("DROP INDEX IF EXISTS oscar_archive_job_window_revision_idx");
                }
                statement.execute("CREATE UNIQUE INDEX IF NOT EXISTS oscar_archive_job_window_revision_idx ON oscar_archive_job " +
                        "(store_key, id_scope, profile, window_start, window_end, revision)");
                if (upgradingToV5) {
                    statement.execute("DROP INDEX IF EXISTS oscar_archive_generation_time_idx");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_time_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, profile, window_start, window_end) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_window_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, window_start, window_end) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_window_end_desc_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, window_end DESC, id) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_result_time_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, max_result_time) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_generation_min_result_time_idx ON oscar_archive_generation " +
                        "(store_key, id_scope, min_result_time) WHERE state IN ('ACTIVE','SEALED')");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_stream_catalog (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, datastream_id bigint NOT NULL, " +
                        "min_window_start timestamptz, max_window_end timestamptz, " +
                        "has_telemetry_profile boolean NOT NULL DEFAULT false, " +
                        "PRIMARY KEY (store_key, id_scope, datastream_id))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_object (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "relative_path text NOT NULL, kind text NOT NULL, sha256 text NOT NULL, bytes bigint NOT NULL, " +
                        "state text NOT NULL DEFAULT 'ACTIVE', PRIMARY KEY(generation_id, relative_path))");
                // An immutable object may belong to exactly one generation.
                // This also prevents a future catalog bug from making one
                // generation's purge delete another generation's object.
                statement.execute("CREATE UNIQUE INDEX IF NOT EXISTS oscar_archive_object_relative_path_idx " +
                        "ON oscar_archive_object(relative_path)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_id_block (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "min_id bigint NOT NULL, max_id bigint NOT NULL, PRIMARY KEY(generation_id, min_id))");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_id_lookup_idx ON oscar_archive_id_block (min_id, max_id)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_schema_blob (" +
                        "schema_sha256 text PRIMARY KEY, schema_json jsonb NOT NULL)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_schema (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "datastream_id bigint NOT NULL, schema_json jsonb, " +
                        "schema_sha256 text REFERENCES oscar_archive_schema_blob(schema_sha256), " +
                        "PRIMARY KEY(generation_id, datastream_id))");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS " +
                        "schema_sha256 text REFERENCES oscar_archive_schema_blob(schema_sha256)");
                if (upgradingToV5 || isColumnNotNull(connection, "oscar_archive_schema", "schema_json")) {
                    statement.execute("ALTER TABLE oscar_archive_schema ALTER COLUMN schema_json DROP NOT NULL");
                }
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS summary_populated boolean NOT NULL DEFAULT false");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS summary_version smallint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS row_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS non_alarm_occupancy_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_true_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_true_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS any_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS unadjudicated_gamma_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS adjudicated_gamma_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_high_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS gamma_low_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS neutron_high_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS extended_occupancy_fault_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS tamper_true_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS rs350_gamma_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS rs350_neutron_alarm_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS alarm_category_gamma_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS alarm_category_neutron_count bigint");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS ocr_bloom bytea");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS ocr_min_norm text");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS ocr_max_norm text");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS min_lat double precision");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS max_lat double precision");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS min_lon double precision");
                statement.execute("ALTER TABLE oscar_archive_schema ADD COLUMN IF NOT EXISTS max_lon double precision");
                if (tinyArchiveForInlineBackfill) {
                    statement.execute("UPDATE oscar_archive_schema SET " +
                            "unadjudicated_gamma_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "unadjudicated_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "unadjudicated_gamma_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(unadjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(adjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0 THEN COALESCE(unadjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "adjudicated_gamma_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "adjudicated_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END, " +
                            "adjudicated_gamma_neutron_alarm_count = CASE " +
                            "  WHEN COALESCE(any_alarm_count, 0) = 0 OR COALESCE(adjudicated_alarm_count, 0) = 0 THEN 0 " +
                            "  WHEN COALESCE(unadjudicated_alarm_count, 0) = 0 THEN COALESCE(gamma_neutron_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0 THEN COALESCE(adjudicated_alarm_count, 0) " +
                            "  WHEN COALESCE(gamma_neutron_alarm_count, 0) = 0 THEN 0 " +
                            "  ELSE NULL END " +
                            "WHERE summary_populated AND COALESCE(summary_version, 0) < 2 AND (" +
                            "  COALESCE(any_alarm_count, 0) = 0 OR " +
                            "  COALESCE(unadjudicated_alarm_count, 0) = 0 OR " +
                            "  COALESCE(adjudicated_alarm_count, 0) = 0 OR " +
                            "  (COALESCE(neutron_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0) OR " +
                            "  (COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(gamma_neutron_alarm_count, 0) = 0) OR " +
                            "  (COALESCE(gamma_alarm_count, 0) = 0 AND COALESCE(neutron_alarm_count, 0) = 0)" +
                            ") AND (" +
                            "  unadjudicated_gamma_alarm_count IS NULL OR " +
                            "  unadjudicated_neutron_alarm_count IS NULL OR " +
                            "  unadjudicated_gamma_neutron_alarm_count IS NULL" +
                            ")");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_archive_schema_datastream_idx " +
                        "ON oscar_archive_schema (datastream_id, generation_id)");
                statement.execute("CREATE OR REPLACE FUNCTION oscar_reset_gen_backfill_flags_fn() RETURNS trigger AS $$ " +
                        "BEGIN " +
                        "  UPDATE oscar_archive_generation SET summary_backfill_flags = 0 " +
                        "  WHERE id = NEW.generation_id AND summary_backfill_flags <> 0; " +
                        "  RETURN NEW; " +
                        "END; $$ LANGUAGE plpgsql");
                statement.execute("DO $$ BEGIN IF NOT EXISTS (" +
                        "SELECT 1 FROM pg_trigger WHERE tgrelid = 'oscar_archive_schema'::regclass " +
                        "AND tgname = 'oscar_archive_schema_backfill_reset_trg') THEN " +
                        "CREATE TRIGGER oscar_archive_schema_backfill_reset_trg " +
                        "AFTER UPDATE OF summary_version, summary_populated ON oscar_archive_schema " +
                        "FOR EACH ROW WHEN (COALESCE(NEW.summary_version, 0) < 2 " +
                        "AND (NEW.summary_version IS DISTINCT FROM OLD.summary_version " +
                        "OR (OLD.summary_populated AND NOT NEW.summary_populated))) " +
                        "EXECUTE FUNCTION oscar_reset_gen_backfill_flags_fn(); " +
                        "END IF; END $$");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_obs_latest (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, datastream_id bigint NOT NULL, " +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "observation_id bigint NOT NULL, foi_id bigint, " +
                        "phenomenon_time timestamptz, result_time timestamptz, " +
                        "result_json jsonb NOT NULL, schema_json jsonb, " +
                        "schema_sha256 text REFERENCES oscar_archive_schema_blob(schema_sha256), profile text NOT NULL, " +
                        "latest_lat double precision, latest_lon double precision, latest_alt double precision, " +
                        "updated_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(store_key, id_scope, datastream_id))");
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS schema_sha256 text " +
                        "REFERENCES oscar_archive_schema_blob(schema_sha256)");
                if (isColumnNotNull(connection, "oscar_obs_latest", "schema_json")) {
                    statement.execute("ALTER TABLE oscar_obs_latest ALTER COLUMN schema_json DROP NOT NULL");
                }
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS latest_lat double precision");
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS latest_lon double precision");
                statement.execute("ALTER TABLE oscar_obs_latest ADD COLUMN IF NOT EXISTS latest_alt double precision");
                if (tinyArchiveForInlineBackfill) {
                    statement.execute("INSERT INTO oscar_archive_schema_blob(schema_sha256, schema_json) " +
                            "SELECT DISTINCT encode(sha256(convert_to(schema_json::text, 'UTF8')), 'hex'), schema_json " +
                            "FROM oscar_archive_schema WHERE schema_json IS NOT NULL " +
                            "ON CONFLICT (schema_sha256) DO NOTHING");
                    migratedSchemaRows = statement.executeUpdate("UPDATE oscar_archive_schema " +
                            "SET schema_sha256=encode(sha256(convert_to(schema_json::text, 'UTF8')), 'hex'), " +
                            "schema_json=NULL WHERE schema_json IS NOT NULL");
                    // Schema-driven zero-fill for newly added extended fault / RS-350 alarmCategoryCode
                    // summary columns so datastreams whose SWE schema cannot emit those fields become
                    // immediately summary-ready without scanning Parquet files.
                    statement.execute("UPDATE oscar_archive_schema " +
                            "SET neutron_high_fault_count = 0 " +
                            "WHERE summary_populated AND COALESCE(summary_version, 0) < 2 AND neutron_high_fault_count IS NULL AND (" +
                            "  COALESCE(row_count, 0) = 0 OR schema_sha256 IN (" +
                            "    SELECT schema_sha256 FROM oscar_archive_schema_blob " +
                            "    WHERE position('alarmState' in schema_json::text) = 0 " +
                            "       OR ((position('Fault - Gamma High' in schema_json::text) > 0 " +
                            "            OR position('Fault - Extended Occupancy' in schema_json::text) > 0) " +
                            "           AND position('Fault - Neutron High' in schema_json::text) = 0)" +
                            "  )" +
                            ")");
                    statement.execute("UPDATE oscar_archive_schema " +
                            "SET alarm_category_gamma_count = COALESCE(alarm_category_gamma_count, 0), " +
                            "    alarm_category_neutron_count = COALESCE(alarm_category_neutron_count, 0) " +
                            "WHERE summary_populated AND COALESCE(summary_version, 0) < 2 " +
                            "  AND (alarm_category_gamma_count IS NULL OR alarm_category_neutron_count IS NULL) " +
                            "  AND (" +
                            "    COALESCE(row_count, 0) = 0 OR schema_sha256 IN (" +
                            "      SELECT schema_sha256 FROM oscar_archive_schema_blob " +
                            "      WHERE position('alarmCategoryCode' in schema_json::text) = 0" +
                            "    )" +
                            "  )");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_event_locator (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, public_id text NOT NULL, " +
                        "observation_id bigint NOT NULL, generation_id uuid REFERENCES oscar_archive_generation(id), " +
                        "state text NOT NULL DEFAULT 'ACTIVE', updated_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(store_key, id_scope, public_id))");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_event_locator ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_event_locator ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_event_locator ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_event_locator ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='oscar_event_locator'::regclass " +
                            "AND conname='oscar_event_locator_pkey' AND pg_get_constraintdef(oid) NOT LIKE '%store_key%') THEN " +
                            "ALTER TABLE oscar_event_locator DROP CONSTRAINT oscar_event_locator_pkey; " +
                            "ALTER TABLE oscar_event_locator ADD CONSTRAINT oscar_event_locator_pkey " +
                            "PRIMARY KEY(store_key, id_scope, public_id); END IF; END $$");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_obs_overlay (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, observation_id bigint NOT NULL, generation_id uuid NOT NULL " +
                        "REFERENCES oscar_archive_generation(id), datastream_id bigint NOT NULL, foi_id bigint, " +
                        "phenomenon_time timestamptz, result_time timestamptz, result_json jsonb NOT NULL, " +
                        "schema_json jsonb NOT NULL, " +
                        "updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(store_key, id_scope, observation_id))");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS generation_id uuid " +
                        "REFERENCES oscar_archive_generation(id)");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS schema_json jsonb");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS schema_sha256 text " +
                        "REFERENCES oscar_archive_schema_blob(schema_sha256)");
                if (upgradingToV5 || isColumnNotNull(connection, "oscar_obs_overlay", "schema_json")) {
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN schema_json DROP NOT NULL");
                }
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_summary_mask integer");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_datastream_id bigint");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_foi_id bigint");
                statement.execute("ALTER TABLE oscar_obs_overlay ADD COLUMN IF NOT EXISTS base_generation_sha256 text");
                // Once the validated constraint is installed, invalid schema-less
                // rows cannot be inserted. Avoid a history-sized repair scan on
                // every restart for a site with years of adjudication overlays.
                boolean needsOverlaySchemaRepair;
                try (ResultSet constraint = statement.executeQuery(
                        "SELECT EXISTS (SELECT 1 FROM pg_constraint " +
                        "WHERE conrelid='oscar_obs_overlay'::regclass " +
                        "AND conname='oscar_obs_overlay_schema_present_chk' AND convalidated)")) {
                    constraint.next();
                    needsOverlaySchemaRepair = !constraint.getBoolean(1);
                }
                if (needsOverlaySchemaRepair) {
                    statement.execute("UPDATE oscar_obs_overlay overlay_row " +
                            "SET schema_json=COALESCE(schema_row.schema_json, blob.schema_json) " +
                            "FROM oscar_archive_schema schema_row " +
                            "LEFT JOIN oscar_archive_schema_blob blob ON blob.schema_sha256=schema_row.schema_sha256 " +
                            "WHERE overlay_row.schema_json IS NULL AND overlay_row.schema_sha256 IS NULL " +
                            "AND overlay_row.generation_id=schema_row.generation_id " +
                            "AND overlay_row.datastream_id=schema_row.datastream_id");
                }
                // A pre-v4 overlay has no exact generation owner. Coarse ID
                // ranges are not ownership, so retain it for an operator-led
                // migration without allowing it to become query-visible.
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_obs_overlay_legacy_unowned (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, observation_id bigint NOT NULL, " +
                        "datastream_id bigint NOT NULL, foi_id bigint, phenomenon_time timestamptz, " +
                        "result_time timestamptz, result_json jsonb NOT NULL, schema_json jsonb, updated_at timestamptz, " +
                        "quarantined_at timestamptz NOT NULL DEFAULT now())");
                statement.execute("ALTER TABLE oscar_obs_overlay_legacy_unowned " +
                        "ADD COLUMN IF NOT EXISTS schema_json jsonb");
                if (needsOverlaySchemaRepair) {
                    statement.execute("INSERT INTO oscar_obs_overlay_legacy_unowned(" +
                            "store_key,id_scope,observation_id,datastream_id,foi_id,phenomenon_time,result_time,result_json,schema_json,updated_at) " +
                            "SELECT store_key,id_scope,observation_id,datastream_id,foi_id,phenomenon_time,result_time,result_json,schema_json,updated_at " +
                            "FROM oscar_obs_overlay WHERE generation_id IS NULL OR (schema_json IS NULL AND schema_sha256 IS NULL)");
                    statement.execute("DELETE FROM oscar_obs_overlay WHERE generation_id IS NULL OR (schema_json IS NULL AND schema_sha256 IS NULL)");
                    statement.execute("ALTER TABLE oscar_obs_overlay ALTER COLUMN generation_id SET NOT NULL");
                    statement.execute("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint " +
                            "WHERE conrelid='oscar_obs_overlay'::regclass AND conname='oscar_obs_overlay_schema_present_chk') THEN " +
                            "ALTER TABLE oscar_obs_overlay ADD CONSTRAINT oscar_obs_overlay_schema_present_chk " +
                            "CHECK (schema_json IS NOT NULL OR schema_sha256 IS NOT NULL); END IF; END $$");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_legacy_schema_idx " +
                        "ON oscar_obs_overlay(store_key, id_scope, observation_id) WHERE schema_json IS NOT NULL");
                if (upgradingToV5) {
                    statement.execute("DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='oscar_obs_overlay'::regclass " +
                            "AND conname='oscar_obs_overlay_pkey' AND pg_get_constraintdef(oid)='PRIMARY KEY (observation_id)') THEN " +
                            "ALTER TABLE oscar_obs_overlay DROP CONSTRAINT oscar_obs_overlay_pkey; " +
                            "ALTER TABLE oscar_obs_overlay ADD CONSTRAINT oscar_obs_overlay_pkey " +
                            "PRIMARY KEY(store_key, id_scope, observation_id); END IF; END $$");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_stream_result_idx " +
                        "ON oscar_obs_overlay(store_key, id_scope, datastream_id, result_time DESC)");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_generation_idx " +
                        "ON oscar_obs_overlay(generation_id)");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_obs_overlay_query_idx " +
                        "ON oscar_obs_overlay(generation_id, phenomenon_time, observation_id)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_retention_hold (" +
                        "id uuid PRIMARY KEY, store_key text NOT NULL, id_scope integer NOT NULL, " +
                        "subject_type text NOT NULL, subject_id text NOT NULL, reason text NOT NULL, " +
                        "created_by text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), " +
                        "released_at timestamptz, released_by text, " +
                        "resolution_mode text NOT NULL)");
                statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS released_by text");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_retention_hold ADD COLUMN IF NOT EXISTS resolution_mode text " +
                            "NOT NULL DEFAULT 'LEGACY_UNKNOWN'");
                    statement.execute("UPDATE oscar_retention_hold SET resolution_mode='GENERATION_EXACT' " +
                            "WHERE subject_type='ARCHIVE_GENERATION' AND resolution_mode='LEGACY_UNKNOWN'");
                    statement.execute("ALTER TABLE oscar_retention_hold ALTER COLUMN resolution_mode DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_retention_hold DROP CONSTRAINT IF EXISTS " +
                            "oscar_retention_hold_resolution_check");
                    statement.execute("ALTER TABLE oscar_retention_hold ADD CONSTRAINT " +
                            "oscar_retention_hold_resolution_check CHECK " +
                            "((subject_type='ARCHIVE_GENERATION' AND resolution_mode='GENERATION_EXACT') OR " +
                            "(subject_type='OBSERVATION' AND resolution_mode IN " +
                            "('HOT_EXACT','COLD_RANGE_CONSERVATIVE','LEGACY_UNKNOWN'))) ");
                    statement.execute("ALTER TABLE oscar_retention_hold ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_retention_hold ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("DROP INDEX IF EXISTS oscar_retention_hold_active_idx");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_retention_hold_active_idx ON oscar_retention_hold " +
                        "(store_key, id_scope, subject_type, subject_id) WHERE released_at IS NULL");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_tombstone (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, subject_type text NOT NULL, " +
                        "subject_id text NOT NULL, deleted_at timestamptz NOT NULL DEFAULT now(), " +
                        "reason text NOT NULL, policy text NOT NULL, generation_id uuid " +
                        "REFERENCES oscar_archive_generation(id), PRIMARY KEY(subject_type, store_key, id_scope, subject_id))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_tombstone_legacy_unowned (" +
                        "store_key text NOT NULL, id_scope integer NOT NULL, subject_type text NOT NULL, " +
                        "subject_id text NOT NULL, deleted_at timestamptz NOT NULL, reason text NOT NULL, " +
                        "policy text NOT NULL, quarantined_at timestamptz NOT NULL DEFAULT now())");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS datastream_id bigint");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS base_summary_mask integer");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS base_foi_id bigint");
                statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS base_generation_sha256 text");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_tombstone ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_tombstone ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_tombstone ALTER COLUMN id_scope DROP DEFAULT");
                    statement.execute("DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='oscar_tombstone'::regclass " +
                            "AND conname='oscar_tombstone_pkey' AND pg_get_constraintdef(oid)='PRIMARY KEY (subject_type, subject_id)') THEN " +
                            "ALTER TABLE oscar_tombstone DROP CONSTRAINT oscar_tombstone_pkey; " +
                            "ALTER TABLE oscar_tombstone ADD CONSTRAINT oscar_tombstone_pkey " +
                            "PRIMARY KEY(subject_type, store_key, id_scope, subject_id); END IF; END $$");
                    statement.execute("INSERT INTO oscar_tombstone_legacy_unowned(" +
                            "store_key,id_scope,subject_type,subject_id,deleted_at,reason,policy) " +
                            "SELECT store_key,id_scope,subject_type,subject_id,deleted_at,reason,policy " +
                            "FROM oscar_tombstone WHERE subject_type='OBSERVATION' AND generation_id IS NULL");
                    statement.execute("DELETE FROM oscar_tombstone " +
                            "WHERE subject_type='OBSERVATION' AND generation_id IS NULL");
                    statement.execute("ALTER TABLE oscar_tombstone DROP CONSTRAINT IF EXISTS oscar_tombstone_observation_owner_check");
                    statement.execute("ALTER TABLE oscar_tombstone ADD CONSTRAINT oscar_tombstone_observation_owner_check " +
                            "CHECK (subject_type <> 'OBSERVATION' OR generation_id IS NOT NULL)");
                    statement.execute("UPDATE oscar_tombstone tombstone SET datastream_id=overlay_row.datastream_id " +
                            "FROM oscar_obs_overlay overlay_row " +
                            "WHERE tombstone.datastream_id IS NULL AND tombstone.subject_type='OBSERVATION' " +
                            "AND tombstone.store_key=overlay_row.store_key AND tombstone.id_scope=overlay_row.id_scope " +
                            "AND tombstone.subject_id=overlay_row.observation_id::text");
                    statement.execute("UPDATE oscar_tombstone tombstone SET " +
                            "base_summary_mask=overlay_row.base_summary_mask, " +
                            "base_foi_id=overlay_row.base_foi_id, " +
                            "base_generation_sha256=overlay_row.base_generation_sha256 " +
                            "FROM oscar_obs_overlay overlay_row " +
                            "WHERE tombstone.base_summary_mask IS NULL AND overlay_row.base_summary_mask IS NOT NULL " +
                            "AND tombstone.subject_type='OBSERVATION' " +
                            "AND tombstone.store_key=overlay_row.store_key AND tombstone.id_scope=overlay_row.id_scope " +
                            "AND tombstone.subject_id=overlay_row.observation_id::text");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_tombstone_generation_idx " +
                        "ON oscar_tombstone(generation_id) WHERE subject_type='OBSERVATION'");
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_tombstone_datastream_idx " +
                        "ON oscar_tombstone(store_key, id_scope, datastream_id) " +
                        "WHERE subject_type='OBSERVATION' AND generation_id IS NOT NULL");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_media_manifest (" +
                        "event_id text NOT NULL, camera_uid text NOT NULL, lane_uid text NOT NULL, manifest_path text NOT NULL, " +
                        "state text NOT NULL, source_sha256 text, policy_version integer NOT NULL, legal_hold boolean NOT NULL DEFAULT false, " +
                        "updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(event_id, camera_uid))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_media_asset (" +
                        "event_id text NOT NULL, camera_uid text NOT NULL, ordinal integer NOT NULL, asset_path text NOT NULL, " +
                        "mime_type text NOT NULL, sha256 text NOT NULL, bytes bigint NOT NULL, state text NOT NULL, " +
                        "PRIMARY KEY(event_id, camera_uid, ordinal), FOREIGN KEY(event_id, camera_uid) " +
                        "REFERENCES oscar_media_manifest(event_id, camera_uid) ON DELETE CASCADE)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_backup_epoch (" +
                        "id uuid PRIMARY KEY, state text NOT NULL, postgres_lsn pg_lsn, " +
                        "archive_generation_count bigint NOT NULL, " +
                        "archive_generation_inventory_sha256 text NOT NULL, " +
                        "archive_generation_inventory_bytes bigint NOT NULL, " +
                        "manifest_path text, sha256 text, created_at timestamptz NOT NULL DEFAULT now(), verified_at timestamptz)");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD COLUMN IF NOT EXISTS " +
                            "archive_generation_count bigint");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD COLUMN IF NOT EXISTS " +
                            "archive_generation_inventory_sha256 text");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD COLUMN IF NOT EXISTS " +
                            "archive_generation_inventory_bytes bigint");
                    migrateLegacyBackupGenerationInventory(connection);
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP COLUMN IF EXISTS archive_generation_ids");
                    statement.execute("ALTER TABLE oscar_backup_epoch ALTER COLUMN archive_generation_count SET NOT NULL");
                    statement.execute("ALTER TABLE oscar_backup_epoch ALTER COLUMN " +
                            "archive_generation_inventory_sha256 SET NOT NULL");
                    statement.execute("ALTER TABLE oscar_backup_epoch ALTER COLUMN " +
                            "archive_generation_inventory_bytes SET NOT NULL");
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP CONSTRAINT IF EXISTS " +
                            "oscar_backup_epoch_archive_generation_count_check");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD CONSTRAINT " +
                            "oscar_backup_epoch_archive_generation_count_check CHECK " +
                            "(archive_generation_count BETWEEN 0 AND 1000000)");
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP CONSTRAINT IF EXISTS " +
                            "oscar_backup_epoch_archive_generation_inventory_sha256_check");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD CONSTRAINT " +
                            "oscar_backup_epoch_archive_generation_inventory_sha256_check CHECK " +
                            "(archive_generation_inventory_sha256 ~ '^[0-9a-f]{64}$')");
                    statement.execute("ALTER TABLE oscar_backup_epoch DROP CONSTRAINT IF EXISTS " +
                            "oscar_backup_epoch_archive_generation_inventory_bytes_check");
                    statement.execute("ALTER TABLE oscar_backup_epoch ADD CONSTRAINT " +
                            "oscar_backup_epoch_archive_generation_inventory_bytes_check CHECK " +
                            "(archive_generation_inventory_bytes BETWEEN 0 AND 37000000 " +
                            "AND archive_generation_inventory_bytes = archive_generation_count * 37)");
                }
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_archive_verification (" +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id) ON DELETE CASCADE, " +
                        "verification_type text NOT NULL, status text NOT NULL, expected_rows bigint, actual_rows bigint, " +
                        "detail text, verified_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(generation_id, verification_type, verified_at))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_deletion_plan (" +
                        "id uuid PRIMARY KEY, store_key text NOT NULL, id_scope integer NOT NULL, " +
                        "subject_type text NOT NULL, subject_id text NOT NULL, state text NOT NULL, " +
                        "estimated_rows bigint NOT NULL, estimated_bytes bigint NOT NULL, hold_count bigint NOT NULL, " +
                        "confirmation_hash text NOT NULL, requested_by text NOT NULL, confirmed_by text, " +
                        "created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL, confirmed_at timestamptz)");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_deletion_plan ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_deletion_plan ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_deletion_plan ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_deletion_plan ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_deletion_plan_scope_idx ON oscar_deletion_plan " +
                        "(store_key, id_scope, state, created_at)");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_deletion_plan_item (" +
                        "plan_id uuid NOT NULL REFERENCES oscar_deletion_plan(id) ON DELETE CASCADE, " +
                        "generation_id uuid NOT NULL REFERENCES oscar_archive_generation(id), " +
                        "state text NOT NULL DEFAULT 'PLANNED', detail text, updated_at timestamptz NOT NULL DEFAULT now(), " +
                        "PRIMARY KEY(plan_id, generation_id))");
                statement.execute("CREATE TABLE IF NOT EXISTS oscar_deletion_ledger (" +
                        "id bigserial PRIMARY KEY, plan_id uuid NOT NULL REFERENCES oscar_deletion_plan(id), " +
                        "store_key text NOT NULL, id_scope integer NOT NULL, subject_type text NOT NULL, " +
                        "subject_id text NOT NULL, object_path text, outcome text NOT NULL, " +
                        "detail text, recorded_at timestamptz NOT NULL DEFAULT now())");
                if (upgradingToV5) {
                    statement.execute("ALTER TABLE oscar_deletion_ledger ADD COLUMN IF NOT EXISTS store_key text NOT NULL DEFAULT 'legacy'");
                    statement.execute("ALTER TABLE oscar_deletion_ledger ADD COLUMN IF NOT EXISTS id_scope integer NOT NULL DEFAULT -1");
                    statement.execute("ALTER TABLE oscar_deletion_ledger ALTER COLUMN store_key DROP DEFAULT");
                    statement.execute("ALTER TABLE oscar_deletion_ledger ALTER COLUMN id_scope DROP DEFAULT");
                }
                statement.execute("CREATE INDEX IF NOT EXISTS oscar_deletion_ledger_scope_idx ON oscar_deletion_ledger " +
                        "(store_key, id_scope, recorded_at)");

                // Pre-v4 catalogs supported only one observation store. The
                // first tiered store opened after upgrade adopts that legacy
                // namespace; subsequent stores start clean and isolated.
                if (upgradingToV5) {
                    String namespace = "store_key='" + storeKey + "', id_scope=" + idScope;
                    statement.execute("UPDATE oscar_archive_job SET " + namespace +
                            " WHERE store_key='legacy' AND id_scope=-1");
                    statement.execute("UPDATE oscar_archive_generation generation SET " + namespace +
                            " FROM oscar_archive_job job WHERE generation.job_id=job.id " +
                            "AND generation.store_key='legacy' AND generation.id_scope=-1 " +
                            "AND job.store_key='" + storeKey + "' AND job.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_obs_overlay overlay_row SET " + namespace +
                            " FROM oscar_archive_generation generation WHERE overlay_row.generation_id=generation.id " +
                            "AND overlay_row.store_key='legacy' AND overlay_row.id_scope=-1 " +
                            "AND generation.store_key='" + storeKey + "' AND generation.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_tombstone tombstone SET " + namespace +
                            " FROM oscar_archive_generation generation WHERE tombstone.generation_id=generation.id " +
                            "AND tombstone.store_key='legacy' AND tombstone.id_scope=-1 " +
                            "AND generation.store_key='" + storeKey + "' AND generation.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_event_locator locator SET " + namespace +
                            " FROM oscar_archive_generation generation WHERE locator.generation_id=generation.id " +
                            "AND locator.store_key='legacy' AND locator.id_scope=-1 " +
                            "AND generation.store_key='" + storeKey + "' AND generation.id_scope=" + idScope);
                    statement.execute("UPDATE oscar_retention_hold SET " + namespace +
                            " WHERE store_key='legacy' AND id_scope=-1");
                    statement.execute("UPDATE oscar_deletion_plan SET " + namespace +
                            " WHERE store_key='legacy' AND id_scope=-1");
                    statement.execute("UPDATE oscar_deletion_ledger ledger SET " + namespace +
                            " FROM oscar_deletion_plan plan WHERE ledger.plan_id=plan.id " +
                            "AND ledger.store_key='legacy' AND ledger.id_scope=-1 " +
                            "AND plan.store_key='" + storeKey + "' AND plan.id_scope=" + idScope);
                }

                // One-time population of O(datastreams) oscar_archive_stream_catalog for existing
                // upgraded archives so O(1) stream-presence, telemetry-profile, and latest-window
                // lookups work immediately across both legacy and sparse RAW_TELEMETRY generations.
                try (PreparedStatement checkStreamCatalog = connection.prepareStatement(
                        "SELECT EXISTS (SELECT 1 FROM oscar_archive_stream_catalog WHERE store_key = ? AND id_scope = ? LIMIT 1), " +
                                "EXISTS (SELECT 1 FROM oscar_archive_generation WHERE store_key = ? AND id_scope = ? AND state IN ('ACTIVE','SEALED') LIMIT 1)")) {
                    checkStreamCatalog.setString(1, storeKey);
                    checkStreamCatalog.setInt(2, idScope);
                    checkStreamCatalog.setString(3, storeKey);
                    checkStreamCatalog.setInt(4, idScope);
                    try (ResultSet rs = checkStreamCatalog.executeQuery()) {
                        if (rs.next() && !rs.getBoolean(1) && rs.getBoolean(2)) {
                            try (PreparedStatement backfill = connection.prepareStatement(
                                    "INSERT INTO oscar_archive_stream_catalog(" +
                                            "store_key, id_scope, datastream_id, min_window_start, max_window_end, has_telemetry_profile) " +
                                            "SELECT ?, ?, resolved.datastream_id, MIN(g.window_start), MAX(g.window_end), " +
                                            "BOOL_OR(g.profile IN ('" + TieredArchiveConfig.PROFILE_RAW_TELEMETRY + "','" +
                                            TieredArchiveConfig.PROFILE_DAILY_TELEMETRY + "')) " +
                                            "FROM oscar_archive_generation g " +
                                            "JOIN LATERAL (" +
                                            "  SELECT unnest(ss.datastream_ids) AS datastream_id " +
                                            "  FROM oscar_archive_stream_set ss " +
                                            "  WHERE g.telemetry_stream_set_id IS NOT NULL AND ss.id = g.telemetry_stream_set_id " +
                                            "  UNION ALL " +
                                            "  SELECT s.datastream_id AS datastream_id " +
                                            "  FROM oscar_archive_schema s " +
                                            "  WHERE g.telemetry_stream_set_id IS NULL AND s.generation_id = g.id" +
                                            ") resolved ON true " +
                                            "WHERE g.store_key = ? AND g.id_scope = ? AND g.state IN ('ACTIVE','SEALED') " +
                                            "GROUP BY resolved.datastream_id " +
                                            "ON CONFLICT (store_key, id_scope, datastream_id) DO UPDATE SET " +
                                            "min_window_start = LEAST(oscar_archive_stream_catalog.min_window_start, EXCLUDED.min_window_start), " +
                                            "max_window_end = GREATEST(oscar_archive_stream_catalog.max_window_end, EXCLUDED.max_window_end), " +
                                            "has_telemetry_profile = oscar_archive_stream_catalog.has_telemetry_profile OR EXCLUDED.has_telemetry_profile")) {
                                backfill.setString(1, storeKey);
                                backfill.setInt(2, idScope);
                                backfill.setString(3, storeKey);
                                backfill.setInt(4, idScope);
                                backfill.executeUpdate();
                            }
                        }
                    }
                }

                ensureAutovacuumReloptions(statement);

                if (upgradingToV5) {
                    try (PreparedStatement insert = connection.prepareStatement(
                            "INSERT INTO oscar_storage_schema_version(version, checksum) VALUES (?, ?) ON CONFLICT (version) DO NOTHING")) {
                        insert.setInt(1, ArchiveCatalog.SCHEMA_VERSION);
                        insert.setString(2, ArchiveCatalog.SCHEMA_CHECKSUM);
                        insert.executeUpdate();
                    }
                }
                connection.commit();
                onMigrationCommitted.run();
            } catch (Exception e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(oldAutoCommit);
            }
            if (migratedSchemaRows > 0) {
                boolean wasAutoCommit = connection.getAutoCommit();
                connection.setAutoCommit(true);
                try (Statement vacuum = connection.createStatement()) {
                    vacuum.execute("VACUUM FULL oscar_archive_schema");
                } finally {
                    connection.setAutoCommit(wasAutoCommit);
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot migrate OSCAR archive catalog", e);
        }
    }

    private static boolean isColumnNotNull(Connection connection, String tableName,
                                           String columnName) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT attnotnull FROM pg_attribute " +
                        "WHERE attrelid = to_regclass(?) AND attname = ? AND NOT attisdropped")) {
            statement.setString(1, tableName);
            statement.setString(2, columnName);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    /** A missing row denotes a fresh/direct upgrade; a recorded migration must be authentic. */
    private static void requireRecordedSchemaChecksum(Connection connection, int version,
                                                       String expectedChecksum)
            throws SQLException {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT checksum FROM oscar_storage_schema_version WHERE version=?")) {
            select.setInt(1, version);
            try (ResultSet result = select.executeQuery()) {
                if (result.next() && !expectedChecksum.equals(result.getString(1)))
                    throw new IllegalStateException(
                            "Storage schema migration checksum mismatch for version " + version);
            }
        }
    }

    /**
     * Converts the bounded v4 UUID-array receipt into the canonical inventory
     * summary used by v5. The canonical bytes are sorted lowercase UUIDs, each
     * terminated by a single LF, exactly matching archive-generation-ids.txt.
     */
    private static void migrateLegacyBackupGenerationInventory(Connection connection)
            throws SQLException {
        if (!columnExists(connection, "oscar_backup_epoch", "archive_generation_ids"))
            return;
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT id, archive_generation_ids FROM oscar_backup_epoch");
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE oscar_backup_epoch SET archive_generation_count=?, " +
                             "archive_generation_inventory_sha256=?, " +
                             "archive_generation_inventory_bytes=? WHERE id=?");
             ResultSet rows = select.executeQuery()) {
            while (rows.next()) {
                java.sql.Array legacyIds = rows.getArray(2);
                if (legacyIds == null)
                    throw new SQLException("Legacy backup epoch has no archive generation inventory");
                BackupGenerationInventory inventory;
                try {
                    inventory = summarizeBackupGenerationInventory(legacyIds);
                } finally {
                    legacyIds.free();
                }
                update.setLong(1, inventory.count());
                update.setString(2, inventory.sha256());
                update.setLong(3, inventory.bytes());
                update.setObject(4, rows.getObject(1, UUID.class));
                if (update.executeUpdate() != 1)
                    throw new SQLException("Legacy backup epoch disappeared during schema migration");
            }
        }
    }

    private static BackupGenerationInventory summarizeBackupGenerationInventory(
            java.sql.Array legacyIds) throws SQLException {
        Object rawArray = legacyIds.getArray();
        if (!(rawArray instanceof Object[] values))
            throw new SQLException("Unsupported legacy archive generation inventory representation");
        requireBackupGenerationInventoryBounds(values.length, Math.multiplyExact(37L, values.length));
        List<String> canonicalIds = new ArrayList<>(values.length);
        for (Object value : values) {
            if (value == null)
                throw new SQLException("Legacy archive generation inventory contains null");
            try {
                UUID id = UUID.fromString(value.toString());
                if (id.version() < 1 || id.version() > 5 || id.variant() != 2)
                    throw new IllegalArgumentException("noncanonical UUID version or variant");
                canonicalIds.add(id.toString());
            } catch (IllegalArgumentException invalidUuid) {
                throw new SQLException(
                        "Legacy archive generation inventory contains a noncanonical UUID", invalidUuid);
            }
        }
        canonicalIds.sort(String::compareTo);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            long bytes = 0L;
            String previous = null;
            for (String id : canonicalIds) {
                if (id.equals(previous))
                    throw new SQLException("Legacy archive generation inventory contains a duplicate UUID");
                previous = id;
                byte[] line = (id + '\n').getBytes(StandardCharsets.UTF_8);
                digest.update(line);
                bytes = Math.addExact(bytes, line.length);
            }
            requireBackupGenerationInventoryBounds(canonicalIds.size(), bytes);
            return new BackupGenerationInventory(
                    canonicalIds.size(), HexFormat.of().formatHex(digest.digest()), bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        } catch (ArithmeticException overflow) {
            throw new SQLException("Legacy archive generation inventory is too large", overflow);
        }
    }

    static void requireBackupGenerationInventoryBounds(long count, long bytes) throws SQLException {
        if (count < 0 || count > ArchiveCatalog.MAX_BACKUP_ARCHIVE_GENERATIONS)
            throw new SQLException(
                    "Legacy archive generation inventory exceeds the 1,000,000-entry migration limit");
        if (bytes < 0 || bytes > ArchiveCatalog.MAX_BACKUP_ARCHIVE_GENERATION_INVENTORY_BYTES)
            throw new SQLException(
                    "Legacy archive generation inventory exceeds the 37,000,000-byte migration limit");
        final long canonicalBytes;
        try {
            canonicalBytes = Math.multiplyExact(count, 37L);
        } catch (ArithmeticException overflow) {
            throw new SQLException("Legacy archive generation inventory is too large", overflow);
        }
        if (bytes != canonicalBytes)
            throw new SQLException(
                    "Legacy archive generation inventory is not in canonical UUID-line form");
    }

    private static boolean columnExists(Connection connection, String table, String column)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM pg_attribute " +
                        "WHERE attrelid=?::regclass AND attname=? AND NOT attisdropped)")) {
            statement.setString(1, table);
            statement.setString(2, column);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next())
                    throw new SQLException("PostgreSQL did not return a column-presence result");
                return result.getBoolean(1);
            }
        }
    }

    private record BackupGenerationInventory(long count, String sha256, long bytes) {
    }

    static boolean shouldReindexArchiveSchema(long relationBytes, long deadTuples, long liveTuples) {
        if (relationBytes < ArchiveCatalog.SCHEMA_REINDEX_SMALL_TABLE_BYTES)
            return true;
        if (deadTuples >= ArchiveCatalog.SCHEMA_REINDEX_MIN_DEAD_TUPLES)
            return true;
        return liveTuples > 0L && (double) deadTuples >= liveTuples * ArchiveCatalog.SCHEMA_REINDEX_MIN_DEAD_RATIO;
    }

    static boolean shouldMaintainOverlayTable(long totalBytes, long deadTuples, long liveTuples) {
        if (deadTuples >= ArchiveCatalog.OVERLAY_REINDEX_MIN_DEAD_TUPLES)
            return true;
        if (liveTuples > 0L && (double) deadTuples >= liveTuples * ArchiveCatalog.OVERLAY_REINDEX_MIN_DEAD_RATIO)
            return true;
        if (totalBytes >= ArchiveCatalog.OVERLAY_REINDEX_MIN_BLOAT_BYTES) {
            long expectedBytes = Math.max(4L * 1024L * 1024L, liveTuples * ArchiveCatalog.OVERLAY_REINDEX_BYTES_PER_LIVE_ROW);
            return totalBytes > expectedBytes;
        }
        return false;
    }

    private static final List<String> CORE_CATALOG_STATS_TABLES = List.of(
            "oscar_archive_generation",
            "oscar_archive_object",
            "oscar_archive_schema",
            "oscar_archive_schema_blob",
            "oscar_archive_stream_catalog",
            "oscar_archive_job",
            "oscar_archive_verification",
            "oscar_archive_id_block",
            "oscar_backup_epoch",
            "oscar_event_locator",
            "oscar_obs_overlay",
            "oscar_obs_latest",
            "oscar_obs_stage_owner",
            "oscar_obs_stage_partition",
            "oscar_tombstone",
            "oscar_retention_hold",
            "oscar_deletion_plan",
            "oscar_deletion_plan_item",
            "oscar_deletion_ledger",
            "oscar_media_manifest",
            "oscar_media_asset",
            "obs",
            "obs_datastreams",
            "cmd",
            "cmd_commandstreams",
            "commandstatus",
            "sys",
            "foi"
    );
    private static final long MISSING_STATS_MIN_RELATION_BYTES = 131_072L;

    /**
     * Detects populated core catalog tables whose PostgreSQL planner/activity
     * statistics were wiped (for example, after an unclean power loss / crash
     * recovery or offline filesystem snapshot restore where {@code last_analyze}
     * and {@code last_autoanalyze} are both {@code NULL} while on-disk size
     * exceeds {@code 128 KiB}) and runs non-blocking {@code ANALYZE} on only
     * those tables.
     *
     * <p>During normal steady-state operation every populated table has a
     * non-null analyze timestamp and this check returns immediately with zero
     * {@code ANALYZE} work and zero table locks. For {@code obs}, uses
     * {@code ANALYZE ONLY obs} so inheritance children ({@code osg_*}) do not
     * take {@code ShareUpdateExclusiveLock} during stage partition sealing.</p>
     *
     * @return the list of catalog tables analyzed during this call
     */
    List<String> analyzeCatalogTablesWithMissingStats() {
        return auditCatalogTablesWithMissingStats().analyzedTables();
    }

    ArchiveCatalog.CatalogStatsAuditResult auditCatalogTablesWithMissingStats() {
        List<String> analyzed = new ArrayList<>();
        List<String> failed = new ArrayList<>();
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            if (!oldAutoCommit)
                connection.setAutoCommit(true);
            try {
                List<String> staleTables = new ArrayList<>();
                java.sql.Array tableArray = connection.createArrayOf(
                        "text", CORE_CATALOG_STATS_TABLES.toArray(String[]::new));
                try (PreparedStatement query = connection.prepareStatement(
                        "SELECT t.tbl " +
                                "FROM unnest(?::text[]) AS t(tbl) " +
                                "JOIN pg_class c ON c.oid = to_regclass(t.tbl) " +
                                "JOIN pg_stat_user_tables s ON s.relid = c.oid " +
                                "WHERE GREATEST(c.relpages::bigint * 8192, pg_relation_size(c.oid)) > ? " +
                                "AND s.last_analyze IS NULL " +
                                "AND s.last_autoanalyze IS NULL")) {
                    query.setArray(1, tableArray);
                    query.setLong(2, MISSING_STATS_MIN_RELATION_BYTES);
                    try (ResultSet rs = query.executeQuery()) {
                        while (rs.next()) {
                            String tableName = rs.getString(1);
                            if (tableName != null && CORE_CATALOG_STATS_TABLES.contains(tableName)) {
                                staleTables.add(tableName);
                            }
                        }
                    }
                } finally {
                    tableArray.free();
                }
                if (!staleTables.isEmpty()) {
                    try (Statement statement = connection.createStatement()) {
                        for (int i = 0; i < staleTables.size(); i++) {
                            String tableName = staleTables.get(i);
                            String sql = ("obs".equals(tableName) ? "ANALYZE ONLY " : "ANALYZE ")
                                    + ArchiveCatalogSqlSupport.safeIdentifier(tableName);
                            try {
                                statement.execute(sql);
                                analyzed.add(tableName);
                            } catch (SQLException tableErr) {
                                failed.add(tableName);
                                LOG.warn("Best-effort {} failed; continuing remaining catalog tables",
                                        sql, tableErr);
                                boolean closed = false;
                                try {
                                    closed = connection.isClosed();
                                } catch (SQLException ignored) {
                                    closed = true;
                                }
                                if (closed) {
                                    for (int j = i + 1; j < staleTables.size(); j++) {
                                        failed.add(staleTables.get(j));
                                    }
                                    break;
                                }
                            }
                        }
                    }
                }
            } finally {
                if (!oldAutoCommit) {
                    try {
                        if (!connection.isClosed())
                            connection.setAutoCommit(false);
                    } catch (SQLException ignored) {
                        // Best-effort restore when connection dropped mid-audit.
                    }
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot audit or analyze core OSCAR catalog table statistics", e);
        }
        return new ArchiveCatalog.CatalogStatsAuditResult(List.copyOf(analyzed), List.copyOf(failed));
    }

    /**
     * Rebuilds B-tree indexes online on the mutable observation parent table
     * and its companion datastream metadata table so multi-year DELETE/UPDATE
     * churn cannot accumulate unbounded dead index pages.
     *
     * <p>Reindexing {@code oscar_archive_schema} is bloat-gated once the table
     * exceeds {@code 256 MiB} so multi-year append-only {@code RAW_TELEMETRY}
     * archives do not pay multi-gigabyte nightly B-tree rebuilds while still
     * reclaiming dead pages after large compactions or purges. Maintenance on
     * {@code oscar_obs_overlay} is likewise bloat-gated to reclaim dead TOAST
     * and index pages left by repeated adjudication/EML overlay updates.</p>
     */
    void reindexMutableTables(String observationTable, String dataStreamTable) {
        String observations = ArchiveCatalogSqlSupport.safeIdentifier(observationTable);
        String dataStreams = ArchiveCatalogSqlSupport.safeIdentifier(dataStreamTable);
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            if (!oldAutoCommit)
                connection.setAutoCommit(true);
            try (Statement statement = connection.createStatement()) {
                if (resourceConfig.enabled) {
                    deduplicateSingletonParentRows(statement, observations, dataStreams);
                    statement.execute("REINDEX TABLE CONCURRENTLY " + observations);
                    statement.execute("REINDEX TABLE CONCURRENTLY oscar_obs_stage_owner");
                }
                boolean reindexArchiveSchema = true;
                try (ResultSet stats = statement.executeQuery(
                        "SELECT COALESCE(pg_relation_size('oscar_archive_schema'::regclass), 0), " +
                                "COALESCE(s.n_dead_tup, 0), COALESCE(s.n_live_tup, 0) " +
                                "FROM pg_stat_user_tables s " +
                                "WHERE s.relid = 'oscar_archive_schema'::regclass")) {
                    if (stats.next()) {
                        reindexArchiveSchema = shouldReindexArchiveSchema(
                                stats.getLong(1), stats.getLong(2), stats.getLong(3));
                    }
                }
                if (reindexArchiveSchema) {
                    statement.execute("VACUUM (ANALYZE, PARALLEL 0) oscar_archive_schema");
                    statement.execute("REINDEX TABLE CONCURRENTLY oscar_archive_schema");
                }
                boolean maintainOverlay = false;
                try (ResultSet overlayStats = statement.executeQuery(
                        "SELECT COALESCE(pg_total_relation_size('oscar_obs_overlay'::regclass), 0), " +
                                "COALESCE(s.n_dead_tup, 0) + COALESCE(t.n_dead_tup, 0), " +
                                "COALESCE(s.n_live_tup, 0) " +
                                "FROM pg_stat_user_tables s " +
                                "JOIN pg_class c ON c.oid = s.relid " +
                                "LEFT JOIN pg_stat_all_tables t ON t.relid = c.reltoastrelid " +
                                "WHERE s.relid = 'oscar_obs_overlay'::regclass")) {
                    if (overlayStats.next()) {
                        maintainOverlay = shouldMaintainOverlayTable(
                                overlayStats.getLong(1), overlayStats.getLong(2), overlayStats.getLong(3));
                    }
                }
                if (maintainOverlay) {
                    statement.execute("VACUUM (ANALYZE, PARALLEL 0) oscar_obs_overlay");
                    statement.execute("REINDEX TABLE CONCURRENTLY oscar_obs_overlay");
                }
                statement.execute("REINDEX TABLE CONCURRENTLY " + dataStreams);
            } finally {
                if (!oldAutoCommit)
                    connection.setAutoCommit(false);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot reindex mutable observation tables", e);
        }
    }

    /**
     * Reclaims dead heap and index pages from the parent observation table once
     * legacy rows of newly-allowlisted streams have been drained into stage
     * partitions.
     */
    void compactDrainedParentTable(String observationTable, String dataStreamTable) {
        String observations = ArchiveCatalogSqlSupport.safeIdentifier(observationTable);
        String dataStreams = ArchiveCatalogSqlSupport.safeIdentifier(dataStreamTable);
        try (Connection connection = connections.open()) {
            boolean oldAutoCommit = connection.getAutoCommit();
            if (!oldAutoCommit)
                connection.setAutoCommit(true);
            try (Statement statement = connection.createStatement()) {
                if (resourceConfig.enabled) {
                    deduplicateSingletonParentRows(statement, observations, dataStreams);
                    statement.execute("VACUUM (FULL, ANALYZE) oscar_obs_stage_owner");
                }
                statement.execute("VACUUM (FULL, ANALYZE) " + observations);
                statement.execute("VACUUM (FULL, ANALYZE) oscar_archive_schema");
                statement.execute("REINDEX TABLE CONCURRENTLY " + dataStreams);
            } finally {
                if (!oldAutoCommit)
                    connection.setAutoCommit(false);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot compact drained observation parent table", e);
        }
    }

    private void deduplicateSingletonParentRows(Statement statement,
                                                String observations,
                                                String dataStreams) throws SQLException {
        statement.execute(
                "DELETE FROM ONLY " + observations + " o USING (" +
                "  SELECT o2.id FROM ONLY " + observations + " o2 " +
                "  JOIN " + dataStreams + " d ON d.id = o2.datastreamid " +
                "  WHERE COALESCE(d.data->>'outputName', d.data->'recordSchema'->>'name', '') " +
                "        IN ('sensorLocation', 'adjudicationCodes', 'siteInfo') " +
                "    AND EXISTS (" +
                "      SELECT 1 FROM ONLY " + observations + " newer " +
                "      WHERE newer.datastreamid = o2.datastreamid " +
                "        AND (newer.phenomenontime > o2.phenomenontime " +
                "             OR (newer.phenomenontime = o2.phenomenontime AND newer.id > o2.id))" +
                "    )" +
                ") dup WHERE o.id = dup.id");
    }

    private volatile int inlineMigrationMaxGenerations = 64;

    void setInlineMigrationMaxGenerationsForTesting(int maxGenerations) {
        this.inlineMigrationMaxGenerations = Math.max(0, maxGenerations);
    }

    static void ensureAutovacuumReloptions(Statement statement) throws SQLException {
        // INVARIANT (ORNL/osh-addons #24, #25, #53):
        // Tighten per-table autovacuum reloptions STRICTLY on these 3 small/hot catalog tables
        // (17-60 MB steady state). Intentionally EXCLUDE `oscar_event_locator`!
        // `oscar_event_locator` is a 10-year 800 MB-2 GB (3.67M+ rows, 324 MB PK index) table:
        // setting `autovacuum_vacuum_scale_factor = 0.05` on it triggers 4x more frequent
        // full-index vacuum sweeps, amplifying NVMe wear, WAL/USB-backup delta volume, and
        // Windows WSL 2 VHDX slack. Dead-tuple spikes on `oscar_event_locator` are a symptom
        // of excessive MONTHLY_EVENTS defrag churn, NOT autovacuum misconfiguration.
        ensureTableReloptions(statement, "oscar_archive_schema",
                "autovacuum_vacuum_scale_factor=0.02",
                "autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02");
        ensureTableReloptions(statement, "oscar_obs_overlay",
                "autovacuum_vacuum_scale_factor=0.05",
                "autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.05, " +
                        "toast.autovacuum_vacuum_scale_factor = 0.05, toast.autovacuum_vacuum_threshold = 50");
        ensureTableReloptions(statement, "oscar_obs_stage_owner",
                "autovacuum_vacuum_scale_factor=0.02",
                "autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02");
    }

    private static void ensureTableReloptions(
            Statement statement, String tableName, String expectedMarker, String setClause) throws SQLException {
        String safeTable = ArchiveCatalogSqlSupport.safeIdentifier(tableName);
        boolean exists = false;
        boolean configured = false;
        try (ResultSet rs = statement.executeQuery(
                "SELECT COALESCE(array_to_string(c.reloptions, ','), '') || ',' || " +
                        "COALESCE(array_to_string(tc.reloptions, ','), '') " +
                        "FROM pg_class c " +
                        "LEFT JOIN pg_class tc ON tc.oid = c.reltoastrelid " +
                        "WHERE c.oid = to_regclass('" + safeTable + "')")) {
            if (rs.next()) {
                exists = true;
                String current = rs.getString(1);
                if (current != null && current.contains(expectedMarker)) {
                    configured = !setClause.contains("toast.") || current.contains("autovacuum_vacuum_threshold=50");
                }
            }
        }
        if (exists && !configured) {
            statement.execute("ALTER TABLE " + safeTable + " SET (" + setClause + ")");
        }
    }
}
