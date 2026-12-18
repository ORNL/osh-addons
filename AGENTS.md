# AI Agent & Maintainer Invariant Guide — `ORNL/osh-addons`

This repository provides OpenSensorHub storage, MQTT/WebSocket, and FFmpeg/HLS add-ons used inside the [`ORNL/oscar`](https://github.com/ORNL/oscar) multi-repository workspace—most critically the 10-year, 50-lane tiered observation engine in [`persistence/sensorhub-datastore-postgis`](persistence/sensorhub-datastore-postgis/PARQUET_PRIMARY.md).

Both human maintainers and AI coding agents **must** uphold the non-negotiable invariants below before proposing or modifying any code in this repository. For the full cross-repository contract, see [`ORNL/oscar/AGENTS.md`](https://github.com/ORNL/oscar/blob/main/AGENTS.md) and [`persistence/sensorhub-datastore-postgis/PARQUET_PRIMARY.md`](persistence/sensorhub-datastore-postgis/PARQUET_PRIMARY.md).

> **Default Branch & Fork PR Guardrail (NON-NEGOTIABLE):** `ORNL/osh-addons` is a GitHub fork of upstream `opensensorhub/osh-addons` whose default branch is **`OSCAR`** (not `main` or `master`). **NEVER** open a pull request against upstream `opensensorhub/osh-addons` and never push branches to any `opensensorhub/*` remote. Always run `gh repo set-default ORNL/osh-addons`, push only to `origin` (`ORNL/osh-addons`), and pass explicit `-R ORNL/osh-addons --base OSCAR` on every `gh pr create`, `gh pr checks`, and `gh pr merge` command.
>
> **Maintained Module Scope:** This fork retains only the eight modules actively built and maintained for OSCAR (`comm/sensorhub-comm-mqtt`, `persistence/sensorhub-datastore-postgis`, `processing/sensorhub-process-ffmpeg`, `sensors/video/sensorhub-driver-ffmpeg`, `sensors/video/sensorhub-driver-videocam`, `services/sensorhub-service-consys-mqtt`, `services/sensorhub-service-fileserver`, and `services/sensorhub-service-mqtt-hivemq`). Do not re-introduce unused upstream drivers or services.

---

## 1. Non-Negotiable Storage, Concurrency & Scale Invariants

### 1.1 Zero Growing SQL Indexes
- **Never** add new PostgreSQL B-tree, GIN, GiST, SP-GiST, or expression indexes on growing observation, FOI, datastream, or command-status tables (`obs_*`, `osg_*`, `commandstatus`, `foi`, etc.).
- Fresh `PARQUET_PRIMARY` mutable tables (`ONLY obs`) intentionally omit generic `GIN(result)` indexes; 30-minute staging children (`osg_*`) retain only minimal bounded local indexes and release heap and indexes atomically via whole-table `DROP TABLE`.
- All cold observation filtering goes through Parquet V2 catalog/summary/Bloom-filter pruning ([`ParquetArchiveReader`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/ParquetArchiveReader.java), [`ProjectedEventColumns`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/ProjectedEventColumns.java), [`JsonCqlEvaluator`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/builder/filter/JsonCqlEvaluator.java)).
- All `commandstatus` search acceleration stays strictly zero-index via parameterized SQL pushdown in [`PostgisCommandStatusStore`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/store/command/PostgisCommandStatusStore.java) and [`QueryBuilderCommandStatusStore`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/builder/QueryBuilderCommandStatusStore.java):
  - `selectEntriesMatchingNormalizedJsonField(...)`: field-scoped separator-tolerant alphanumeric search (`COALESCE(cs.result->'inlineRecords'->0->>?::text, cs.result->>?::text, '')`) using a direct join (no `MATERIALIZED` CTE spill) and 2-worker Parallel Seq Scan (`fetchSize = 0`).
  - `selectEntriesWithNonEmptyJsonField(...)`: direct-join `IS_NOT_EMPTY` top-N heapsort without streaming 500k+ rows into Java heap.
  - `selectEntriesMatchingResultText(...)`: `fetchSize = 0` non-cursor Parallel Seq Scan fallback, while unbounded `selectEntries(...)` retains `O(1)`-RAM cursor streaming (`STREAM_FETCH_SIZE = 500`).
- **JDBC / SQL Hygiene:** Never use raw `?` JSONB operators inside JDBC `PreparedStatement` SQL (use `jsonb_typeof(col->'key')` or `->>?::text`), always parameterize parent filters and writes, validate JSON field names strictly (`[A-Za-z0-9_]{1,64}`), and escape regex metacharacters on full-text searches.

### 1.2 DuckDB 2-Session Concurrency Cap & Deferred Lifecycle
- [`DuckDbResourcePolicy`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/DuckDbResourcePolicy.java) enforces a hard process-wide cap of **`2` concurrent DuckDB sessions** (`duckDbMaximumConcurrentSessions = 2`, `256 MiB` `memory_limit`, `2` threads — `1` thread on compaction to eliminate 256 MiB OOMs, `4,096 MiB` temp spill cap, `30 s` acquire timeout with `5 s` anti-starvation aging).
- **Never** open unbounded `jdbc:duckdb:` connections outside `DuckDbResourcePolicy`, and **never** hold a DuckDB session open across HTTP pagination, REST serialization, or idle interactive requests.
- Always defer cold DuckDB acquisition until terminal stream iteration (`OscarTieredObsStore.lazyStream`, `mergeSorted`, `limitAndClose`) and release permits, JDBC cursors, `Array.free()`, and generation pins (`ParquetArchiveReader.PinnedGenerations`) deterministically in `close()` / `try-with-resources`.
- Preserve the 2-slot reusable read-only session pool (`MAX_IDLE_READ_CONNECTIONS = 2`, `90 s` idle TTL, immediate discard on query cancellation, `SQLException`, or dirty temp state) and preserve the unpooled `parquet_metadata_cache=false` bypass (`bypassesReadPool`) for `export-verify`, `compaction-verify`, `activation-stage`, and `parity-verify`.
- Register every background or wide-scan DuckDB operation (`cold-cql-count`, `cold-cql-id-count`, `cold-telemetry-wide-query`, `archive-compaction`, `compaction-verify`, `summary-backfill`) in `DuckDbResourcePolicy.isBackgroundOperation(...)` so at least one permit stays available for interactive queries and lifecycle exports.
- Use `DuckDbResourcePolicy.openFileBacked(...)` + native `DuckDBAppender` (never in-memory `jdbc:duckdb:` or multi-row SQL `VALUES`) for export and compaction writes, always pass `union_by_name=true` across mixed V1/V2 generations, and gate local file staging strictly on `ParquetArchiveReader.isPathOn9pMount(...)` (protecting Windows 11 + WSL 2 `9p` without inflicting `3x–4x` Linux NVMe write amplification).

### 1.3 `PARQUET_PRIMARY` Sole Storage Mode & Zero-Spill Split-at-Export
- `PARQUET_PRIMARY` is the **sole** supported tiered observation storage mode (`StorageMode.HOT_RETENTION` is `@Deprecated` and fails closed at startup in [`TieredArchiveConfig`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/TieredArchiveConfig.java)`.validate()` and `archiveCutoff()`). Never reintroduce legacy dual-mode SQL archival or `oscar_obs_latest` sort/temp spills.
- Honor the **30-minute LOGGED PostgreSQL staging window** (`immutableStageWindowMinutes = 30`, droppable UTC-aligned `osg_*` children, `parquetPrimaryArchiveDelayMinutes = 5`), the 25-stream persisted allowlist, and `liveOnlyOutputNames: ["dailyFile"]` (`O(1)` short-circuit in [`OscarTieredObsStore`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/store/obs/OscarTieredObsStore.java)`.add()` — `0` PostgreSQL rows, `0` WAL, `0` Parquet rows).
- Preserve **Option A split-at-export** in [`ArchiveExporter`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/ArchiveExporter.java):
  - **`RAW_TELEMETRY`** (16 high-rate non-event streams): write-once (`1.0x` write amplification, **never re-compacted**), 11 base columns, `ROW_GROUP_SIZE = 65536`, ZSTD level 6, `ocr_bloom = NULL`, and sparse-signal catalog deduplication via `oscar_archive_stream_set` (`telemetry_summary_complete = true`, omitting all-zero non-spatial rows from `oscar_archive_schema`).
  - **`RAW_EVENTS`** (9 searchable event/summary streams): 20 columns (11 base + 9 pre-extracted `ProjectedEventColumns`), `ROW_GROUP_SIZE = 8192`, ZSTD Parquet V2 + Split-Block Bloom filters (`0.01` FPR), compacted exclusively in the event tier (`RAW_EVENTS -> DAILY_EVENTS -> MONTHLY_EVENTS` in [`ArchiveCompactionManager`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/ArchiveCompactionManager.java) with `1,000,000`-row / `192 MiB` rollover caps, disjoint `[window_start, window_end)` cuts, `ScratchDirectory` chunk spilling, and `15 m` `DELETING` unlink grace).
- Preserve **zero-spill archival (`0.00 MiB` PostgreSQL temp-disk spill)**:
  - Query pruned `osg_*` child tables directly using join-free datastream `InitPlan` predicates (`o.datastreamid = ANY (ARRAY(SELECT id FROM obs_datastreams ...))` + `ORDER BY o.phenomenontime ASC NULLS FIRST, o.id ASC`) streaming straight off `osg_*_time_id_asc_idx`.
  - Use single-connection `verifyHotColdParity()`, bounded `5,000`-row `UNNEST` + `sha256` optimistic-concurrency activation (zero session `pg_temp` activation tables), manifest-last publication, and whole-child `DROP TABLE` retirement (no high-volume row `DELETE`s).
- **60-Second Startup Budget & Schema Evolution:** Never run synchronous unbounded `UPDATE oscar_archive_schema` statements or full-tree `.partial` sweeps during [`ArchiveCatalog`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/ArchiveCatalog.java)`.migrate()` or `OscarTieredObsStore` startup (`ModuleRegistry.loadAllModules` enforces a hard `60 s` timeout). Keep startup sweeps targeted, drain multi-year backfills in bounded newest-first background batches (`oscar-base-summary-backfill`), keep `oscar_archive_schema` nightly reindexing bloat-gated (`>= 256 MiB` threshold), keep transient command purges in [`PostgisCommandStoreImpl`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/store/command/PostgisCommandStoreImpl.java) non-blocking (`VACUUM (ANALYZE)`, never `VACUUM (FULL)`), and preserve safe SWE defaults for missing schema-evolution fields in [`SerializerUtils`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/utils/SerializerUtils.java).

### 1.4 Overlay-Fingerprinted Count Caching & Generation Pruning
- Preserve `ParquetArchiveReader.CqlGenerationCountKey` overlay fingerprinting:
  - Cache keys **must** include generation `sha256`, canonical streams/FOIs, canonical CQL, non-null timestamp flags, and the deterministic, order-independent SHA-256 `computeExcludedIdsDigest(...)` over generation-scoped excluded overlay/tombstone IDs.
  - Preserve base-count reuse with sparse excluded-ID delta subtraction so 10-year filtered counts remain `O(1)` across mutated generations without stale cache hits or cross-generation invalidation storms.
- Preserve generation upper-bound and schema pruning across `ParquetArchiveReader`, `OscarTieredObsStore`, `ArchiveCatalog`, and `JsonCqlEvaluator`:
  - `GenerationSummary` / `isGuaranteedZeroMatch(...)` must continue pruning zero-match generations in memory before acquiring a DuckDB session.
  - Keep `JsonCqlEvaluator.SummaryCounterSpec` in lockstep with `oscar_archive_schema` (`TestArchiveLifecycleInvariants.statisticsAndReportCqlQueriesMapToExactSummaryCountersAndV2Masks`). Never use bare `COALESCE(s.<new_col>, 0)` for a newly added nullable summary column — guard pre-v2 rows with `COALESCE(s.summary_version, 0) >= 2`, version new `base_summary_mask` bits behind `JsonCqlEvaluator.BIT_MASK_V2` (`1 << 30`), and guard sparse omitted `RAW_TELEMETRY` rows via `JsonCqlEvaluator.isZeroExprOnOmittedTelemetryRow(...)`.
  - Always retain `s.generation_id = ANY (?::uuid[])` chunked in `2,048`-UUID batches (`SUMMARY_GENERATION_BATCH_SIZE`) in summary catalog queries.
  - Preserve `EVENT_QUERY_PROFILES` pruning (`resolveAllowedProfilesForQuery` + `JsonCqlEvaluator.canMatchRecordSchema`, including scalar `SimpleComponent` handling with conservative fail-open for `DataChoice`, `DataArray`, `NOT`, `<>`, and `= null`) and `oscar_archive_stream_catalog` + `oscar_archive_generation_window_end_desc_idx` `O(1)`/`O(log N)` cold `latest` resolution.

### 1.5 PostgreSQL 19 Native Layout, Spatial Catalog & Zero Anonymous Volumes
- Keep native versioned `PGDATA=/var/lib/postgresql/19/docker` mounted on named volumes (`--data-checksums`, zero anonymous Docker volumes, zero `/var/lib/postgresql` tmpfs masks).
- Keep WGS-84 spatial envelope acceleration ([`SpatialEnvelopeExtractor`](persistence/sensorhub-datastore-postgis/src/main/java/org/sensorhub/impl/datastore/postgis/archive/SpatialEnvelopeExtractor.java)) strictly in nullable catalog columns (`oscar_archive_schema.min_lat/max_lat/min_lon/max_lon` and `oscar_obs_latest.latest_lat/latest_lon/latest_alt`) powering `listGenerationsIntersectingBbox`, `pruneDisjointSpatialGenerationsAndStreams`, and `selectLatestSpatialPositions` with **zero spatial SQL indexes** and zero allocation on fixed non-spatial portal payloads.
- Keep `archive_mode=off` (no external WAL archive command or PITR) inside disposable sandboxes, integration test containers, and single-snapshot deployments; ephemeral Training Sandbox instances (`:8444`) run `storageMode = "PARQUET_PRIMARY"` with `enabled = false` and zero staging partitions.

### 1.5b Autovacuum & Monthly Defragmentation Non-Goals
- **Do NOT tighten `autovacuum_vacuum_scale_factor` on `oscar_event_locator`:** `ArchiveCatalog.ensureAutovacuumReloptions` intentionally configures aggressive per-table autovacuum reloptions strictly on the 3 small/hot catalog tables (`oscar_archive_schema`, `oscar_obs_overlay` + TOAST, `oscar_obs_stage_owner`). `oscar_event_locator` is a 10-year `800 MB`–`2 GB` (`3.67M+`-row, `324 MB` PK-index) table where `4x` more frequent full-index vacuum sweeps amplify NVMe wear, WAL/USB-backup delta volume, and Windows WSL 2 VHDX slack. Dead-tuple spikes on `oscar_event_locator` indicate excessive `MONTHLY_EVENTS` defrag churn, not autovacuum misconfiguration.
- **Keep `MONTHLY_EVENTS` defragmentation strictly bounded:** Keep `DAILY_EVENTS` defrag at `24h` / `128` overlays (`DAILY_DEFRAG_OVERLAY_SETTLED_AGE` / `DAILY_DEFRAG_OVERLAY_THRESHOLD`), and keep `MONTHLY_EVENTS` defrag at `>= 72h` (`7d` default, `MONTHLY_DEFRAG_OVERLAY_SETTLED_AGE`) and `>= 256` overlays (`MONTHLY_DEFRAG_OVERLAY_THRESHOLD`), enforced mechanically by `TestYear10ScaleHardeningUnit`. Lowering monthly defrag to `64` overlays at `24h` caused `~2,750x` write amplification (`176k` rows / `31k` locators rewritten twice in `2.5h`).
- **Do NOT gate defrag on `g0.activated_at <= now - ...` or `MAX(ov.updated_at) <= cutoff`:** `g0.activated_at` uses PostgreSQL wall-clock time (diverges from injected Java `Instant now` in time-travel tests and freshly consolidated generations), and `MAX(ov.updated_at)` permanently starves a month if even 1 event/day trickles in.

### 1.6 Localization & Repository Hygiene
- Any `@DisplayInfo` label/description added to a PostGIS `*Config` class must maintain 4-locale parity (`ConfigMessages{,_es,_fr,_el}.properties`), verified by `PostgisConfigI18nTest`.
- Never commit private RFC1918 lab IP addresses, internal hostnames, credentials, secrets, `.DS_Store`, or IDE scratch files.

---

## 2. Required Verification Commands

`ORNL/osh-addons` is compiled and tested as part of the [`ORNL/oscar`](https://github.com/ORNL/oscar) Gradle composite workspace (`include/osh-addons`). Run these commands from the **`ORNL/oscar` workspace root** before opening or updating any PR:

### 2.1 Self-Contained PostGIS / Archive / DuckDB Unit Suite (No Live PostgreSQL Required)
```bash
./gradlew --no-parallel \
  :sensorhub-datastore-postgis:test \
  --tests org.sensorhub.impl.datastore.postgis.TestTieredArchiveConfiguration \
  --tests org.sensorhub.impl.datastore.postgis.TestParquetArchiveReader \
  --tests org.sensorhub.impl.datastore.postgis.archive.TestDuckDbResourcePolicy \
  --tests org.sensorhub.impl.datastore.postgis.archive.TestArchiveLifecycleInvariants \
  --tests org.sensorhub.impl.datastore.postgis.archive.TestCqlMutatedGenerationCountCache \
  --tests org.sensorhub.impl.datastore.postgis.archive.TestSpatialEnvelopeExtractor \
  --tests org.sensorhub.impl.datastore.postgis.archive.TestYear10ScaleHardeningUnit \
  --tests org.sensorhub.impl.datastore.postgis.database.TestOscarTieredModuleProvider \
  --tests org.sensorhub.impl.datastore.postgis.database.TestPostgisDatabaseConfig \
  --tests org.sensorhub.impl.datastore.postgis.TestParameterizedQueryBuilder \
  --tests org.sensorhub.impl.datastore.postgis.PostgisConfigI18nTest \
  --tests org.sensorhub.impl.datastore.postgis.SerializerUtilsSchemaEvolutionTest \
  --tests org.sensorhub.impl.datastore.postgis.store.obs.TestObservationKeysetIterator \
  --tests org.sensorhub.impl.datastore.postgis.store.obs.TestLazyTieredStreamLifecycle \
  --tests org.sensorhub.impl.datastore.postgis.connection.TestCancellableConnectionScope
```

### 2.2 Live PostgreSQL 19.0 + PostGIS 3.7.0 Integration Suite
When modifying SQL queries, catalog schema/migrations, staging/export/compaction pipelines, or `commandstatus` pushdown, run against a disposable `postgis/postgis:19-3.7` container (`POSTGRES_DB=gis`, `POSTGRES_USER=postgres`, `POSTGRES_PASSWORD=postgres` on `localhost:5432`, `archive_mode=off`):

```bash
OSCAR_IT_ARCHIVE_DIR=/tmp/oscar-tiered-storage-archive \
OSCAR_IT_EXPECTED_ZONE=UTC \
TZ=UTC \
./gradlew --no-parallel \
  :sensorhub-datastore-postgis:test \
  --tests org.sensorhub.impl.datastore.postgis.TestDisposableTieredPostgresIntegration \
  --tests org.sensorhub.impl.datastore.postgis.archive.TestMultiTierParquetCompactionIntegration \
  --tests org.sensorhub.impl.datastore.postgis.PostgisCommandStatusStreamingTest \
  --tests org.sensorhub.impl.datastore.postgis.TestPostgisCommandStore
```

### 2.3 Companion Add-On Tests & Full Compile Check
When touching MQTT WebSocket proxying or FFmpeg/HLS video modules, also run:

```bash
./gradlew --no-parallel \
  :sensorhub-service-mqtt-hivemq:test \
  --tests org.sensorhub.impl.service.hivemq.TestWebSocketProxyDisconnect \
  :sensorhub-driver-ffmpeg:test \
  --tests org.sensorhub.impl.sensor.ffmpeg.controls.FileControlPublicationTest \
  --tests org.sensorhub.impl.sensor.ffmpeg.MediaMtxSidecarManagerTest \
  --tests org.sensorhub.impl.sensor.ffmpeg.FFMPEGSensorReconnectTest \
  --tests org.sensorhub.impl.sensor.ffmpeg.controls.hls.HlsStreamHandlerTest \
  --tests org.sensorhub.impl.sensor.ffmpeg.outputs.FileOutputTimestampNormalizerTest \
  --tests org.sensorhub.mpegts.MpegTsProcessorTranscodeTimingTest

./gradlew assemble -x osgi
```
