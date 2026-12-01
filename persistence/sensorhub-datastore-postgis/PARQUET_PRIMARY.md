# Parquet-Primary Observation Mode (`v4.0.0`)

`PARQUET_PRIMARY` is the **sole supported tiered observation storage mode** in
OSCAR `4.0.0` (`OscarTieredObsSystemDatabase`). Legacy `StorageMode.HOT_RETENTION`
is `@Deprecated` and fails closed at startup in `TieredArchiveConfig.validate()`
and `archiveCutoff()` (retaining `hotRetentionDays`, `intervalMinutes`, and
`rollbackGraceDays` only as inert JSON config-deserialization fields). Ephemeral
Hands-On Training Sandbox instances (`oscar-sandbox` on `:8444`) also run
`"storageMode": "PARQUET_PRIMARY"` with `"enabled": false`, supporting full
ephemeral CRUD with zero staging partitions and zero legacy GIN indexes, while
ordinary non-tiered PostGIS stores remain unaffected.

## Storage Architecture: Split-at-Export, Live-Only `dailyFile` + Event-Only Multi-Tier Compaction

In `PARQUET_PRIMARY`, **25** persisted operational, evidentiary, mobile, OCR,
and EML outputs commit into a short-lived, crash-recoverable 30-minute landing
layer (`oscar_obs_stage_partition`, `immutableStageWindowMinutes = 30`, `< 60`
minute staging residence SLO), while `"dailyFile"` is configured in
`archive.liveOnlyOutputNames: ["dailyFile"]` (`OscarTieredObsStore.add()`
short-circuits live-only streams in `O(1)` before `BigId` allocation, JSON
serialization, or PostgreSQL writes — `0` PostgreSQL rows, `0` WAL, `0` Parquet
rows — while ConSys MQTT continues streaming live frames and
`DailyFileJournalService` serves both today's unsealed journal and published
daily CSVs via `/buckets/dailyfiles/dailyfile-slice`). `TieredArchiveConfig.validate()`
automatically upgrades unmodified pre-`4.0` 26-output configurations in memory
at startup while keeping historical `dailyFile` and `RAW_GATED` Parquet
generations 100% readable (`union_by_name=true`). When each 30-minute UTC
window closes and clears `parquetPrimaryArchiveDelayMinutes` (default `5`
minutes), `ArchiveExporter` streams rows zero-spill directly off each pruned
child table's `osg_*_time_id_asc_idx` index through a file-backed DuckDB
`1.5.6.0` session and native `DuckDBAppender` into two strictly complementary
Parquet V2 profiles:

| Profile | Streams Included | Share of 50-Lane Rows | Parquet V2 Format & Indexing | Write Amplification | Compaction Lifecycle |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`RAW_EVENTS`** (`archive_version = 2`) | **9** searchable event/summary streams: `occupancy`, `alarm`, `adjudication`, `report`, `vehicleOcr`, `emlAnalysis`, `tamper`, `siteStatistics`, `nationalSummary` | `~1.9%` (`~150k` rows/day, `~1.8 MiB/day`) | 20 columns (11 base + 9 projected scalar columns), `ROW_GROUP_SIZE = 8192`, Split-Block Bloom filters (`0.01` FPR), full `oscar_archive_schema` summary counters, selective `ocr_bloom` | Compacted (`~1.8 MiB/day`) | Compacted at Day-1 into `DAILY_EVENTS`, then consolidated at Month+15d into `MONTHLY_EVENTS` |
| **`RAW_TELEMETRY`** (`archive_version = 2`) | **16** non-event persisted streams (exact complement via `ANY(ARRAY(SELECT id FROM obs_datastreams ...))`): `gammaCounts`, `gammaThreshold`, `neutronCounts`, `connectionStatus`, `occupancyStatus`, `emlScanContextual`, `emlContextual`, `setupGamma`, `setupNeutron`, `speed`, `backgroundReport`, `foregroundReport`, `status`, `location`, `KromekDetectorRadiometricsV1Report`, `KromekSerialRadiometricStatusReport` | `~98.1%` (`~7.9M` rows/day, `~165k` rows/30m window on 50 lanes — `~35%` lower than pre-`4.0` `255.6k` after moving `dailyFile` to `liveOnlyOutputNames`) | 11 base columns, `ROW_GROUP_SIZE = 65536`, ZSTD level 6, `effectiveTelemetryExportUncompressedBytes = 128 MiB` (at `256 MiB` DuckDB limit), `ocr_bloom = NULL` | **`1.0x` (Written once, NEVER rewritten)** | Permanent immutable 30-minute Parquet V2 files (1 file per 30m window on 50 lanes) |
| **`DAILY_EVENTS`** (`archive_version = 2`) | Event streams compacted from sealed `RAW_EVENTS` (`window_end <= now - 2h`, `activated_at <= now - 2h`) | `~1.9%` | 20 columns, `ROW_GROUP_SIZE = 8192`, Split-Block Bloom filters (`0.01` FPR), folds settled overlays (`>= 2h`), explicit rollover ceilings (`1,000,000` rows / `192 MiB` uncompressed) | Event tier only | Consolidated into `MONTHLY_EVENTS` once month ends + 15d (`DAILY_EVENTS.activated_at <= now - 7d`) |
| **`MONTHLY_EVENTS`** (`archive_version = 2`) | Event streams consolidated from sealed `DAILY_EVENTS` | `~1.9%` | 20 columns, `ROW_GROUP_SIZE = 16384`, Split-Block Bloom filters (`0.01` FPR), folds settled overlays (`>= 7d`), explicit rollover ceilings (`1,000,000` rows / `192 MiB` uncompressed), independent per-part defrag (`>= 64` settled overlays `>= 7d`) | Event tier only | Long-term monthly Parquet V2 event bundles (`date=YYYY-MM-01/profile=MONTHLY_EVENTS/`) |
| **`RAW_GATED`** / **`DAILY_TELEMETRY`** (Legacy Archive Read Compatibility) | Historical pre-`4.0` `RAW_GATED`, `DAILY_TELEMETRY`, and archived `dailyFile` Parquet generations | N/A | Read-only transparent compatibility (`union_by_name=true` with V2 projected columns) | `1.0x` (Never triggers upgrade rewrite storm) | Preserved in place; retryable pre-upgrade `RAW_GATED` jobs drain cleanly before new split exports |

### Why High-Rate Telemetry Is Never Re-Compacted & Why `dailyFile` Is Live-Only

High-rate `1 Hz` telemetry streams (`gammaCounts`, `gammaThreshold`,
`neutronCounts`, `connectionStatus`, `occupancyStatus`, and mobile radiometric
streams) account for `> 98%` of all persisted rows on a 50-lane site, yet
operational queries only ever read them for narrow 15-second to 5-minute
event-inspection chart windows (`1-2` 30-minute files at most). Exporting them
directly into one right-sized Parquet V2 `RAW_TELEMETRY` file per 30-minute
window eliminates `2x` write amplification, removes sustained background
DuckDB/9p I/O pressure on constrained hosts (especially Windows 11 + WSL 2),
and keeps `oscar_archive_schema` completely free of compaction churn. Meanwhile,
raw vendor `dailyFile` frames are already durably captured pre-parse in
`DailyFileJournalService` (`CRC32C` write-ahead segments + midnight CSV/manifest
publication) and streamed live over ConSys MQTT, so short-circuiting `dailyFile`
via `liveOnlyOutputNames` eliminates `~35%` of PostgreSQL WAL, stage-partition,
and Parquet row volume without losing live UI feeds or historical slice queries.

## Storage Contract, Zero-Spill Export & Hot-Path Invariants

- **Crash-recoverable landing tier & direct child batch ingestion:** PostgreSQL
  commits persisted observations into LOGGED, UTC-aligned 30-minute physical
  staging children (`osg_*`) keyed by detector `phenomenon_time`. Confirmed
  routes are cached in memory (`oscar_obs_storage_route`), multi-row batches
  insert directly into target `osg_*` child tables (`~1.49 ms` per 64-row batch,
  bypassing per-row PL/pgSQL parent triggers), strictly-new live batches skip
  `reconcileProtectedObservations()`, `obs_datastreams` time-range updates are
  throttled in Java (`55 s` cadence), JSON ingestion parses single-pass via
  `SerializerUtils.readDataBlockFromJson()`, and pgJDBC HikariCP connections
  enable server-prepared statement caching (`prepareThreshold=3`,
  `preparedStatementCacheQueries=256`, `preparedStatementCacheSizeMiB=5`).
  Detector clocks farther ahead than `maximumFuturePhenomenonSkewMinutes`
  (default `5`) are rejected before routing.
- **Zero-spill window-first split-at-export:** `OscarTieredObsSystemDatabase.runArchiveCycle()`
  drains any pre-upgrade retryable `RAW_GATED` job first, then exports the
  oldest completed window's `RAW_EVENTS` and `RAW_TELEMETRY` back-to-back
  before advancing to the next window. Both `ArchiveExporter` and
  `nextArchiveWindowStart` query pruned `osg_*` child tables directly (avoiding
  `UNION ALL` and `LEFT JOIN obs_datastreams`) using
  `o.datastreamid = ANY (ARRAY(SELECT id FROM obs_datastreams ...))` and
  `ORDER BY o.phenomenontime ASC NULLS FIRST, o.id ASC`, streaming straight off
  `osg_*_time_id_asc_idx` with **`0.00 MiB` PostgreSQL temp spill** (cutting
  shared-buffer hits `12.3×`). Because the event and non-event datastream ID
  predicates form an exact mathematical partition of staged streams, a renamed
  or deleted datastream label can never strand staged rows.
- **Zero-temp-table activation, manifest-last publication & whole-child retirement:**
  Every generation uses a transactionally claimed `oscar_archive_job`, `.partial`
  files, file and directory `fsync`, atomic rename, single-connection
  `verifyHotColdParity()` SHA-256 + row/ID verification, bounded `5,000`-row
  `UNNEST` + cryptographic `sha256` optimistic concurrency verification into
  `oscar_obs_stage_owner` (completely eliminating session-local `pg_temp`
  activation temporary tables and staging DuckDB Parquet rows before borrowing a
  PostgreSQL connection), and manifest-last publication. Once every row in a staging child has a parity-verified owner,
  PostgreSQL detaches and drops the complete staging relation (`DROP TABLE`) —
  eliminating high-volume row `DELETE`s and autovacuum bloat.
- **DuckDB `1.5.6.0` bounded 2-slot reusable read-session pool:** Inside the
  hard `2`-session concurrency cap (`256 MiB` memory limit, `2` threads,
  `4,096 MiB` spill cap), `DuckDbResourcePolicy` pools up to `2` clean read-only
  DuckDB connections (`90 s` idle TTL) for interactive and background cold reads
  while automatically discarding and recreating any session that experiences
  query cancellation, `SQLException`, or dirty temp state. Export and compaction
  writes continue using dedicated `openFileBacked(...)` sessions.
- **Deduplicated `oscar_obs_latest` schemas, TTL caches & v5-gated startup:**
  `oscar_obs_latest` deduplicates SWE JSON schemas via `schema_sha256` into
  `oscar_obs_schema_catalog`, `latestWindowEnd` and
  `countObservationMutationBreakdownCached` use epoch-invalidated TTL caches,
  `ArchiveCatalog.migrate()` is gated by catalog schema version `v5`, and
  `stageLegacyAllowlistedRowsBatch()` latches once caught up so steady-state
  ticks perform zero redundant catalog or parent-table probes.
- **Projected V2 scalar columns & Bloom filters:** `RAW_EVENTS`, `DAILY_EVENTS`,
  and `MONTHLY_EVENTS` pre-extract 9 scalar columns in Java
  (`ProjectedEventColumns`: `ocr_norm`, `occ_obs_id`, `event_id`, `adj_code`,
  `adj_count`, `gamma_alarm`, `neutron_alarm`, `max_gamma`, `max_neutron`) and
  write Parquet V2 with Split-Block Bloom filters (`0.01` FPR). `JsonCqlEvaluator`
  pushes scalar CQL predicates directly onto these columns while preserving
  `union_by_name=true` fallback for legacy `RAW_GATED` files.
- **Bounded-memory rollover & disjoint multi-part compaction:**
  `ArchiveCompactionManager` clusters overlapping source generations
  (`clusterOverlappingSources`), streams source reads in `50,000`-row chunks,
  spills intermediate chunks through `DuckDbResourcePolicy.ScratchDirectory` so
  JVM heap stays `< 20 MiB` and `<= 1` DuckDB session is held at any instant,
  and enforces explicit part rollover ceilings
  (`effectiveCompactionPartMaxRows() = 1,000,000` rows,
  `effectiveCompactionPartUncompressedBytes() = 192 MiB` uncompressed =
  `~16-32 MiB` ZSTD Parquet, with a `2x` hard cap for pathological equal
  timestamps). Rollovers split on strict `phenomenon_time` boundaries so
  multi-part `DAILY_EVENTS` and `MONTHLY_EVENTS` receive strictly disjoint
  `[window_start, window_end)` intervals and can be independently defragmented.
- **Transactional swap, overlays, holds, and online-backup safety:**
  Compaction verifies an order-independent 576-bit SHA-256 multiset digest
  across all target parts before committing an atomic PostgreSQL swap that
  remaps `oscar_obs_latest`, `oscar_event_locator`, unsettled
  `oscar_obs_overlay` rows, and `oscar_tombstone` rows, folds settled overlays,
  zeroes `row_count` on superseded `DELETING` rows immediately, honors legal
  `oscar_retention_hold` locks and active reader pins, and retains superseded
  files on disk for `compactionUnlinkGraceMinutes` (default `15` minutes) for
  online `pg_basebackup` consistency.
- **Self-healing stale `.partial` cleanup:** During
  `drainDeletingGenerations(now)`, when no `EXPORTING` job is active,
  `sweepStaleUnregisteredPartials` removes unregistered `.partial` files older
  than `2` hours (`7200` seconds) and prunes empty `profile=` / `date=`
  directories, keeping `oscar.sh archive verify` continuously clean while
  failing closed on any file whose UUID appears in `oscar_archive_generation`.
- **Metadata acceleration, sparse `RAW_TELEMETRY` catalog & `O(1)`/`O(log N)` cold `latest`:**
  - `oscar_obs_latest` serves `resultTime=latest` / `phenomenonTime=latest` in
    `< 1 ms`, backed by the fixed-size `O(datastreams)`
    `oscar_archive_stream_catalog` (`min_window_start`, `max_window_end`,
    `has_telemetry_profile`) and the partial descending index
    `oscar_archive_generation_window_end_desc_idx (store_key, id_scope, window_end DESC, id) WHERE state IN ('ACTIVE','SEALED')`
    so `loadVerifiedColdLatestByDataStream` and `latestWindowEnd` stay `O(1)` /
    `O(log N)` even across 10 years of uncompacted `RAW_TELEMETRY` generations
    and offline lanes.
  - `oscar_archive_schema` stores 26 exact per-generation, per-datastream
    summary counters in a single-pass zero-bloat `INSERT`
    (`summary_version = 2`, encoding zero-valued counters sparsely via
    `NULLIF(count, 0)` into PostgreSQL's 1-bit NULL bitmap) plus selective
    256-byte `ocr_bloom` + min/max zone-maps (`NULL` on `RAW_TELEMETRY`, 1-byte
    sentinel on non-OCR event streams).
  - For write-once `RAW_TELEMETRY` generations, all-zero non-spatial telemetry
    streams (~99.93% of telemetry stream-generation pairs) are **omitted from
    `oscar_archive_schema`** (`telemetry_summary_complete = true`) and
    deduplicated into the tiny `oscar_archive_stream_set` table (4-byte
    `oscar_archive_generation.telemetry_stream_set_id` FK storing sorted
    `datastream_ids[]` and parallel `schema_sha256s[]` pointing into
    `oscar_archive_schema_blob`), while streams carrying any non-zero
    fault/alarm/tamper counter or WGS-84 spatial bounds still write sparse
    `oscar_archive_schema` rows. This cuts 10-year `oscar_archive_schema` +
    index growth by **~99.9%** (`~18 GiB` -> `~13 MiB`), resolves cold
    telemetry schemas purely in PostgreSQL with zero `schemas.json.gz` disk
    opens (retaining `generation-<uuid>.schemas.json.gz` as an immutable
    SHA-256-verified recovery sidecar), and keeps 10-year fault counts at
    **0 DuckDB opens**.
  - `oscar_event_locator` indexes `eventId`, and `oscar_archive_id_block`
    prunes point lookups before opening Parquet.
- **Measured 50-Lane PostgreSQL 19 Catalog Footprint (`17,520` `RAW_TELEMETRY` Generations × `370` Streams = 1 Full Year):**
  - `oscar_archive_schema` (heap + PK + `datastream_idx`): **`1.27 MiB/yr`** (~`13–25 MiB` over 10 yr vs. `~18 GiB` prior — **99.93% smaller**).
  - `oscar_archive_generation` (heap + all indexes incl. `window_end_desc_idx`): **`13 MiB/yr`** (~`130 MiB` over 10 yr; 4-byte `telemetry_stream_set_id` FK avoids inline array TOAST).
  - `oscar_obs_latest` (`152 KiB`), `oscar_archive_stream_catalog` (`96 KiB`), `oscar_archive_stream_set` (`48 KiB`), `oscar_archive_schema_blob` (`< 512 KiB`): **fixed `O(datastreams)` / `O(unique schemas)` forever**.
  - Verified `EXPLAIN (ANALYZE, BUFFERS)` query times across 1 full year (`17,520` generations): `loadVerifiedColdLatestByDataStream` (50 active + 1 offline-11-months stream) **`0.299 ms`** (`17` shared buffer hits, both anti-joins skipped), `latestWindowEnd` **`0.095 ms`**, `candidatesInitialClusters` descending `LIMIT 20` **`0.032 ms`** (`5` shared buffer hits).
- **Multi-year hygiene & interactive query isolation:**
  - `ArchiveCatalog.reindexMutableTables()` applies bloat-gated online
    `VACUUM (ANALYZE)` + `REINDEX TABLE CONCURRENTLY` to both
    `oscar_archive_schema` and `oscar_obs_overlay` (preventing dead TOAST/index
    bloat on adjudication/EML overlay updates without full-table locks).
  - `PostgisCommandStoreImpl.purgeCompletedTransientCommandsBefore(...)` prunes
    transient non-adjudication commands/statuses in bounded batches (`5,000`
    rows/cycle) using non-blocking `VACUUM (ANALYZE)` (never `VACUUM (FULL)` on
    immutable `adjudicationControl` audit tables).
  - `ParquetArchiveReader.queryOperationName(filter, generations)` routes wide
    uncompacted `RAW_TELEMETRY` scans (`> 96` generations / `> 48` hours) to
    `"cold-telemetry-wide-query"` inside `DuckDbResourcePolicy`'s
    background-capped admission tier so interactive Event Log, Dashboard, and
    Adjudication queries always retain at least one free DuckDB session permit.

## Developer Anti-Regression Guide

Future contributors modifying CQL filters, statistics/report queries, summary
counters, export/compaction pipelines, or DuckDB operations **must** uphold the
following invariants:

1. **CQL <-> Summary Counter Lockstep (`StatisticsOutput` / `ReportDataAggregator`):**
   - Every CQL predicate executed across high-volume telemetry streams
     (`gammaCounts`, `neutronCounts`, `occupancyStatus`, `alarm`) must map to
     an exact `JsonCqlEvaluator.SummaryCounterSpec` backed by columns in
     `oscar_archive_schema`, populated in both
     `ArchiveCatalog.populateGenerationSummariesAndLatest` and
     `ArchiveCompactionManager.StreamStatsAccumulator`.
   - Even a minor string mismatch (for example, matching `"Fault - Neutron"`
     instead of `"Fault - Neutron High"`, or omitting
     `alarmCategoryCode = 'Gamma'` / `'Neutron'`) causes `summaryCounterSpec()`
     to return empty for the entire `OR` predicate (`faultCQL`), forcing every
     hourly `StatisticsOutput` tick and Report query to full-scan 30 days of
     `RAW_TELEMETRY` (`135M+` rows, `> 5` minutes) in DuckDB and hold live
     `cold-cql-count-*` scratch directories.
   - Whenever adding or changing a CQL filter in `StatisticsOutput` or
     `reports/helpers/Utils`, add an assertion to
     `TestArchiveLifecycleInvariants.statisticsAndReportCqlQueriesMapToExactSummaryCountersAndV2Masks`
     proving an exact `SummaryCounterSpec` and summary-mask coverage.
2. **Adding New Nullable Summary Columns Safely (Zero False Pruning & Fast Upgrades):**
   - Never use bare `COALESCE(s.<new_col>, 0)` as `SummaryCounterSpec.upperBoundExpr()`
     for a nullable column added after initial archive creation: legacy
     pre-backfill rows (`summary_version IS NULL`) with `summary_populated = true`
     and `<new_col> IS NULL` would evaluate to `0` and be falsely pruned as
     zero-match generations. For compact `summary_version >= 2` rows (where zero
     counters are stored sparsely as `NULL`), guard both expressions cleanly:
     `(CASE WHEN COALESCE(s.summary_version, 0) >= 2 THEN COALESCE(s.<new_col>, 0) ELSE COALESCE(s.<new_col>, COALESCE(s.row_count, 0)) END)`
     for `upperBoundExpr` and
     `(s.summary_populated AND (COALESCE(s.summary_version, 0) >= 2 OR s.<new_col> IS NOT NULL))`
     for `exactReadyExpr`, and guard legacy SQL/DuckDB backfill predicates with
     `COALESCE(s.summary_version, 0) < 2`.
   - **Never run unbounded full-table `UPDATE`s or multi-file DuckDB backfills
     synchronously during `ArchiveCatalog.migrate()` or `OscarTieredObsStore`
     startup (`ModuleRegistry.loadAllModules` enforces a hard `60-second`
     datastore startup timeout).** On multi-week/multi-year upgrades
     (`> 64` catalog generations), a full-table `UPDATE oscar_archive_schema`
     across millions of rows exceeds `60 s`, throws `TimeoutException`, rolls
     back the transaction, and puts `oscar` into an infinite crash-loop. Gate
     inline `migrate()` / constructor zero-fills to tiny archives
     (`<= 64` generations via `hasAtMostGenerations(64)`), and drain larger
     upgrades in bounded newest-first committed batches on
     `oscar-base-summary-backfill` (`backfillPendingSchemaUpgradeColumnsBatch(128)`
     combining all column updates into one pass per batch using
     `oscar_archive_schema_blob` hash lists, followed by
     `backfillGenerationSummariesBatch` and
     `backfillExtendedSummaryCountersBatch`), latching each completed phase so
     steady-state 1-minute maintenance ticks execute zero `oscar_archive_schema`
     scans once caught up.
   - Backfill remaining eligible pre-upgrade generations via a targeted
     read-only DuckDB aggregation (`read_parquet([...], filename=true,
     union_by_name=true)` filtered by `WHERE datastream_id IN (...)` and
     pre-gated by `contains(result_json, ...)` before `json_extract_string`) in
     bounded chunks (e.g., `16` files per session) — never via per-generation
     full-row Java staging (`stageExportedRows`).
   - Register every background DuckDB operation name (such as
     `"summary-backfill"`, `"archive-compaction"`, `"cold-cql-count"`) in
     `DuckDbResourcePolicy.AdmissionController.isBackgroundCountOperation(...)`
     so background work always leaves one of the two DuckDB session permits
     available for interactive UI/API queries and exports. Because all
     background operations share that single background permit, background
     backfill loops **must** distinguish `SQLTransientException` busy timeouts
     from "no work remaining" and retry with backoff rather than exiting
     prematurely while startup `StatisticsOutput` runs; also pre-filter in
     `WHERE` (only for columns still `NULL` in the chunk) so non-matching
     telemetry rows never enter DuckDB `GROUP BY` hash aggregates.
3. **Versioned `base_summary_mask` Bitmask Evolution:**
   - Overlay and tombstone rows persist a compact 4-byte `base_summary_mask`
     computed by `JsonCqlEvaluator.computeSummaryMask(resultJson)`. Whenever
     adding new summary bits (e.g., `BIT_FAULT_NEUTRON_HIGH`,
     `BIT_ALARM_CAT_GAMMA`, `BIT_ALARM_CAT_NEUTRON`), guard them behind a
     non-negative version marker bit (`BIT_MASK_V2 = 1 << 30`). Legacy pre-upgrade
     masks lacking the version marker must return `Optional.empty()` for the new
     predicates (triggering lazy on-demand backfill and upgrade in
     `OscarTieredObsStore.resolveMutatedBaseMatchCountsByGeneration` and
     `ArchiveCatalog.backfillMutatedBaseSummaries`) while continuing to answer
     all legacy predicates directly with zero Parquet I/O.
4. **Mixed V1/V2 Parquet Reads & Bounded Memory (`256 MiB` DuckDB Cap):**
   - Always pass `union_by_name=true` when calling DuckDB `read_parquet([...])`
     across multiple generations so 11-column (`RAW_GATED`, `RAW_TELEMETRY`)
     and 20-column (`RAW_EVENTS`, `DAILY_EVENTS`, `MONTHLY_EVENTS`) Parquet
     files combine without schema mismatch errors.
   - Always use `DuckDbResourcePolicy.openFileBacked(...)` with native
     `DuckDBAppender` (never in-memory `jdbc:duckdb:` or multi-row SQL `VALUES`
     inserts) for large export/compaction writes, and spill multi-generation
     merge chunks through `DuckDbResourcePolicy.ScratchDirectory` to avoid
     DuckDB native OOMs under `256 MiB` `memory_limit`.
   - Never route high-frequency telemetry streams into `RAW_EVENTS` /
     `DAILY_EVENTS` / `MONTHLY_EVENTS`, and never allocate `ocr_bloom` bytes on
     `RAW_TELEMETRY` (`ocr_bloom` must remain `NULL`).
5. **Windows 11 + WSL 2 `9p`/`drvfs` Safe Staging (Zero Linux NVMe Write Amplification):**
   - On Windows 11 + WSL 2, `/var/lib/oscar/archive` is a Windows NTFS `9p`
     bind mount while `/var/lib/oscar/duckdb-tmp` is native Linux `ext4`.
     DuckDB's C++ Parquet reader issues `>= 64 KiB` `pread` syscalls that can
     fail with `IOException: Cannot allocate memory` (`ENOMEM`) on `9p`.
     Every code path that passes archive Parquet files to DuckDB (readers,
     compaction, activation, verification, and summary backfill) **must**
     gate local staging strictly on `ParquetArchiveReader.isPathOn9pMount(...)`:
     when `isPathOn9pMount(...)` is `true`, stage files into the local `ext4`
     `operationDirectory` (or `Local9pParquetCache`) using
     `ArchiveExporter.stageToLocalDirectory(...)` (16 KiB bounded reads) before
     calling `read_parquet(...)`; when `isPathOn9pMount(...)` is `false` (native
     Linux `ext4`/`xfs`/`zfs` NVMe), read the verified archive file in place
     after symlink-escape verification so Linux deployments incur zero `3×–4×`
     staging write amplification.
6. **10-Year Scale Catalog, Summary & Bounded-Read Invariants (`175,200+` `RAW_TELEMETRY` Generations):**
   - **Never drop `s.generation_id = ANY (?::uuid[])` in summary queries:**
     `ArchiveCatalog.pruneZeroMatchSummaryCandidates`,
     `selectSummaryMatchedCandidates`, `summarizeColdCandidates`, and
     `mutatedObservationIdsByGeneration` **must** always filter by
     `s.generation_id = ANY (?::uuid[])` chunked in `2,048`-UUID batches
     (`SUMMARY_GENERATION_BATCH_SIZE = 2_048`) so bounded `7d`/`15d`/`30d`
     queries remain strictly `O(window_size)` instead of full-scanning 10 years
     (`17.5M+` rows) of `oscar_archive_schema`.
   - **Profile-scoped `oscar_archive_generation_time_idx` pruning:** Pure
     event-stream queries (`OscarTieredObsStore.resolveAllowedProfilesForDataStreams`)
     restrict catalog lookups (`candidates`, `candidatesInitialClusters`,
     `candidatesPotentiallyNewerThanResultTime`) to
     `TieredArchiveConfig.EVENT_QUERY_PROFILES` (`RAW_GATED`, `RAW_EVENTS`,
     `DAILY_EVENTS`, `MONTHLY_EVENTS`) after a one-time per-stream check
     (`ArchiveCatalog.dataStreamsWithTelemetryProfiles`) confirms no legacy
     `RAW_TELEMETRY`/`DAILY_TELEMETRY` generation holds that datastream. This
     bounds Year-10 Event Log, Dashboard, Statistics, OCR, and Report catalog
     scans to `<= 198` event generations instead of `175,200+` telemetry rows
     while preserving historical visibility if a future release promotes a
     formerly-telemetry output into `EVENT_OUTPUT_NAMES`.
   - **Exact cross-property `tamperStatus = true OR alarmState = 'Fault - ...'`
     summary pushdown:** `JsonCqlEvaluator.tamperOrFaultSummarySpec` maps the
     Viewer `StatusTable` `24h`/`7d`/`15d` fault-history `OR` filter to exact
     PostgreSQL summary counters guarded by
     `(COALESCE(s.tamper_true_count, 0) = 0 OR <faultExact> = 0)` in
     `exactReadyExpr`, serving separate `tamper` and detector-fault streams
     with zero DuckDB opens while safely falling back to DuckDB if any single
     stream ever emits both fields.
   - **Row-count prefix slicing & Top-N homogeneous-cluster fast path:** Plain
     unfiltered `LIMIT`-bounded queries (`GET /datastreams/{id}/observations?limit=N`
     with `CQLFilter == null` or `Filter.INCLUDE`) run
     `selectSummaryMatchedCandidates` with `COALESCE(s.row_count, 0)` over the
     bounded `candidatesInitialClusters` prefix so DuckDB opens only the
     minimum generation(s) needed (typically `1` file instead of `15`). Inside
     `ParquetArchiveReader.sliceWideCluster`, artificial day-by-day subdivision
     of a homogeneous identical-window wide cluster (`> 16` files sharing the
     exact same `[window_start, window_end)`) is skipped when DuckDB can push
     a bounded SQL `LIMIT <= 1,024` Top-N heap, preventing 25+ redundant
     empty-day DuckDB sessions on sparse legacy monthly partitions while still
     slicing heterogeneous clusters (`MONTHLY_EVENTS` + `DAILY_*`) and
     unbounded scans.
   - **Bloat-gated `oscar_archive_schema` nightly reindex:**
     `ArchiveCatalog.reindexMutableTables()` unconditionally reindexes the
     small mutable tables (`ONLY obs`, `oscar_obs_stage_owner`, datastreams),
     but reindexes `oscar_archive_schema` only when
     `pg_relation_size < 256 MiB`, `n_dead_tup >= 50_000`, or dead ratio
     `>= 10%` (`ArchiveCatalog.shouldReindexArchiveSchema`), avoiding
     multi-gigabyte nightly B-tree rebuilds on append-only multi-year
     `RAW_TELEMETRY` metadata while still reclaiming bloat after compactions or
     purges.

## Index Policy

On a fresh `PARQUET_PRIMARY` mutable observation table (`ONLY obs`), OSCAR
omits the redundant generic `GIN(result)` index while keeping the targeted
`jsonb_path_ops` and numeric event-filter indexes for mutable workflows. Each
30-minute staging child retains only its bounded local indexes (no JSON GIN or
event-value indexes) and releases both heap and indexes as whole OS relations
when dropped. Existing upgraded databases do not execute destructive DDL on
their base tables.

## Example Configuration

```json
{
  "archive": {
    "enabled": true,
    "storageMode": "PARQUET_PRIMARY",
    "parquetPrimaryArchiveDelayMinutes": 5,
    "immutableStageWindowMinutes": 30,
    "maximumFuturePhenomenonSkewMinutes": 5,
    "parquetPrimaryIntervalMinutes": 1,
    "maximumStagePartitionsPerCycle": 8,
    "intervalMinutes": 60,
    "maximumGenerationsPerCycle": 2,
    "maximumVerificationsPerCycle": 2,
    "maximumDeletionsPerCycle": 2,
    "maximumRowsPerGeneration": 2000000,
    "duckDbMemoryLimitMegabytes": 256,
    "duckDbThreads": 2,
    "duckDbMaximumConcurrentSessions": 2,
    "compactionUnlinkGraceMinutes": 15,
    "deleteHotAfterArchive": true,
    "rollbackGraceDays": 3,
    "outputNames": [
      "gammaCounts",
      "gammaThreshold",
      "neutronCounts",
      "setupGamma",
      "setupNeutron",
      "speed",
      "backgroundReport",
      "foregroundReport",
      "status",
      "emlContextual",
      "emlScanContextual",
      "emlAnalysis",
      "connectionStatus",
      "occupancyStatus",
      "tamper",
      "occupancy",
      "adjudication",
      "report",
      "siteStatistics",
      "nationalSummary",
      "vehicleOcr",
      "location",
      "alarm",
      "KromekDetectorRadiometricsV1Report",
      "KromekSerialRadiometricStatusReport"
    ],
    "liveOnlyOutputNames": [
      "dailyFile"
    ]
  }
}
```

Do not describe this mode as synchronous direct-to-Parquet ingestion. The
30-minute LOGGED PostgreSQL staging child supplies the crash-recoverable commit
and batch boundary before split-at-export writes immutable `RAW_EVENTS` and
`RAW_TELEMETRY` Parquet V2 generations.
