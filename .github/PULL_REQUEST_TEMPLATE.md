## Summary
<!-- Concise explanation of the problem solved or capability introduced, and why this approach was chosen. -->

## Related Issues / Coordinated PRs
<!-- Link tracking issues or coordinated PRs in ORNL/oscar, ORNL/osh-oakridge-modules, ORNL/osh-core, or ORNL/oscar-regression. -->
- Roadmap / Tracking Issue:
- Coordinated `ORNL/oscar` / `ORNL/osh-oakridge-modules` PR (if cross-repo):

## Non-Negotiable Storage & Scale Checklist
Verify against [`AGENTS.md`](../AGENTS.md) and [`PARQUET_PRIMARY.md`](../persistence/sensorhub-datastore-postgis/PARQUET_PRIMARY.md) before marking Ready for Review:

- [ ] **Zero Growing SQL Indexes:** No new PostgreSQL B-tree, GIN, GiST, or expression indexes added on growing observation, FOI, datastream, or command-status tables (`obs_*`, `osg_*`, `commandstatus`, etc.); cold filtering uses Parquet V2 pruning and zero-index parameterized JSON-field SQL pushdown (zero raw `?` JSONB operators in JDBC SQL).
- [ ] **DuckDB 2-Session Concurrency Cap:** No unbounded DuckDB sessions or sessions held across HTTP pagination / interactive requests; cold DuckDB acquisition stays deferred until terminal iteration (`lazyStream` / `limitAndClose`), background operations use `isBackgroundOperation(...)`, verification paths bypass the read pool (`parquet_metadata_cache=false`), and all permits/cursors/pins close deterministically in `close()`.
- [ ] **`PARQUET_PRIMARY` Sole Mode & Zero-Spill Export:** No legacy dual-mode `HOT_RETENTION` SQL archival or `oscar_obs_latest` spills reintroduced; preserves the 30-minute `osg_*` staging window, Option A split-at-export (write-once `RAW_TELEMETRY` + compacted ZSTD Parquet V2 `RAW_EVENTS`/`DAILY_EVENTS`/`MONTHLY_EVENTS`), live-only `dailyFile`, `0.00 MiB` PostgreSQL temp-disk export spill, and `60 s` startup budget.
- [ ] **Overlay-Fingerprinted Count Caching & Generation Pruning:** Preserves `CqlGenerationCountKey` overlay fingerprinting (`computeExcludedIdsDigest`), `GenerationSummary` / `SummaryCounterSpec` upper-bound pruning (`summary_version >= 2` / `BIT_MASK_V2` / `s.generation_id = ANY (?::uuid[])` batching), and `EVENT_QUERY_PROFILES` + `SimpleComponent` schema pruning without stale cache hits or false zero-pruning.
- [ ] **PostgreSQL 19 Native Layout & Zero Anonymous Volumes:** Preserves `PGDATA=/var/lib/postgresql/19/docker`, zero anonymous volumes, WGS-84 spatial catalog columns (`SpatialEnvelopeExtractor`) with zero spatial SQL indexes, and `archive_mode=off` in disposable sandboxes / integration tests.
- [ ] **Localization & Sanitization:** 4-locale `ConfigMessages*.properties` parity preserved (`PostgisConfigI18nTest`); zero RFC1918 lab IPs, internal hostnames, credentials, or secrets in code, tests, docs, or comments.

## Verification
<!-- Paste exact `./gradlew` test commands and results executed from the `ORNL/oscar` composite root. -->
- [ ] Self-contained `:sensorhub-datastore-postgis:test` unit suite passes (`AGENTS.md` Section 2.1)
- [ ] Live PostgreSQL 19.0 + PostGIS 3.7.0 integration tests pass (required for SQL, catalog, archival, compaction, or pushdown changes — `AGENTS.md` Section 2.2)
- [ ] `./gradlew assemble -x osgi` succeeds
