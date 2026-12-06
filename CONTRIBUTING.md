# Contributing to `ORNL/osh-addons`

`ORNL/osh-addons` maintains the OpenSensorHub PostGIS/`PARQUET_PRIMARY` tiered datastore, HiveMQ MQTT proxy, and FFmpeg/HLS video modules built inside the [`ORNL/oscar`](https://github.com/ORNL/oscar) multi-repository workspace.

## Before You Change Code

1. Read [`AGENTS.md`](AGENTS.md) and [`persistence/sensorhub-datastore-postgis/PARQUET_PRIMARY.md`](persistence/sensorhub-datastore-postgis/PARQUET_PRIMARY.md) to ensure your change upholds all 10-year, 50-lane storage, DuckDB concurrency, indexing, and PostgreSQL 19 invariants.
2. Review [`ORNL/oscar/AGENTS.md`](https://github.com/ORNL/oscar/blob/main/AGENTS.md) when coordinating cross-repository changes with `ORNL/osh-oakridge-modules`, `ORNL/osh-core`, or `ORNL/oscar`.

## Branch & Pull Request Workflow

1. Create a focused feature, performance, or bugfix branch from the default branch **`OSCAR`** (note: `ORNL/osh-addons` uses `OSCAR`, not `main`).
2. Build and run the required Gradle unit tests—and the disposable PostgreSQL 19.0 + PostGIS 3.7.0 integration tests for any SQL, catalog, archival, compaction, or pushdown change—from a recursive checkout of [`ORNL/oscar`](https://github.com/ORNL/oscar) using the exact commands in [`AGENTS.md`](AGENTS.md#2-required-verification-commands).
3. Maintain 4-locale parity (`en`, `es`, `fr`, `el`) in `ConfigMessages*.properties` whenever adding or editing `@DisplayInfo` annotations (`PostgisConfigI18nTest`).
4. Keep commits free of private RFC1918 lab IP addresses, internal hostnames, credentials, or secrets.
5. Open a Pull Request targeting `ORNL/osh-addons:OSCAR`, complete every item in [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md), and link any coordinated PRs in `ORNL/oscar` or `ORNL/osh-oakridge-modules`. Default-branch merges are admin-gated after review and verification.
