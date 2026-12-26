---
name: ecore-ducklake-quack
description: >
  Create, attach, tune, compact, back up, or troubleshoot E-CORE DuckLake 1.1
  catalogs and Quack protocol v3 servers (port 9494) on DuckDB 2.0.1+ LTS across
  Surya-III, ALCF Polaris, and the 3-node PV-S3 cluster.
---

# E-CORE DuckLake 1.1 & Quack v3 Operations

Use this skill whenever configuring, attaching, querying, compacting, migrating,
or debugging `ecore_lake` (DuckDB `2.0.1+` LTS, target `2.0.2` Jan 2027 +
DuckLake 1.1 + Quack). Never upgrade existing DuckDB 1.x ingestion/processing
environments (`ecore-weather`, `ecore-processing`, `ecore-model`,
`jobs/environment-polaris.yml`); use `environment-lakehouse.yml`
(`duckdb>=2.0.1,<2.1` — MotherDuck blocks `2.0.0`; smoke-tested on `2.0.1` with
`ducklake` `08089b16dc` and `quack` `3bc63c01f8`).

## Connection, Split-Plane & Security Rules

- **Always use split-plane `ducklake:quack:`** (never direct `quack:` for bulk
  scans, which routes Parquet I/O through the catalog host):
  ```sql
  INSTALL ducklake; LOAD ducklake;
  INSTALL quack; LOAD quack;
  CREATE SECRET quack_auth (
    TYPE quack,
    TOKEN getenv('ECORE_QUACK_TOKEN'),
    SCOPE 'quack:<host>:9494'
  );
  ATTACH 'ducklake:quack:<host>:9494' AS ecore_lake (DATA_PATH '<abs-shared-path>');
  USE ecore_lake;
  ```
- **Default port & URI:** Port **`9494`**, no `//` slashes, no `/ecore` URL path.
  DuckDB `2.0.1+` requires explicit **host and port** scoping on `CREATE SECRET`.
- **TLS & security (`duckdb-quack#325`, `#339`, `#366`):** Never rely on
  SQL-macro `quack_authentication_function` / `quack_authorization_function`
  hooks (writable by any authenticated client, no principal, CTE read-only
  bypass, `enable_external_access=false` ignored). Keep Quack strictly on a
  private VLAN firewall or behind Nginx (`proxy_buffering off`,
  `client_max_body_size 256M`, `proxy_read_timeout 600s`, HTTP/1.1 keep-alive)
  or Caddy (`flush_interval -1`, `max_size 256MB`). Treat
  `allow_other_hostname = true` as test-only. Cap `memory_limit` on 16 GB hosts
  (e.g., `10GB` on Slab-011).
- **Always call `USE ecore_lake;`** immediately after `ATTACH`.

## Storage, Flat Schemas & GeoParquet Rules

- **Catalog metadata DB:** Always Linux-local (never on `/mnt/p` or `hf://`).
- **`DATA_PATH`:** Absolute path shared by every client (e.g.,
  `/eagle/lighthouse-upr/ecore_eo_datasets/lakehouse/` or
  `s3://pvs3-ecore/lakehouse/`). Never use `/local/scratch` for multi-node jobs.
- **Flat schemas only:** Keep `raw`, `staging`, `curated` flat (avoid DuckLake
  1.1 nested schemas — MotherDuck does not yet support them or Quack!).
- **External GeoParquet registration:** Write `GEOPARQUET_VERSION 'V2'` or
  `'BOTH'` before calling `ducklake_add_data_files()` (v1 BLOBs are rejected).
  Verify **`ducklake#1805`** is patched before combining
  `ducklake_add_data_files()` with concurrent Quack writers.
- **Cross-pillar note:** Pillar 3 uses `h3` (`INSTALL h3 FROM community; LOAD h3;`,
  `h3_latlng_to_cell(lat, lon, res)` — **lat first**, integer IDs) and
  `prepared` schema between `staging` and `curated`; DuckDB Spatial Arrow
  exports omit CRS metadata (reproject to `EPSG:4326` for `lonboard`).
- **Explicit schema version:** Pass `DUCKLAKE_VERSION '1.1'` and
  `AUTOMATIC_MIGRATION false`. **DuckLake Spec 2.0** (branching, REST API,
  protected snapshots, roles; no release date yet) is irreversible — test only
  on a cloned shadow catalog!

## Quack v3 & DuckLake 1.1 Defect Guardrails

- **Pre-create all DDL once** on a single connection before parallel workers
  (`duckdb-quack#172` CTAS crashes & `CREATE TABLE IF NOT EXISTS` race).
- **`dbt-duckdb` default (`threads: 1` on Quack):** Concurrent cursors cancel
  one another (`duckdb-quack#332`, `dbt-duckdb#865/#866/#882`). Run parallel dbt
  against the PostgreSQL 17 twin or a local maintenance window. (dbt v2 Fusion
  cannot load extensions without an external `dbc` driver.)
- **Banned Python/SQL paths on Quack:** No `con.sql(q).fetchall()` or
  `PREPARE`+`EXECUTE` for DML (bind-time double execution — `#282/#374`), no
  `?`/`$1`/`executemany` (`#323`), no `Appender` (`#384`), no mixed
  local↔remote streaming scans (`#259/#371/#375`). Use `con.execute()` with
  idempotent batch writes.
- **No `ROLLBACK`-dependent recovery:** `CALL set_option(...)` and transactions
  silently fail to roll back on Quack (`ducklake#1267`). Watch `cpp-httplib`
  5 s write timeout (`#354`), backlog `5` (`#318`), heartbeat starvation
  (`#367`), and zombie queries (`#368`).
- **No enforced PK/FK/UNIQUE** or secondary indexes; avoid `_ducklake_*` column
  prefix; avoid ephemeral tables (`ducklake#1847` linear stats reload, `#1858`
  `expire_snapshots` `ObjectCache` stall, `#1924` whole-file `DELETE` stats wipe).
- **Single-threaded windowed compaction (`ducklake#1376`/`#1894`):**
  ```sql
  CALL ducklake_flush_inlined_data('ecore_lake', table_name => '<table>');
  CALL ducklake_merge_adjacent_files(
      'ecore_lake', '<table>',
      newer_than => now()::TIMESTAMP - INTERVAL 30 DAYS,
      older_than => now()::TIMESTAMP - INTERVAL 1 DAY
  );
  ```
- **Monitoring:** `PRAGMA database_size` returns `0` under Quack; use
  `ducklake_snapshots('ecore_lake')` and `ducklake_table_info('ecore_lake')`.
- **Code lineage (`AGENTS.md`):** Never require `git_commit` or code hashes
  (`code_identity` is strictly nullable / opt-in via `ECORE_RECORD_CODE_IDENTITY=1`).

## Dual-Catalog Strategy & Stop-and-Copy Backups

- **Active RQ1 twin & multi-node fallback:** `ducklake:postgres:` (**PostgreSQL
  17**, `SET ducklake_max_retry_count = 100`). DuckLake 1.1 closed PG's
  `VARIANT` inlining gap via `BYTEA` (`102×` faster 100k inlined commits,
  `80×` faster DDL). **Single-node fallback:** `ducklake:sqlite:`. **Never use MySQL.**
- **Stop-and-copy backup:** **Stop the Quack server** before running
  `COPY FROM DATABASE` on `.ducklake`, and back up **both** the SQL catalog and
  matching `DATA_PATH` Parquet prefix. Never expire snapshots referenced by
  `curated.variant_registry`.
