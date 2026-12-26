# 02 — Medallion Schema, DuckLake 1.1 SQL, dbt Setup & Data Contracts

This document defines the exact **DuckLake 1.1** catalog design, **dbt** configuration (supporting both **dbt v2 / Fusion** and legacy Python **`dbt-duckdb`**), **strictly causal SQL** for multi-variant windowing, **GeoParquet 2.0** conventions, and the **canonical plain Zarr v3 + offline Polaris bundle** contract.

> **Design basis:** Grounded in the [DuckLake Manifesto](https://ducklake.select/manifesto/), [Choosing a Catalog Database](https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database), [DuckLake 1.0](https://ducklake.select/2026/04/13/ducklake-10/), [DuckLake 1.1 (Oct 21, 2026)](https://ducklake.select/2026/10/21/ducklake-11/), [Data Inlining in DuckLake](https://ducklake.select/2026/04/02/data-inlining-in-ducklake/), and *The Essential Guide to DuckLake* (July 2025 PDF snapshot — note: where the July 2025 guide predates 1.0/1.1, such as internal column naming, MySQL warnings, and `AUTOMATIC_MIGRATION`, **the official 1.1 docs govern**).

## 1. DuckLake 1.1 Design Rules & Gotchas for E-CORE

Before writing any DDL or dbt model, honor these hard DuckLake 1.1 invariants:

1. **No enforced `PRIMARY KEY`, `FOREIGN KEY`, or `UNIQUE` constraints:** DuckLake enforces `NOT NULL` only; declarative PK/FK/UNIQUE clauses fail at parse time. Enforce uniqueness, referential integrity, causality, and split isolation in **dbt data tests** and deduplicated staging models.
2. **No secondary indexes on data columns:** Query performance comes from **hidden partitioning** (`PARTITIONED BY`), **sorted layouts** (`SORTED BY`), and **catalog-side column/file statistics** (`min`/`max`, null counts, exact string stats and `row_group_count` stored directly in the catalog in 1.1 — no Parquet footer HTTP hops required).
3. **Always run `USE ecore_lake;` after `ATTACH`:** Otherwise DDL silently writes into DuckDB's transient `:memory:` database.
4. **Reserved internal column prefix (`_ducklake_*`):** DuckLake 1.1 prefixes internal inlining metadata columns with `_ducklake_` (`_ducklake_row_id`, `_ducklake_begin_snapshot`, `_ducklake_end_snapshot`), freeing user column names `row_id`, `begin_snapshot`, and `end_snapshot` while reserving `_ducklake_*`.
5. **Opt-in catalog migration only:** Specify `DUCKLAKE_VERSION '1.1'` when creating a new pilot catalog. Never rely on implicit upgrades; back up the catalog first, then attach with `AUTOMATIC_MIGRATION true` only during a planned maintenance window.
6. **Backend caveats:** Do **not** use MySQL as a catalog backend (explicitly discouraged in official DuckLake docs). With `SQLite`, always use `sqlite:` prefix or `META_TYPE 'sqlite'`. With **Quack**, `DATA_PATH` must be an absolute shared path, `CALL ... set_option(...)` is not undone by `ROLLBACK`, `ROLLBACK` itself silently fails ([ducklake#1267](https://github.com/duckdb/ducklake/issues/1267)), and `PRAGMA database_size` returns `0`.
7. **Batch commits, pre-create DDL & avoid snapshot bloat:** Avoid per-job ephemeral tables and single-row auto-commit loops. Pre-create all `CREATE SCHEMA` / `CREATE TABLE IF NOT EXISTS` once on a single connection before spawning parallel workers ([duckdb-quack#172](https://github.com/duckdb/duckdb-quack/issues/172)). Batch commits to prevent PostHog-style dead-stats bloat ([ducklake#1847](https://github.com/duckdb/ducklake/issues/1847), [ducklake#1858](https://github.com/duckdb/ducklake/issues/1858) `ObjectCache` mutex stalls during `ducklake_expire_snapshots`).
8. **External Parquet (`GEOPARQUET_VERSION 'V2'`) & regression checks:** Any pipeline registering pre-built GeoParquet via `ducklake_add_data_files()` **must write `GEOPARQUET_VERSION 'V2'` or `'BOTH'`** (default GeoParquet v1 BLOBs are rejected). Verify [ducklake#1805](https://github.com/duckdb/ducklake/issues/1805) (conflict cleanup deleting external Parquet) is patched before combining `ducklake_add_data_files()` with concurrent Quack writers, and track [ducklake#1924](https://github.com/duckdb/ducklake/issues/1924) (whole-file `DELETE` wiping column stats).
9. **Avoid `ducklake#1376` / `#1894` overlapping sorted files:** DuckLake 1.1 supports inline `PARTITIONED BY (...) SORTED BY (...)` in `CREATE TABLE`, but parallel `INSERT` can interleave batches into overlapping key ranges ([ducklake#1376](https://github.com/duckdb/ducklake/issues/1376)). After bulk loads, run a **single-threaded windowed compaction pass** on `staging.*` so file min/max pruning ranges are disjoint.

## 2. dbt Configuration: `dbt-duckdb` (Default) vs. dbt v2 (Fusion)

Per [DuckDB Now Ships inside dbt v2 (Sep 22, 2026)](https://duckdb.org/2026/09/22/dbt-fusion), **dbt v2** (Rust Fusion engine, Sep 14, 2026) ships a built-in DuckDB ADBC driver with native `catalogs.yml` support and Parquet-backed lineage metadata (`target/info_schema/v1/`). However, **its bundled Rust/ADBC driver cannot load `httpfs`, `spatial`, or `ducklake` without manually installing an external `dbc` driver** and still warns on direct external file scans. **Default to Python `dbt-duckdb` (`1.11.x` / `1.12.x`) for Spring 2027.**

| Criterion | Python `dbt-duckdb` (`1.11.x` / `1.12.x`, **Default**) | dbt v2 (`dbt` / `dbt-oss` Fusion, **Secondary Eval**) |
| --- | --- | --- |
| **DuckLake config** | `profiles.yml` `attach:` block (supports `partitioned_by` / `sorted_by`) | Native **`catalogs.yml`** + `flags: {use_catalogs_v2: true}` |
| **SQL checking & lineage** | Compile-time Jinja; runtime SQL errors | Static SQL comprehension + `target/info_schema/v1/dbt.column_lineage` |
| **DuckDB / Quack / extensions** | Uses Conda env's `duckdb>=2.0.1` + `httpfs`/`spatial`/`ducklake`/`quack` | Bundled ADBC driver **cannot load extensions** w/o external `dbc` |
| **Quack concurrency rule** | **`threads: 1` mandatory on Quack targets** (`duckdb-quack#332`, `dbt-duckdb#865/#866/#882`); use PG 17 twin or local maintenance window for parallel builds | Re-evaluate once external `dbc` + DuckLake 1.1/2.0 REST mature |

### 2.1 Option A — dbt v2 (`dbt/dbt_project.yml` + `dbt/catalogs.yml`)

```yaml
# dbt/dbt_project.yml (design spec)
name: ecore_lakehouse
version: "0.1.0"
profile: ecore_lakehouse
flags:
  use_catalogs_v2: true
vars:
  goes_east_handoff_utc: "2025-04-04T15:10:00Z"   # Verify in Sprint 0 overlap audit!
  goes_max_age_seconds: 600                       # Matches transforms.py:340-373
  mrms_max_age_seconds: 300                       # Matches mrms.py:88-109 (5 min)
  acha_max_age_seconds: 1200                      # Matches process_parallax.py (20 min)
  split_policy: "v2_paper"                        # v2_paper | legacy_4_1_05
  split_buffer_hours: 24
  tjua_inner_disk_km: 230.0
  min_glm_granules_10m: 24                        # Out of 30 twenty-second granules
```

```yaml
# dbt/catalogs.yml (design spec — dbt v2 native DuckLake)
catalogs:
  - name: ecore_lake
    type: ducklake
    table_format: default
    config:
      duckdb:
        # Target-resolved via env vars; never hardcode tokens
        metadata_path: "{{ env_var('ECORE_DUCKLAKE_META') }}"   # e.g. quack:127.0.0.1:9494 or /nvme/.../metadata.ducklake
        data_path: "{{ env_var('ECORE_DUCKLAKE_DATA_PATH') }}"  # absolute POSIX path or s3://pvs3-ecore/lakehouse/
```

### 2.2 Option B — Legacy `dbt-duckdb` (`dbt/profiles.yml` Fallback)

```yaml
# dbt/profiles.yml (design spec — legacy Python dbt-duckdb / fallback)
ecore_lakehouse:
  target: pilot_surya
  outputs:
    pilot_surya:
      type: duckdb
      path: ":memory:"
      threads: 1                     # Mandatory on Quack (duckdb-quack#332 / dbt-duckdb#865/#882)
      extensions: [ducklake, quack, spatial, httpfs]
      secrets:
        - type: quack
          token: "{{ env_var('ECORE_QUACK_TOKEN') }}"
          scope: "quack:127.0.0.1:9494"
      attach:
        - path: "ducklake:quack:127.0.0.1:9494"
          alias: ecore_lake
          options:
            data_path: "/nvme/ecore-lakehouse/lakehouse/"
      settings:
        geometry_always_xy: true
    pilot_polaris:
      type: duckdb
      path: ":memory:"
      threads: 1                     # Use PG 17 twin for threads > 1
      extensions: [ducklake, quack, spatial, httpfs]
      attach:
        - path: "ducklake:quack:{{ env_var('ECORE_QUACK_HEAD_IP') }}:9494"
          alias: ecore_lake
          options:
            data_path: "/eagle/lighthouse-upr/ecore_eo_datasets/lakehouse/"
    cluster_3node:                   # Future Sprint 5 (3-node PV-S3 cluster only, NOT pilot)
      type: duckdb
      path: ":memory:"
      threads: 1                     # Split-plane metadata SQL via Slab-011; bulk S3 direct from Cubo³ MinIO
      extensions: [ducklake, quack, spatial, httpfs]
      attach:
        - path: "ducklake:quack:slab-011.lan:9494"
          alias: ecore_lake
          options:
            data_path: "s3://pvs3-ecore/lakehouse/"
```

> **Note:** On dbt `1.11.x` / `1.12.x`, keep `threads: 1` for Quack targets (`duckdb-quack#332`, `dbt-duckdb#865/#866/#882`) and run parallel builds on the PostgreSQL 17 twin or a local maintenance window. Always enforce `SET geometry_always_xy = true` when invoking DuckDB `spatial` functions (matching `.agents/skills/duckdb/spatial/SKILL.md`).

## 3. Medallion Schema (`raw.*`, `staging.*`, `curated.*`)

DuckLake 1.1 supports **nested schemas** (`lake.raw.goes`), **DDL table options** (`WITH (parquet_compression = 'zstd', data_inlining_row_limit = ...)`), **`epoch_month(ts)`** Iceberg-aligned partitioning, and **`VARIANT` inlining** across DuckDB/SQLite/PostgreSQL. **Keep the medallion strictly flat (`raw`, `staging`, `curated`)** — both for clean dbt mapping and because **MotherDuck does not yet support nested schemas (or Quack)** as of Dec 10, 2026. *(Cross-pillar note: PV-S3 Pillar 3 adds a `prepared` stage between `staging` and `curated`, standardizes on `EPSG:6566` / `PRVD02` `EPSG:6641`, and uses community `h3` with `h3_latlng_to_cell(lat, lon, res)` — lat first, integer IDs — reprojecting DuckDB Spatial Arrow exports to `EPSG:4326` for `lonboard`.)*

### 3.1 Migration Map from Existing Standalone DuckDB Databases

Existing DuckDB files remain **read-only migration inputs** during the pilot; do not mutate live ingestion DBs:

| Legacy DB & Table | Lakehouse Destination | Notes |
| --- | --- | --- |
| `results/archive_index.duckdb` → `archives`, `selections`, `backup_receipts` | `raw.archive_inventory` + `raw.backup_receipts` | One-way import + filesystem `complete.json` verification scan. |
| `results/archive_index.duckdb` → `jobs`, `tasks`, `fetch_runs` | `raw.ingest_runs` (read-only snapshot) | Replace path-coupled `task_id LIKE '%raw.zarr.zip'` with logical `(source, product, satellite, band, year_month)` keys. |
| `results/archive_index.duckdb` → `benchmark_cases` | `curated.pilot_benchmarks` | Preserve historical rows tagged `suite_scope = 'legacy'`. |
| `results/dataset-processing/process.duckdb` + `preparation/*/observations.parquet` | `raw.scan_timestamps` | Import existing Parquet **zero-copy** via `ducklake_add_data_files()` (DuckLake 1.1 supports `FLOAT16`/`TIMESTAMPTZ_NS`/`VARIANT`!). |
| `results/dataset-report/report.duckdb` → `audits`, `diagnostics`, `measurements` | `staging.qc_audits` | Preserve all 596 audits & 1,784 diagnostic rows read-only; no synthetic recomputation. |

### 3.2 `raw.*` Tables (Immutable Inventory & Inlined Header Scans)

| Table | Key Logical Columns (Uniqueness Tested by dbt) | Partition / Sort / Inline Options | Storage Notes |
| --- | --- | --- | --- |
| **`raw.archive_inventory`** | `(archive_uri)` — `site` (`surya`\|`eagle`), `source` (`goes`\|`mrms`\|`glm`\|`dem`\|`nam`), `product`, `satellite_id` (`16`\|`19`\|NULL), `band` (INT\|NULL), `year_month` (DATE), `archive_format` (`zarr_zip`\|`zarr_v3`\|`cog`), `observations` (BIGINT), `stored_bytes` (UBIGINT), `listed_source_bytes` (UBIGINT), `sha256` (VARCHAR), `bbox_geom` (`GEOMETRY`, GeoParquet 2.0 / native Parquet 2.11), `marker_path`, `metadata` (`VARIANT`), `registered_at` (TIMESTAMPTZ) | `PARTITIONED BY (source)` · `SORTED BY (source, product, year_month)` · `data_inlining_row_limit = 500` | Zero-copy catalog over 916.40 GB workstation / 873.56 GB Eagle ZIPs; `metadata` uses DuckLake 1.1 `VARIANT` inlining instead of raw JSON strings. |
| **`raw.scan_timestamps`** | `(archive_uri, frame_idx)` — `source`, `product`, `satellite_id`, `band`, `obs_start_utc` (TIMESTAMPTZ), `obs_end_utc` (TIMESTAMPTZ), `request_slot_utc` (TIMESTAMPTZ), `offset_seconds` (DOUBLE), `pixel_missing_frac` (DOUBLE), `valid_zero_frac` (DOUBLE), `out_of_range_frac` (DOUBLE), `dqf_good_frac` (DOUBLE), `dqf_cond_frac` (DOUBLE), `granules_present` (UTINYINT), `source_asset_id` (VARCHAR), `qc_flags` (`VARIANT`) | `PARTITIONED BY (epoch_month(obs_end_utc))` · `SORTED BY (source, product, obs_end_utc)` · **`data_inlining_row_limit = 1000`** | Primary beneficiary of **DuckLake 1.1 data inlining** during parallel worker header scans; flush + compact after each ingest batch. |
| **`raw.source_gaps`** | `(source, product, satellite_id, band, obs_start_utc)` — `source_asset_id`, `defect_class` (`confirmed_corrupt_source`\|`zero_byte`\|`absent_listing`), `source_bytes`, `etag`, `verification_method`, `evidence` (`VARIANT`) | `data_inlining_row_limit = 200` | Records the 2 confirmed corrupt C02 scans (`2023-10-13T14:20:20.9Z`, `2024-09-29T16:00:21.1Z`), 3 zero-byte MRMS files, and absent slots — never synthetic pixels. |

Example DuckLake 1.1 DDL for `raw.scan_timestamps`:

```sql
USE ecore_lake;
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.scan_timestamps (
    archive_uri         VARCHAR NOT NULL,
    frame_idx           INTEGER NOT NULL,
    source              VARCHAR NOT NULL,
    product             VARCHAR NOT NULL,
    satellite_id        SMALLINT,
    band                SMALLINT,
    obs_start_utc       TIMESTAMPTZ,
    obs_end_utc         TIMESTAMPTZ NOT NULL,
    request_slot_utc    TIMESTAMPTZ,
    offset_seconds      DOUBLE,
    pixel_missing_frac  DOUBLE,
    valid_zero_frac     DOUBLE,
    out_of_range_frac   DOUBLE,
    dqf_good_frac       DOUBLE,
    dqf_cond_frac       DOUBLE,
    granules_present    UTINYINT,
    source_asset_id     VARCHAR,
    qc_flags            VARIANT
)
PARTITIONED BY (epoch_month(obs_end_utc))
SORTED BY (source, product, obs_end_utc)
WITH (
    parquet_compression = 'zstd',
    data_inlining_row_limit = 1000
);
```

### 3.3 `staging.*` Tables (Deduplicated, Sorted, Sensor-Harmonized)

| Table | Purpose & Key Rules | Partition / Sort |
| --- | --- | --- |
| **`staging.goes_abi_frames`** | Unified 8-band native `ABI-L2-CMIPF` timeline on a monotonic UTC axis. Resolves April 2025 GOES-16→19 overlap using `var('goes_east_handoff_utc')`, flags `is_overlap_scan`, stores per-band `band_uris` / `band_frame_idxs` / `all_8_bands_present` / `all_8_bands_good_flag`. **Does not mix `MCMIPF`/`CMI-2KM-HYBRID` into native `CMIPF`.** | `epoch_month(scan_end_utc)` · `SORTED BY (scan_end_utc)` |
| **`staging.mrms_frames`** | Paired `refc` (`MergedReflectivityQCComposite_00.50`) + `refc_base` (`MergedBaseReflectivityQC_00.50`) records with **distinct** `missing_sentinel_frac` (`-99`), `no_coverage_frac` (`-999`), `bitmap_gap_frac`, `valid_negative_frac`, and optional **inner-TJUA-disk** `rqi_pos_frac_230km`, `rqi_ge_05_frac_230km`, `rqi_out_of_range_frac` (e.g., `-285.3`, tracked separately!). | `epoch_month(obs_time_utc)` · `SORTED BY (obs_time_utc)` |
| **`staging.glm_10min_windows`** | One row per 10-min window end UTC (`window_end_utc`), referencing monthly `0.1°` Zarr v3 (`archive_uri`, `frame_idx`), `satellite_id` (aligned to GOES-16/19 handoff), `granules_present` (`0..30`), `expected_granules = 30`, `event_count_sum`, `has_min_granules` (`>= 24`). | `epoch_month(window_end_utc)` · `SORTED BY (window_end_utc)` |
| **`staging.acha_frames`** | Verified `ABI-L2-ACHAF` cloud-top height scans (`archive_uri`, `frame_idx`, `satellite_id`, `scan_end_utc`, `valid_ht_frac`, `dqf_good_frac`, native grid shape metadata). Joined optionally for `2 km` / `1 km` parallax variants only. | `epoch_month(scan_end_utc)` · `SORTED BY (satellite_id, scan_end_utc)` |

> **GeoParquet 2.0 guidance:** Because [GeoParquet 2.0](https://geoparquet.org/releases/v2.0.0/) (released Nov 24, 2026) centers on native Apache Parquet 2.11 `GEOMETRY` / `GEOGRAPHY` types, store bounding footprints (`bbox_geom`, storm track lines from IBTrACS, TJUA range circles) as native DuckDB `GEOMETRY` with `SET geometry_always_xy = true` and documented WKT2 CRS (`EPSG:4326` for lat/lon footprints, LCC WKT2 for projected variant masks). Do **not** store raster pixel grids in Parquet!

### 3.4 `curated.*` Tables (ARD Variants, Causal Windows, Splits, Stats & Telemetry)

| Table | Purpose & Key Columns |
| --- | --- |
| **`curated.variant_registry`** | Declarative registry of every derived variant: `variant_id`, `scientific_id` (SHA-256[:24] from [`transforms.py:31`](../../src/ecore_weather/processing/transforms.py#L31-L33)), `resolution_km`, `master_grid_hw`, `model_crop_hw`, `projection_wkt`, `parallax_mode`, `parallax_bands`, `split_policy`, `zarr_root_uri`, `ducklake_snapshot_id`, `dbt_run_id`, `status`, **`code_identity` (nullable, opt-in per `AGENTS.md` — never required)**. |
| **`curated.causal_windows`** | Gap-free sequences keyed by `(variant_id, init_slot_utc)` with exact 10-min cadence checks: `run_id`, `valid_for_1step_train` (6 history + 1 target = 7), `valid_for_2h_eval` (6 history + 12 targets = 18), `glm_ready`, `acha_ready`, per-modality URIs/indices/actual timestamps, `split_name`, `is_buffer_excluded`. |
| **`curated.dataset_splits`** | Named temporal-block split assignments (`split_policy`, `init_slot_utc`, `split_name` in `train\|val\|test\|buffer_excluded\|event_case`, `event_id`). Enforces mandatory `>= 24 h` buffer gap across every boundary. |
| **`curated.normalization_stats`** | Per-`(variant_id, split_policy, channel)` population moments (`mean`, `std`, `valid_pixel_count`, computed **strictly on `train`** via Welford accumulation) plus precipitation quantile calibration thresholds (`q90`, `q95`, `q99`, `q999` on rainy pixels using `dBZ_thr = 20 dBZ` per StormScope V2 Appendix E, plus optional warm-rain calibration), pinned to `ducklake_snapshot_id`. |
| **`curated.pilot_benchmarks`** | PV-S3 RQ1 COST & Quack telemetry log: `run_id`, `suite_id`, `site`, `backend`, `threads`, `workers`, `data_inlining_row_limit`, `benchmark_slice`, `cache_state` (`warm_app`\|`cold_note`), `wall_seconds`, `cpu_seconds`, `peak_summed_rss_bytes`, `listed_bytes`, `transferred_bytes`, `retained_bytes`, `quack_commits`, `quack_retries`, `p50_commit_ms`, `p95_commit_ms`, `compression_ratio`. |

## 4. Corrected, Strictly Causal SQL (`models/curated/causal_windows.sql`)

The initial outline's SQL contained **three critical bugs**:
1. `m.valid_time <= g.valid_time + INTERVAL 120 SECOND` **leaks future radar observations** up to +2 minutes after `init_time`, violating [`AGENTS.md`](../../AGENTS.md) and [`transforms.py:340-373`](../../src/ecore_weather/processing/transforms.py#L340-L373).
2. `LEFT ASOF JOIN staging.glm_10min_windows l ON l.valid_time = g.valid_time` lacks an inequality predicate (invalid DuckDB `ASOF JOIN` syntax) and ignores no-reuse checks.
3. `WHERE m.rqi_valid_frac >= 0.50` over the **full 768×768 ROI** drops **100% of frames** (because `RQI > 0` covers only **3.05–3.12%** of the full ROI, and `RQI >= 0.5` only **0.71–0.73%**, per [`docs/mrms_roi_and_radar_coverage.md`](../mrms_roi_and_radar_coverage.md#L189-L194)).

The corrected model anchors on the **nominal 10-minute UTC slot spine**, enforces **backward-only matching (`obs_end_utc <= slot_utc`)** with **no observation reuse across slots**, uses exact window-end matching for GLM, requires **same-platform ACHAF** within 20 minutes, and leaves pixel-level RQI masking to `mrms_valid_mask` in the loss:

```sql
-- dbt model: models/curated/causal_windows.sql
-- Strictly causal 10-min alignment matching transforms.py:340-373, mrms.py:88-109, process_parallax.py:307-336
WITH slot_spine AS (
    SELECT unnest(generate_series(
        TIMESTAMPTZ '2021-01-01 00:00:00+00',
        TIMESTAMPTZ '2026-06-30 23:50:00+00',
        INTERVAL 10 MINUTE
    )) AS slot_utc
),
-- Match newest GOES 8-band scan whose END time <= slot_utc and within 600 s
goes_matched AS (
    SELECT
        s.slot_utc,
        g.satellite_id,
        g.scan_end_utc      AS goes_end_utc,
        g.band_uris_json    AS goes_uris,
        g.band_idxs_json    AS goes_idxs,
        g.all_8_bands_present,
        g.all_8_bands_usable,
        date_diff('second', g.scan_end_utc, s.slot_utc) AS goes_age_s
    FROM slot_spine s
    ASOF LEFT JOIN staging.goes_abi_frames g
        ON s.slot_utc >= g.scan_end_utc
       AND date_diff('second', g.scan_end_utc, s.slot_utc) <= {{ var('goes_max_age_seconds') }}
    -- Prevent reusing one scan across two consecutive slots
    QUALIFY g.scan_end_utc IS NULL
         OR row_number() OVER (PARTITION BY g.satellite_id, g.scan_end_utc ORDER BY s.slot_utc) = 1
),
-- Match newest MRMS composite+base observation AT/BEFORE slot_utc within 300 s (no reuse)
mrms_matched AS (
    SELECT
        s.slot_utc,
        m.obs_time_utc      AS mrms_time_utc,
        m.refc_uri,
        m.refc_idx,
        m.refb_uri,
        m.refb_idx,
        m.refc_qc_ok,
        m.refb_qc_ok,
        date_diff('second', m.obs_time_utc, s.slot_utc) AS mrms_age_s
    FROM slot_spine s
    ASOF LEFT JOIN staging.mrms_frames m
        ON s.slot_utc >= m.obs_time_utc
       AND date_diff('second', m.obs_time_utc, s.slot_utc) <= {{ var('mrms_max_age_seconds') }}
    QUALIFY m.obs_time_utc IS NULL
         OR row_number() OVER (PARTITION BY m.obs_time_utc ORDER BY s.slot_utc) = 1
),
-- Match newest SAME-SATELLITE ACHAF scan ending AT/BEFORE GOES scan end within 1200 s
acha_matched AS (
    SELECT
        g.slot_utc,
        a.scan_end_utc      AS acha_end_utc,
        a.archive_uri       AS acha_uri,
        a.frame_idx         AS acha_idx
    FROM goes_matched g
    ASOF LEFT JOIN staging.acha_frames a
        ON g.satellite_id = a.satellite_id
       AND g.goes_end_utc >= a.scan_end_utc
       AND date_diff('second', a.scan_end_utc, g.goes_end_utc) <= {{ var('acha_max_age_seconds') }}
    WHERE g.goes_end_utc IS NOT NULL
),
aligned AS (
    SELECT
        s.slot_utc,
        g.satellite_id,
        g.goes_end_utc, g.goes_uris, g.goes_idxs, g.goes_age_s,
        m.mrms_time_utc, m.refc_uri, m.refc_idx, m.refb_uri, m.refb_idx, m.mrms_age_s,
        l.archive_uri       AS glm_uri,
        l.frame_idx         AS glm_idx,
        l.granules_present  AS glm_granules,
        a.acha_uri, a.acha_idx, a.acha_end_utc,
        -- Slot is eligible for satellite+radar branches only when both observations are causally valid
        (COALESCE(g.all_8_bands_usable, FALSE) AND COALESCE(m.refc_qc_ok, FALSE) AND COALESCE(m.refb_qc_ok, FALSE)) AS slot_core_ok,
        (COALESCE(l.granules_present, 0) >= {{ var('min_glm_granules_10m') }}) AS slot_glm_ok,
        (a.acha_uri IS NOT NULL) AS slot_acha_ok
    FROM slot_spine s
    LEFT JOIN goes_matched g USING (slot_utc)
    LEFT JOIN mrms_matched m USING (slot_utc)
    -- GLM is accumulated directly onto the exact 10-min window ending at slot_utc
    LEFT JOIN staging.glm_10min_windows l
        ON l.window_end_utc = s.slot_utc
    LEFT JOIN acha_matched a USING (slot_utc)
),
with_runs AS (
    SELECT
        *,
        -- Gap-free islands over slots where core obs exist at exact 10-min spacing
        SUM(CASE
            WHEN NOT slot_core_ok THEN 1
            WHEN date_diff('minute', lag(slot_utc) OVER (ORDER BY slot_utc), slot_utc) = 10
             AND lag(slot_core_ok) OVER (ORDER BY slot_utc) = TRUE THEN 0
            ELSE 1
        END) OVER (ORDER BY slot_utc) AS run_id
    FROM aligned
),
window_flags AS (
    SELECT
        *,
        -- 6 input states [t-50m .. t0] + 1 target [t+10m] = 7 contiguous core slots
        SUM(CASE WHEN slot_core_ok THEN 1 ELSE 0 END) OVER (
            PARTITION BY run_id ORDER BY slot_utc
            ROWS BETWEEN 5 PRECEDING AND 1 FOLLOWING
        ) AS step7_core_count,
        -- 6 input states + 12 targets [t+10m .. t+120m] = 18 contiguous core slots
        SUM(CASE WHEN slot_core_ok THEN 1 ELSE 0 END) OVER (
            PARTITION BY run_id ORDER BY slot_utc
            ROWS BETWEEN 5 PRECEDING AND 12 FOLLOWING
        ) AS rollout2h_core_count,
        MIN(CASE WHEN slot_glm_ok THEN 1 ELSE 0 END) OVER (
            PARTITION BY run_id ORDER BY slot_utc
            ROWS BETWEEN 5 PRECEDING AND 1 FOLLOWING
        ) AS glm_ready_7,
        MIN(CASE WHEN slot_acha_ok THEN 1 ELSE 0 END) OVER (
            PARTITION BY run_id ORDER BY slot_utc
            ROWS BETWEEN 5 PRECEDING AND 1 FOLLOWING
        ) AS acha_ready_7
    FROM with_runs
)
SELECT
    w.slot_utc                              AS init_slot_utc,
    w.run_id,
    sp.split_name,
    sp.is_buffer_excluded,
    (w.step7_core_count = 7)                AS valid_for_1step_train,
    (w.rollout2h_core_count = 18)           AS valid_for_2h_eval,
    (w.glm_ready_7 = 1)                     AS glm_ready,
    (w.acha_ready_7 = 1)                    AS acha_ready,
    w.satellite_id,
    w.goes_end_utc, w.goes_age_s, w.goes_uris, w.goes_idxs,
    w.mrms_time_utc, w.mrms_age_s, w.refc_uri, w.refc_idx, w.refb_uri, w.refb_idx,
    w.glm_uri, w.glm_idx, w.glm_granules,
    w.acha_uri, w.acha_idx, w.acha_end_utc
FROM window_flags w
JOIN {{ ref('dataset_splits') }} sp ON sp.slot_utc = w.slot_utc
WHERE w.slot_core_ok
  AND w.step7_core_count = 7
  AND NOT sp.is_buffer_excluded;
```

> **Note:** Check DuckDB 2.0 `ASOF LEFT JOIN` behavior with additional range predicates (`date_diff(...) <= ...`) in Sprint 1 unit tests: in DuckDB SQL, putting the bounded-age filter inside a `WHERE` or `CASE` *after* `ASOF JOIN` guarantees the nearest prior row is picked first and then nulled out if stale (preventing accidental silent skips of a closer stale row or join-semantics surprises). Test with synthetic gaps of 4 min, 6 min, 9 min, 11 min, and reused-source ties!

## 5. Temporal Split Policies & Automated dbt Quality Tests

| Split Policy (`var('split_policy')`) | Train | Validation | Test (Held-Out) | Purpose |
| --- | --- | --- | --- | --- |
| **`v2_paper` (new V2 default)** | `2021-01-01` .. `2024-01-01` | `2024-01-01` .. `2025-01-01` | `2025-01-01` .. `2026-07-01` | Mirrors StormScope V2 paper (held-out full year 2025+ evaluation, validation 2024). Note: **Hurricane Fiona (Sep 2022)** is inside `train` — do not treat Fiona as a held-out skill claim under `v2_paper`. |
| **`legacy_4_1_05` (repo compat)** | `2021-01-01` .. `2025-01-01` | `2025-01-01` .. `2026-01-01` | `2026-01-01` .. `2026-07-01` | Matches existing [`docs/dataset_processing.md`](../dataset_processing.md#L357) and [`process_store.py:576`](../../src/ecore_weather/processing/process_store.py#L576). |

Mandatory **buffer rule**: Exclude all `init_slot_utc` within `24 hours` before or after each split boundary (`is_buffer_excluded = TRUE`) AND enforce that the full window `[init_slot_utc - 50 min, init_slot_utc + 120 min]` lies strictly inside one split.

Required **dbt tests** (`dbt/tests/`, run on every `dbt build`):
1. `assert_unique_init_slot` (compensates for DuckLake having no enforced `PRIMARY KEY`).
2. `assert_strict_causality`: `goes_end_utc <= init_slot_utc`, `mrms_time_utc <= init_slot_utc`, `acha_end_utc <= goes_end_utc`, age within limits.
3. `assert_no_obs_reuse`: no `(source, archive_uri, frame_idx)` appears in more than one slot.
4. `assert_split_buffer_24h`: minimum `|a - b| >= 24 h` across any distinct `(train, val, test)` pair.
5. `assert_uri_exists`: sampled/full filesystem verification that every `archive_uri` resolves to a verified `complete.json` archive.
6. `assert_train_only_stats`: `curated.normalization_stats` references only `split_name = 'train'` snapshot rows.
7. `assert_no_corrupt_source_ids`: no `source_asset_id` in `raw.source_gaps` (`defect_class = 'confirmed_corrupt_source'`) enters `curated.causal_windows`.

## 6. Canonical Plain Zarr v3 Schema & Polaris Training Bundle Contract

### 6.1 Reconciling Existing `process_store.py` vs. Outline Proposal

[`process_store.py`](../../src/ecore_weather/processing/process_store.py#L314-L346) **already writes** compressed plain Zarr v3 (`BloscCodec(cname='zstd', clevel=3, shuffle=BloscShuffle.shuffle)`) and passes PhysicsNeMo's stock `XarrayDataset` check. Rather than breaking `ProcessedSource` and re-materializing the 3 km build into modality-split arrays, **keep `data.zarr` as the single canonical physical-unit store** and expose a tiny dataset wrapper for StormScope V2's coupled branch tensors:

| Array in `data.zarr` | Dims | Dtype | Chunks | Semantics |
| --- | --- | --- | --- | --- |
| `values` | `(time, variable, y, x)` | `float32` | `(1, nvars, H, W)` | Physical units (`1` reflectance C01–C03, `K` brightness temp C07–C13, `dBZ` `refc`/`refc_base` incl. valid negatives, `log1p(events)` `glm_log_events` optional); invalid pixels `NaN` (no clear-air clamping to `-10 dBZ` in physical store!). |
| `pixel_valid` | `(time, variable, y, x)` | `uint8` | `(1, nvars, H, W)` | Declared pixel policy (`good` or `conditional`); `0`/`1`. |
| `quality`, `classes` | `(time, variable, y, x)` | `uint8` | `(1, nvars, H, W)` | Source DQF + exclusive class codes `0..10` (`1` fill, `2` no-cov, `3` bitmap, `4` nonfinite, `5` bad-q, `6` range, `7` shear-ambig, `8` q-unknown, `9` cond, `10` cal). |
| `source_support` | `(time, variable, y, x)` | `uint8` | `(1, nvars, H, W)` | Interpolation geographic support. |
| `height_known`, `parallax_applied` | `(time, variable, y, x)` | `uint8` | `(1, nvars, H, W)` | Parallax variants only (`C01/02/03/07/13`); zeros on unshifted bands do not classify clear sky. |
| `source_time_ns`, `source_end_ns` | `(time, variable)` | `int64` | `(batch, nvars)` | Actual observation UTC ns (`int64.min` if absent). |
| `valid` | `(time,)` | `bool` | `(batch,)` | All required modality observations present and each has ≥1 valid pixel. |
| `latitude`, `longitude`, `inside_bbox` | `(y, x)` | `float64`/`bool` | `(H, W)` | Master LCC grid (`288×280` @ 3 km, `432×420` @ 2 km, `864×840` @ 1 km). |

> **Xarray / Zarr v3 guardrail:** Keep `xarray >= 2026.07.0` (`v2026.02.0` fixed silent data corruption when writing Dask arrays to sharded Zarr stores; `v2026.04.0` set minimum Zarr to `3.0`). Maintain `chunk_time = 1`, `shard_time = 0` (measured faster on workstation DAS: `0.114 s` vs `0.148 s` for 6-frame reads per [`dataset_processing.md`](../dataset_processing.md#L225-L229)).

### 6.2 Extended `invariants.zarr` & `stats.json` (Closing V2 Gaps)

Extend [`process_store.py:576-618`](../../src/ecore_weather/processing/process_store.py#L576-L618) so `invariants.zarr` carries all StormScope V2 static fields on the exact master `(y, x)` grid:

- Existing: `x`, `y`, `latitude`, `longitude`, `inside_bbox`, optional `topography` *(note: legacy `caribbean-elevation.tif` ETOPO 2022 approximation is retired and not carried over)*
- **New:** `topo_copernicus_m` (canonical PR terrain from Copernicus GLO-30 DEM, EGM2008 m, ocean=`0.0`), `nexrad_proximity` (TJUA Gaussian `σ = 150 km` matching HF `nexrad_proximity.npy` radial width — document unnormalized single-site peak `1.0` vs. CONUS-max scaling `~0.115`), `mrms_coverage_mask` (`bool`, **HF convention `True` = outside/masked-out coverage, `False` = valid coverage** — keep explicit naming/convention tests so the EDM loss mask is never inverted!), and optional `topo_checkpoint_norm` *(only if running zero-shot CONUS Teacher `E0`, keeping its bathymetry-included mismatch separate from `topo_copernicus_m` — see [Doc 03](03_modalities_glm_dem_parallax.md#32-sprint-0-audit-findings-from-nvidiastormscope-goes-mrms))*

Extend `stats.json` (preserving top-level `values: {var: {mean, std}}` compatibility with stock `XarrayDataset`) by adding sibling keys `quantiles_train`, `conus_reference` (from HF `goes_means/stds.npy`, `mrms_means/stds.npy`), `split_policy`, and `ducklake_snapshot_id`. Also fix [`process_model.py:231-232`](../../src/ecore_weather/processing/process_model.py#L231-L232) so `loader_check` verifies **both** ABI and MRMS/GLM channels instead of silently dropping radar when `abi*` exists.

### 6.3 Offline Polaris Training Bundle (`/eagle/.../bundles/<variant_id>/`)

GPU training jobs on ALCF Polaris run **100% decoupled** from any live Quack server:

```text
/eagle/lighthouse-upr/ecore_eo_datasets/bundles/<variant_id>/
├── data.zarr/                  # Plain Zarr v3 (full master grid; Blosc/Zstd level 3 + shuffle)
├── invariants.zarr/            # Static coords, Copernicus topo, TJUA proximity, coverage mask
├── causal_windows.parquet      # Frozen snapshot of curated.causal_windows + t_idx pointers + split_name
├── stats.json                  # Train-only stats + V2 quantile thresholds + CONUS reference stats
└── provenance.json             # variant YAML, scientific_id, ducklake_snapshot_id, dbt test pass receipt,
                                #   optional nullable code_identity (only if ECORE_RECORD_CODE_IDENTITY=1)
```

## 7. DuckLake Maintenance & Two-Component Backup Runbook

Schedule maintenance as an explicit single-owner job (never inside parallel worker loops):

```sql
-- 1. Flush inlined header rows into sorted Parquet files
CALL ducklake_flush_inlined_data('ecore_lake', table_name => 'scan_timestamps');

-- 2. Windowed compaction (DuckLake 1.1) — leave newest day untouched if ingesting
CALL ducklake_merge_adjacent_files(
    'ecore_lake', 'scan_timestamps',
    newer_than => now()::TIMESTAMP - INTERVAL 30 DAYS,
    older_than => now()::TIMESTAMP - INTERVAL 1 DAY
);

-- 3. Expire old snapshots beyond study retention (keep milestone snapshot IDs!)
--    NEVER expire snapshots referenced by an active curated.variant_registry row!
CALL ducklake_expire_snapshots('ecore_lake', older_than => now()::TIMESTAMP - INTERVAL 90 DAYS);

-- 4. Dry-run first, then clean orphaned Parquet files
CALL ducklake_cleanup_old_files('ecore_lake', dry_run => true);
-- CALL ducklake_cleanup_old_files('ecore_lake', dry_run => false);

-- 5. Monitoring checks
SELECT count(*) AS snapshots, max(snapshot_time) AS latest FROM ducklake_snapshots('ecore_lake');
SELECT table_name, file_count, file_size_bytes FROM ducklake_table_info('ecore_lake') ORDER BY file_size_bytes DESC;
```

**Two-component stop-and-copy backup:** DuckLake's backup docs require **stopping the Quack server** before running `COPY FROM DATABASE` on the underlying `.ducklake` file (online backups are only native on the PostgreSQL 17 twin via `pg_dump`/PITR). Always back up **both** (a) the SQL catalog and (b) the matching `DATA_PATH` Parquet prefix. Sync closed pilot snapshots atomically to `/eagle` (Polaris) or a separate local/backup path (Surya-III); Cubo³ ZFS + Cloudflare R2 apply only after Sprint 5 cutover to the 3-node PV-S3 cluster. **Quarantine any DuckLake Spec 2.0 testing** (`AUTOMATIC_MIGRATION true`) to a cloned shadow catalog because migrations are irreversible.
