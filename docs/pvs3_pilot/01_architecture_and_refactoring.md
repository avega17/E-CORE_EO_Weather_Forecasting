# 01 — POSIX-First Proto-Lakehouse Architecture & Repo Refactoring Plan

This guide specifies the **POSIX-first, Quack-enabled** PV-S3 Pillar 1 pilot architecture for `E-CORE_EO_Weather_Forecasting`, designed to run identically on **Surya-III** (single workstation) and **ALCF Polaris** (single- and multi-node PBS), and to cut over to the future **3-node PV-S3 cluster** (Slab-011 + Cubo³ MinIO + Surya-III) via a configuration profile swap rather than a code rewrite.

## 1. Architecture Topology

### 1.1 Pilot Topology (POSIX Data Layer + DuckDB/Quack Metadata Control Plane)

Bulk Parquet and Zarr arrays live directly on local or shared POSIX filesystems (no MinIO/S3 required during the pilot). Metadata transactions, ACID snapshots, and concurrent multi-worker registrations route through a **single DuckDB 2.0 LTS process serving the Quack HTTP protocol** backed by a DuckLake 1.1 catalog.

```mermaid
flowchart TB
  subgraph Workers["Compute Workers (Surya-III 16C/32T  |  Polaris 32C/64T per node)"]
    D["Dask LocalCluster / PBSCluster"]
    B["dbt v2 (or dbt-duckdb)"]
    P["ecore_weather processing / ingest"]
    N["Jupyter Notebooks 01-08"]
  end

  subgraph Control["Catalog Control Plane (Single DuckDB Owner)"]
    Q["Quack Server (default TCP :9494)\nCALL quack_serve(...)\nDuckLake 1.1 metadata.ducklake\n(inlining + snapshot history)"]
  end

  subgraph Data["Shared POSIX Data Layer (Zero Pixel Duplication)"]
    RAW["raw/ (read-only)\ngoes/ABI-L2-CMIPF, ACHAF\nmrms/, glm_zarr/, dem_cogs/"]
    LH["lakehouse/ (Parquet / GeoParquet 2.0)\nstaging/, curated/"]
    VAR["variants/ (Plain Zarr v3, Blosc/Zstd)\npr_3km_raw/, pr_2km_raw/,\npr_2km_parallax/, pr_1km_parallax/"]
  end

  subgraph Bundle["Offline HPC Training Export"]
    EXP["/eagle/.../bundles/<variant_id>/\ndata.zarr + invariants.zarr +\ncausal_windows.parquet + stats.json +\nprovenance.json"]
  end

  Workers -- "SQL / ACID metadata\n(ducklake:quack:host:9494)" --> Q
  Workers -- "Direct POSIX array & Parquet I/O\n(shared absolute DATA_PATH)" --> Data
  VAR --> EXP
  LH --> EXP
```

### 1.2 Three-Tier Cutover: Pilot → 3-Node PV-S3 Cluster

Because every client already speaks `ducklake:quack:...` and resolves `DATA_PATH` from the active profile, migrating to the 3-node cluster requires **no changes to dbt SQL models or Python processing code**:

| Layer | `pilot_surya` (Local Workstation) | `pilot_polaris` (ALCF Polaris PBS) | `cluster_3node` (Future PV-S3 Thesis) |
| --- | --- | --- | --- |
| **Catalog server host** | `127.0.0.1:9494` (Surya-III loopback, NVMe catalog) | `<pbs-head-ip>:9494` (job-scoped daemon; catalog copied from/to `/eagle` state) | `slab-011.lan:9494` (dedicated Slab-011 TB3 NVMe node) |
| **Transport / TLS** | Plain HTTP on loopback (`localhost`/`127.0.0.1`) | Reverse proxy TLS **or** `DISABLE_SSL true` on private HSNet (confirm ALCF policy) | TLS via reverse proxy (or isolated VLAN policy) |
| **DuckLake `DATA_PATH`** | `/mnt/p/ecore_eo_datasets/lakehouse/` (or fast NVMe staging dir) | `/eagle/lighthouse-upr/ecore_eo_datasets/lakehouse/` (shared **Lustre** mounted on all Polaris nodes) | `s3://pvs3-ecore/lakehouse/` (Cubo³ MinIO over 10GbE) |
| **Raw archives root** | `/mnt/p/ecore_eo_datasets/` (read-only) | `/eagle/lighthouse-upr/ecore_eo_datasets/` (read-only) | `s3://pvs3-ecore/raw/` (or read-only POSIX mirror) |
| **Zarr v3 variants root** | `/mnt/p/ecore_eo_datasets/processed/variants/` (per [`AGENTS.md`](../../AGENTS.md)) | `/local/scratch/.../variants/` or `/eagle/.../variants/` (auto reserve 5%) | `s3://pvs3-ecore/variants/` (Cubo³ MinIO, 12 TB ZFS + RAID-1 DAS) |
| **Live local scratch** | Linux SSD (never `/mnt/p` for active DuckDB or temp chunks) | `/local/scratch/ecore-.../` (3.2 TB NVMe per node) | Local NVMe on Surya-III |
| **Compute orchestration** | `dask.distributed.LocalCluster` / `ProcessPoolExecutor` | Single-node or multi-node PBS (`dask-jobqueue` / MPI worker launch) | Surya-III Dask workers / optional Coiled single-instance cloud |

> **Storage rule check ([`AGENTS.md`](../../AGENTS.md)):** Live writable `.duckdb` / `.ducklake` catalog files must **never** reside directly on Windows-mounted `/mnt/p` (9P/DrvFS), **Lustre** (`/eagle`), or `hf://` — even though `/eagle` Lustre is seamlessly shared across all Polaris nodes for bulk `DATA_PATH` Parquet and Zarr arrays. Both [`jobs/index.py:21`](../../src/ecore_weather/jobs/index.py#L21) and [`process_catalog.py:37`](../../src/ecore_weather/processing/process_catalog.py#L37) already reject `/mnt/`. Keep the DuckLake catalog database on Linux NVMe (Surya-III) or PBS head-node `/local/scratch`, synced atomically to `/eagle` on clean shutdown (Polaris).

## 2. DuckDB 2.0 LTS, DuckLake 1.1 & Quack Protocol v3 Details

All syntax below follows the verified [DuckLake 1.1 installation](https://ducklake.select/docs/stable/duckdb/installation), [configuration](https://ducklake.select/docs/stable/duckdb/usage/configuration), and [DuckDB 2.0 Quack protocol](https://duckdb.org/docs/2.0/quack/overview) documentation (released October 21, 2026).

### 2.1 Verified Server & Client Syntax

```sql
-- Server side (single catalog-owning DuckDB 2.0 LTS process):
-- Open metadata.ducklake on Linux NVMe (or /local/scratch synced to /eagle)
INSTALL ducklake;
INSTALL quack;
ATTACH 'ducklake:/nvme/ecore-lakehouse/metadata.ducklake' AS ecore_lake
  (DATA_PATH '/eagle/lighthouse-upr/ecore_eo_datasets/lakehouse/');
-- Loopback on Surya-III (default port 9494, plain HTTP on localhost):
CALL quack_serve('quack:localhost:9494', token = getenv('ECORE_QUACK_TOKEN'));
-- Remote LAN/Polaris access: bind localhost behind a TLS proxy (Caddy/Nginx) or
-- isolated private VLAN firewall; allow_other_hostname = true is test-only!
-- Identify node for telemetry logs:
CALL quack_identify(name = 'polaris-head', provider = 'alcf', meta = '{"role":"catalog"}');
```

```sql
-- Client side (split-plane: metadata SQL via Quack, bulk GeoParquet direct from storage):
INSTALL ducklake;
INSTALL quack;
CREATE SECRET ecore_quack_secret (
  TYPE quack,
  TOKEN getenv('ECORE_QUACK_TOKEN'),
  SCOPE 'quack:127.0.0.1:9494'  -- DuckDB 2.0.1+: include explicit host AND port
);
ATTACH 'ducklake:quack:127.0.0.1:9494' AS ecore_lake
  (DATA_PATH '/mnt/p/ecore_eo_datasets/lakehouse/');
USE ecore_lake;
-- Optional for remote non-TLS isolated private VLAN (use host+port scoped secret):
-- ATTACH 'ducklake:quack:<head-ip>:9494' AS ecore_lake (DISABLE_SSL true);
```

Critical operational nuances verified from upstream docs:

1. **Split-plane `ducklake:quack:` is canonical (never direct `quack:`):** Always attach via `ATTACH 'ducklake:quack:<host>:9494'` (not direct `ATTACH 'quack:<host>:9494'`), port **`9494`**, no `/ecore` URL path. Under split-plane, the catalog host handles only metadata SQL, server-side `ducklake_commit` retries, and small inlined rows, while workers stream bulk GeoParquet directly from POSIX storage with DuckDB 2.0 Async I/O — **no S3/MinIO is used in the pilot**.
   - **Single-node Surya-III:** Loopback `127.0.0.1:9494`, metadata DB on Linux NVMe, bulk Parquet/Zarr directly on `/mnt/p` POSIX DAS (128 GB RAM; no Slab-011 involved).
   - **ALCF Polaris (1- or multi-node PBS):** `/eagle/lighthouse-upr` is a **shared Lustre network filesystem mounted across all Polaris nodes**, so there are **no multi-node storage access barriers** for `DATA_PATH` (`/eagle/lighthouse-upr/ecore_eo_datasets/lakehouse/`). Only the *catalog metadata DB itself* stays local to the single head-node process (`/local/scratch`, synced cleanly to `/eagle` after stopping the server) — never place `metadata.sqlite` or a live `metadata.ducklake` directly on Lustre/NFS, and never point `DATA_PATH` at node-local `/local/scratch` across multiple nodes.
   - **Future 3-node PV-S3 cluster only (Sprint 5 — out of pilot scope):** When migrating to dedicated **Slab-011** (16 GB M1 Mac Mini) + **Cubo³ MinIO S3** over 10GbE, split-plane additionally prevents routing bulk S3 scans through 16 GB Slab-011; cap `memory_limit` on Slab-011 (e.g., `10GB`) so stream buffers do not starve macOS.
2. **Networking, TLS proxy & secret scoping:** Tokens come strictly from `ECORE_QUACK_TOKEN` (generated per run via `secrets.token_urlsafe(32)` or `0600` untracked file). Under DuckDB `2.0.1+`, `CREATE SECRET` requires explicit **host and port** scoping. On single-node Surya-III loopback (`127.0.0.1:9494`), plain HTTP stays local and needs no proxy. For remote access (multi-node Polaris or future 3-node PV-S3), `allow_other_hostname = true` is **test-only** — bind `localhost:9494` behind a private VLAN firewall or TLS reverse proxy configured with disabled response buffering (Nginx `proxy_buffering off`, Caddy `flush_interval -1`), `256M`/`256MB` body cap, `600s` read/send timeouts, and HTTP/1.1 keep-alive (or explicit `DISABLE_SSL true` strictly on an isolated private VLAN/fabric).
3. **Security limitations (trusted single-team LAN only):** Do **not** rely on SQL-macro `quack_authentication_function` / `quack_authorization_function` hooks: any authenticated client can overwrite them ([duckdb-quack#325](https://github.com/duckdb/duckdb-quack/issues/325)), authz lacks the user principal (`#339`), `quack_serve` ignores `enable_external_access = false` (`#366`), and regex read-only macros are bypassed by DuckDB 2.0 data-modifying CTEs.
4. **Banned Python/SQL client patterns & active Quack v3 defects:** Single Quack connections execute one statement at a time (concurrent cursors cancel one another — `#332`). Avoid `con.sql(q).fetchall()` and `PREPARE`+`EXECUTE` on DML (bind-time double execution — `#282`, `#374`), `?`/`$1`/`executemany` placeholders (`#323`), `Appender` (`#384`), and mixed local↔remote streaming scans (`#259`, `#371`, `#375`). Account for the hardcoded **5-second `cpp-httplib` write timeout** (`#354`), TCP listen backlog `5` (`#318`), heartbeat starvation behind long queries (`#367`), zombie queries on disconnect (`#368`), and `~10`-client `CREATE OR REPLACE TABLE AS SELECT` crashes (`#172`). Use `con.execute()` with idempotent batch writes and pre-create all DDL once before launching parallel workers.
5. **Broken `ROLLBACK` & `set_option()` on Quack:** Beyond `CALL set_option(...)` not rolling back, [ducklake#1267](https://github.com/duckdb/ducklake/issues/1267) documents that Quack-backed DuckLake catalogs **silently fail to roll back** transactions. Do not rely on `ROLLBACK` for error recovery until patched; verify [ducklake#1805](https://github.com/duckdb/ducklake/issues/1805) (conflict cleanup deleting external Parquet registered via `ducklake_add_data_files()`) on your pinned 2.0.x binary before combining zero-copy registration with concurrent Quack writers.
6. **Data inlining (`data_inlining_row_limit`) & `SET SORTED BY`:** Default is **`10`** rows. Tune per-table (`200–1000` for telemetry/header scans) and sweep `{0, 10, 100, 500, 1000}` in Sprint 1 COST benchmarks. Parallel `INSERT` interleaves `SORTED BY` ranges ([ducklake#1376](https://github.com/duckdb/ducklake/issues/1376)); run single-threaded compaction after bulk loads.
7. **DuckDB `2.0.1` / `2.0.2 LTS` pin & spec versioning:** Lock to **`DuckDB 2.0.1+`** now (MotherDuck blocks `2.0.0`) and target **`2.0.2 LTS`** (tentatively Jan 13, 2027; supported through at least Oct 22, 2027). Storage format v69 / DuckLake 1.1 catalogs cannot be opened by DuckDB 1.5 clients even `READ_ONLY`. Note **DuckLake Extension v2.0** (shipped Oct 21, 2026) targets **Spec 1.1**; **Spec 2.0** (zero-copy branching `#2008`/`#2011`, REST API `rest_metadata_manager.cpp` + `#1969` commit grouping, protected snapshots, roles; incremental MVs demoted to Future Work) has **no release date** — keep `DUCKLAKE_VERSION '1.1'` and `AUTOMATIC_MIGRATION false`.
8. **DuckDB 2.0 LTS dialect breaks & optional GPU note:** Watch for `lambda x: x + 1`, `~` partial match, `//` div-by-zero error, and dropped Python relation `fetchone()`. On Surya-III Linux, the **Sirius** CUDA 12/13 core extension offers an optional future SQL-acceleration experiment on RTX 5070 Ti (CPU fallback).

### 2.2 Dual-Catalog Strategy & Fallback Ladder

Because [Quack (`duckdb/duckdb-quack`)](https://github.com/duckdb/duckdb-quack) remains **experimental/beta** (70 open issues, no HA/WAL replication, offline-only backups, and **DuckLake 2.0's REST API** increasingly absorbing multi-engine/RBAC serving), `src/ecore_weather/catalog/ducklake.py` isolates the backend behind `attach_catalog(profile)`. **PostgreSQL 17 is promoted from a cold fallback to an active RQ1 benchmark twin** — DuckLake 1.1 added PostgreSQL `VARIANT` inlining via `BYTEA`, accelerated 100k-row inlined commits **`102×`** (`0.13 s` vs. DuckDB `0.10 s`), accelerated 5,000-table DDL **`80×`** (`1.5 s` vs. `6.0 s`), and added lock-on-retry (`e08cf50`) complementing `SET ducklake_max_retry_count = 100`.

| Priority | Backend URI | Multi-Process (1 Node) | Multi-Node (Polaris PBS) | Tradeoff / When to Use |
| ---: | --- | :---: | :---: | --- |
| **1 (Primary LAN)** | `ducklake:quack:<host>:9494` | Yes (`con.execute`) | Yes (guarded) | Native-type inlining (`UBIGINT` H3, dates, nested) + in-memory `ducklake_commit` retries. **Gate-test in Sprint 1**; requires guardrails above + stop-and-copy backups. |
| **1b (Active RQ1 Twin / Multi-Node Fallback)** | `ducklake:postgres:dbname=... host=<head>` | Yes | Yes (PG 12+, pref. **PG 17**) | **Active benchmark twin & zero-code fallback** (`SET ducklake_max_retry_count = 100`). Online `pg_dump`/PITR, mature RBAC, cross-engine interop (DataFusion/Spark/Trino). Remaining gap vs. Quack: `VARCHAR`/`BYTEA` translation on inlined `UBIGINT`/dates/nested + network retry latency. |
| **2 (1-node fallback)** | `ducklake:sqlite:/nvme/.../metadata.sqlite` | Yes (DuckLake retries on lock) | No (unsafe over NFS/Lustre) | Lightweight single-node fallback on Surya-III or 1-node Polaris if both Quack and PG are unavailable. |

## 3. Environment Isolation Strategy

Active environments **must not be upgraded in place** ([`AGENTS.md`](../../AGENTS.md)). Today, [`environment.yml`](../../environment.yml#L11), [`environment-processing.yml`](../../environment-processing.yml#L12), and [`jobs/environment-polaris.yml`](../../jobs/environment-polaris.yml#L11) all pin `duckdb>=1.4,<2`.

| Conda Environment | File | DuckDB Pin | Purpose & Status |
| --- | --- | --- | --- |
| `ecore-weather` | [`environment.yml`](../../environment.yml) | `>=1.4,<2` | **Unchanged.** Native NOAA ingestion & backup on workstation. |
| `ecore-weather-polaris` | [`jobs/environment-polaris.yml`](../../jobs/environment-polaris.yml) | `>=1.4,<2` | **Unchanged.** Native ingestion on Polaris PBS. |
| `ecore-processing` | [`environment-processing.yml`](../../environment-processing.yml) | `>=1.4,<2` | **Unchanged** until full-study 3 km baseline finishes. |
| `ecore-model` | [`environment-model.yml`](../../environment-model.yml) | none | **Separate GPU env.** `torch==2.13.0+cu130`, `natten==0.21.7+torch2130cu130`, `nvidia-physicsnemo==2.2.2`, `earth2studio==0.20.0`. Verify Polaris A100 CUDA driver/wheel pair before training (currently Colab L4 tested only!). |
| **`ecore-lakehouse` (NEW — Sprint 0/1)** | [`environment-lakehouse.yml`](../../environment-lakehouse.yml) | **`>=2.0.1,<2.1`** | **New isolated pilot env.** DuckDB `2.0.1+` LTS (target `2.0.2` Jan 2027), DuckLake 1.1 + Quack extensions, **`dbt-duckdb` (`>=1.12,<2`)**, `pyarrow`, `zarr==3.3.0`, `xarray>=2026.7.0` (compatible w/ `2026.12.0`), `dask[distributed]`, `scipy`, `pyresample`, `satpy`, `rioxarray`, `rasterio`, `pyproj`, `shapely`, `scikit-image`, `pysteps`, `pyyaml`, `psutil`, `pytest`. |

## 4. Surgical Repository Refactoring Map

Preserve the existing 8-subpackage layout (`core`, `sources`, `ingest`, `storage`, `jobs`, `processing`, `reporting`, `ui`) and add **one** new subpackage (`catalog`) plus `config/` and `dbt/`.

```text
E-CORE_EO_Weather_Forecasting/
├── config/                                # NEW: Environment & variant specs (no secrets!)
│   ├── profiles/
│   │   ├── pilot_surya.yml                # Local POSIX + localhost:9494 Quack
│   │   ├── pilot_polaris.yml              # /eagle POSIX + PBS head-node Quack
│   │   └── cluster_3node.yml              # Future: slab-011.lan:9494 + Cubo³ MinIO S3
│   └── variants/
│       ├── pr_3km_raw.yml                 # Master 288×280, crop 256×256, uncorrected
│       ├── pr_2km_raw.yml                 # Master 432×420, crop 384×384 (or 256×256)
│       ├── pr_2km_parallax.yml            # Master 432×420, ACHAF parallax (C01/02/03/07/13)
│       ├── pr_1km_raw.yml                 # Master 864×840, crop 512×512, uncorrected
│       └── pr_1km_parallax.yml            # Master 864×840, ACHAF parallax
├── dbt/                                   # NEW: Medallion SQL layer (see Doc 02)
│   ├── dbt_project.yml
│   ├── catalogs.yml                       # dbt v2 native DuckLake config
│   ├── profiles.yml                       # dbt v2 / legacy dbt-duckdb target profiles
│   ├── seeds/storm_blocks.csv             # Named events (Fiona, Ernesto, Erin, etc.)
│   ├── models/{raw,staging,curated}/
│   └── tests/                             # Leakage, >=24h buffer, URI & causality tests
└── src/ecore_weather/
    ├── catalog/                           # NEW: Thin lakehouse control-plane wrapper
    │   ├── __init__.py
    │   ├── config.py                      # Profile/variant YAML loader + path resolver
    │   ├── ducklake.py                    # Quack server lifecycle + client attach + fallbacks
    │   ├── register.py                    # Non-destructive scanner -> raw.archive_inventory
    │   ├── telemetry.py                   # COST & Quack commit/retry/RSS instrumentation
    │   └── bundle.py                      # Frozen offline Polaris Training Bundle exporter
    ├── sources/
    │   ├── glm.py                         # NEW: Anonymous S3 GOES-16/19 GLM-L2-LCFA reader
    │   └── dem.py                         # NEW: Copernicus GLO-30 COG mosaic + TJUA proximity
    ├── ingest/
    │   └── glm_monthly.py                 # NEW: Streaming 20 s -> 10-min 0.1° monthly Zarr v3
    ├── processing/                        # REFACTOR (incremental, keep APIs stable)
    │   ├── transforms.py                  # Add glm/static hooks; keep 12 km LCC grid intact
    │   ├── process_store.py               # Fix estimate() hardcoded chunks; extend invariants/stats
    │   ├── process_catalog.py             # Delegate window/split queries to DuckLake; retire Icechunk
    │   ├── process_model.py               # Fix loader_check ABI-only filter; unlock radar+GLM path
    │   ├── process_parallax.py            # Driven by variant YAML parallax_mode flag
    │   └── storm_cube.py                  # Align explicit BloscShuffle.shuffle codec
    ├── reporting/
    │   └── verification_v2.py             # NEW: 33 km CSI/POD/SR, TI objects, pFSS, reliability, pysteps
    └── jobs/
        └── jobs_multinode.py              # Update runtime-code copy list when catalog/ added
```

### Existing File-by-File Disposition Table

| File / Symbol | Current State (Verified) | Disposition | Specific Sprint Action |
| --- | --- | --- | --- |
| [`src/ecore_weather/core/paths.py`](../../src/ecore_weather/core/paths.py) | `repository_root()`, `result_path()`, `ReceiptPath` folding into `study.json` | **Keep** | Reuse for locating `config/`, `dbt/`, and compact receipts. |
| [`src/ecore_weather/jobs/index.py`](../../src/ecore_weather/jobs/index.py) | 7-table standalone DuckDB, `_writer_lock`, `merge_snapshots` (`L280-L393`), duplicate `_archive_row` (`L119-L120`), mid-file self-imports (`L232-L240`) | **Keep + Bridge** | Keep untouched for active DuckDB 1.x ingestion. In Sprint 0/1, clean duplicate imports/calls only when safe; export snapshot tables one-way into `raw.*` for lakehouse pilot. Retire `merge_snapshots` **only after** multi-node Quack passes live Polaris validation. |
| [`src/ecore_weather/jobs/jobs_multinode.py`](../../src/ecore_weather/jobs/jobs_multinode.py) | `copy_worker_code` (`L219-L245`) copies `src/ecore_weather`, `scripts/dataset_jobs.py`, and 3 `jobs/` files; omits `dataset_report.py` and `goes_polaris_partitions.json` | **Extend (Sprint 1/5)** | Add optional PBS head-node Quack launch hook and ensure `config/` is included in runtime-code copy when used by multi-node GLM/processing jobs. |
| [`src/ecore_weather/processing/process_catalog.py`](../../src/ecore_weather/processing/process_catalog.py) | Writes Parquet + `process.duckdb` (`L17-L53`, **missing `_writer_lock`**); `build_catalog`/`open_virtual_archive` (`L80-L172`) **still use Icechunk** | **Refactor (Sprint 1)** | Add `_writer_lock` (or route through `catalog.ducklake`). Remove `native.icechunk` code path after confirming no active callers; update `pyproject.toml:27` `virtual-catalog` extra. |
| [`src/ecore_weather/processing/process_store.py`](../../src/ecore_weather/processing/process_store.py) | Plain Zarr v3 `data.zarr` (`L314-L346`); `estimate()` (`L192`) hardcodes `chunks=(1,256,256)`; `export_statistics()` (`L576-L618`) writes basic `stats.json` + minimal `invariants.zarr` | **Extend (Sprint 2)** | Make `estimate()` use `Recipe` chunk shape; extend `invariants.zarr` with `nexrad_proximity`, `mrms_coverage_mask`, verified `topo`; extend `stats.json` with quantile thresholds and split provenance; keep `data.zarr` intact. |
| [`src/ecore_weather/processing/process_model.py`](../../src/ecore_weather/processing/process_model.py) | `caribbean_adapter` (`L87-L88`) rejects radar models; `loader_check` (`L231-L232`) tests `abi*` only when present | **Fix & Extend (Sprints 0, 3)** | Fix `loader_check` to accept explicit `variables` (testing MRMS + GLM channels too!). Add StormScope V2 radar+GLM adapter once GLM & invariants exist. |
| [`src/ecore_weather/processing/transforms.py`](../../src/ecore_weather/processing/transforms.py) | `BANDS=(1,2,3,7,8,9,10,13)`, `RADAR_PRODUCTS={'refc','refc_base'}`, 12 km LCC grid (`L107-L125`), causal `align_observations` (`L340-L373`) | **Extend (Sprint 2)** | Preserve exact LCC grid & causal logic; add optional `glm_events` variable and variant-YAML-driven constructor. |
| [`src/ecore_weather/processing/storm_cube.py`](../../src/ecore_weather/processing/storm_cube.py) | `storms.zarr` 3 km `256×256` 7-storm cube; `L187` omits explicit `shuffle=BloscShuffle.shuffle` | **Tidy (Sprint 0)** | Align Blosc codec shuffle explicitly; keep 7-storm demo lifecycle isolated from full lakehouse variants. |
| [`src/ecore_weather/reporting/dataset_report.py`](../../src/ecore_weather/reporting/dataset_report.py) | `report.duckdb` (`L273-L284`, **missing `_writer_lock`**), pixel-weighted stats | **Tidy / Bridge** | Add `_writer_lock` or keep strictly single-writer; leave existing 596 audits & 1,784 diagnostic rows untouched. |
| [`src/ecore_weather/ingest/monthly.py`](../../src/ecore_weather/ingest/monthly.py) | Dead unreachable code at `L476-L560` after unconditional returns (`L463-L475`) | **Tidy (Sprint 0)** | Remove dead block during maintenance when ingestion is paused. |
| [`jobs/polaris_process.pbs`](../../jobs/polaris_process.pbs) | Defaults `ECORE_PROCESS_RESOLUTION:-1`, writes ephemeral `$scratch/processed`, copies `closed-index.duckdb` (`L92`) | **Extend (Sprint 1/2)** | Add `ECORE_PROCESS_VARIANT` (YAML path), optional head-node Quack wrapper, and bundle export target on `/eagle`. |
| [`jobs/goes_source_issues.json`](../../jobs/goes_source_issues.json) | Records 1 of the 2 confirmed corrupt C02 objects (`2023-10-13T14:20:20.900000Z`) | **Audit (Sprint 0)** | Confirm whether `2024-09-29T16:00:21.100000Z` evidence lives in archive `complete.json` / STAC receipts and ingest both into `raw.archive_inventory` + `raw.source_gaps` without hardcoding source exceptions. |
| [`scripts/dataset_jobs.py`](../../scripts/dataset_jobs.py) / [`scripts/dataset_report.py`](../../scripts/dataset_report.py) | Thin CLI wrappers | **Keep thin** | Add subcommands (e.g., `lakehouse serve|register|build|benchmark|export-bundle`, `fetch glm`) delegating directly to `src/ecore_weather/catalog/`. |

## 5. Draft YAML Configuration Contracts

### 5.1 Profile Schema (`config/profiles/<name>.yml`)

```yaml
# config/profiles/pilot_surya.yml  (design spec — no credentials committed!)
profile_name: pilot_surya
site: surya
catalog:
  backend: ducklake-quack           # ducklake-quack | ducklake-sqlite | ducklake-postgres
  ducklake_version: "1.1"
  metadata_path: /nvme/ecore-lakehouse/metadata.ducklake
  quack_host: 127.0.0.1
  quack_port: 9494                  # Official Quack default
  quack_allow_other_hostname: false
  quack_disable_ssl: true           # Loopback only; use TLS proxy for non-local
  quack_token_env: ECORE_QUACK_TOKEN
  data_inlining_row_limit: 500      # Tune via Sprint 1 COST sweep: 0/10/100/500/1000
storage:
  raw_root: /mnt/p/ecore_eo_datasets
  data_path: /nvme/ecore-lakehouse/lakehouse/      # Or shared /eagle/... on Polaris
  variants_root: /mnt/p/ecore_eo_datasets/processed/variants
  scratch_root: /nvme/ecore-scratch
  bundle_export_root: /mnt/p/ecore_eo_datasets/bundles
  reserve_disk_percent: 5.0
compute:
  executor: process                 # process | dask-local | dask-pbs
  workers: 8                        # Measured workstation baseline; 0 = CPU affinity
  memory_mib: 65536
  prefetch_batches: 4
```

For `pilot_polaris.yml`, swap `raw_root` and `data_path` to `/eagle/lighthouse-upr/ecore_eo_datasets/...` (shared Lustre mounted on every Polaris node — no multi-node storage access barrier), `quack_host` to the PBS head-node IP (private HSNet fabric / TLS proxy; keep `quack_allow_other_hostname: false` except in isolated tests), `scratch_root` to `/local/scratch/ecore-${USER}` (catalog DB stays local here during the job and syncs closed snapshots to `/eagle`), and `bundle_export_root` to `/eagle/lighthouse-upr/ecore_eo_datasets/bundles`. For the **future Sprint 5 `cluster_3node.yml` profile only**, swap `quack_host` to `slab-011.lan`, `data_path` to `s3://pvs3-ecore/lakehouse/`, and `variants_root` to `s3://pvs3-ecore/variants/` (with MinIO credentials loaded strictly via environment / DuckDB `CREATE SECRET`).

### 5.2 Variant Schema (`config/variants/<variant_id>.yml`)

```yaml
# config/variants/pr_3km_raw.yml  (design spec)
schema: 1
variant_id: pr_3km_raw
resolution_km: 3
bbox: [-70.24, 14.36, -62.56, 22.04]
projection_proj4: "+proj=lcc +lat_1=15 +lat_2=21 +lat_0=18.2 +lon_0=-66.4 +datum=WGS84 +units=m +no_defs"
grid_alignment_m: 12000             # Master grid: 288 x 280 at 3 km (432x420 @ 2 km, 864x840 @ 1 km)
model_crop_hw: [256, 256]           # Divisible by 4x4 patch; sliced at loader/bundle time
goes:
  bands: [1, 2, 3, 7, 8, 9, 10, 13]
  quality_policy: good              # good (DQF==0) | conditional (DQF in {0,1})
  parallax_mode: none               # none | cloud-height (acha_v1)
  parallax_bands: []                # [1, 2, 3, 7, 13] when parallax_mode == cloud-height
  handoff_utc: "2025-04-04T15:10:00Z" # Overridable after Sprint 0 overlap audit
mrms:
  products: [refc, refc_base]
  loss_mask_policy: pixel_valid_and_tjua_rqi
  rqi_threshold: 0.0                # Keep valid >0 or tune in ablation; never filter whole ROI!
glm:
  enabled: true
  source_grid_deg: 0.1
  transform: log1p                  # Applied during variant materialization, raw counts kept in glm_zarr/
  min_granules_per_10m: 24          # Quality flag threshold (30 expected per 10-min window)
static:
  dem_source: copernicus_glo30
  ocean_fill_m: 0.0
  radar_proximity_site: TJUA
storage:
  format: plain_zarr_v3
  codec: blosc_zstd_3_shuffle
  chunk_time: 1
  shard_time: 0
  spatial_chunk: 0                  # Full master ROI frame per chunk
split_policy: v2_paper              # v2_paper (2021-23/24/25-26H1) | legacy_4_1_05
split_buffer_hours: 24
record_code_identity: false         # Opt-in only per AGENTS.md (ECORE_RECORD_CODE_IDENTITY=1)
```

## 6. Operational & Governance Guardrails

- **No destructive moves on raw archives:** `catalog/register.py` scans `complete.json` markers and ZIP headers read-only; raw ZIPs never move, copy, or get rewritten.
- **No implicit code-lineage blocking:** `scientific_id` hashes only the scientific recipe and selection metadata. Optional `code_identity` records only when `ECORE_RECORD_CODE_IDENTITY=1` is explicitly exported.
- **Safe pause discipline:** Never modify active fetching code, environments, or DuckDB files while a job holds ownership locks; exit code `75` always represents an intentional resumable pause.
- **No credential leakage:** Quack tokens, HF keys, and MinIO credentials never appear in `config/*.yml`, `dbt/profiles.yml`, notebooks, logs, or committed receipts.
