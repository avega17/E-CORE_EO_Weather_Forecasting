# 05 — Sprint Roadmap, COST Benchmarks, Storage Budget & Cutover Checklist

This roadmap turns the blueprint into **six gated implementation sprints** (Sprints 0–5), embeds the **McSherry et al. (2015) COST** benchmark protocol for PV-S3 RQ1, budgets storage against the **10 TB ALCF Eagle quota**, and provides a risk register plus the **3-node PV-S3 cluster cutover checklist**.

## 1. Phased Implementation Sprints (Entry Gates, Deliverables, Tests & Exit Criteria)

> **Rule ([`AGENTS.md`](../../AGENTS.md)):** Never modify running fetch code or active Conda environments during Sprints 0–4. Confirm pause / idle state before any maintenance edit affecting shared scripts.

### Sprint 0 — Hygiene, Environment Isolation & Static/Handoff Audits (Week 0.5–1)

- **Entry gate:** Confirm current 3 km workstation processing job status (`process status`) and Eagle allocation state; do not disturb active runs.
- **Deliverables:**
  - Create isolated **`environment-lakehouse.yml`** (DuckDB 2.0 LTS, DuckLake 1.1 + Quack, `dbt` v2 or `dbt-duckdb`, `pyarrow`, `zarr==3.3.0`, `xarray>=2026.7.0`, `dask[distributed]`, `rioxarray`, `scikit-image`, `pysteps`). Leave `ecore-weather`, `ecore-processing`, `ecore-model`, and `jobs/environment-polaris.yml` untouched.
  - **Done (Sprint 0):** Read-only inspection of **`nvidia/stormscope-goes-mrms`** CONUS static assets (`topo.npy`, `nexrad_proximity.npy`, `mrms_coverage_mask.npy`, `lat/lon.npy`, `goes/mrms_means/stds.npy`, `registry.json`) recorded in [`hf_static_parity.json`](hf_static_parity.json). Retires the crude ETOPO 2022 Flash workaround (`caribbean-elevation.tif` + `--allow-approximate-topography`) in favor of **Copernicus GLO-30 DEM**; documents `topo.npy` bathymetry scaling (`0 m ≈ 0.5814`), `nexrad_proximity.npy` Gaussian `σ = 150 km`, and inverted `mrms_coverage_mask.npy` (`True = masked-out`).
  - Read-only **GOES-16 → GOES-19 April 1–8, 2025 overlap audit** helper prepared for execution against Surya-III `/mnt/p` or Eagle ZIPs (reconciling OSPO `2025-04-04T15:10:00Z` vs. repo `2025-04-07T15:00:00Z`).
  - Confirm status of both confirmed corrupt C02 objects (`2023-10-13T14:20:20.9Z`, `2024-09-29T16:00:21.1Z`) across `jobs/goes_source_issues.json` and archive receipts.
  - Optional code hygiene when idle: remove dead code in [`ingest/monthly.py:476-560`](../../src/ecore_weather/ingest/monthly.py#L476-L560), duplicate imports in [`jobs/index.py:232-240`](../../src/ecore_weather/jobs/index.py#L232-L240) / [`reporting/benchmark.py:233-245`](../../src/ecore_weather/reporting/benchmark.py#L233-L245), double `_archive_row` call in [`jobs/index.py:119-120`](../../src/ecore_weather/jobs/index.py#L119-L120), explicit `shuffle=BloscShuffle.shuffle` in [`storm_cube.py:187`](../../src/ecore_weather/processing/storm_cube.py#L187), and `_writer_lock` in `process_catalog.py` / `dataset_report.py`.
- **Exit gate:** `ecore-lakehouse` imports pass + DuckDB 2.0 + DuckLake 1.1 + Quack `9494` local smoke test succeeds; [`hf_static_parity.json`](hf_static_parity.json) recorded (done); handoff date decision recorded after running overlap audit on Surya-III/Eagle ZIPs.

### Sprint 1 — Local Quack + DuckLake 1.1 + dbt Bring-Up & COST Baseline (Weeks 1–2)

- **Entry gate:** Sprint 0 static/env gates green.
- **Deliverables:**
  - `config/profiles/{pilot_surya,pilot_polaris,cluster_3node}.yml` & `config/variants/pr_*.yml`.
  - `src/ecore_weather/catalog/{config.py,ducklake.py,register.py,telemetry.py}` (including SQLite 1-node & PostgreSQL 12+ multi-node fallbacks).
  - **dbt compatibility gate:** Test `dbt` v2 (`catalogs.yml`, `use_catalogs_v2: true`) against DuckDB 2.0 LTS / DuckLake 1.1 / Quack v3; fall back cleanly to Python `dbt-duckdb` (`profiles.yml`) if the pinned ADBC driver lags.
  - Initialize `dbt/` medallion (`raw.*`, `staging.*`, `curated.*`), import existing `archive_index.duckdb` / `report.duckdb` / `preparation/*.parquet` zero-copy (`ducklake_add_data_files`), register all existing 5.5-yr GOES + MRMS ZIPs read-only.
  - Implement `src/ecore_weather/sources/dem.py` (Copernicus GLO-30 COG mosaic, ocean=`0.0 m`, conservative block average onto master LCC grids) and TJUA Gaussian radar proximity.
  - Retire remaining `native.icechunk` code path from [`process_catalog.py:80-172`](../../src/ecore_weather/processing/process_catalog.py#L80-L172) and `pyproject.toml:27` after verifying zero active callers.
  - Execute the **September 2022 (Hurricane Fiona) COST & Quack concurrency benchmark** (Section 2 below) on Surya-III (`1` thread vs. up to `16C/32T`) and Polaris (`1` thread vs. `32C/64T`, 1-node and optional 2-node PBS debug job).
- **Required tests:** Synthetic causality test (4/6/9/11 min gaps, no-reuse ties), DuckLake `set_option` non-rollback guard, Quack token auth + remote `DISABLE_SSL` / TLS test, concurrent 16-writer stress test (evaluating whether Quack passes or triggers SQLite/Postgres fallback), `dbt test` (uniqueness, `>=24h` buffer, URI resolution, zero corrupt IDs).
- **Exit gate:** Zero data loss, 100% URI resolution on registered ZIPs, `curated.pilot_benchmarks` populated with baseline COST numbers, Quack stability go/no-go documented.

### Sprint 2 — GLM-L2-LCFA Streaming Ingestion & `pr_3km_raw` Bundle (Weeks 3–4)

- **Entry gate:** Sprint 1 catalog + dbt build passing.
- **Deliverables:**
  - `src/ecore_weather/sources/glm.py` and `src/ecore_weather/ingest/glm_monthly.py` (anonymous S3, streaming 20 s → 10-min `0.1°×0.1°` `10–26°N, 76–56°W` monthly Zarr v3, raw `int32` counts + `granules_present`). Pilot **Sep 2022** first to measure exact compression ratio & throughput before 5.5-yr sweep (Polaris 32C/64T multi-node PBS or Surya-III 16C/32T).
  - Update `process_store.py` (`estimate()` chunk bug fix, extended `invariants.zarr` with `topo_copernicus_m`/`nexrad_proximity`/`mrms_coverage_mask`, extended `stats.json` with V2 quantiles & CONUS refs) and `process_model.py:231` (`loader_check` includes MRMS + GLM!).
  - Materialize `variants/pr_3km_raw` plain Zarr v3 store (reusing verified existing 3 km uncorrected ABI/MRMS outputs where `scientific_id` matches — **do not unnecessarily re-run 496 GB!** — merging `glm_log_events` cleanly) and run `dbt build`.
  - Implement `src/ecore_weather/catalog/bundle.py` and export the frozen **`/eagle/.../bundles/pr_3km_raw/`** bundle (`data.zarr`, `invariants.zarr`, `causal_windows.parquet`, `stats.json`, `provenance.json`).
  - Update [`jobs/jobs_multinode.py`](../../src/ecore_weather/jobs/jobs_multinode.py#L219-L245) runtime-code copy list to cover `config/` and `catalog/` for multi-node jobs.
- **Exit gate:** `loader_check` passes on **all** 11 channels (8 ABI + 2 MRMS + GLM); `bundle.py` checksum verified; Polaris GPU node reads `bundle/` with zero live Quack dependency.

### Sprint 3 — `verification_v2.py`, E0 Baselines & E1/E2 3 km Fine-Tuning (Weeks 5–8)

- **Entry gate:** Polaris A100 CUDA / Torch / NATTEN / `earth2grid` (`TORCH_CUDA_ARCH_LIST="8.0"`) environment validated inside a PBS debug allocation; `pr_3km_raw` bundle verified on `/eagle`.
- **Deliverables:**
  - `src/ecore_weather/reporting/verification_v2.py` (33 km nbhd `CSI/POD/SR` at `25/30/35/40/55 dBZ`, paired bootstrap CI `n=10,000`, `skimage` TI object tracking + storm-age CI, 16-member `pFSS`, adaptive reliability diagrams, `pysteps` Eulerian/Lagrangian/STEPS baselines, NAM `priconest` matched-hour evaluator).
  - **`E0`** zero-shot evaluation on `2025–2026 H1` test split (`v2_paper`): Stock V2 Teacher (3 km) & Flash + `pysteps` + NAM.
  - **`E1`** primary PR fine-tuning (Surya-III RTX 5070 Ti 16 GB smoke test → Polaris 4× A100 40 GB DDP): Stage 1 pos-embed warm-up (`1–2` ep) + Stage 2 `physicsnemo.experimental.peft` LoRA (low + mid-noise experts first; high-noise frozen); select checkpoints on `2024` validation split.
  - **`E2`** ablation: LoRA vs. differential-LR full FT, frozen vs. `≤ 1–2` ep high-noise expert, PR-centered vs. CONUS-scale lat/lon check.
- **Exit gate:** Complete `E0–E2` score tables (including warm-rain `25/30/35 dBZ` and deep `40/55 dBZ`), reliability diagrams, and measured Polaris node-hours/epoch recorded in `curated.pilot_benchmarks`.

### Sprint 4 — ACHAF Backfill & 2 km / 1 km Parallax Ablations (Weeks 9–12)

- **Entry gate:** `E1` baseline verified; check Eagle free quota (`myprojectquotas`) before materializing `2 km` and `1 km` full stores!
- **Deliverables:**
  - Complete 5.5-year `ABI-L2-ACHAF` backfill (`~11 GB` estimated retained; `3.38 GB` already on workstation) and register in `staging.acha_frames`.
  - Optional: archive `RadarQualityIndex_00.00` (hourly or 10-min) on Eagle for dynamic RQI mask ablations after auditing the 2025–2026 H1 RQI shift.
  - Materialize paired `pr_2km_raw` / `pr_2km_parallax` (`432×420`) and `pr_1km_raw` / `pr_1km_parallax` (`864×840`) — using **explicit temporal blocks** if storage budget requires (per [`AGENTS.md`](../../AGENTS.md) 5% reserve rule!).
  - Verify Satpy `cth_radius_of_influence=15000` vs `50000` on deep hurricane eyewalls (Fiona/Ernesto/Erin) and confirm `C08/C09/C10` stay strictly unshifted.
  - Run **`E3`** (2 km) and **`E4`** (1 km) training & verification ablations on identical held-out storm windows.
- **Exit gate:** Paired parallax delta tables quantifying alignment impact by cloud regime (`shallow`, `sea-breeze`, `deep tropical`) and grid spacing.

### Sprint 5 — 3-Node PV-S3 Cluster Cutover (Thesis Alignment)

- **Checklist:**
  1. Deploy **MinIO** on **Cubo³** (12 TB striped ZFS + 12 TB RAID-1 DAS scheduled backups) and mirror `lakehouse/` and `variants/` buckets (verify SHA-256).
  2. Move the DuckDB 2.0 + DuckLake 1.1 + **Quack** daemon from Surya-III loopback to dedicated **Slab-011** (Thunderbolt 3 NVMe), fronted by TLS reverse proxy (or isolated VLAN policy).
  3. Restore / copy `metadata.ducklake` + update `OVERRIDE_DATA_PATH true` (only after full backup!) to point at `s3://pvs3-ecore/lakehouse/`.
  4. Switch active profile from `pilot_surya.yml` → **`cluster_3node.yml`** with **zero changes** to `dbt/models/*.sql` or `src/ecore_weather/processing/*.py`.
  5. Re-run the exact **Sep 2022 Hurricane Fiona COST & Quack concurrency suite** over 10GbE LAN to isolate object-storage + network disaggregation overhead vs. the Sprint 1 local POSIX + loopback baseline (feeding PV-S3 thesis Chapter 4 / RQ1).
  6. Keep `pilot_surya` read-only snapshot until `cluster_3node` passes full parity checks (`COUNT(*)`, row checksums, `dbt test`, Zarr read-back hash match).

## 2. PV-S3 RQ1 COST & Concurrency Benchmark Protocol

Grounded in McSherry, Isard & Murray (*Scalability! But at what COST?*, [USENIX HotOS 2015](https://www.usenix.org/conference/hotos15/workshop-program/presentation/mcsherry)) and [`AGENTS.md`](../../AGENTS.md) reporting rules:

- **Fixed benchmark slice:** `2022-09-01T00:00Z` to `2022-10-01T00:00Z` (**September 2022 — Hurricane Fiona**; 1 full month, 4,320 ten-minute slots, GOES-16 + MRMS `refc`/`refc_base` + GLM pilot).
- **Mandatory controlled pause:** Stop active fetching and background DAS readers before benchmark runs. Record cache state (`fresh app cache`, **never** claim cold OS page cache unless explicitly dropped/measured!).
- **Single-thread baseline (`COST` denominator):** Competent single-process, `threads=1, dask_workers=1` run measuring: archive registration → staging/causal SQL → 1-day/1-month Zarr read-back & chunk compression ratio.
- **Scaling & tuning matrix:**
  - **Surya-III (16C/32T):** `{1, 4, 8, 16, 32}` workers against loopback Quack (`:9494`), plus comparison against `ducklake:sqlite:`.
  - **Polaris (32C/64T/node):** `{1, 8, 16, 32, 64}` workers on 1 node against head-node Quack; optional 2–3 node PBS test over interconnect writing to `/eagle`.
  - **DuckLake inlining sweep:** `data_inlining_row_limit ∈ {0, 10, 100, 500, 1000}` measuring commit latency (`p50/p95`), retry counts, Parquet file count created, compaction flush time, and aggregation query time.
- **Required separate metrics (never conflate):** Listed source bytes, transferred bytes, logical uncompressed bytes, retained compressed bytes, elapsed wall time, summed CPU time, summed process RSS (explicitly noting shared-page double-counting — not unique RAM or GPU VRAM!), Quack commit count/latency/retries, and Zarr chunk read latency (`1`/`6`/`12`-frame windows). Delete successful disposable benchmark stores afterward.

## 3. ALCF Eagle 10 TB Storage Budget (Planning Estimate)

Project quota on `/eagle/lighthouse-upr` is **10 TB decimal** (confirmed Oct 24, 2026; always refresh `myprojectquotas` before submitting PBS jobs!).

| Asset | Site Status | Estimated Decimal Size | % of 10 TB Quota | Notes |
| --- | --- | ---: | ---: | --- |
| Raw GOES 8-band `CMIPF` (536 ZIPs) | On Eagle | `0.86 TB` | 8.6% | Immutable authoritative archive |
| Raw MRMS `refc` + `refc_base` (134 ZIPs) | On Eagle | `0.013 TB` | 0.1% | Immutable authoritative archive |
| Raw GLM-L2-LCFA `0.1°` monthly Zarrs (Sprint 2) | Planned | `~0.004 TB` | <0.1% | Raw integer counts + granule QC |
| Raw `ABI-L2-ACHAF` (Sprint 4) | Partial on DAS (3.38 GB) | `~0.011 TB` | 0.1% | Full-study estimate from 17 pilot scans |
| DuckLake Parquet (`raw`+`staging`+`curated`) | Planned | `< 0.005 TB` | <0.1% | Metadata/QC only (no raster pixels!) |
| NAM `priconest` IBTrACS events (optional) | Planned | `~0.012 TB` | 0.1% | Listed ranges `11.71 GB` (`33.45 GB` uncomp.) |
| **`pr_3km_raw` full plain Zarr v3** | Building on DAS | **`~0.50 TB`** | 5.0% | Sample estimate (`496 GB` w/ 20% allowance) |
| `pr_2km_raw` + `pr_2km_parallax` (full 5.5 yr) | Planned | `~1.8–2.2 TB` | ~20% | Rough scaling (`2.25×` pixels vs 3 km) — measure pilot first! |
| `pr_1km_raw` + `pr_1km_parallax` (full 5.5 yr) | Planned | `~5.0–7.5 TB` | **50–75%** | **Tight!** Use **temporal blocks** or `512×512` crop + measure empirical compression before materializing full 5.5 yr. |
| Checkpoints, ensembles, scratch, Conda envs | Ongoing | `~0.5–1.0 TB` | 5–10% | Retain `5%` free reserve per [`AGENTS.md`](../../AGENTS.md) |

> **Budget takeaway:** Raw + `pr_3km_raw` + `2 km` paired variants fit comfortably (`~3.5–4.5 TB`), whereas **two full 5.5-year `1 km` variants risk exhausting the 10 TB quota**! Materialize `1 km` either on the `512×512` crop or as explicit storm-season temporal blocks (or run ephemerally on 3.2 TB node-local `/local/scratch`!).

## 4. Risk Register

| Risk | Severity | Likelihood | Mitigation |
| --- | :---: | :---: | --- |
| **Quack pre-release bugs / hang under multi-node Polaris concurrency** | High | Medium | Behind `catalog/ducklake.py` abstraction; Sprint 1 16–32 writer stress gate; fallback to `ducklake:sqlite:` (1-node) or `ducklake:postgres:` (multi-node). |
| **dbt v2 ADBC DuckDB pin lags DuckDB 2.0 / DuckLake 1.1 / Quack v3** | Medium | Medium | Sprint 1 compatibility gate; dual config ready (`catalogs.yml` vs. Python `dbt-duckdb` `profiles.yml`). |
| **DuckLake `SET SORTED BY` parallel insert produces overlapping files** (`#1376`) | Medium | High | Explicit single-threaded post-load compaction pass on `staging.*`. |
| **Polaris A100 (SM 8.0) vs. Colab L4 (SM 8.9) CUDA/NATTEN/Earth2Grid mismatch** | High | Medium | Validate `environment-model.yml` + `TORCH_CUDA_ARCH_LIST="8.0"` in a PBS debug node *before* Sprint 3 training submissions. |
| **`physicsnemo.experimental.peft` API drift between `2.2.2` and `26.08`/`26.11` docs** | Medium | Medium | Inspect installed `physicsnemo==2.2.2` module directly in Sprint 3; keep differential-LR full FT (`E2`) as zero-PEFT-dependency fallback. |
| **CONUS `topo.npy` bathymetry vs. land-only Copernicus GLO-30 (`ocean = 0.0 m`)** | High | Medium | Sprint 0 audit done ([`hf_static_parity.json`](hf_static_parity.json)): ETOPO Flash workaround retired; keep `topo_copernicus_m` separate from zero-shot CONUS Teacher `E0` input, and assert `mrms_coverage_mask` sign (`True = masked-out` in HF). |
| **2025–2026 H1 MRMS RQI shift biases static loss masks across splits** | Medium | Medium | Audit monthly RQI distributions across 2021–2026 first; decouple empirical TJUA coverage mask from single-year RQI snapshots. |
| **Full-study `1 km` paired variants exceed 10 TB Eagle quota** | High | High | Require `myprojectquotas` + sample-based empirical compression estimate + `5%` reserve; use `512×512` crop or temporal blocks. |
| **ALCF Polaris proxy / TLS policy blocks non-local Quack HTTP** | Medium | Low–Med | Confirm internal HSNet traffic rules; use `allow_other_hostname=true` + ephemeral token + TLS proxy or Postgres fallback. |
| **Unintended modification of active DuckDB 1.x ingestion envs/files** | High | Low | Strictly isolate `environment-lakehouse.yml`; read-only scans of `raw/` and snapshots of legacy `.duckdb` files. |
