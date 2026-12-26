# 06 — Verified Reference Library & Agent Skills Plan

This document catalogs (A) verified official library, specification, and paper references for all upcoming sprints, (B) an audit of the **9 existing `.agents/skills/`** already checked into this repo, (C) **upstream Agent Skills** recommended to install, and (D) **6 custom project-local `SKILL.md` blueprints** to author before Sprint 1 implementation begins.

---

## A. Verified Library, Specification & Scientific References

### Lakehouse, SQL & Client-Server Protocol
- **DuckDB 2.0 LTS Documentation:** https://duckdb.org/docs/2.0/
- **DuckDB 2.0 Core Extension — DuckLake:** https://duckdb.org/docs/2.0/core_extensions/ducklake
- **DuckDB Quack Remote Protocol Overview (v3 / port `9494`):** https://duckdb.org/docs/2.0/quack/overview
- **Quack Announcement Post (May 2026):** https://duckdb.org/2026/05/12/quack-remote-protocol
- **Quack Reverse Proxy Security (1.5 / 2.0 pattern):** https://duckdb.org/docs/1.5/quack/setup/reverse_proxy
- **DuckDB 2.0.1 LTS Release Post (Nov 20, 2026) & Release Calendar (`2.0.2` est. Jan 13, 2027):** https://duckdb.org/2026/11/20/announcing-duckdb-201 · https://duckdb.org/release_calendar.html
- **Quack Security Docs:** https://duckdb.org/docs/2.0/quack/security
- **Quack Troubleshooting:** https://duckdb.org/docs/2.0/quack/troubleshooting
- **Quack GitHub Repository (experimental pre-release):** https://github.com/duckdb/duckdb-quack
- **Quack Active Defects Tracked:** [`#282`](https://github.com/duckdb/duckdb-quack/issues/282) (bind double-exec), [`#323`](https://github.com/duckdb/duckdb-quack/issues/323) (placeholders), [`#325`](https://github.com/duckdb/duckdb-quack/issues/325) (auth takeover — see also [`#172`](https://github.com/duckdb/duckdb-quack/issues/172) CTAS crash, `#332` cancel, `#354` 5 s timeout, `#366` external access, `#367` lease drop, `#384` Appender)
- **DuckLake Manifesto (*SQL as a Lakehouse Format*):** https://ducklake.select/manifesto/
- **DuckLake Development Roadmap (Spec 2.0 priorities):** https://ducklake.select/roadmap
- **DuckLake 1.1 Installation, Connecting & Adding Files:** https://ducklake.select/docs/stable/duckdb/installation · https://ducklake.select/docs/stable/duckdb/usage/connecting · https://ducklake.select/docs/stable/duckdb/metadata/adding_files
- **DuckLake Choosing a Catalog Database & Backups/Recovery:** https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database · https://ducklake.select/docs/stable/duckdb/guides/backups_and_recovery
- **DuckLake Configuration (`data_inlining_row_limit`, `set_option`):** https://ducklake.select/docs/stable/duckdb/usage/configuration
- **DuckLake Data Inlining Docs & Deep Dive (Apr 2, 2026):** https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining · https://ducklake.select/2026/04/02/data-inlining-in-ducklake/
- **DuckLake 1.0 (Apr 13, 2026) & 1.1 Release Posts (Oct 21, 2026):** https://ducklake.select/2026/04/13/ducklake-10/ · https://ducklake.select/2026/10/21/ducklake-11/
- **DuckLake Upserting (`MERGE INTO`) & Schema Evolution:** https://ducklake.select/docs/stable/duckdb/usage/upserting · https://ducklake.select/docs/stable/duckdb/usage/schema_evolution
- **DuckLake Issues Tracked:** [`#1267`](https://github.com/duckdb/ducklake/issues/1267) (Quack `ROLLBACK`), [`#1376`](https://github.com/duckdb/ducklake/issues/1376) / [`#1894`](https://github.com/duckdb/ducklake/issues/1894) (`SET SORTED BY` overlap), [`#1805`](https://github.com/duckdb/ducklake/issues/1805) (external Parquet delete), [`#1847`](https://github.com/duckdb/ducklake/issues/1847) (commit stats reload), [`#1858`](https://github.com/duckdb/ducklake/issues/1858) (`expire_snapshots` stall), [`#1924`](https://github.com/duckdb/ducklake/issues/1924) (whole-file `DELETE` stats)
- **MotherDuck Release Notes (DuckDB `2.0.1+`, no Quack / no nested schemas):** https://motherduck.com/docs/about-motherduck/release-notes/

### Transformation (dbt) & GeoParquet
- **dbt-duckdb Python Adapter (default; `threads: 1` on Quack — see [`#866`](https://github.com/duckdb/dbt-duckdb/issues/866), [`#882`](https://github.com/duckdb/dbt-duckdb/issues/882)):** https://github.com/duckdb/dbt-duckdb
- **DuckDB Inside dbt v2 / Fusion (Sep 22, 2026, `catalogs.yml` — extension limitation noted):** https://duckdb.org/2026/09/22/dbt-fusion
- **dbt DuckDB Setup & Configurations:** https://docs.getdbt.com/docs/local/connect-data-platform/duckdb-setup · https://docs.getdbt.com/reference/resource-configs/duckdb-configs
- **MotherDuck Local DuckLake + dbt Cookbook:** https://motherduck.com/docs/cookbook/dbt-local-ducklake/
- **GeoParquet 2.0 Specification & Release (Nov 24, 2026):** https://geoparquet.org/releases/v2.0.0/ · https://cloudnativegeo.org/blog/2026/11/geoparquet-2-0-released/
- **GeoParquet Validator:** https://validator.geoparquet.org/

### Multidimensional Arrays, Resampling & Parallax
- **Zarr-Python v3 Codecs API (`BloscCodec`, `zstd`):** https://zarr.readthedocs.io/en/stable/api/zarr/codecs/
- **Zarr-Python v3 Arrays & Sharding:** https://zarr.readthedocs.io/en/v3.5.0/user-guide/arrays/
- **Xarray Zarr Encoding Specification (`dimension_names`, consolidated metadata):** https://docs.xarray.dev/en/latest/internals/zarr-encoding-spec.html
- **Xarray Release Notes (`v2026.02.0` sharding fix, `v2026.04.0` Zarr≥3, `v2026.09.0`; Pillar 3 targets `2026.12.0`):** https://docs.xarray.dev/en/v2026.09.0/whats-new.html
- **Earthmover — Accelerating Xarray with Zarr-Python 3:** https://earthmover.io/blog/xarray-open-zarr-improvements/
- **Satpy `ParallaxCorrection` API:** https://satpy.readthedocs.io/en/latest/api/satpy.modifiers.parallax.html
- **NOAA Enterprise Cloud Height ATBD (v3.4):** https://www.star.nesdis.noaa.gov/goesr/documents/ATBDs/Enterprise/ATBD_Enterprise_Cloud_Height_v3.4_2020-09.pdf
- **VirtualiZarr Documentation (reference only — ordinary processing uses plain Zarr v3):** https://virtualizarr.readthedocs.io/en/stable/index.html

### NVIDIA Earth-2, StormScope V2, PhysicsNeMo & NATTEN
- **StormScope V2 Paper (`arXiv:2601.17268v2`, 30 Oct 2026):** attached PDF `StormscopeV2_GOES_MRMS_GLM_Topo.pdf` (and https://arxiv.org/abs/2601.17268)
- **StormScope Model Weights & CONUS Static Reference Assets (`topo.npy`, `nexrad_proximity.npy`, `mrms_coverage_mask.npy` — inspected in [`hf_static_parity.json`](hf_static_parity.json)):** https://huggingface.co/nvidia/stormscope-goes-mrms
- **Earth2Studio StormScope GOES Example:** https://nvidia.github.io/earth2studio/main/examples/04_nowcasting/03_stormscope_goes_example/
- **Earth2Studio `stormscope.py` (`build_condition`, `cos_zenith_angle`):** https://github.com/NVIDIA/earth2studio/blob/main/earth2studio/models/px/stormscope.py
- **PhysicsNeMo Regional Weather Diffusion README:** https://docs.nvidia.com/physicsnemo/latest/physicsnemo/examples/weather/regional_weather_diffusion/README.html
- **PhysicsNeMo `XarrayDataset` Contract:** https://docs.nvidia.com/physicsnemo/latest/physicsnemo/examples/weather/regional_weather_diffusion/docs/XARRAY_DATASET.html
- **PhysicsNeMo PEFT LoRA Guide (experimental):** https://docs.nvidia.com/physicsnemo/latest/user-guide/peft.html
- **PhysicsNeMo GeoTransolver LoRA Recipe (reference pattern):** https://docs.nvidia.com/physicsnemo/26.11/physicsnemo/examples/cfd/external_aerodynamics/transformer_models/src/finetune/README.html
- **PhysicsNeMo GitHub Repository:** https://github.com/NVIDIA/physicsnemo
- **NATTEN Wheel Installation Matrix:** https://natten.org/install/
- **Earth2Grid Source Install:** https://github.com/NVlabs/earth2grid#install
- **pvlib Solar Position (`spa_python`):** https://pvlib-python.readthedocs.io/en/stable/reference/generated/pvlib.solarposition.spa_python.html

### NOAA Satellite, Radar, Lightning, DEM & NWP Sources
- **AWS Open Data — NOAA GOES-16/17/18/19:** https://registry.opendata.aws/noaa-goes/
- **NOAA OSPO GOES-19 Operational Declaration (Apr 4, 2025 15:10 UTC):** https://www.ospo.noaa.gov/data/messages/2025/04/MSG_20250402_1345.html
- **NOAA OSPO GOES Instrument Status:** https://www.ospo.noaa.gov/operations/goes/status.html
- **NOAA NESDIS GOES-19 Operational Announcement (Apr 7, 2025):** https://www.nesdis.noaa.gov/news/noaas-goes-19-now-operational-goes-east-providing-critical-new-data-forecasters
- **GOES-16 GLM Full Validation Product Performance Guide (6–14 km ellipsoid):** https://www.ospo.noaa.gov/operations/goes/product-quality-overview/ps-pvr/goes-16/GLM/Full/GOES16_GLM_FullValidation_ProductPerformanceGuide.pdf
- **AWS Open Data — NOAA MRMS:** https://registry.opendata.aws/noaa-mrms-pds/
- **NOAA MRMS Operational Tables:** https://www.nssl.noaa.gov/projects/mrms/operational/tables.php
- **NOAA RQI Explanation:** https://vlab.noaa.gov/web/wdtd/-/radar-quality-index-rqi-?selectedFolder=668045
- **NOAA Station Metadata — TJUA (Cayey, PR):** https://api.weather.gov/radar/stations/TJUA
- **AWS Open Data — Copernicus DEM (GLO-30 / GLO-90, EGM2008):** https://registry.opendata.aws/copernicus-dem/
- **NOAA IBTrACS v04r01:** https://www.ncei.noaa.gov/products/international-best-track-archive
- **NOAA ETOPO 2022 Metadata *(historical only — empirical Flash smoke-test workaround retired in favor of Copernicus GLO-30 DEM)*:** https://oceanwatch.pifsc.noaa.gov/erddap/info/ETOPO_2022_v1_60s/index.html

### Verification Baselines, Benchmarking & HPC
- **pySTEPS Documentation:** https://pysteps.readthedocs.io/
- **pySTEPS `steps.forecast` API:** https://pysteps.readthedocs.io/en/stable/generated/pysteps.nowcasts.steps.forecast.html
- **pySTEPS `dense_lucaskanade` API:** https://pysteps.readthedocs.io/en/stable/generated/pysteps.motion.lucaskanade.dense_lucaskanade.html
- **McSherry, Isard & Murray (2015), *Scalability! But at what COST?* (USENIX HotOS XV):** https://www.usenix.org/conference/hotos15/workshop-program/presentation/mcsherry
- **ALCF Polaris Documentation:** https://docs.alcf.anl.gov/polaris/
- **Hugging Face Storage Buckets S3 Guide:** https://huggingface.co/docs/hub/storage-buckets-s3

---

## B. Audit of Existing `.agents/skills/` (9 Installed Skills)

| Path | Skill Name / Version | Coverage | Sprint Relevance & Maintenance Note |
| --- | --- | --- | --- |
| `.agents/skills/duckdb/duckdb-docs/SKILL.md` | `duckdb-docs` | BM25 search of `duckdb.org` (`lts`/`current`/`blog`) & **`ducklake.select` (`stable`/`preview`)**! | **Essential.** Already covers DuckLake! Refresh 2-day local FTS cache when DuckDB 2.0 / DuckLake 1.1 queries run. |
| `.agents/skills/duckdb/query/SKILL.md` | `query` | Friendly SQL, `ASOF`, `SUMMARIZE`, row/size warnings | **Essential.** Pair with DuckDB 2.0 dialect skill (below) to avoid 1.x habits. |
| `.agents/skills/duckdb/attach-db/SKILL.md` | `attach-db` | Local `.duckdb` attach + `state.sql` | **Beneficial.** Update pattern for `USE ecore_lake;` when attaching DuckLake/Quack. |
| `.agents/skills/duckdb/spatial/SKILL.md` | `spatial` | `geometry_always_xy = true`, bbox pushdown, GeoParquet | **Essential** for GeoParquet 2.0 & TJUA/IBTrACS geometry queries. |
| `.agents/skills/duckdb/s3-explore/SKILL.md` | `s3-explore` | `httpfs`, `parquet_metadata`, S3 `CREATE SECRET` | **Essential** for Sprint 2 (`noaa-goes*` / `copernicus-dem`) & Sprint 5 (MinIO). |
| `.agents/skills/earth2studio/skills/create-datasource/SKILL.md` | `earth2studio-create-datasource` (`0.17.1`) | 14-step E2S `DataSource` scaffolding | **Beneficial.** Note version lag vs. `0.18.0` (ingest) / `0.20.0` (model). Check live E2S API before copying patterns. |
| `.agents/skills/earth2studio/skills/data-fetch/SKILL.md` | `earth2studio-data-fetch` (`0.16.0`) | 6-step E2S fetch & `VOCAB` check | **Low/Reference.** Custom repo sources already supersede stock fetchers; note `0.16.0` lag. |
| `.agents/skills/colab-operator/SKILL.md` | `colab-operator` | Colab VM CLI (`--auth=adc`, `new/exec/run/stop`) | **Beneficial** for ad-hoc L4 checks (note WSL ADC caveat). |
| `.agents/skills/hf-cli/SKILL.md` | `hf-cli` (`huggingface_hub v1.30.0`) | `hf buckets`, `sync`, downloads (`stormscope-goes-mrms`) | **Essential** for Sprint 0 HF static asset pull & annual backup verification. |

---

## C. Recommended Upstream Agent Skills to Install (Pre-Sprint 1)

| Priority | Upstream Repo / Skill | What It Prevents / Enables | Target Sprint |
| :---: | --- | --- | --- |
| **Essential** | **[`duckdb/duckdb-claude-plugin`](https://github.com/duckdb/duckdb-claude-plugin)** (`duckdb-sql`) | Teaches **DuckDB 2.0 LTS dialect changes** (`lambda x: x + 1`, `~` partial match, `//` div-by-zero error, dropped Python relation `fetchone()`, CLI agent mode). Directly prevents LLM hallucinations trained on DuckDB 1.x! | Sprints 1–5 |
| **Essential** | **[`dbt-labs/dbt-agent-skills`](https://github.com/dbt-labs/dbt-agent-skills)** (`using-dbt-for-analytics-engineering`, `running-dbt-commands`, `maintaining-dbt-documentation`, `fetching-dbt-docs`) | Systematic dbt model/test authoring, dbt v2 / Fusion migration patterns, docs & command workflows. | Sprints 1–2 |
| **Essential** | **[`NVIDIA/physicsnemo`](https://github.com/NVIDIA/physicsnemo)** (`skills/physicsnemo-discover`, `skills/physicsnemo-shard-tensor`) & [`NVIDIA/skills`](https://github.com/NVIDIA/skills) | Locates exact PhysicsNeMo diffusion/PEFT/`XarrayDataset` APIs (preventing `2.2.2` vs `26.11` drift!) and guides `ShardTensor` domain parallelism if `1 km` (`E4`) exceeds 40 GB A100 VRAM. | Sprints 3–4 |
| **Beneficial** | **[`K-Dense-AI/scientific-agent-skills`](https://github.com/K-Dense-AI/scientific-agent-skills)** (`skills/dask`) | Dask DataFrame/Array/Bag chunking, `LocalCluster` diagnostics, distributed memory guards. *(Note: skill targets `dask 2026.8.0` / `zarr 3.4`; double-check against repo's pinned `zarr==3.3.0`!)* | Sprints 1–2 |
| **Beneficial** | Zarr-Python 3 reference (`zarr-python` skill pattern, e.g., [`stanfish06/skillquarium`](https://github.com/stanfish06/skillquarium/blob/master/skills/zarr-python/SKILL.md) — **or** author project-local below) | Codec pipelines, sharding vs. chunking, Xarray `dimension_names`, concurrent write hazards. Review third-party community skills before committing into `.agents/skills/`. | Sprints 2, 4 |

> **Version-pin rule:** Never blindly overwrite existing `.agents/skills/`. Record upstream source URL and version in each imported skill's frontmatter, and verify compatibility with `environment-lakehouse.yml` / `environment-model.yml`.

---

## D. Custom Project-Local Agent Skills to Author (`.agents/skills/<name>/SKILL.md`)

Following the [Antigravity Customization Guide](https://github.com/dbt-labs/dbt-agent-skills/blob/main/CONTRIBUTING.md) open `SKILL.md` standard (YAML frontmatter `name` + `description` for progressive disclosure; detailed checklists & `references/` loaded on demand), author these **6 compact project-specific skills** right before their respective sprint:

### 1. `ecore-ducklake-quack` *(Essential — Author in Sprint 0)*
- **Trigger description:** Creating, attaching, migrating, compacting, or troubleshooting E-CORE DuckLake 1.1 catalogs and Quack remote protocol servers (`:9494`) on Surya-III or ALCF Polaris.
- **Must encode:** Exact `quack:host:9494` URI & `CREATE SECRET` syntax (no hardcoded tokens, no `/ecore` URL path); `USE ecore_lake;`; absolute shared `DATA_PATH` rule (never `/mnt/` for catalog DBs, never node-local `/local/scratch` for multi-node `DATA_PATH`); no PK/FK/UNIQUE constraints (use dbt tests); `_ducklake_*` reserved prefix; `data_inlining_row_limit` tuning + non-rollbackable `set_option()` on Quack; `ducklake#1376` single-writer compaction; `PRAGMA database_size == 0` on Quack; SQLite/PostgreSQL fallback ladder; `AUTOMATIC_MIGRATION` opt-in backup-first checklist; two-component backup verification.
- **Key eval check:** Agent writes valid `ATTACH` + `CREATE SECRET` + `USE ecore_lake;` + `ducklake_merge_adjacent_files` with zero DuckDB 1.x mistakes and zero secrets.

### 2. `ecore-causal-dbt` *(Essential — Author in Sprint 1)*
- **Trigger description:** Writing, editing, or testing E-CORE dbt medallion models (`raw.*`, `staging.*`, `curated.*`), temporal splits, causal window SQL, or GeoParquet 2.0 metadata tables.
- **Must encode:** Strict backward-only causality (`goes_end_utc <= slot` ≤ 600 s, `mrms_time_utc <= slot` ≤ 300 s, `acha_end_utc <= goes_end_utc` ≤ 1200 s, no reuse); **never** use `+ INTERVAL` lookahead; **never** filter whole ROI by `rqi_valid_frac >= 0.50`; distinguish `v2_paper` vs `legacy_4_1_05` splits with `>= 24 h` buffer; flag GOES-16→19 overlap via `var('goes_east_handoff_utc')`; dbt v2 `catalogs.yml` vs legacy `profiles.yml`; mandatory 7 dbt tests (`assert_unique_init_slot`, `assert_strict_causality`, `assert_no_obs_reuse`, `assert_split_buffer_24h`, `assert_uri_exists`, `assert_train_only_stats`, `assert_no_corrupt_source_ids`); `code_identity` strictly nullable/opt-in per `AGENTS.md`.
- **Key eval check:** Agent rejects a proposed `±120 s` `ASOF JOIN` and full-ROI RQI filter, producing the slot-spine causal query instead.

### 3. `ecore-zarr-contract` *(Essential — Author in Sprint 2)*
- **Trigger description:** Materializing, validating, modifying, or exporting E-CORE plain Zarr v3 derived datasets (`data.zarr`, `invariants.zarr`, `stats.json`, Polaris offline training bundles).
- **Must encode:** Plain compressed Zarr v3 (`BloscCodec(cname='zstd', clevel=3, shuffle=BloscShuffle.shuffle)`); no Icechunk reintroduction; canonical stacked `values(time, variable, y, x)` + `pixel_valid`/`quality`/`classes`/`source_support` + `12 km`-snapped LCC master grids (`288×280`, `432×420`, `864×840`); `chunk_time=1, shard_time=0`; `xarray>=2026.07.0` sharding guard; valid negative dBZ preserved (no clamping in physical store); reader leases & `owner.lock`; `invariants.zarr` static fields (`topo_copernicus_m`, `nexrad_proximity`, `mrms_coverage_mask`); `loader_check` testing **all** channels (not just `abi*`).
- **Key eval check:** Agent refuses to write `raw.zarr.zip` modifications, preserves negative reflectivity, and exports all 5 offline bundle files.

### 4. `ecore-goes-glm-dem-parallax` *(Essential — Author in Sprint 2)*
- **Trigger description:** Ingesting or transforming GOES-16/19 ABI, `GLM-L2-LCFA`, `ABI-L2-ACHAF`, Copernicus GLO-30 DEM, or TJUA radar proximity fields for Puerto Rico / Caribbean.
- **Must encode:** Anonymous NOAA S3 access; GOES-16→19 handoff var (no hardcoded straddle crash); streaming 20 s GLM NetCDF4 binning (**never** persist 8.6M raw files!) → `0.1°×0.1°` `10–26°N, 76–56°W` raw `int32` counts + `granules_present`, `log1p` only in derived store; NOAA 6–14 km lightning ellipsoid; Copernicus GLO-30 EGM2008 ocean=`0.0 m` + conservative block average (never carry over retired ETOPO 2022 workaround; keep separate from CONUS bathymetry-included `topo.npy`!); TJUA `σ = 150 km` Gaussian proximity & explicit `mrms_coverage_mask` (`True = masked-out` in HF convention); Satpy `ParallaxCorrection` for `C01/C02/C03/C07/C13` **only** (`C08/C09/C10` unshifted!) + independent `height_known` mask + 50 km margin check.
- **Key eval check:** Agent rejects shifting `C08`/`C09`/`C10` and rejects saving 20-second GLM NetCDFs to disk.

### 5. `ecore-stormscope-v2-finetune` *(Beneficial — Author before Sprint 3)*
- **Trigger description:** Preparing, launching, or debugging StormScope V2 PR fine-tuning, PEFT LoRA adaptation, or PhysicsNeMo GPU inference on Surya-III RTX 5070 Ti or ALCF Polaris A100.
- **Must encode:** Fine-tune **Teacher EDM** (never Flash student); `256×256` (`64×64` tokens, `49×49` NA window) crop math; positional embedding resampling; Stage 1 freeze + Stage 2 `physicsnemo.experimental.peft` LoRA (experimental guard — inspect installed `2.2.2` API first!) vs. differential-LR fallback; freeze/cap high-noise expert `σ ∈ [50, 800]`; `mrms_valid_mask` EDM loss masking; `cos_zenith_angle` (never azimuth); `TORCH_CUDA_ARCH_LIST="8.0"` on Polaris A100 (compute-node build, never login node); offline bundle only (no live Quack dependency in GPU jobs).
- **Key eval check:** Agent refuses to fine-tune `3km_10min_flash` with EDM loss and computes `mrms_valid_mask`-weighted loss.

### 6. `ecore-verification-cost` *(Beneficial — Author in Sprint 1/3)*
- **Trigger description:** Running StormScope V2 / `pysteps` / NAM forecast verification or PV-S3 RQ1 COST & Quack concurrency benchmarks.
- **Must encode:** Exact V2 methods (`33 km` physical neighborhood scaled by `res_km`, `25/30/35/40/55 dBZ` PR warm-rain extensions, `skimage` 40/45 dBZ TI-weighted objects w/ `extras` excluded, `±10 min` CI tracking, 16-mem `pFSS`, `K=101` adaptive reliability capped at `0.1`, `pysteps` 96-px pad & exact `STEPS` kwargs, bootstrap `n=10,000`); pixel-weighted percentages (no averaged image quartiles); McSherry COST `threads=1` denominator; controlled pause before benchmarking; separate reporting of listed/transferred/logical/retained bytes, summed RSS vs. unique RAM, cache state, and removal of disposable benchmark stores.
- **Key eval check:** Agent catches unpaused fetches before benchmarking, preserves `33 km` neighborhood physical width across 1/2/3 km grids, and reports RSS honestly.
