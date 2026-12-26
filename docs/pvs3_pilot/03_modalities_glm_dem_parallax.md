# 03 — Data Modalities, GLM Ingestion, Static Fields & Parallax Strategy

This guide covers every modality gap, sensor transition, static-field verification requirement, and viewing-geometry decision required to bring `E-CORE_EO_Weather_Forecasting` to parity with **StormScope V2** (`arXiv:2601.17268v2`) over Puerto Rico and the Caribbean.

## 1. GOES-16 → GOES-19 Operational Handoff Reconciliation

Three timestamps currently disagree across documentation and code:

| Source | Timestamp (UTC) | Context |
| --- | --- | --- |
| **NOAA OSPO operational messages** (`MSG_20250402_1345.html` / `2025-04-include.html`) | **`2025-04-04T15:10:00Z`** | Official declaration of GOES-19 as Operational GOES-East (replacing GOES-16). |
| **AWS Open Data Registry** (`noaa-goes`) | `2025-04-04T15:00:00Z` | Operational NODD cutover note (GOES-19 began operating at 75.2°W Apr 1, 2025). |
| **NESDIS public feature article** | `2025-04-07` | News announcement date (not operational switchover instant). |
| **Current repo code** ([`goes.py:89-94`](../../src/ecore_weather/sources/goes.py#L89-L94), [`process_parallax.py:188-291`](../../src/ecore_weather/processing/process_parallax.py#L188-L291)) | `2025-04-07T15:00:00Z` | Existing cutover constant used during acquisition & ACHAF fetch. |

**Sprint 0 action:** Do **not** alter raw April 2025 ZIPs (both `goes16` and `goes19` archives are preserved separately). Instead, run a read-only overlap audit across April 1–8, 2025 checking scan cadence, DQF fractions, calibration attributes, and GLM/ACHAF availability for both satellites. Set `var('goes_east_handoff_utc')` in `dbt/dbt_project.yml` to the verified switchover (defaulting to **`2025-04-04T15:10:00Z`** if both archives cover April 4–7 cleanly, or keeping `2025-04-07T15:00:00Z` explicitly if GOES-19 gaps exist before Apr 7) and flag overlap rows via `is_overlap_scan` in `staging.goes_abi_frames`.

## 2. Closing the GLM Lightning Gap (`GLM-L2-LCFA`)

StormScope V2's radar/lightning branch requires 10-minute accumulated **GLM Level-2 event counts** — currently **zero GLM ingestion or reader code exists** in the repository (only a guard error at [`process_model.py:88`](../../src/ecore_weather/processing/process_model.py#L88)).

### 2.1 Upstream Sources & Exact StormScope V2 Transform

- **Anonymous AWS S3 buckets:**
  - `s3://noaa-goes16/GLM-L2-LCFA/{YYYY}/{JJJ}/{HH}/` (`2021-01-01` through handoff)
  - `s3://noaa-goes19/GLM-L2-LCFA/{YYYY}/{JJJ}/{HH}/` (handoff through `2026-06-30`)
- **Product variables:** Read Level-2 **events** (`event_lat`, `event_lon`, `event_time_offset`, `event_energy`, and product quality flag `DQF`) — **not** groups or flashes. Check exact `event_time_offset` epoch units per NetCDF file to assign each event to the correct 10-minute UTC accumulation window `(slot - 10 min, slot]`.
- **Exact V2 binning pipeline** (PDF Sec. 1.3):
  1. Accumulate event counts onto a regular **`0.1° × 0.1°`** lat-lon grid covering an **expanded Caribbean ROI**: **`10°N–26°N, 76°W–56°W`** (`160 × 200` cells), comfortably enclosing both `512 km` and `1,024 km` future domains.
  2. Persist **raw integer counts** (`int32`) + **`granules_present`** (`uint8`, `0..30`, where `30` twenty-second granules = 10 min) + `expected_granules = 30` in monthly compressed **plain Zarr v3** (`raw/glm_zarr/GLM-L2-LCFA/goes{sat}/roi-.../{YYYY}/{MM}/raw.zarr.zip` + `complete.json`).
  3. Apply **`log(1 + x)` (`np.log1p`)** and **bilinear interpolation** onto the target `3 km / 2 km / 1 km` LCC grid **only during derived variant materialization** — keeping raw integer counts unaltered for scientific reuse and alternative transforms (e.g., density per km²).

### 2.2 Storage Sizing & Streaming Anti-Explosion Rule

5.5 years of 20-second files = `~8.65 million` tiny NetCDF4 objects (~3/min × 60 × 24 × 2,007 days). **Never persist raw 20-second GLM NetCDF4 files to Surya-III SSD or Eagle.**

| Component | Estimate (5.5 Years) | Engineering Note |
| --- | ---: | --- |
| Raw `160 × 200` `int32` monthly grid | ~37 GB uncompressed | `289,008 × 160 × 200 × 4 B` (very sparse over ocean!) |
| Compressed Zarr v3 (`Blosc/Zstd clevel=3 + shuffle`) | **~1–4 GB total** | Measure exact ratio in Sprint 2 pilot month (Sep 2022 Fiona). |
| Streaming memory buffer per worker hour | `< 50 MiB` | `180` tiny NetCDF4 files streamed via `obstore`/anonymous HTTP → binned into 6 arrays in RAM → discarded immediately. |
| Worker concurrency target | Polaris 32C/64T (1–3 nodes) or Surya-III 16C/32T | Commit **one monthly/daily summary batch** to DuckLake via Quack (never one commit per 20-sec granule!). |

### 2.3 GLM Physical Geometry & Detection Caveats

- **Lightning ellipsoid height:** Per the [NOAA OSPO GOES-16 GLM Full Validation Product Performance Guide](https://www.ospo.noaa.gov/operations/goes/product-quality-overview/ps-pvr/goes-16/GLM/Full/GOES16_GLM_FullValidation_ProductPerformanceGuide.pdf), GLM navigates events onto a two-parameter ellipsoidal cloud-top model ranging from **6 km at the poles to 14 km at the equator** (updated from 16 km in October 2018, software build `DO.07.00.00`). At Puerto Rico (`18.2°N`), the assumed ellipsoid height is approximately **`13.2 km`** (assuming standard oblate interpolation). Thus GLM is largely parallax-adjusted for deep lightning-producing cores, unlike uncorrected ABI imagery.
- **Native footprint & day/night efficiency:** GLM pixel pitch is ~`8 × 8 km` at nadir (growing to ~`10–14 km` off-nadir), with expected flash detection efficiency **`>70%` daytime** and **`>90%` nighttime** — record UTC hour / `cos(SZA)` when interpreting diurnal lightning residuals.
- **Warm-rain absence:** Shallow trade-wind and orographic Puerto Rico rain showers typically produce **zero GLM events**; ensure `glm_log_events = 0.0` with `granules_present >= 24` is distinguished from missing GLM (`NaN` / `granules_present == 0`).

### 2.4 Planned Modules (`sources/glm.py`, `ingest/glm_monthly.py`)

- Follow the existing `sources/goes.py` + `ingest/monthly.py` contract: anonymous S3 listing, bounded retry/HTTP verification, monthly `raw.zarr.zip` + `complete.json` with SHA-256 read-back, checkpoint resumption on exit `75`, and exact `source_gaps` recording for absent/corrupt granules (never silent zeros!).
- Consider `glmtools` conventions (Bruning et al., 2019) as a reference check on event-coordinate QC flags, without taking heavy unpinned dependencies.

## 3. Static Topography (`sources/dem.py`) & HF `topo.npy` Parity Audit

### 3.1 Candidate DEM Selection

| Candidate DEM | Native GSD | Vertical Datum / Type | Decision |
| --- | --- | --- | --- |
| **[Copernicus GLO-30](https://registry.opendata.aws/copernicus-dem/) (or GLO-90)** | 30 m / 90 m | EGM2008, TanDEM-X InSAR DSM, AWS COGs, **ocean has no tiles (`= 0.0 m`)** | **Selected.** Seamless across PR, USVI, Hispaniola, and Lesser Antilles for both `512 km` and `1,024 km` domains. |
| Google GEM-15 | 15 m | EGM96, optical stereo DSM + DTM | Defer (unneeded at 1–3 km; tropical canopy/cloud mask complexity). Relevant for PV-S3 Pillars 2–3. |
| USGS 3DEP / PR LiDAR | 0.5–1 m | PRVD02 / NAVD88, airborne LiDAR | Reject for nowcasting grid (covers PR/USVI only; voids over Hispaniola/Lesser Antilles). |

Note: Copernicus GLO-30 is a **DSM** (includes canopy/buildings), slightly shaving narrow ridges when block-averaged to 1–3 km (~2–5 m difference on broad summits, acceptable at 1–3 km atmospheric scale). Fetch AWS COGs once (`copernicus-dem-30m.s3.amazonaws.com`), mosaic with ocean fill = `0.0 m`, and **block-average** (conservative area mean, not nearest-neighbor) onto each master LCC grid (`288×280`, `432×420`, `864×840`).

### 3.2 Two-Asset Distinction: Retired ETOPO Workaround vs. NVIDIA CONUS `topo.npy`

To avoid confusion during implementation, **three distinct topography assets** exist and must not be conflated:

1. **Retired crude Flash workaround (`caribbean-elevation.tif` + `--allow-approximate-topography`):** Our repo's earlier empirical NOAA ETOPO 2022 60″ approximation created strictly to unblock StormScope Flash execution testing ([`docs/StormScope-paper-notes.md`](../StormScope-paper-notes.md#L281-L291)). It had `~0.004` CONUS calibration error and placed **`11.6%` of the Puerto Rico crop outside `[0, 1]`**. **Decision: retired and NOT carried over to the PV-S3 pilot.**
2. **Canonical pilot PR elevation (`topo_copernicus_m`):** **Copernicus GLO-30 DEM** (30 m EGM2008 land DSM, ocean = `0.0 m`, conservative block-averaged onto `288×280`, `432×420`, `864×840` LCC grids). Used by all PR fine-tuning (`E1–E4`) and terrain analyses.
3. **NVIDIA CONUS reference tensor (`nvidia/stormscope-goes-mrms/topo.npy`):** The official static input array bundled with NVIDIA's pretrained CONUS checkpoints (`1059×1799` `float32`, **not** a PR workaround and **never** copied into PR grids). Inspected read-only in Sprint 0 solely to verify scale/convention compatibility for zero-shot CONUS Teacher evaluation (`E0`).

### 3.3 Sprint 0 Audit Findings from `nvidia/stormscope-goes-mrms`

Full machine-readable measurements are recorded in [`hf_static_parity.json`](hf_static_parity.json) (grid `1059×1799`, `lat ∈ [21.14°, 52.62°]`, `lon ∈ [-134.10°, -60.92°]`, center spacing `dx=3.000 km, dy=3.000 km`):

| Asset | Shape / Dtype | Measured Values & Key Finding | Implementation Consequence |
| --- | --- | --- | --- |
| **`topo.npy`** | `(1059, 1799)` `float32` | Range `[0.0, 1.0]`, mean `0.5358`, std `0.2067`, zero NaNs. **Includes ocean bathymetry!** `argmin = 0.0` at `(25.02°N, 72.01°W)` (Atlantic abyssal plain); `argmax = 1.0` at `(39.02°N, 106.48°W)` (Rockies). Linear fit across 13 flat/low-relief CONUS benchmarks: **`elev_m ≈ 9,789 × topo − 5,692`** (`0 m` sea level sits at **`topo ≈ 0.5814`**; Death Valley `-86 m` → `0.5730`, New Orleans `0 m` → `0.5817`, Denver `1,609 m` → `0.7450`). | Explains why the retired ETOPO workaround put `11.6%` of PR `< 0` (the Puerto Rico Trench is far deeper than `-5,692 m`!). Also means feeding land-only **Copernicus GLO-30 (`ocean = 0.0 m`)** through CONUS min-max scaling would map ocean pixels to `0.5814` (continental land!). Keep `topo_copernicus_m` strictly separate from any zero-shot `E0` test input; during `E1` PR fine-tuning, standardize or normalize `topo_copernicus_m` consistently on the PR domain. |
| **`nexrad_proximity.npy`** | `(1059, 1799)` `float32` | Range `[0.0, 1.0]`, mean `0.2412`, `argmax = 1.0` at **exactly 1 pixel** `(39.76°N, 85.26°W)` (east-central Indiana radar cluster). Isolated seaward fit west of **KLGX** (`47.12°N, 124.11°W`) gives **Gaussian `σ = 150.01 km`** (`RMSE = 0.0035` vs. exponential `0.0047`), peak amplitude `A = 0.1154` (normalized by the CONUS domain sum maximum). | Use **Gaussian `σ = 150 km`** centered on TJUA. Document explicitly whether PR uses unnormalized single-site `exp(-r² / (2 × 150²))` (peak `1.0`) for fine-tuning vs. `0.115`-scaled amplitude for zero-shot CONUS `E0`. |
| **`mrms_coverage_mask.npy`** | `(1059, 1799)` `bool` | **`331,217` `True` (`17.39%`)**. Spot checks confirm **`True` = OUTSIDE / MASKED-OUT coverage** (Atlantic, Pacific, Gulf, Mexico; `prox ∈ [0, 0.0423]`) and **`False` = VALID MRMS coverage** (OKC, Chicago, Miami; `prox ∈ [3.6e-5, 1.0]`). | **Critical sign check:** matches PyTorch/NumPy masked-array convention (`True` = ignore in loss). Explicitly assert semantics in unit tests so the PR EDM loss mask is never inverted! |
| **`goes_means/stds.npy`** | `(8,)` `float32` | Order `abi01c,02c,03c,07c,08c,09c,10c,13c` — means `[0.0899, 0.0673, 0.0848, 283.20, 236.43, 245.13, 253.13, 277.26]`, stds `[0.1396, 0.1236, 0.1479, 18.27, 7.91, 9.81, 11.65, 20.40]`. | Store as `conus_reference` in `stats.json` (never replace PR train-split statistics without recording an explicit ablation). |
| **`mrms_means/stds.npy`** | `(2,)` `float32` | Order `refc, refc_base` — means `[-8.0098, -8.5049]`, stds `[7.0792, 6.1872]`. | Confirms CONUS MRMS background/clear-air floor pulls mean negative (keep valid negative dBZ in `data.zarr`!). |

## 4. PR Radar Proximity, Empirical RQI Mask & Eagle MRMS Gap

### 4.1 TJUA Gaussian Proximity vs. Binary EDM Loss Mask

- **Station:** WSR-88D **TJUA** (Cayey / San Juan, PR): **`18.11566°N, 66.07817°W`**, elevation **`867 m`** (per [NOAA station API](https://api.weather.gov/radar/stations/TJUA) cited in [`docs/mrms_roi_and_radar_coverage.md`](../mrms_roi_and_radar_coverage.md#L139-L140)).
- **Two distinct channels — never conflate them:**
  1. **`radar_proximity` (static model input channel):** Gaussian with **`σ = 150 km`** centered on TJUA (matching the measured `150.01 km` radial width of HF `nexrad_proximity.npy`; document single-site peak `1.0` vs. CONUS-cluster-normalized `~0.115`).
  2. **`mrms_valid_mask` (binary EDM loss mask):** Valid where MRMS observation is finite, bitmap-valid, not sentinel (`-99` missing, `-999` no-coverage), and (when RQI ablation is active) meets the empirical TJUA-sector quality criterion. Note HF's `mrms_coverage_mask.npy` uses inverted `True = masked-out` semantics — document `valid_mask = True` vs. `masked_out = True` explicitly in tensor metadata! **Keep valid negative dBZ values!** Do **not** clamp clear-air echoes in physical `data.zarr`; any `-10 dBZ` or model-floor convention belongs in the PyTorch dataloader boundary.

### 4.2 Existing MRMS Coverage Facts & Eagle Parity Gap

From [`docs/mrms_roi_and_radar_coverage.md`](../mrms_roi_and_radar_coverage.md) and [`storage-and-fetch-overview.md`](../../results/dataset-report/storage-and-fetch-overview.md):

- **Full-ROI vs. TJUA-disk RQI:** Over the full `768×768` ROI, `RQI > 0` covers only **`3.05–3.12%`** of area (farthest pixel ~`99–100 km`) and `RQI >= 0.5` covers **`0.71–0.73%`** (~`78–79 km`). The `230 km` short-range disk is 100% inside the ROI; the `460 km` long-range disk is 92.06% inside. Observed reflectivity excluding `-99`/`-999` reached `421.99 km` in the Sep 18, 2022 sample.
- **Temporal shift warning:** `2025` and `2026-h1` annual RQI maps display broader positive mean RQI near Puerto Rico than `2021–2024`! Audit monthly RQI distributions and NOAA MRMS version history before locking a hard RQI threshold across train/val/test splits.
- **Anomalies:** `2022` full-CARIB hourly RQI contained `3.56%` out-of-range values (such as `-285.3`) — count separately; keep valid `0` distinct from `-1` (missing) and `-3` (no-coverage).
- **Eagle archive gap:** [`jobs/polaris_mrms.pbs:108`](../../jobs/polaris_mrms.pbs#L108) currently fetches only `refc` and `refc_base` on Eagle (`12.70 GB`). StormScope V2 needs **only** those two reflectivity fields (plus GLM), so **no emergency Eagle MRMS refetch is required** for V2 training — though optionally archiving `RadarQualityIndex_00.00` (hourly or 10-min) on Eagle enables dynamic RQI loss masking in Sprint 4 ablations.

## 5. Viewing Geometry & Resolution-Stratified Parallax Strategy

From GOES-East (`0°N, 75.2°W`), central Puerto Rico (`18.2°N, 66.4°W`) sits at viewing zenith angle `θ_v ≈ 23.6°`, producing an apparent horizontal displacement toward **NNE (`024°`)**:

$$\Delta s_{\text{geo}} \approx h \tan(\theta_v) \approx 0.44 \cdot h$$

| PR Cloud Regime | Cloud-Top Height `h` | Ground Shift (NNE) | 3 km Grid | 2 km Grid | 1 km Grid |
| --- | ---: | ---: | ---: | ---: | ---: |
| Shallow trade-wind / orographic rain | 3–6 km | 1.3–2.6 km | 0.4–0.9 px | 0.7–1.3 px | 1.3–2.6 px |
| Afternoon sea-breeze convection | 11–14 km | 4.8–6.1 km | 1.6–2.0 px | 2.4–3.1 px | 4.8–6.1 px |
| Deep tropical / hurricane eyewalls | 15–18 km | 6.6–7.9 km | **2.2–2.6 px** | **3.3–4.0 px** | **6.6–7.9 px** |

**Zonal sign reversal:** Almost all CONUS training data lies **west** of `75.2°W` (displacing ABI tops **NW/NNW**), whereas Puerto Rico lies **east** of `75.2°W` (displacing **NNE**).

### Resolution-Stratified Decision

- **Track A — 3 km Primary Fine-Tuning (`pr_3km_raw`):** Use **uncorrected GOES ABI** first. Shifts are bounded (`≤ 2.6 px`), avoids introducing ACHA retrieval noise (~`2.8 km` documented low bias in ice clouds + NWP background dependency), and matches StormScope V2's uncorrected CONUS pretraining recipe.
- **Track B — 2 km & 1 km Ablations (`pr_2km_{raw,parallax}`, `pr_1km_{raw,parallax}`):** Complete the **`ABI-L2-ACHAF`** backfill (`3.38 GB` partial on workstation vs. **`~11 GB`** full-study estimate from 17 pilot scans in [`dataset_processing.md`](../dataset_processing.md#L335-L337)) and run paired uncorrected vs. corrected materializations via [`process_parallax.py`](../../src/ecore_weather/processing/process_parallax.py).

### Verified `process_parallax.py` Contract & Checks

- **Supported bands only:** `C01, C02, C03, C07, C13`. Water-vapor bands **`C08, C09, C10` stay strictly unshifted** (no generic water-vapor shift per [`AGENTS.md`](../../AGENTS.md)).
- **Height matching:** Same satellite platform (`goes16`→`goes16`, `goes19`→`goes19`), `0 <= (cmi_end - acha_end) <= 20 min`, `DQF == 0`, finite `HT >= 0` converted `km → m`.
- **Satpy API nuance:** [`satpy.modifiers.parallax.ParallaxCorrection`](https://satpy.readthedocs.io/en/latest/api/satpy.modifiers.parallax.html) uses `BucketResampler.get_abs_max` (retaining highest cloud shift), expects meters above Earth's surface, and can fill undefined heights internally — keep the independent `height_known` mask in [`process_parallax.py:42-94`](../../src/ecore_weather/processing/process_parallax.py#L42-L94)!
- **Parameter audit:** `process_parallax.py` sets `cth_radius_of_influence=15000` (vs. Satpy default `50000`) and uses `height_bbox(bbox, margin_km=50)` (`L180-L185`). In Sprint 4, verify no edge clipping occurs for 18 km clouds (`Δs ≈ 7.9 km`, comfortably inside 50 km margin) and verify historic ACHAF native grid resolution before assuming fixed 2 km spacing.
- **Native IR resolution reminder:** A `1 km` output grid preserves finer native C02 (`0.5 km`), C01/C03 (`1 km`), and MRMS (`1 km`) detail, but **does not add physical information to native 2 km infrared channels**.
