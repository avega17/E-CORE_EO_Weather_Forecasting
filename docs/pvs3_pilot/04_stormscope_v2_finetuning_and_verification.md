# 04 — StormScope V2 PR Fine-Tuning & Verification Specification

This document translates the attached **StormScope V2** paper (*Skillful Thunderstorm Forecasts Learned Directly from Observations*, Pathak et al., `arXiv:2601.17268v2`, 30 Oct 2026) and the [`nvidia/stormscope-goes-mrms`](https://huggingface.co/nvidia/stormscope-goes-mrms) release into a concrete fine-tuning, experiment, and verification specification for Puerto Rico and the Caribbean.

## 1. StormScope V2 Architectural Summary (`arXiv:2601.17268v2`)

### 1.1 Key V1 → V2 Deltas Affecting Our Repo

| Feature | Earlier V1 Notes (`docs/goes_roi_training_study.md`) | StormScope V2 (`arXiv:2601.17268v2`, Oct 30, 2026) |
| --- | --- | --- |
| Primary grid / cadence | 6 km main (`512×896`), 3 km scaling (`1024×1792`) | **3 km LCC CONUS (`1024×1792`)**, 10-min cadence |
| NWP conditioning | Optional nearcasting large-scale conditioning | **Purely observation-direct** (no NWP in training or init) |
| Neighborhood Attention (NA) | `31×31` token window | **`49×49` token window** (16 blocks, 12 heads, `d = 768`) |
| Radar & lightning outputs | Composite reflectivity (main) | **MRMS composite + base reflectivity + 10-min GLM event counts** |
| Static conditioning | Lat/lon + `cos(SZA)` | Adds **topography (elevation ASL)** + **NEXRAD radar-proximity (sum of Gaussians)** |
| Loss masking | General missing masking | **Explicitly masks missing observations (outside radar coverage) out of EDM loss** |
| Evaluation | 2024 held-out year | 2018–2023 GOES / 2020–2023 MRMS train; **2024 val**; **2025 test (`n = 929` WoFS cases)** |

### 1.2 Exact Table 1 Data Streams & Branch Dimensions

| Stream | Role | Branch & Channel Count |
| --- | --- | --- |
| GOES ABI `C01, C02, C03, C07, C08, C09, C10, C13` (8 bands) | Input (6 frames), Forecast (1 step) | **Satellite branch (`261M` params):** `61` input channels (`6 × 8` history + `8` noisy target + `5` exogenous: norm lat, norm lon, `cos(SZA)` input, `cos(SZA)` target, topo — confirm exact order in checkpoint `registry.json` / `earth2studio` `build_condition`!). |
| MRMS composite & base reflectivity (2 fields) + GLM 10-min `log(1+events)` (1 field) | Input (6 frames), Forecast (1 step) | **Radar & lightning branch (`261M` params):** `75` input channels (6-frame sat + radar + GLM histories + noisy target + exogenous incl. **radar proximity**). At inference, satellite steps first and feeds its predicted frame into radar/lightning. |
| Solar illumination | Computed (`cos` of **zenith**, not azimuth) | Computed via PhysicsNeMo `cos_zenith_angle` at inference & training (cross-check conventions vs NREL SPA / `pvlib` per [`docs/StormScope-paper-notes.md`](../StormScope-paper-notes.md#L75-L128)). |
| Topography, Radar coverage | Static input (`I`) | CONUS checkpoint: `topo.npy` (bathymetry + elevation, `0 m ≈ 0.5814`), `nexrad_proximity.npy` (Gaussian `σ = 150 km` sum, normalized by CONUS max). **PR pilot:** **Copernicus GLO-30 DEM** (`topo_copernicus_m`, ocean=`0.0 m` — retiring the earlier ETOPO 2022 Flash workaround) + TJUA `σ = 150 km` Gaussian. |

### 1.3 Multi-Expert EDM Training & Inference Parameters

| Expert Regime | Noise Range `σ` (log-uniform) | CONUS Epochs | Objective / Specialization | PR Fine-Tuning Priority |
| --- | --- | ---: | --- | --- |
| **Low-noise** | `[0.005, 3]` | 20 | Fine storm morphology & convective cores | **Primary (High)** |
| **Mid-noise** | `[2, 100]` | 10 | Mesoscale structure & cell motion | **Primary (High)** |
| **High-noise** | `[50, 800]` | 5 | Macroscale organization (**overfits rapidly!**) | **Freeze first**, or `≤ 1–2` epochs w/ strict val early stopping |

- **CONUS optimization:** Global batch size `16`, cosine annealing with warm restarts (`peak = 5×10⁻⁴`, quarter-cycle period, peak halved per restart, `floor = 1×10⁻⁵`).
- **Teacher EDM inference:** Second-order Heun stochastic sampler (`S_churn = 10`, `ρ = 7`), `100` steps from `σ_max = 800` to `σ_min` (`0.005` radar, `0.001` satellite), deterministic expert router at `σ ∈ {3, 100}`, `bfloat16` autocast + `torch.compile`, 16 ensemble members.
- **CONUS reference scores (Extended Data Table 1, `n = 929`):** At 40 dBZ (33 km nbhd), StormScope CSI = `0.60 / 0.48 / 0.35 / 0.27` vs. bias-corrected WoFS `0.34 / 0.28 / 0.24 / 0.23` at `30 / 60 / 120 / 180 min`; 40 dBZ `pFSS ≥ 0.5` out to ~`160 min` (vs. `80 min` WoFS); 55 dBZ `pFSS ≥ 0.5` out to ~`60 min` (vs. WoFS `< 0.5` all leads). On HF, NVIDIA also ships **Flash distilled checkpoints** (`3km_10min_flash`: 5 evals GOES, 7 evals MRMS/GLM per step; Flash scored `0.913 / 0.800 / 0.593 / 0.433` on 40 dBZ pFSS and `0.735 / 0.490 / 0.137 / 0.036` on 55 dBZ pFSS).

## 2. Puerto Rico Fine-Tuning Architecture & Engineering Plan

### 2.1 Fine-Tune the Teacher EDM Experts — Not Flash

- **Do not apply standard EDM denoising loss to `3km_10min_flash` weights.** Flash is a few-step trajectory-distilled student; standard score/denoising updates corrupt its distillation manifold.
- Retain **Flash** exclusively as a **zero-shot inference benchmark** (`E0`), and fine-tune the **published 3 km Teacher EDM experts** using PhysicsNeMo's [`examples/weather/regional_weather_diffusion`](https://docs.nvidia.com/physicsnemo/latest/physicsnemo/examples/weather/regional_weather_diffusion/README.html) training pattern.

### 2.2 Grid Crop, Token Math & Single-GPU Advantage

| Grid Option | Spacing | Master ROI Grid | Model Crop (`÷ 4`) | `4×4` Token Grid | Token Count | vs. CONUS (`114,688`) |
| --- | ---: | --- | --- | --- | ---: | ---: |
| CONUS V2 ref | 3 km | `1024×1792` | `1024×1792` | `256×448` | `114,688` | `1.0×` |
| **PR Primary (`E0–E2`)** | 3 km | `288×280` | **`256×256`** (`768×768 km`) | `64×64` | **`4,096`** | **`28×` fewer tokens** |
| PR Minimal test | 3 km | `288×280` | `192×192` (`576×576 km`) | `48×48` | `2,304` | `49.8×` fewer tokens |
| PR 2 km Ablation (`E3`) | 2 km | `432×420` | `256×256` or `384×384` | `64×64` / `96×96` | `4,096` / `9,216` | `28×` / `12.4×` fewer |
| PR 1 km Ablation (`E4`) | 1 km | `864×840` | `512×512` (`512×512 km`) | `128×128` | `16,384` | `7.0×` fewer |

Key geometric insights:
- **`256×256` at 3 km (`768×768 km`)** is preferred over `192×192` because it preserves eastern Caribbean trade-wind inflow context (note: `30 m/s` steering over `2 h` travels `216 km`, per [`docs/goes_roi_training_study.md`](../goes_roi_training_study.md#L256-L260)).
- At `64×64` tokens, StormScope V2's **`49×49` NA window** spans `~76.6%` of the domain height and width — giving near-global cross-island receptive field per layer! (Conversely, at `1 km` `512×512 px`, `49×49` tokens spans `196×196 km` — verify context sufficiency in `E4`.)
- **Compute advantage:** A `28×` reduction in token count eliminates the need for 2-way `ShardTensor` domain parallelism at 3 km — one expert fits on **one Polaris A100 (40 GB)** (letting all 4 GPUs/node run pure DDP) and supports smoke tests on **Surya-III's 16 GB RTX 5070 Ti**! *(Measure actual peak VRAM on target hardware; activation memory scales with attention window/MLP width, not solely token ratio.)*

### 2.3 Positional Embedding Resampling & Two-Stage Adaptation (LP-FT / LoRA)

1. **Positional embedding adaptation:** Resample CONUS learnable 2D positional embeddings (`256×448`) bilinearly (or re-initialize + warm up) to the target token grid (`64×64` at 3 km `256×256`).
2. **Stage 1 — Geometry Warm-Up (`1–2` epochs):** Freeze all 16 DiT transformer blocks; train only **positional embeddings, patch embedding, and final output projection** to absorb PR domain size, TJUA radar geometry, and the NNE parallax sign reversal without destroying CONUS convective physics.
3. **Stage 2 — PEFT LoRA vs. Low-LR Differential Fine-Tuning:**
   - **LoRA track:** Use [`physicsnemo.experimental.peft`](https://docs.nvidia.com/physicsnemo/latest/user-guide/peft.html) (native LoRA wrapper supporting `torch.nn.Linear` and Transformer Engine layers; mark **experimental** — pin API version and test `save_adapter`/`merge_into_base` in Sprint 3 smoke test!). Wrap DiT attention + MLP linear layers while keeping positional embeddings and output head trainable (`extras_trainable`).
   - **Differential-LR track (`E2` ablation):** Unfreeze the 16 DiT blocks at `0.1×` head LR (`~1×10⁻⁵` to `5×10⁻⁵`).

### 2.4 Environment Compatibility Check (Polaris A100 vs. Colab L4)

[`environment-model.yml`](../../environment-model.yml) pins `torch==2.13.0+cu130`, `natten==0.21.7+torch2130cu130`, `nvidia-physicsnemo==2.2.2`, and `earth2studio==0.20.0`, which were validated **only on Colab L4 (CUDA 13.0, compute capability 8.9)**. Before Sprint 3 GPU jobs on Polaris A100 (compute capability **8.0**):
- Verify Polaris driver CUDA compatibility (`nvidia-smi`, `nvcc --version`).
- Rebuild `earth2grid` with `TORCH_CUDA_ARCH_LIST="8.0"` inside a compute-node allocation (never a login node).
- Check whether **PhysicsNeMo 2.2.2** includes `physicsnemo.experimental.peft` and `regional_weather_diffusion` `XarrayDataset` APIs expected by the training script (newer PhysicsNeMo docs reference `26.08`/`26.11`!).
- Unlock [`process_model.py:87-88`](../../src/ecore_weather/processing/process_model.py#L87-L88) radar adapter only once `nexrad_proximity`, `mrms_coverage_mask`, and GLM arrays pass read-back validation, and fix [`process_model.py:231-232`](../../src/ecore_weather/processing/process_model.py#L231-L232) `loader_check` to include MRMS + GLM channels.

## 3. Meteorological & Statistical Transfer Caveats (CONUS → Caribbean)

- **Shallow warm-rain vs. deep ice-phase convection:** Puerto Rico experiences frequent shallow trade-wind and orographic warm-rain showers over El Yunque and the Cordillera Central with warm IR cloud tops and **zero GLM lightning**. Extend V2's `40 / 55 dBZ` scoring to **`25 / 30 / 35 / 40 / 55 dBZ`**.
- **Normalization stats:** Keep **CONUS channel means/stds** (`goes_means/stds.npy`, `mrms_means/stds.npy`) fixed during initial fine-tuning so pretrained layers stay in-distribution; test PR-centered vs. CONUS-scale normalized `lat`/`lon` in a short validation check before full training.
- **Strict radar loss masking:** Multiply the EDM denoising loss per pixel by `mrms_valid_mask` (zero outside TJUA effective coverage and inside terrain beam-blockage sectors) so the model does not learn to suppress incoming oceanic convection east of PR.
- **Valid clear-air floor mapping:** Keep physical `data.zarr` free of synthetic clamping (preserve valid negative dBZ and NaN sentinels). Any `-10 dBZ` clear-air convention required by `pysteps` or the pretrained checkpoint happens explicitly at the model/evaluator input adapter.
- **Solar zenith parity:** Verify `cos_zenith_angle` output against `pvlib` NREL SPA over PR (`18.2°N, 66.4°W`) for diurnal equinox/solstice timestamps; never substitute solar azimuth or clamp negative nighttime cosines unless the checkpoint does.
- **Split leakage control:** Never split 10-min frames randomly. Use contiguous block splits (`v2_paper`: `2021–2023` train, `2024` val, `2025–2026 H1` test) with `>= 24 h` boundary buffers verified by dbt tests.

## 4. Verification Suite Specification (`src/ecore_weather/reporting/verification_v2.py`)

Implement exact methods from StormScope V2 PDF Sec. 1.1 & Appendices A–F:

1. **Neighborhood Contingency (`CSI`, `POD`, `SR`):**
   - Binarize `B = 1[Z ≥ τ]` at `τ ∈ {25, 30, 35, 40, 55} dBZ` (`25/30/35` for PR warm-rain!).
   - Dilate both forecast and observed masks with an `11 × 11` pixel square (`33 × 33 km` at 3 km; scale window pixels as `round(33 / res_km)` odd integer for 2 km `17×17` and 1 km `33×33` so physical neighborhood stays fixed at `33 km`!).
   - Pool `H, F, M` over all valid MRMS pixels and cases per lead time (`+10..+120` min; `+180` min if 3h rollout run). Add paired **within-initialization ΔCSI bootstrap CIs** (`n_boot = 10,000`, `seed = 0`, 95% CI, Appendix B).
2. **Object-Based Verification & Convective-Initiation Age Tracking:**
   - Two-threshold connected components via `skimage.measure.label` (queen adjacency): `τ_low = 40 dBZ`, `τ_high = 45 dBZ`, `area > 108 km²` (add parallel warm-rain pair e.g. `30 / 35 dBZ`, flagged separately).
   - Weighted Total Interest matching: `D_c = D_b = 40 km`, `TI = 0.5·(s_c + s_b)`, `w = min(A_f, A_v) / max(A_f, A_v)`, `TI_w = w·TI`, `K = 5` iterative passes accepting `TI > 0.2`. Exclude `"extras"` (`max(TI) > 0.2` losing 1-to-1 match) from `POD/SR/CSI`; report `FB = (H+F+E_f)/(H+M+E_v)`.
   - Track object ages independently from overlap; require `|t_f - t_v| ≤ 10 min` for CI regime (`a < 0`).
3. **Probabilistic Fractions Skill Score (`pFSS`, 16 members):**
   - Average neighborhood probabilities across `16` ensemble members (`NEP_{f,i}`), compare against `NP_{v,i}` over the same `33 km` neighborhood: `pFSS = 1 - Σ(NEP_f - NP_v)² / (Σ NEP_f² + Σ NP_v²)`. Nominal skillful threshold = **`0.5`**.
4. **Ensemble Reliability Diagrams:**
   - `K = 101` probability bins centered at `k / 100`; merge adaptively into equal-population bins capping max probability span at **`0.1`**, plotting mean forecast probability `r_k` vs. observed frequency `f_k` stratified by lead (`0–60`, `60–120`, `120–180 min`).
5. **Extrapolation & NWP Baselines:**
   - **`pysteps` baselines** (v1.21.5 protocol, Appendix D): 4 input frames (`t-30, t-20, t-10, t_0`), **padded by `96` pixels** (~290 km at 3 km; adapt pad in km for 1/2 km!) to prevent advection boundary artifacts:
     - Eulerian persistence
     - Lagrangian persistence (`LK` optical flow + `semilagrangian` advection)
     - 16-member `STEPS` (`n_cascade_levels=8`, `ar_order=2`, `noise_method="nonparametric"`, `vel_pert_method="bps"`, `precip_thr=-10.0`, `kmperpixel=res_km`, `timestep=10`, `mask_method="incremental"`, `probmatching_method="cdf"`).
   - **Operational NWP baseline:** Archived **NOAA NAM 3 km Puerto Rico Nest** (`priconest`) storm-event collection via [`docs/dataset_processing.md`](../dataset_processing.md#select-nam-forecasts-by-tropical-cyclone) (remember: NAM uses 1-hour cadence and IBTrACS cyclone windows, evaluated on matching exact UTC hours and eligible cycles available by init hour `H`).

## 5. Multi-Variant Experiment Matrix (`E0–E4`)

| Exp ID | Variant ID | Grid / Crop | GOES Geometry | Model & Purpose |
| --- | --- | --- | --- | --- |
| **E0** | `pr_3km_raw` | 3 km (`288×280` → `256×256`) | Uncorrected | **Zero-shot baselines:** Stock StormScope V2 Teacher (3 km) & Flash + `pysteps` (Eulerian, Lagrangian, 16-mem STEPS) + NAM (`priconest` matched storm hours). |
| **E1** | `pr_3km_raw` | 3 km (`256×256`) | Uncorrected | **Primary PR fine-tuning:** Stage 1 pos-embed warm-up + Stage 2 LoRA / low-LR FT on Teacher low- & mid-noise experts (high-noise frozen initially). |
| **E2** | `pr_3km_raw` | 3 km (`256×256`) | Uncorrected | **Adaptation & expert ablation:** LoRA vs. differential-LR full FT; frozen vs. `≤ 1–2` epoch high-noise expert; PR-centered vs. CONUS-scale lat/lon check. |
| **E3** | `pr_2km_raw` vs. `pr_2km_parallax` | 2 km (`432×420` → `256×256` or `384×384`) | Uncorrected vs. ACHAF | **2 km parallax ablation:** Quantify alignment gain where 15 km clouds shift `≈ 3.3 px` NNE. |
| **E4** | `pr_1km_raw` vs. `pr_1km_parallax` | 1 km (`864×840` → `512×512`) | Uncorrected vs. ACHAF | **1 km high-res & parallax ablation:** Quantify gain where deep cores shift `≈ 6.6–7.9 px` across Cordillera Central terrain (note IR remains native 2 km). |
