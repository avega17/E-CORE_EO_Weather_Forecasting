"""Read-only audit for the GOES-16 to GOES-19 handoff and C02 source-gap receipts.

Reads portable ``complete.json`` archive markers only. Never writes to or
modifies raw NOAA archives, and does not require a DuckDB lock or Git metadata.

Example (run on Surya-III or Polaris where raw archives are mounted):
    python -m ecore_weather.reporting.goes_handoff_audit \\
        --root /mnt/p/ecore_eo_datasets \\
        --output results/dataset-report/goes-handoff-audit.json
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Iterable

from ecore_weather.core.common import iso, utc

HANDOFF_CANDIDATES = {
    "aws_nodd_2025_04_04_1500": "2025-04-04T15:00:00Z",
    "noaa_ospo_2025_04_04_1510": "2025-04-04T15:10:00Z",
    "repo_current_2025_04_07_1500": "2025-04-07T15:00:00Z",
}
DEFAULT_START = "2025-04-01T00:00:00Z"
DEFAULT_END = "2025-04-08T00:00:00Z"
KNOWN_CORRUPT_C02_TIMES = (
    "2023-10-13T14:20:20.900000Z",
    "2024-09-29T16:00:21.100000Z",
)


def _iter_markers(root: Path, product: str = "ABI-L2-CMIPF") -> Iterable[tuple[Path, dict]]:
    """Yield ``(marker_path, parsed_json)`` for GOES ``complete.json`` markers."""
    if not root.exists():
        raise FileNotFoundError(f"Archive root does not exist: {root}")
    pattern = f"**/{product}/**/complete.json"
    for marker_path in sorted(root.glob(pattern)):
        try:
            data = json.loads(marker_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"Unreadable completion marker: {marker_path}: {exc}") from exc
        if data.get("source") == "goes" or product in str(marker_path):
            yield marker_path, data


def _satellite_from_marker(marker_path: Path, marker: dict) -> str:
    sat = marker.get("satellite")
    if sat in (16, 19, "16", "19"):
        return f"goes{sat}"
    if isinstance(sat, str) and sat.startswith("goes"):
        return sat
    for part in marker_path.parts:
        if part in ("goes16", "goes19"):
            return part
    return "unknown"


def audit_handoff(
    root: str | Path,
    *,
    start: str = DEFAULT_START,
    end: str = DEFAULT_END,
    product: str = "ABI-L2-CMIPF",
) -> dict:
    """Summarize GOES-16 vs. GOES-19 coverage across the April 2025 overlap window."""
    t0 = utc(start)
    t1 = utc(end)
    if t1 <= t0:
        raise ValueError("end must be after start")

    scans_by_sat_band: dict[str, dict[str, list[datetime]]] = defaultdict(lambda: defaultdict(list))
    gaps_in_window: list[dict] = []
    markers_read = 0

    for marker_path, marker in _iter_markers(Path(root), product=product):
        if "/2025/04/" not in marker_path.as_posix():
            continue
        markers_read += 1
        sat = _satellite_from_marker(marker_path, marker)
        band = f"C{int(marker['band']):02d}" if marker.get("band") is not None else "grouped"
        for asset in marker.get("assets", []):
            stamp = asset.get("time")
            if not stamp:
                continue
            when = utc(stamp)
            if t0 <= when < t1:
                scans_by_sat_band[sat][band].append(when)
        for gap_key in ("source_gaps", "gaps", "unavailable_sources", "corrupt_sources"):
            for item in marker.get(gap_key, []) or []:
                stamp = item.get("time") if isinstance(item, dict) else None
                if stamp and t0 <= utc(stamp) < t1:
                    gaps_in_window.append({"satellite": sat, "band": band, "marker": str(marker_path), "gap": item})

    sat_summary: dict[str, dict] = {}
    for sat in sorted(scans_by_sat_band):
        band_info = {}
        all_times: list[datetime] = []
        for band in sorted(scans_by_sat_band[sat]):
            stamps = sorted(set(scans_by_sat_band[sat][band]))
            all_times.extend(stamps)
            band_info[band] = {
                "count": len(stamps),
                "first_utc": iso(stamps[0]),
                "last_utc": iso(stamps[-1]),
            }
        unique_all = sorted(set(all_times))
        sat_summary[sat] = {
            "unique_timestamps": len(unique_all),
            "first_utc": iso(unique_all[0]) if unique_all else None,
            "last_utc": iso(unique_all[-1]) if unique_all else None,
            "bands": band_info,
        }

    g16_times = {t for b in scans_by_sat_band.get("goes16", {}).values() for t in b}
    g19_times = {t for b in scans_by_sat_band.get("goes19", {}).values() for t in b}
    overlap = sorted(g16_times & g19_times)

    candidates = {}
    for label, ts_str in HANDOFF_CANDIDATES.items():
        tc = utc(ts_str)
        candidates[label] = {
            "timestamp_utc": ts_str,
            "goes16_at_or_after": sum(t >= tc for t in g16_times),
            "goes19_before": sum(t < tc for t in g19_times),
            "goes19_at_or_after": sum(t >= tc for t in g19_times),
        }

    recommendation = None
    if g19_times:
        ospo = utc(HANDOFF_CANDIDATES["noaa_ospo_2025_04_04_1510"])
        repo = utc(HANDOFF_CANDIDATES["repo_current_2025_04_07_1500"])
        g19_between = sum(ospo <= t < repo for t in g19_times)
        g16_between = sum(ospo <= t < repo for t in g16_times)
        if g19_between > 0:
            recommendation = (
                f"GOES-19 has {g19_between} unique timestamps between OSPO 2025-04-04T15:10:00Z "
                f"and repo 2025-04-07T15:00:00Z (GOES-16 has {g16_between}). "
                "Inspect band completeness/DQF before switching var('goes_east_handoff_utc') to OSPO 2025-04-04T15:10:00Z."
            )
        else:
            recommendation = (
                "No GOES-19 timestamps found between 2025-04-04T15:10:00Z and 2025-04-07T15:00:00Z; "
                "retain 2025-04-07T15:00:00Z unless GOES-19 is backfilled."
            )

    return {
        "schema": 1,
        "audit": "goes_east_handoff_overlap",
        "root": str(Path(root)),
        "window_start_utc": iso(t0),
        "window_end_excluded_utc": iso(t1),
        "markers_read": markers_read,
        "satellites": sat_summary,
        "overlap_unique_timestamps": len(overlap),
        "overlap_first_utc": iso(overlap[0]) if overlap else None,
        "overlap_last_utc": iso(overlap[-1]) if overlap else None,
        "candidate_cutovers": candidates,
        "gaps_in_window": gaps_in_window,
        "recommendation": recommendation,
        "audited_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }


def audit_source_gaps(
    root: str | Path,
    *,
    source_issues_path: str | Path | None = "jobs/goes_source_issues.json",
    expected_times: Iterable[str] = KNOWN_CORRUPT_C02_TIMES,
    product: str = "ABI-L2-CMIPF",
) -> dict:
    """Reconcile confirmed corrupt C02 objects between source_issues JSON and markers."""
    tracked_times: set[str] = set()
    issues_count = 0
    if source_issues_path and Path(source_issues_path).is_file():
        payload = json.loads(Path(source_issues_path).read_text(encoding="utf-8"))
        for item in payload.get("source_issues", []):
            issues_count += 1
            if item.get("time"):
                tracked_times.add(iso(item["time"]))

    target_months = {f"/{utc(ts):%Y/%m}/" for ts in expected_times}
    marker_hits: dict[str, list[dict]] = {iso(ts): [] for ts in expected_times}
    for marker_path, marker in _iter_markers(Path(root), product=product):
        posix = marker_path.as_posix()
        if not any(m in posix for m in target_months):
            continue
        if marker.get("band") not in (2, "2", None):
            continue
        for gap_key in ("source_gaps", "gaps", "unavailable_sources", "corrupt_sources"):
            for item in marker.get(gap_key, []) or []:
                if isinstance(item, dict) and item.get("time"):
                    stamp = iso(item["time"])
                    if stamp in marker_hits:
                        marker_hits[stamp].append({"marker": str(marker_path), "field": gap_key, "record": item})

    checks = {}
    for ts in expected_times:
        norm = iso(ts)
        checks[norm] = {
            "in_source_issues_json": norm in tracked_times,
            "marker_receipt_count": len(marker_hits[norm]),
            "marker_receipts": marker_hits[norm],
        }
    return {
        "schema": 1,
        "audit": "goes_c02_source_gaps",
        "source_issues_path": str(source_issues_path) if source_issues_path else None,
        "source_issues_count": issues_count,
        "checks": checks,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only GOES-16/19 April 2025 overlap and C02 source-gap audit.")
    parser.add_argument("--root", required=True, help="Path to mounted archive root (e.g. /mnt/p/ecore_eo_datasets).")
    parser.add_argument("--start", default=DEFAULT_START, help="Window start UTC (inclusive).")
    parser.add_argument("--end", default=DEFAULT_END, help="Window end UTC (exclusive).")
    parser.add_argument("--source-issues", default="jobs/goes_source_issues.json", help="Path to goes_source_issues.json.")
    parser.add_argument("--output", help="Optional JSON output path.")
    args = parser.parse_args(argv)

    result = {
        "handoff": audit_handoff(args.root, start=args.start, end=args.end),
        "source_gaps": audit_source_gaps(args.root, source_issues_path=args.source_issues),
    }
    text = json.dumps(result, indent=2) + "\n"
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text, encoding="utf-8")
    else:
        print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
