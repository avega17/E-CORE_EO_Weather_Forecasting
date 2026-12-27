import json

from ecore_weather.reporting.goes_handoff_audit import audit_handoff, audit_source_gaps


def _write_marker(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_audit_handoff_and_source_gaps(tmp_path):
    _write_marker(
        tmp_path / "goes" / "ABI-L2-CMIPF" / "goes16" / "C02" / "2025" / "04" / "complete.json",
        {
            "source": "goes",
            "product": "ABI-L2-CMIPF",
            "satellite": 16,
            "band": 2,
            "assets": [
                {"time": "2025-04-04T15:00:20.000000Z"},
                {"time": "2025-04-04T15:10:20.000000Z"},
                {"time": "2025-04-07T15:00:20.000000Z"},
            ],
        },
    )
    _write_marker(
        tmp_path / "goes" / "ABI-L2-CMIPF" / "goes19" / "C02" / "2025" / "04" / "complete.json",
        {
            "source": "goes",
            "product": "ABI-L2-CMIPF",
            "satellite": 19,
            "band": 2,
            "assets": [
                {"time": "2025-04-04T15:10:20.000000Z"},
                {"time": "2025-04-07T15:00:20.000000Z"},
            ],
        },
    )
    _write_marker(
        tmp_path / "goes" / "ABI-L2-CMIPF" / "goes16" / "C02" / "2024" / "09" / "complete.json",
        {
            "source": "goes",
            "product": "ABI-L2-CMIPF",
            "satellite": 16,
            "band": 2,
            "assets": [],
            "source_gaps": [{"time": "2024-09-29T16:00:21.100000Z", "status": "confirmed_corrupt_source"}],
        },
    )
    issues = tmp_path / "goes_source_issues.json"
    issues.write_text(
        json.dumps({"source_issues": [{"time": "2023-10-13T14:20:20.900000Z"}]}),
        encoding="utf-8",
    )

    handoff = audit_handoff(tmp_path)
    assert handoff["markers_read"] == 2
    assert handoff["overlap_unique_timestamps"] == 2
    assert handoff["candidate_cutovers"]["noaa_ospo_2025_04_04_1510"]["goes19_at_or_after"] == 2
    assert handoff["candidate_cutovers"]["repo_current_2025_04_07_1500"]["goes19_before"] == 1
    assert "2025-04-04T15:10:00Z" in handoff["recommendation"]

    gaps = audit_source_gaps(tmp_path, source_issues_path=issues)
    assert gaps["checks"]["2023-10-13T14:20:20.900000Z"]["in_source_issues_json"] is True
    assert gaps["checks"]["2023-10-13T14:20:20.900000Z"]["marker_receipt_count"] == 0
    assert gaps["checks"]["2024-09-29T16:00:21.100000Z"]["in_source_issues_json"] is False
    assert gaps["checks"]["2024-09-29T16:00:21.100000Z"]["marker_receipt_count"] == 1
