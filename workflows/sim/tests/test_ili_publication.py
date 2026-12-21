from datetime import date, timedelta
import pytest
from sim.utils.ili_publication import build_publication, REQUIRED, canonical

def fixture(zero=False, missing=False):
    start = date(2026, 12, 6)
    lines = ["date,type,observations"]
    for i in range(14):
        if missing and i == 13:
            continue
        lines.append(f"{start+timedelta(days=i)},estimate,{0 if zero and i<7 else 2 if i<7 else 3}")
    raw = ("\n".join(lines)+"\n").encode()
    return {k: raw if k.endswith("_hosp_reports.csv") else b"date,type,median\n2026-12-19,estimate,1\n" for k in REQUIRED}

def test_two_complete_weeks_and_reproducibility():
    files = fixture()
    p = build_publication(files, "r1", "run/r1", date(2026,12,21))
    assert p["week_end"] == "2026-12-19"
    assert p["previous_week_end"] == "2026-12-12"
    assert all(r["reported"]==21 and r["previous_reported"]==14 and r["percent_change"]==50 for r in p["comparisons"])
    assert canonical(p) == canonical(build_publication(files, "r1", "run/r1", date(2026,12,21)))

def test_missing_day_and_zero_baseline():
    p = build_publication(fixture(missing=True), "r1", "run/r1", date(2026,12,21))
    assert p["comparison_state"]=="unavailable" and not p["comparisons"]
    p = build_publication(fixture(zero=True), "r1", "run/r1", date(2026,12,21))
    assert all(r["percent_change"] is None and r["absolute_change"]==21 for r in p["comparisons"])

def test_missing_file_rejected():
    files = fixture()
    files.pop(next(iter(files)))
    with pytest.raises(ValueError):
        build_publication(files, "r1", "run/r1", date(2026,12,21))
