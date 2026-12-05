"""Unit tests for the APCD v2 fetch/normalize logic (no network, no Dagster)."""
from __future__ import annotations

import importlib.util
import json
from datetime import date
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[1] / "src" / "tijuana" / "utils" / "apcd_v2.py"
_spec = importlib.util.spec_from_file_location("apcd_v2_under_test", _SRC)
v2 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(v2)


def rec(day, hour_label, value, site="6504", code=42402):
    return {"Date": day, "Date_Time": f"{day} {hour_label:02d}:00:00.0", "Value": value,
            "Averaging_Period": "1 HOUR", "Units": "Parts per billion", "Parameter": "Hydrogen sulfide",
            "Parameter_Code": code, "Station": "x", "site_id": site, "Lat": 32.567069,
            "Long": -117.090759, "final_data": 0, "Order": 3, "Hide": None}


def day(d, labels=range(24), values=None, **kw):
    values = values or [float(i) for i in range(24)]
    return [rec(d, h, v, **kw) for h, v in zip(labels, values)]


def test_month_range_caps_at_today():
    assert v2.month_range("2026-11-01") == ("2026-11-01", "2026-11-30")
    assert v2.month_range("2026-12-01", today=date(2026, 12, 5)) == ("2026-12-01", "2026-12-05")
    assert v2.month_range("2028-02-10") == ("2028-02-01", "2028-02-29")


def test_normalize_lst_and_legacy_columns():
    df = v2.normalize(day("2026-12-03"), time_mode="lst")
    assert len(df) == 24
    assert set(v2.LEGACY_DATA_COLUMNS) <= set(df.columns)
    assert df["Parameter"].unique().tolist() == ["07 H2S PPB"]
    assert df["Site Name"].unique().tolist() == ["NESTOR - BES"]
    # hour 0 LST == 00:00-08:00 (winter, so the same wall clock)
    assert df["Date with time"].iloc[0] == "2026-12-03T00:00:00-08:00"
    assert df["Date with time"].is_unique


def test_lst_summer_is_expressed_in_pdt():
    df = v2.normalize(day("2026-07-01"), time_mode="lst")
    assert df["Date with time"].iloc[0] == "2026-07-01T01:00:00-07:00"  # 00:00 PST == 01:00 PDT


def test_null_value_kept_as_null():
    vals = [float(i) for i in range(24)]
    vals[5] = None
    df = v2.normalize(day("2026-12-03", values=vals))
    assert df["Result"].isna().sum() == 1
    assert df.loc[df["Result"].isna(), "Original Value"].iloc[0] == ""


def test_dst_label_repair_uses_row_position():
    labels = [0, 1, 3, 3] + list(range(4, 24))  # observed on 2026-03-08
    df = v2.normalize(day("2026-03-08", labels=labels), time_mode="lst")
    assert len(df) == 24 and df["Date with time"].is_unique
    assert (df["time_quality"] == "dst_label_repaired").all()
    assert df["Result"].tolist() == [float(i) for i in range(24)]


def test_clean_day_not_flagged():
    df = v2.normalize(day("2026-03-07"))
    assert (df["time_quality"] == "ok").all()


def test_duplicate_rows_deduped_across_overlapping_pulls():
    df = v2.normalize(day("2026-12-03") + day("2026-12-03"))
    assert len(df) == 24


def test_empty_returns_schema():
    df = v2.normalize([])
    assert df.empty and "Date with time" in df.columns


def test_bad_time_mode():
    with pytest.raises(ValueError):
        v2.normalize(day("2026-12-03"), time_mode="utc")


def test_h2s_columns_exactly_legacy():
    df = v2.normalize(day("2026-12-03") + day("2026-12-03", site="1025", values=[40.0] * 24))
    h2s = v2.to_h2s(df)
    assert list(h2s.columns) == v2.LEGACY_H2S_COLUMNS
    assert set(h2s["level"]) <= {"green", "yellow", "orange", "purple", "white"}
    assert h2s.loc[h2s["SiteName"] == "SAN YSIDRO", "level"].eq("orange").all()


@pytest.mark.parametrize("v,lvl", [(None, "white"), (0, "green"), (4.9, "green"), (5, "yellow"),
                                   (30, "orange"), (27000, "purple")])
def test_guidance(v, lvl):
    assert v2.h2s_guidance(v) == lvl


class _Resp:
    def __init__(self, status, payload=None):
        self.status_code, self._p = status, payload
        self.content = b"" if payload is None else json.dumps(payload).encode()

    def json(self):
        return self._p

    def raise_for_status(self):
        if self.status_code >= 400:
            raise v2.requests.HTTPError(str(self.status_code))


class _Sess:
    def __init__(self, *resps):
        self.resps, self.calls = list(resps), []

    def get(self, url, params=None, timeout=None):
        self.calls.append(params)
        return self.resps.pop(0)


def test_fetch_204_is_empty():
    assert v2.fetch_apcd(_Sess(_Resp(204)), 42402, "6504", "2020-01-01", "2020-01-02") == []


def test_fetch_truncation_raises_without_retry():
    s = _Sess(_Resp(200, [{}] * v2.ROW_CAP))
    with pytest.raises(ValueError, match="truncated"):
        v2.fetch_apcd(s, 42402, "6504", "2024-01-01", "2025-12-31")
    assert len(s.calls) == 1


def test_fetch_retries_then_succeeds(monkeypatch):
    monkeypatch.setattr(v2.time, "sleep", lambda *_: None)
    s = _Sess(_Resp(500), _Resp(200, day("2026-12-03")))
    assert len(v2.fetch_apcd(s, 42402, "6504", "2026-12-03", "2026-12-03")) == 24
    assert len(s.calls) == 2
