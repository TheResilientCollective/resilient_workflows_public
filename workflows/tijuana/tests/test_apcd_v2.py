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
        v2.fetch_apcd(s, 42402, "6504", "2025-01-01", "2025-06-30")
    assert len(s.calls) == 1


def test_fetch_retries_then_succeeds(monkeypatch):
    monkeypatch.setattr(v2.time, "sleep", lambda *_: None)
    s = _Sess(_Resp(500), _Resp(200, day("2026-12-03")))
    assert len(v2.fetch_apcd(s, 42402, "6504", "2026-12-03", "2026-12-03")) == 24
    assert len(s.calls) == 2


# ---- 185-day limit ------------------------------------------------------------------------
@pytest.mark.parametrize("a,b,ok", [("2026-01-01", "2026-07-04", True),    # 185 days
                                    ("2026-01-01", "2026-07-05", False),   # 186 days
                                    ("2026-01-02", "2026-01-01", False)])
def test_fetch_enforces_185_day_limit(a, b, ok):
    s = _Sess(_Resp(204))
    if ok:
        assert v2.fetch_apcd(s, 42402, "6504", a, b) == []
    else:
        with pytest.raises(ValueError, match="185"):
            v2.fetch_apcd(s, 42402, "6504", a, b)
        assert s.calls == []  # rejected before any network call


# ---- legacy import ------------------------------------------------------------------------
import pandas as pd  # noqa: E402


def legacy_rows(site, stamps, values, parameter="07 H2S PPB", qual=""):
    return pd.DataFrame({"Parameter": parameter, "Site Name": site, "Date with time": stamps,
                         "Result": values, "Qualifier": qual,
                         "Original Value": [("" if v is None else str(v)) for v in values], "Icons": "x"})


COORDS = {"SAN YSIDRO": (32.55, -117.04), "NESTOR - BES": (32.56, -117.09)}


def test_legacy_import_schema_matches_feed_plus_source():
    leg = legacy_rows("SAN YSIDRO", ["2023-06-01T01:00:00-07:00", "2023-06-01T02:00:00-07:00"], [1.5, None])
    out = v2.legacy_to_v2(leg, {}, COORDS)
    assert list(out.columns) == list(v2.normalize([]).columns) + ["source"]
    assert out["source"].eq("legacy_archive").all() and out["site_id"].eq("1025").all()
    assert out["Result"].isna().sum() == 1
    assert out["Latitude"].iloc[0] == 32.55
    # same instant representation as the feed ("lst" 00:00 PST == 01:00 PDT)
    feed = v2.normalize(day("2023-06-01", site="1025"), time_mode="lst")
    assert out["Date with time"].iloc[0] == feed["Date with time"].iloc[0]


def test_legacy_import_respects_per_site_cutoff_and_scope():
    # 00:00, 01:00, 02:00 PDT == 07:00Z, 08:00Z, 09:00Z
    stamps = ["2024-09-30T00:00:00-07:00", "2024-09-30T01:00:00-07:00", "2024-09-30T02:00:00-07:00"]
    leg = pd.concat([legacy_rows("SAN YSIDRO", stamps, [1.0, 2.0, 3.0]),
                     legacy_rows("NESTOR - BES", stamps, [4.0, 5.0, 6.0]),
                     legacy_rows("EL CAJON LES", stamps, [9.0] * 3),                              # not a target site
                     legacy_rows("SAN YSIDRO", stamps, [7.0] * 3, parameter="01 OZONE PPM")])     # other pollutant
    cut = {"SAN YSIDRO": pd.Timestamp("2024-09-30T08:00:00Z")}   # feed starts 08:00Z for this site only
    out = v2.legacy_to_v2(leg, cut, COORDS)
    assert set(out["Site Name"]) == {"SAN YSIDRO", "NESTOR - BES"}
    assert out.loc[out["Site Name"] == "SAN YSIDRO", "Result"].tolist() == [1.0]            # strictly before cutoff
    assert out.loc[out["Site Name"] == "NESTOR - BES", "Result"].tolist() == [4.0, 5.0, 6.0]  # no cutoff -> all


def test_legacy_import_empty_inputs():
    cols = list(v2.normalize([]).columns) + ["source"]
    assert list(v2.legacy_to_v2(pd.DataFrame(), {}, COORDS).columns) == cols
    only_other = legacy_rows("EL CAJON LES", ["2024-09-30T00:00:00-07:00"], [1.0])
    assert v2.legacy_to_v2(only_other, {}, COORDS).empty


def test_to_legacy_columns_drops_v2_only_and_location_columns():
    df = v2.normalize(day("2026-12-03"))
    df["aggregation_year"] = 2026
    out = v2.to_legacy_columns(df, extra=("aggregation_year", "date_processed"))
    assert list(out.columns) == v2.LEGACY_DATA_COLUMNS + ["aggregation_year"]   # date_processed absent -> skipped
    for gone in ("SiteName", "LongName", "Latitude", "Longitude", "AgencyName", "site_id", "source", "Units"):
        assert gone not in out.columns
    assert len(out) == 24
