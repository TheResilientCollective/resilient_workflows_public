"""The legacy apcd/* assets now read the v2 assets; check schemas, paths and the HYSPLIT column contract.

Runs the real legacy asset functions against a fake S3 (no network). Needs dagster/geopandas.
"""
from __future__ import annotations

import io
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

for _k, _v in {"S3_BUCKET": "x", "S3_ADDRESS": "localhost", "S3_PORT": "9000", "S3_ACCESS_KEY": "a",
               "S3_SECRET_KEY": "b", "SLACK_TOKEN": "x", "OPENAI_API_KEY": "x", "OPENAI_BASE_URL": "http://x",
               "AIRTABLE_ACCESS_TOKEN": "x", "LATEST_BASEPATH": "latest"}.items():
    os.environ.setdefault(_k, _v)

pd = pytest.importorskip("pandas")
gpd = pytest.importorskip("geopandas")
pytest.importorskip("dagster")
from dagster import build_asset_context  # noqa: E402

from tijuana.assets import sd_apcd  # noqa: E402
from tijuana.utils import apcd_v2 as v2  # noqa: E402

SITES = {"6504": "NESTOR - BES", "6505": "IB CIVIC CTR", "1025": "SAN YSIDRO"}
NOW_YEAR = datetime.now(ZoneInfo("America/Los_Angeles")).year


class FakeS3:
    S3_BUCKET = "test"

    def __init__(self):
        self.files = {}

    def putFile_text(self, data, path="x", **kw):
        self.files[path] = data

    def putFile(self, data, path="x", **kw):
        self.files[path] = data


def rec(day, hour, value, site):
    return {"Date": day, "Date_Time": f"{day} {hour:02d}:00:00.0", "Value": value, "Averaging_Period": "1 HOUR",
            "Units": "Parts per billion", "Parameter": "Hydrogen sulfide", "Parameter_Code": 42402,
            "Station": "x", "site_id": site, "Lat": 32.5, "Long": -117.0, "final_data": 0, "Order": 3, "Hide": None}


def v2_frame(days, value=2.0):
    recs = [rec(d, h, value if h != 5 else 45.0, s) for d in days for s in SITES for h in range(24)]
    df = v2.normalize(recs)
    df["Icons"] = "icon"
    df["source"] = v2.SOURCE_FEED
    return df


@pytest.fixture
def locations():
    df = pd.DataFrame({"SiteName": list(SITES.values()), "Latitude": [32.5, 32.6, 32.55],
                       "Longitude": [-117.1, -117.11, -117.04], "AgencyName": "San Diego APCD",
                       "LongName": ["Berry", "IB", "SY"]})
    return gpd.GeoDataFrame(df, geometry=gpd.points_from_xy(df.Longitude, df.Latitude), crs="EPSG:4326")


def ctx(s3, **kw):
    return build_asset_context(resources={"s3": s3, "airtable": None, "slack": None}, **kw)


def test_current_apcd_from_v2(locations):
    s3 = FakeS3()
    out = sd_apcd.current(ctx(s3), locations=locations, v2_current=v2_frame([f"{NOW_YEAR}-06-01"]))
    assert len(out) == 72
    assert {"SiteName", "LongName", "Parameter", "Site Name", "Date with time", "Result", "Qualifier",
            "Original Value", "Icons"} <= set(out.columns)
    for v2_only in ("site_id", "source", "Units", "final_data", "time_quality", "Date_Time"):
        assert v2_only not in out.columns
    assert "tijuana/sd_apcd_air/output/current.csv" in s3.files
    assert any(k.startswith("tijuana/sd_apcd_air/output/lastvalue_h2s") for k in s3.files)
    # downstream legacy asset consumes it unchanged
    latest = sd_apcd.hs2_latest(ctx(s3), current_apcd=out)
    assert set(latest["Site Name"]) == set(SITES.values())


def test_current_apcd_raises_without_data(locations):
    with pytest.raises(Exception, match="No data"):
        sd_apcd.current(ctx(FakeS3()), locations=locations, v2_current=v2_frame([]).iloc[0:0])


def test_all_sd_airquality_is_current_year_only_and_feeds_subset(locations):
    s3 = FakeS3()
    v2_all = v2_frame([f"{NOW_YEAR - 1}-12-30", f"{NOW_YEAR}-01-10"])
    out = sd_apcd.apcd_all(ctx(s3), v2_all=v2_all)
    local_year = pd.to_datetime(out["Date with time"], utc=True).dt.tz_convert("America/Los_Angeles").dt.year
    assert (local_year == NOW_YEAR).all() and len(out) == 72
    assert f"tijuana/sd_apcd_air/output/yearly/all/{NOW_YEAR}/apcd_all_{NOW_YEAR}.csv" in s3.files
    assert "tijuana/sd_apcd_air/output/all.csv" in s3.files
    # H2S-only feed must not break the SO2 branch of subset_h2s_s02
    sd_apcd.generate_apcd(ctx(s3), all_sd_airquality=out, locations=locations)
    assert "tijuana/sd_apcd_air/output/s02.csv" not in s3.files
    assert any("apcd_h2s_latest" in k for k in s3.files)


def test_all_sd_airquality_empty_is_an_error():
    with pytest.raises(Exception, match="empty"):
        sd_apcd.apcd_all(ctx(FakeS3()), v2_all=v2_frame([]).iloc[0:0])


def test_yearly_chain_keeps_hysplit_column_contract(locations):
    s3 = FakeS3()
    yearly = sd_apcd.yearly_aggregated_all(ctx(s3, partition_key="2025"), v2_yearly_all=v2_frame(["2025-06-01"]))
    assert "tijuana/sd_apcd_air/output/yearly/all/2025/apcd_all_2025.csv" in s3.files
    h2s = sd_apcd.yearly_aggregated_h2s(ctx(s3, partition_key="2025"), yearly_aggregated_all=yearly,
                                        locations=locations)
    # HYSPLIT modeldata_h2s drops these by name and reads these; a missing one is a KeyError
    needed = {"Original Value", "Icons", "level", "Parameter", "LongName", "Site Name", "Latitude", "Longitude",
              "AgencyName", "SiteName", "Result", "Qualifier", "Date with time"}
    assert needed <= set(h2s.columns)
    assert set(h2s.columns) - needed <= {"geometry", "aggregation_year", "date_processed"}
    # the exact file HYSPLIT modeldata_h2s globs (latest/tijuana/sd_apcd_air/h2s/*.parquet)
    assert "latest/tijuana/sd_apcd_air/h2s/apcd_h2s_2025.parquet" in s3.files
    assert "tijuana/sd_apcd_air/output/yearly/h2s/2025/apcd_h2s_2025.csv" in s3.files
