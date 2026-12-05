"""San Diego APCD air data v2: pulls from the new sdapcd.org data endpoint.

Runs in parallel with the legacy ``sd_apcd`` assets (asset key prefix ``apcd_v2``) and writes to
``tijuana/sd_apcd_air_v2`` only. Set APCD_V2_PROMOTE=true to additionally publish the H2S outputs
to ``latest/tijuana/sd_apcd_air/{h2s,h2s_all}`` (what HYSPLIT / the portal read), i.e. cut over.

Flow:  monthly_raw (monthly partitions)  ->  yearly_all (yearly)  ->  yearly_h2s / all
       current (hourly, last few days)

See data/apcd_sd/README_v2.md for notes.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from io import StringIO
from zoneinfo import ZoneInfo

import geopandas as gpd
import pandas as pd
from dagster import (asset, AssetIn, DefaultScheduleStatus, get_dagster_logger, AssetKey, AutomationCondition, MonthlyPartitionsDefinition,
                     TimeWindowPartitionsDefinition, define_asset_job, schedule, RunRequest,
                     AssetCheckResult, asset_check)
from resilient_core.utils import store_assets
from resilient_core.utils.constants import ICONS

from ..utils import apcd_v2 as v2

START = os.environ.get("APCD_V2_EARLIEST", "2024-09-01")
monthly_partitions = MonthlyPartitionsDefinition(start_date=START, end_offset=1)  # include the in-progress month
# yearly partitions start earlier than the feed: 2023 .. 2024-08 come from the one-off legacy import
YEARLY_START = os.environ.get("APCD_V2_YEARLY_EARLIEST", "2023-01-01")
yearly_partitions = TimeWindowPartitionsDefinition(
    start=datetime.fromisoformat(YEARLY_START).replace(month=1, day=1), fmt="%Y", cron_schedule="@yearly",
    end_offset=1)  # include the in-progress year

SOURCE_URL = "https://www.sdapcd.org/content/sdapcd/apcd-air-data.html"
DESC = "Air quality data from the San Diego Air Pollution Control District Air Quality Monitoring Sites"
RAW = f"{v2.V2_ROOT}/raw"
MONTHLY = f"{v2.V2_ROOT}/monthly"
LEGACY_IMPORT = f"{v2.V2_ROOT}/legacy_import/monthly"  # one-off import of the legacy archive (pre-feed history)
OUTPUT = f"{v2.V2_ROOT}/output"
H2S_LATEST = f"{v2.LATEST_ROOT}/h2s"
H2S_ALL_LATEST = f"{v2.LATEST_ROOT}/h2s_all"


def _promote() -> bool:
    return os.environ.get("APCD_V2_PROMOTE", "false").lower() in ("1", "true", "yes")


def _meta(name, description):
    return store_assets.objectMetadata(name=name, description=f"{description}\n\n{DESC}", source_url=SOURCE_URL)


def _to_gdf(df: pd.DataFrame) -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(df, geometry=gpd.points_from_xy(df["Longitude"], df["Latitude"]), crs="EPSG:4326")


def _pull(session, from_date: str, to_date: str, s3=None, raw_prefix: str | None = None) -> pd.DataFrame:
    """Fetch every target for a date range; optionally archive each raw JSON response."""
    log = get_dagster_logger()
    records = []
    for site, code in v2.TARGETS:
        rows = v2.fetch_apcd(session, code, site, from_date, to_date)
        log.info(f"apcd v2 station={site} parameter={code} {from_date}..{to_date}: {len(rows)} rows")
        if s3 is not None and raw_prefix and rows:
            import json
            s3.putFile_text(data=json.dumps(rows), path=f"{raw_prefix}/{site}_{code}.json",
                            content_type="application/json")
        records.extend(rows)
    df = v2.normalize(records)
    df["Icons"] = ICONS["beach"]
    return df


@asset(group_name="tijuana", key_prefix="apcd_v2", name="monthly_raw", required_resource_keys={"s3"},
       partitions_def=monthly_partitions)
def v2_monthly_raw(context) -> pd.DataFrame:
    """One month of hourly data for each configured station/parameter (raw JSON + normalized CSV)."""
    month = pd.Timestamp(context.partition_key)
    today = datetime.now(ZoneInfo(v2.LOCAL_TZ)).date()
    if month.date() > today:
        return v2.normalize([])
    from_date, to_date = v2.month_range(month, today=today)
    ym = month.strftime("%Y-%m")
    s3 = context.resources.s3
    df = _pull(v2.make_session(), from_date, to_date, s3=s3, raw_prefix=f"{RAW}/{month.year}/{ym}")
    if df.empty:
        get_dagster_logger().warning(f"no APCD data for {ym}")
        return df
    df["source"] = v2.SOURCE_FEED
    bad = int((df["time_quality"] != "ok").sum())
    if bad:
        get_dagster_logger().warning(f"{ym}: {bad} rows had DST-repaired hour labels")
    store_assets.dataframe_to_s3(df, f"{MONTHLY}/{ym}", s3, formats=["csv"],
                                 metadata=_meta(f"apcd_v2_{ym}", f"APCD hourly data for {ym}"))
    context.add_output_metadata({"rows": len(df), "from": from_date, "to": to_date, "dst_repaired_rows": bad})
    return df


def _read_csvs(s3, prefix: str, source_default: str) -> list[pd.DataFrame]:
    paths = sorted(o.object_name for o in s3.getClient().list_objects(s3.S3_BUCKET, prefix=prefix, recursive=True)
                   if o.object_name.endswith(".csv"))
    frames = []
    for p in paths:
        content = s3.getFile(p)
        content = content.decode("utf-8") if isinstance(content, bytes) else content
        # text-like columns must stay strings: per-file inference gives float for numeric-only months and
        # str for months with 'M' etc., and the mixed column then cannot be written to parquet
        f = pd.read_csv(StringIO(content), keep_default_na=True,
                        dtype={"site_id": str, "Original Value": str, "Qualifier": str, "Date_Time": str})
        if "source" not in f.columns:
            f["source"] = source_default
        frames.append(f)
    get_dagster_logger().info(f"read {len(paths)} files under {prefix}")
    return frames


def _read_monthly(s3, prefix_year: str | None = None) -> pd.DataFrame:
    """Concatenate normalized monthly CSVs from S3 (optionally one year): the legacy import first, then the
    endpoint files. Where both have the same station/instant the endpoint row wins."""
    suffix = f"{prefix_year}-" if prefix_year else ""
    frames = _read_csvs(s3, f"{LEGACY_IMPORT}/{suffix}", v2.SOURCE_LEGACY) + \
        _read_csvs(s3, f"{MONTHLY}/{suffix}", v2.SOURCE_FEED)
    if not frames:
        return v2.normalize([])
    df = pd.concat(frames, ignore_index=True)
    df["Qualifier"] = df["Qualifier"].fillna("")
    return df.drop_duplicates(subset=["site_id", "Parameter", "Date with time"], keep="last") \
        .sort_values(["Parameter", "Site Name", "Date with time"]).reset_index(drop=True)


@asset(group_name="tijuana", key_prefix="apcd_v2", name="yearly_all", required_resource_keys={"s3"},
       partitions_def=yearly_partitions)
def v2_yearly_all(context) -> pd.DataFrame:
    """All parameters for one year, aggregated from the monthly files."""
    year = int(context.partition_key)
    s3 = context.resources.s3
    df = _read_monthly(s3, str(year))
    if df.empty:
        get_dagster_logger().warning(f"no monthly data for {year}")
        return df
    df["aggregation_year"] = year
    df["date_processed"] = datetime.now().isoformat()
    store_assets.store_dataframe_to_s3(df, f"{OUTPUT}/yearly/all/{year}", f"apcd_all_{year}", s3,
                                       formats=["csv", "parquet"],
                                       metadata=_meta("apcd_v2_yearly_all", f"All APCD data for {year}"))
    return df


@asset(group_name="tijuana", key_prefix="apcd_v2", name="yearly_h2s", required_resource_keys={"s3"},
       partitions_def=yearly_partitions,
       ins={"yearly_all": AssetIn(key=AssetKey(["apcd_v2", "yearly_all"]))})
def v2_yearly_h2s(context, yearly_all: pd.DataFrame) -> pd.DataFrame:
    """H2S for one year in the legacy yearly-h2s column set. Promoted to latest when APCD_V2_PROMOTE=true."""
    year = int(context.partition_key)
    if yearly_all.empty:
        return pd.DataFrame()
    h2s = v2.to_h2s(yearly_all)
    if h2s.empty:
        return h2s
    h2s["aggregation_year"] = year
    h2s["date_processed"] = datetime.now().isoformat()
    gdf = _to_gdf(h2s)
    kwargs = dict(latestdatasetpath="tijuana/sd_apcd_air/h2s", enable_latest_path=True) if _promote() else {}
    store_assets.store_dataframe_to_s3(gdf, f"{OUTPUT}/yearly/h2s/{year}", f"apcd_h2s_{year}",
                                       context.resources.s3, formats=["csv", "parquet", "geojson"],
                                       metadata=_meta("apcd_v2_yearly_h2s", f"H2S data for {year}"), **kwargs)
    return gdf


@asset(group_name="tijuana", key_prefix="apcd_v2", name="all", required_resource_keys={"s3"},
       deps=[AssetKey(["apcd_v2", "yearly_all"])])
def v2_all(context) -> pd.DataFrame:
    """Every year combined: all parameters, plus the H2S-only consolidated file (h2s_all)."""
    s3 = context.resources.s3
    df = _read_monthly(s3)
    if df.empty:
        return df
    store_assets.store_dataframe_to_s3(df, f"{OUTPUT}/all", "all", s3, formats=["csv", "parquet"],
                                       metadata=_meta("apcd_v2_all", "All APCD data, all years"))
    h2s = v2.to_h2s(df)
    h2s["aggregation_year"] = pd.to_datetime(h2s["Date with time"], utc=True).dt.tz_convert(v2.LOCAL_TZ).dt.year
    h2s["date_processed"] = datetime.now().isoformat()
    kwargs = dict(latestdatasetpath="tijuana/sd_apcd_air/h2s_all", enable_latest_path=True) if _promote() else {}
    store_assets.store_dataframe_to_s3(_to_gdf(h2s), f"{OUTPUT}/h2s_all", "h2s_all", s3,
                                       formats=["csv", "parquet", "geojson"],
                                       metadata=_meta("apcd_v2_h2s_all", "All H2S data, all years"), **kwargs)
    return df


@asset(group_name="tijuana", key_prefix="apcd_v2", name="current", required_resource_keys={"s3"})
def v2_current(context) -> pd.DataFrame:
    """Last few days of data, pulled straight from the endpoint (hourly)."""
    s3 = context.resources.s3
    today = datetime.now(ZoneInfo(v2.LOCAL_TZ)).date()
    df = _pull(v2.make_session(), (today - timedelta(days=2)).isoformat(), today.isoformat())
    if df.empty:
        raise Exception("APCD v2: no data for the last 3 days")
    store_assets.dataframe_to_s3(df, f"{OUTPUT}/current", s3, formats=["csv", "json"],
                                 metadata=_meta("apcd_v2_current", "APCD data for the last three days"))
    h2s = v2.to_h2s(df).dropna(subset=["Result"])
    latest = h2s.drop_duplicates(subset=["SiteName"], keep="last")
    store_assets.geodataframe_to_s3(_to_gdf(latest), f"{OUTPUT}/hs2_current", s3,
                                    formats=["csv", "json", "geojson"],
                                    metadata=_meta("apcd_v2_hs2_current", "Latest H2S value per site"))
    store_assets.geodataframe_to_s3(_to_gdf(h2s), f"{OUTPUT}/hs2_lastday", s3,
                                    formats=["csv", "json", "geojson"])
    context.add_output_metadata({"rows": len(df), "latest": str(df["Date with time"].max())})
    return df


@asset_check(asset=AssetKey(["apcd_v2", "current"]))
def v2_current_freshness_check(current: pd.DataFrame):
    """Newest data point must be within three hours."""
    if current.empty:
        return AssetCheckResult(passed=False, metadata={"reason": "empty"})
    newest = datetime.fromisoformat(current["Date with time"].max())
    age = datetime.now(ZoneInfo(v2.LOCAL_TZ)) - newest
    return AssetCheckResult(passed=age <= timedelta(hours=3),
                            metadata={"newest": str(newest), "age": str(age)})


def _tick_time(context) -> datetime:
    """The schedule tick's own time in Pacific (not wall-clock now), so delayed/replayed ticks pick the right period."""
    t = context.scheduled_execution_time or datetime.now(ZoneInfo("UTC"))
    return t.astimezone(ZoneInfo(v2.LOCAL_TZ))


apcd_v2_current_job = define_asset_job("apcd_v2_current", selection=[AssetKey(["apcd_v2", "current"])])


# The source refreshes around :28 past the hour
@schedule(job=apcd_v2_current_job, cron_schedule="40 * * * *", name="apcd_v2_current",
          execution_timezone="America/Los_Angeles",
          default_status=DefaultScheduleStatus.RUNNING)
def apcd_v2_current_schedule(context):
    return RunRequest()


apcd_v2_monthly_job = define_asset_job(
    "apcd_v2_monthly", selection=[AssetKey(["apcd_v2", "monthly_raw"])], partitions_def=monthly_partitions)


@schedule(job=apcd_v2_monthly_job, cron_schedule="15 3 * * *", name="apcd_v2_monthly",
          execution_timezone="America/Los_Angeles",
          default_status=DefaultScheduleStatus.RUNNING)
def apcd_v2_monthly_schedule(context):
    """Daily: refresh the current month, and the previous month for the first week (late validation)."""
    now = _tick_time(context)
    keys = [now.replace(day=1).strftime("%Y-%m-%d")]
    if now.day <= 7:
        keys.append((now.replace(day=1) - timedelta(days=1)).replace(day=1).strftime("%Y-%m-%d"))
    return [RunRequest(partition_key=k, run_key=f"v2-monthly-{k}-{now:%Y%m%d}") for k in keys]


apcd_v2_aggregate_job = define_asset_job(
    "apcd_v2_yearly", selection=[AssetKey(["apcd_v2", "yearly_all"]), AssetKey(["apcd_v2", "yearly_h2s"])],
    partitions_def=yearly_partitions)


@schedule(job=apcd_v2_aggregate_job, cron_schedule="45 3 * * *", name="apcd_v2_yearly",
          execution_timezone="America/Los_Angeles",
          default_status=DefaultScheduleStatus.RUNNING)
def apcd_v2_yearly_schedule(context):
    now = _tick_time(context)
    return RunRequest(partition_key=str(now.year), run_key=f"v2-yearly-{now.year}-{now:%Y%m%d}")


apcd_v2_all_job = define_asset_job("apcd_v2_all", selection=[AssetKey(["apcd_v2", "all"])])


@schedule(job=apcd_v2_all_job, cron_schedule="15 4 * * *", name="apcd_v2_all",
          execution_timezone="America/Los_Angeles",
          default_status=DefaultScheduleStatus.RUNNING)
def apcd_v2_all_schedule(context):
    return RunRequest()
