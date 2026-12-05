"""San Diego APCD air data, v2 (new sdapcd.org data endpoint).

Pure logic (no Dagster imports) so it can be unit tested in isolation.

The page https://www.sdapcd.org/content/sdapcd/apcd-air-data.html is a thin front end
over a JSON endpoint:

    /bin/apcdsd/apcd-air-data?parameter=<code>&station=<id>&fromDate=YYYY-MM-DD&toDate=YYYY-MM-DD

Observed behaviour (2026-12):
  * one parameter and one station per call, ~3-5 s per call
  * hourly rows: Date_Time ('YYYY-MM-DD HH:00:00.0'), Value, Units, Lat, Long, final_data ...
  * HTTP 204 and an empty body when there is no data
  * results are silently truncated at 10,000 rows; the interface itself allows at most 185 days
    per request (enforced in fetch_apcd; we pull one month at a time)
  * history starts ~2024-10-07
  * on DST-transition days the hour labels are unreliable (spring forward gives
    00,01,03,03,04...) but the 24 rows per day are in order.
"""
from __future__ import annotations

import calendar
import os
import time
from datetime import date, datetime, timedelta
from typing import Iterable, Optional

import pandas as pd
import requests

BASE_URL = "https://www.sdapcd.org/bin/apcdsd/apcd-air-data"
JOB_TIME_URL = "https://www.sdapcd.org/content/dam/sdapcd/apcdairjobtime.json"
ROW_CAP = 10_000
MAX_DAYS = 185  # the sdapcd.org interface only allows 185 days per request
USER_AGENT = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/141.0.0.0 Safari/537.36 python-requests (UCSD-Resilient-Environmental-Monitoring)")
LOCAL_TZ = "America/Los_Angeles"

# ---- S3 layout (parallel to the legacy tijuana/sd_apcd_air) ------------------------------
V2_ROOT = os.environ.get("APCD_V2_ROOT", "tijuana/sd_apcd_air_v2")
# Where the promoted files go once v2 is validated (store_assets prefixes the latest basepath).
LATEST_ROOT = "tijuana/sd_apcd_air"

# ---- what to pull -------------------------------------------------------------------------
# site_id -> legacy names, so joins/alerts keyed on the old AirNow style SiteName keep working
STATIONS = {
    "6504": {"SiteName": "NESTOR - BES", "LongName": "Berry Elementary School"},
    "6505": {"SiteName": "IB CIVIC CTR", "LongName": "Imperial Beach Civic Center"},
    "1025": {"SiteName": "SAN YSIDRO", "LongName": "San Ysidro"},
}
AGENCY = "San Diego APCD"
# parameter code -> legacy 'Parameter' label (kept so downstream filters keep working)
PARAMETERS = {
    42402: "07 H2S PPB",
    42401: "28 SO2 Tr PPB",
    44201: "01 OZONE PPM",
}
H2S_CODE = 42402
H2S_LABEL = PARAMETERS[H2S_CODE]
# (site_id, parameter_code) pairs to pull. Extend here to add stations/pollutants.
TARGETS = [("6504", 42402), ("6505", 42402), ("1025", 42402)]

# Legacy column sets (HYSPLIT modeldata_h2s drops/renames these by name, so keep them exact)
LEGACY_DATA_COLUMNS = ["Parameter", "Site Name", "Date with time", "Result", "Qualifier",
                       "Original Value", "Icons"]
LEGACY_H2S_COLUMNS = ["SiteName", "Latitude", "Longitude", "AgencyName", "LongName",
                      *LEGACY_DATA_COLUMNS, "level"]


def h2s_guidance(result) -> str:
    """Same banding as the legacy asset (ppb)."""
    if result is None or pd.isna(result) or result == "":
        return "white"
    r = float(result)
    if r < 5:
        return "green"
    if r < 30:
        return "yellow"
    if r < 27000:
        return "orange"
    return "purple"


# ---- dates --------------------------------------------------------------------------------
def month_range(month_start: date | datetime | str, today: Optional[date] = None) -> tuple[str, str]:
    """(fromDate, toDate) for the month containing month_start; toDate is capped at today."""
    d = pd.Timestamp(month_start).date()
    first = d.replace(day=1)
    last = first.replace(day=calendar.monthrange(first.year, first.month)[1])
    if today is not None and last > today:
        last = today
    return first.isoformat(), last.isoformat()


def year_months(year: int) -> list[str]:
    return [f"{year}-{m:02d}" for m in range(1, 13)]


# ---- fetch --------------------------------------------------------------------------------
def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    return s


def fetch_apcd(session: requests.Session, parameter: int, station: str,
               from_date: str, to_date: str, retries: int = 3, backoff: float = 5.0,
               timeout: int = 120) -> list[dict]:
    """One station/parameter/date-range call. 204 -> []. Raises on truncation or bad payload."""
    params = {"parameter": parameter, "station": station, "fromDate": from_date, "toDate": to_date}
    span = (pd.Timestamp(to_date) - pd.Timestamp(from_date)).days + 1
    if span < 1 or span > MAX_DAYS:
        raise ValueError(f"date range {from_date}..{to_date} spans {span} days; "
                         f"APCD allows 1..{MAX_DAYS} days per request")
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            # the bare path 301-redirects to the .html selector; requests follows it
            resp = session.get(BASE_URL, params=params, timeout=timeout)
            if resp.status_code == 204:
                return []
            resp.raise_for_status()
            if not resp.content:
                return []
            data = resp.json()
            if not isinstance(data, list):
                raise ValueError(f"unexpected payload type {type(data)}")
            if len(data) >= ROW_CAP:
                raise ValueError(
                    f"APCD returned {len(data)} rows (>= cap {ROW_CAP}) for {params}; "
                    "response is truncated, request a smaller date range")
            return data
        except (requests.RequestException, ValueError) as e:
            last_err = e
            if isinstance(e, ValueError) and "truncated" in str(e):
                raise
            if attempt < retries:
                time.sleep(backoff * attempt)
    raise RuntimeError(f"APCD fetch failed for {params}: {last_err}") from last_err


def fetch_job_last_run(session: Optional[requests.Session] = None, timeout: int = 30) -> Optional[datetime]:
    """Last data refresh time published by APCD (naive local time), or None."""
    s = session or make_session()
    r = s.get(JOB_TIME_URL, timeout=timeout)
    r.raise_for_status()
    raw = r.json().get("lastRun")
    return datetime.strptime(raw, "%Y%m%d %H:%M:%S") if raw else None


# ---- normalize ----------------------------------------------------------------------------
def _repair_hours(df: pd.DataFrame) -> pd.DataFrame:
    """Derive an hour-of-day per row.

    Normally the hour label is used. If a station/parameter/day has exactly 24 rows but the
    labels are not 0..23 (DST transition days), use the row position instead and flag it.
    """
    df = df.copy()
    ts = pd.to_datetime(df["Date_Time"].str.replace(r"\.0$", "", regex=True))
    df["_label_hour"] = ts.dt.hour
    df["_pos"] = df.groupby(["site_id", "Parameter_Code", "Date"], sort=False).cumcount()
    df["_n"] = df.groupby(["site_id", "Parameter_Code", "Date"], sort=False)["Date"].transform("size")
    labels_ok = df.groupby(["site_id", "Parameter_Code", "Date"], sort=False)["_label_hour"] \
        .transform(lambda s: sorted(s.tolist()) == list(range(24)))
    use_pos = (~labels_ok) & (df["_n"] == 24)
    df["_hour"] = df["_label_hour"].where(~use_pos, df["_pos"])
    df["time_quality"] = use_pos.map({True: "dst_label_repaired", False: "ok"})
    return df


def normalize(records: Iterable[dict], time_mode: Optional[str] = None) -> pd.DataFrame:
    """APCD JSON rows -> legacy-schema frame plus a few extra columns.

    time_mode (env APCD_V2_TIME_MODE):
      'lst'   (default) hour labels are Pacific *standard* time (UTC-8), as the legacy files were
      'local' hour labels are local wall clock (PST/PDT)
    Columns: legacy ones plus Units, Lat, Long, final_data, time_quality, Date_Time (source label).
    """
    time_mode = (time_mode or os.environ.get("APCD_V2_TIME_MODE", "lst")).lower()
    recs = list(records)
    cols = LEGACY_DATA_COLUMNS + ["SiteName", "LongName", "AgencyName", "Latitude", "Longitude",
                                  "Units", "final_data", "time_quality", "Date_Time", "site_id"]
    if not recs:
        return pd.DataFrame(columns=cols)
    df = pd.DataFrame(recs)
    df["Parameter_Code"] = df["Parameter_Code"].astype(int)
    df["site_id"] = df["site_id"].astype(str)
    df = _repair_hours(df)

    naive = pd.to_datetime(df["Date"]) + pd.to_timedelta(df["_hour"], unit="h")
    if time_mode == "lst":
        # fixed UTC-8, then express in Pacific local time like the legacy ISO strings
        aware = (naive + pd.Timedelta(hours=8)).dt.tz_localize("UTC").dt.tz_convert(LOCAL_TZ)
    elif time_mode == "local":
        aware = naive.dt.tz_localize(LOCAL_TZ, ambiguous=False, nonexistent="shift_forward")
    else:
        raise ValueError(f"APCD_V2_TIME_MODE must be 'lst' or 'local', got {time_mode!r}")

    out = pd.DataFrame({
        "Parameter": df["Parameter_Code"].map(PARAMETERS).fillna(df["Parameter"]),
        "Site Name": df["site_id"].map(lambda s: STATIONS.get(s, {}).get("SiteName", s)),
        "Date with time": aware.map(lambda t: t.isoformat()),
        "Result": pd.to_numeric(df["Value"], errors="coerce"),
        "Qualifier": "",
        "Original Value": df["Value"].map(lambda v: "" if v is None or pd.isna(v) else str(v)),
        "Icons": "",
    })
    out["SiteName"] = out["Site Name"]
    out["LongName"] = df["site_id"].map(lambda s: STATIONS.get(s, {}).get("LongName", ""))
    out["AgencyName"] = AGENCY
    out["Latitude"] = df["Lat"]
    out["Longitude"] = df["Long"]
    out["Units"] = df["Units"]
    out["final_data"] = df["final_data"]
    out["time_quality"] = df["time_quality"]
    out["Date_Time"] = df["Date_Time"]
    out["site_id"] = df["site_id"]
    out = out.drop_duplicates(subset=["site_id", "Parameter", "Date with time"], keep="last")
    return out.sort_values(["Parameter", "Site Name", "Date with time"]).reset_index(drop=True)[cols]


def to_h2s(all_df: pd.DataFrame) -> pd.DataFrame:
    """H2S rows in exactly the legacy yearly-h2s column set (the HYSPLIT step depends on it)."""
    h2s = all_df[all_df["Parameter"] == H2S_LABEL].copy()
    h2s["level"] = h2s["Result"].apply(h2s_guidance)
    return h2s[LEGACY_H2S_COLUMNS].reset_index(drop=True)


# ---- legacy archive import -----------------------------------------------------------------
IMPORT_COLUMNS = None  # set below (normalize columns + source)
SOURCE_FEED = "sdapcd_endpoint"
SOURCE_LEGACY = "legacy_archive"
_SITE_BY_NAME = {v["SiteName"]: k for k, v in STATIONS.items()}


def legacy_to_v2(legacy: pd.DataFrame, cutoffs: dict, coords: dict) -> pd.DataFrame:
    """Convert rows parsed from the legacy archive into the v2 monthly schema.

    legacy:  output of the legacy ``process_csv_files`` (Parameter, Site Name, Date with time, Result,
             Qualifier, Original Value)
    cutoffs: SiteName -> UTC Timestamp of the first row the endpoint serves for that site; legacy rows at or
             after it are skipped (the endpoint is authoritative where it has data). Missing site = no cutoff.
    coords:  SiteName -> (lat, long)
    Only the configured H2S stations are kept, matching TARGETS.
    """
    cols = list(normalize([]).columns) + ["source"]
    if legacy is None or legacy.empty:
        return pd.DataFrame(columns=cols)
    df = legacy[(legacy["Parameter"] == H2S_LABEL) & (legacy["Site Name"].isin(_SITE_BY_NAME))].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    t = pd.to_datetime(df["Date with time"], utc=True)
    keep = pd.Series(True, index=df.index)
    for site, cut in cutoffs.items():
        keep &= ~((df["Site Name"] == site) & (t >= cut))
    df, t = df[keep], t[keep]
    if df.empty:
        return pd.DataFrame(columns=cols)
    site_id = df["Site Name"].map(_SITE_BY_NAME)
    out = pd.DataFrame({
        "Parameter": H2S_LABEL,
        "Site Name": df["Site Name"],
        "Date with time": t.dt.tz_convert(LOCAL_TZ).map(lambda x: x.isoformat()),
        "Result": pd.to_numeric(df["Result"], errors="coerce"),
        "Qualifier": df["Qualifier"].fillna(""),
        "Original Value": df["Original Value"].fillna("").astype(str),
        "Icons": df.get("Icons", ""),
        "SiteName": df["Site Name"],
        "LongName": site_id.map(lambda s: STATIONS[s]["LongName"]),
        "AgencyName": AGENCY,
        "Latitude": df["Site Name"].map(lambda n: coords.get(n, (None, None))[0]),
        "Longitude": df["Site Name"].map(lambda n: coords.get(n, (None, None))[1]),
        "Units": "Parts per billion",
        "final_data": pd.NA,
        "time_quality": "legacy",
        "Date_Time": "",
        "site_id": site_id,
        "source": SOURCE_LEGACY,
    })
    out = out.drop_duplicates(subset=["site_id", "Parameter", "Date with time"], keep="last")
    return out.sort_values(["Site Name", "Date with time"]).reset_index(drop=True)[cols]


def to_legacy_columns(df: pd.DataFrame, extra: Iterable[str] = ()) -> pd.DataFrame:
    """Reduce a v2 frame to the columns the legacy ``process_csv_files`` produced (plus optional extras that exist).

    The legacy assets (apcd/current_apcd, all_sd_airquality, yearly_aggregated_all) merge this with the AirNow
    ``locations`` frame, which supplies SiteName/LongName/Latitude/Longitude/AgencyName, so those must not be duplicated.
    """
    cols = [c for c in [*LEGACY_DATA_COLUMNS, *extra] if c in df.columns]
    out = df[cols].copy()
    for c in LEGACY_DATA_COLUMNS:
        if c not in out.columns:
            out[c] = ""
    return out[[*LEGACY_DATA_COLUMNS, *[c for c in cols if c not in LEGACY_DATA_COLUMNS]]]
