#!/usr/bin/env python3
"""One-off: import the pre-feed history from the legacy APCD archive into the v2 layout.

The new sdapcd.org endpoint only serves data from ~2024-09-12 (San Ysidro), ~2024-10-07 (Nestor) and
~2024-12-24 (Imperial Beach). The legacy raw files (tijuana/sd_apcd_air/raw/YYYY/yesterday_YYYYMMDD.CSV) go back
to 2023. This parses them with the *legacy* parser and writes the H2S rows for the three v2 stations that are strictly
earlier than the first row the endpoint serves for that station to

    tijuana/sd_apcd_air_v2/legacy_import/monthly/YYYY-MM.csv      (column source = legacy_archive)

The v2 aggregators (yearly_all / yearly_h2s / all) merge these with the endpoint files; the endpoint wins on duplicates.
Run AFTER the v2 monthly_raw backfill (the per-site cutoffs come from tijuana/sd_apcd_air_v2/monthly/*.csv).
Idempotent: re-running rewrites the same files. Never touches latest/.

    cd workflows && ../.venv/bin/python ../scripts/import_apcd_legacy_to_v2.py [--dry-run] [--last-file 20250101]

Needs S3_* env vars. Depends on the legacy parser in tijuana.assets.sd_apcd (delete this script with it).
"""
import argparse
import datetime as dt
import io
import os
import re
import sys

import pandas as pd
from minio import Minio

for k in ("SLACK_TOKEN", "OPENAI_API_KEY", "AIRTABLE_ACCESS_TOKEN"):  # importing tijuana pulls resource config
    os.environ.setdefault(k, "x")
os.environ.setdefault("OPENAI_BASE_URL", "http://x")

from tijuana.assets import sd_apcd                       # legacy parser
from tijuana.utils import apcd_v2 as v2

ROOT = v2.V2_ROOT
RAW = "tijuana/sd_apcd_air/raw/"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="parse and report, write nothing")
    ap.add_argument("--first-file", default="20230101", help="first legacy file date YYYYMMDD")
    ap.add_argument("--last-file", default="20250101", help="last legacy file date YYYYMMDD (must pass the feed start)")
    a = ap.parse_args()

    c = Minio(f"{os.environ['S3_ADDRESS']}:{os.environ['S3_PORT']}", access_key=os.environ["S3_ACCESS_KEY"],
              secret_key=os.environ["S3_SECRET_KEY"], secure=os.environ.get("S3_USE_SSL", "true").lower() == "true")
    bucket = os.environ["S3_BUCKET"]

    # 1. what the endpoint already provides, per site
    feed = []
    for o in c.list_objects(bucket, prefix=f"{ROOT}/monthly/", recursive=True):
        if o.object_name.endswith(".csv"):
            r = c.get_object(bucket, o.object_name)
            feed.append(pd.read_csv(io.BytesIO(r.read()), usecols=["Site Name", "Date with time", "Latitude", "Longitude"]))
            r.close(); r.release_conn()
    if not feed:
        sys.exit("no v2 monthly files found: run the monthly_raw backfill first")
    feed = pd.concat(feed)
    feed["t"] = pd.to_datetime(feed["Date with time"], utc=True)
    cutoffs = feed.groupby("Site Name")["t"].min().to_dict()
    coords = feed.groupby("Site Name")[["Latitude", "Longitude"]].first().apply(tuple, axis=1).to_dict()
    print("endpoint starts:", {k: str(v) for k, v in cutoffs.items()})

    # 2. legacy raw files in range, parsed with the legacy parser through presigned URLs
    names = []
    for o in c.list_objects(bucket, prefix=RAW, recursive=True):
        m = re.search(r"yesterday_(\d{8})\.csv$", o.object_name, re.I)
        if m and a.first_file <= m.group(1) <= a.last_file:
            names.append(o.object_name)
    names.sort()
    print(f"{len(names)} legacy files {names[0][-12:-4]}..{names[-1][-12:-4]}")
    urls = [c.presigned_get_object(bucket, n, expires=dt.timedelta(hours=2)) for n in names]
    legacy = sd_apcd.process_csv_files(urls)
    legacy["Site Name"] = legacy["Site Name"].astype(str)
    legacy["Parameter"] = legacy["Parameter"].astype(str)

    # 3. convert + split by (Pacific) month
    out = v2.legacy_to_v2(legacy, cutoffs, coords)
    out["_m"] = pd.to_datetime(out["Date with time"], utc=True).dt.tz_convert(v2.LOCAL_TZ).dt.strftime("%Y-%m")
    print(f"{len(out)} legacy rows to import; per site:", out["Site Name"].value_counts().to_dict())
    for ym, g in out.groupby("_m"):
        path = f"{ROOT}/legacy_import/monthly/{ym}.csv"
        body = g.drop(columns="_m").to_csv(index=False).encode()
        print(f"  {ym}: {len(g):5d} rows -> {path}" + ("  (dry run)" if a.dry_run else ""))
        if not a.dry_run:
            c.put_object(bucket, path, io.BytesIO(body), len(body), content_type="text/csv")


if __name__ == "__main__":
    main()
