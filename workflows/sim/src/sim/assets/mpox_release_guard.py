"""Pure validation of the pinned mpox reference release; no network or writes."""
import csv
import io
import json
import math
import re
from datetime import date, timedelta
REFERENCE = "251f78c8a82d52cf5095e8f3c36e9bdf5a1c0cd3"
METHODS = {"VAR_LASSO", "AR_LASSO", "NB_AR_LASSO", "ARIMA", "NAIVE"}
PREDICTORS = {"NewYorkCity","LA","Georgia","Illinois","NewJersey","SanDiego","Philadelphia","Colorado","Massachusetts","Ohio","NewYork"}

def exact_run_path(path, run_id):
    if not run_id or not re.fullmatch(r"[0-9]+", str(run_id)):
        raise ValueError("Missing or invalid run id")
    if not path or not path.rstrip("/").endswith("_run"+str(run_id)):
        raise ValueError("No exact output directory for requested run")
    return path.rstrip("/")+"/"

def validate_release(csv_bytes, json_bytes, *, input_sha, issue_date, source_release_id, staging=False):
    meta=json.loads(json_bytes)["summary"]
    if meta.get("model_revision")!=REFERENCE or meta.get("input_sha256")!=input_sha or meta.get("source_release_id")!=source_release_id:
        raise ValueError("Reference/input/release provenance mismatch")
    if staging:
        if meta.get("publishable") is not False or meta.get("status")!="staging_unvalidated":
            raise ValueError("Expected isolated reference staging output")
    elif meta.get("publishable") is not True or meta.get("status")!="validated_reference":
        raise ValueError("Release not certified for production")
    if set(meta.get("predictors",[]))!=PREDICTORS or set(meta.get("methods",[]))!=METHODS:
        raise ValueError("Wrong reference cohort or methods")
    if meta.get("lambda")!=.1 or meta.get("var_lags")!=25 or meta.get("ar_lags")!=8 or meta.get("horizon_weeks")!=2:
        raise ValueError("Incorrect model specification")
    issue=date.fromisoformat(issue_date)
    origin=date.fromisoformat(meta["forecast_origin_date"])
    target=date.fromisoformat(meta["forecast_date"])
    issue_week=issue-timedelta(days=(issue.weekday()+1)%7)
    if meta.get("as_of")!=issue_date or target-origin!=timedelta(days=14) or (target<issue_week if staging else target<=issue) or origin.weekday()!=6:
        raise ValueError("Target not a future two-week forecast at issuance")
    seen=set(); obs={}; forecasts={}
    for r in csv.DictReader(io.StringIO(csv_bytes.decode("utf-8-sig"))):
        if r["jurisdiction"]!="SanDiego":raise ValueError("Unexpected jurisdiction")
        t=date.fromisoformat(r["epiweek_start"])
        if t.weekday()!=6:raise ValueError("Non-Sunday date")
        if r["type"]=="observation":
            if t in obs:raise ValueError("Duplicate observation")
            y=float(r["cases"])
            if not math.isfinite(y) or y<0 or y%1 or t>=target:raise ValueError("Invalid observation")
            obs[t]=y
        elif r["type"]=="forecast":
            m=r["method"]
            if m not in METHODS or m in seen or t!=target or r.get("forecast_origin")!=origin.isoformat() or r.get("model_version")!=REFERENCE or r.get("horizon_weeks")!="2":
                raise ValueError("Invalid forecast key/provenance")
            y=float(r["predicted"])
            if not math.isfinite(y) or y<0:raise ValueError("Invalid forecast value")
            if r.get("lower_ci") or r.get("upper_ci"):raise ValueError("Uncalibrated intervals")
            seen.add(m);forecasts[m]=y
        else:raise ValueError("Unknown row type")
    if seen!=METHODS or origin not in obs or forecasts["NAIVE"]!=obs[origin] or not obs or max(obs)>=target:
        raise ValueError("Missing methods, target overlap, or persistence invariant failed")
    return meta
