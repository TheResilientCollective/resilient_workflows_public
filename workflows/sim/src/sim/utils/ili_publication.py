"""Shadow publication of a single San Diego forecast run. No live pointer writes."""
import csv
import hashlib
import io
import json
from datetime import date, timedelta
from pathlib import PurePosixPath

DISEASES = ("COVID", "FLU", "RSV")
REQUIRED = frozenset(f"{d}_{m}.csv" for d in DISEASES
                     for m in ("hosp_reports", "hosp_Rt", "case_reports"))
MAX_BYTES = 2_000_000

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def weeks(raw):
    """Count only observed admission values on estimate/partial-estimate rows."""
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    headers = [k.lower() for k in (reader.fieldnames or [])]
    if len(headers) != len(set(headers)) or not {"date", "type", "observations"} <= set(headers):
        raise ValueError("invalid admission columns")
    grouped, seen = {}, set()
    for row in reader:
        if None in row or None in row.values():
            raise ValueError("invalid row")
        row = {k.lower(): v for k, v in row.items()}
        if row["type"].strip() not in ("estimate", "partial-data estimate"):
            continue
        day = date.fromisoformat(row["date"])
        if day in seen:
            raise ValueError("duplicate day")
        seen.add(day)
        end = day + timedelta(days=(5-day.weekday()) % 7)
        slot = grouped.setdefault(end, {"days": {}, "partial_model_rows": 0})
        slot["partial_model_rows"] += int(row["type"].strip() == "partial-data estimate")
        value = row["observations"].strip()
        if value in ("", "NA", "N/A", "null"):
            continue
        v = float(value)
        if not v.is_integer() or v < 0:
            raise ValueError("invalid admissions")
        slot["days"][day] = int(v)
    return grouped

def build_publication(files, run_id, run_dir, as_of):
    """Compare the latest common seven-day periods ending no later than as_of.
    Seven observed days do not establish final County reporting completeness.
    """
    if not run_id or not run_dir or not REQUIRED <= files.keys():
        raise ValueError("missing run identity or required products")
    if any(not isinstance(v, bytes) or not 0 < len(v) <= MAX_BYTES for v in files.values()):
        raise ValueError("invalid input size")
    if set(files) != REQUIRED:
        raise ValueError("unexpected product")
    grouped = {d: weeks(files[f"{d}_hosp_reports.csv"]) for d in DISEASES}
    common = set.intersection(*(set(v) for v in grouped.values()))
    eligible = sorted(w for w in common if w <= as_of and all(
        len(grouped[d][w]["days"]) == 7 and w-timedelta(days=7) in grouped[d]
        and len(grouped[d][w-timedelta(days=7)]["days"]) == 7 for d in DISEASES))
    latest = eligible[-1] if eligible else None
    rows = []
    if latest:
        prior = latest - timedelta(days=7)
        for d in DISEASES:
            a, b = grouped[d][latest], grouped[d][prior]
            x, y = sum(a["days"].values()), sum(b["days"].values())
            rows.append({"disease": d, "reported": x, "previous_reported": y,
                         "absolute_change": x-y, "percent_change": round(100*(x-y)/y,1) if y else None,
                         "comparison_state": "comparable" if y else "zero_baseline",
                         "observed_days": 7, "previous_observed_days": 7,
                         "partial_model_rows": a["partial_model_rows"],
                         "previous_partial_model_rows": b["partial_model_rows"]})
    return {"schema_version": 1, "status": "shadow_unreviewed",
            "region": "san-diego", "run_id": str(run_id), "run_dir": run_dir,
            "as_of_date": as_of.isoformat(), "metric": "observed_hospital_admissions",
            "week_end": latest.isoformat() if latest else None,
            "previous_week_end": (latest-timedelta(days=7)).isoformat() if latest else None,
            "comparison_state": "eligible" if latest else "unavailable",
            "reporting_finality": "unknown", "comparisons": rows,
            "files": {k: {"sha256": sha(v), "bytes": len(v)} for k,v in sorted(files.items())},
            "limitations": ["Seven observed dates do not prove final reporting completeness.",
                            "Zero baseline has no relative percentage.",
                            "Shadow product is not a production source."]}

def publish_shadow(s3, source_bucket, run_dir, run_id, as_of):
    """Write content-addressed summary only after validating all nine run objects.
    Existing latest files, pointer and consumers are untouched.
    """
    files = {}
    for item in s3.listPath(f"{run_dir.rstrip('/')}/ForAirTable/", bucket=source_bucket):
        name = PurePosixPath(item.object_name).name.replace("Influenza", "FLU")
        if name not in REQUIRED:
            continue
        if name in files:
            raise ValueError("duplicate product")
        stream = s3.getClient().get_object(source_bucket, item.object_name)
        try:
            raw = stream.read(MAX_BYTES+1)
        finally:
            stream.close()
            stream.release_conn()
        files[name] = raw
    product = build_publication(files, run_id, run_dir, as_of)
    raw = canonical(product)
    key = f"pilots/shield/ili/v1/{sha(raw)}/summary.json"
    s3.putFile(data=raw, path=key, content_type="application/json")
    return {"key": key, "sha256": sha(raw), "comparison_state": product["comparison_state"]}
