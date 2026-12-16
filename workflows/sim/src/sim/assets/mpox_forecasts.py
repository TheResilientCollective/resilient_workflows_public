import json
import os
import tempfile
from datetime import datetime
from pathlib import Path

import requests
from git import Repo
from github import Github
from minio.commonconfig import CopySource

from dagster import (
    AssetIn,
    AssetKey,
    AutomationCondition,
    EventLogEntry,
    Output,
    RunRequest,
    SensorEvaluationContext,
    asset,
    asset_sensor,
    define_asset_job,
    get_dagster_logger,
)

from resilient_core.utils import store_assets

from .sandiego_epidemiology_testing_forecasts import (
    list_run_files,
    simulation_run_metadata,
)

# ── Environment variables ─────────────────────────────────────────────────────

MPOX_BUCKET = os.environ.get("MPOX_RESILIENTSIMS_BUCKET", "resilientmpox")
MPOX_API_RUN_PATH = os.environ.get("MPOX_API_RUN_PATH", "api_run/")
#MPOX_LATEST_PATH = os.environ.get("MPOX_LATEST_PATH", "latest/pathogens/mpox/aggregated/")
MPOX_LATEST_PATH = os.environ.get("MPOX_LATEST_PATH", "latest/pathogens/mpox/")
MPOX_OUTPUT_PATH = os.environ.get("MPOX_OUTPUT_PATH", "pathogens/mpox/output/")
MPOX_GITHUB_URL = os.environ.get(
    "FORECAST_GITHUB_RT",
    "https://github.com/TheResilientCollective/ResilientDataProducts.git",
)
MPOX_GITHUB_PATH = os.environ.get("MPOX_GITHUB_PATH", "mpox_output")
MPOX_GITHUB_TOKEN = os.environ.get("FORECAST_GITHUB_RT_TOKEN")
MPOX_DEPLOY_HOOK = os.environ.get("MPOX_DEPLOY_HOOK")
MPOX_DEPLOY_URL = os.environ.get("MPOX_DEPLOY_URL")
MPOX_RESILIENTLLM_WEBHOOK_UUID = os.environ.get("MPOX_RESILIENTLLM_WEBHOOK_UUID")
MPOX_EMAIL_WEBHOOK = os.environ.get("MPOX_EMAIL_WEBHOOK")
MPOX_PUBLIC_BASE_URL = os.environ.get(
    "MPOX_PUBLIC_BASE_URL", "https://oss.resilientservice.mooo.com/resilentpublic/"
)
SLACK_CHANNEL = os.environ.get("SLACK_SIMS_CHANNEL", "#test")


# ── Helpers ───────────────────────────────────────────────────────────────────


def _find_exact_mpox_run_path(s3_resource, run_id) -> str:
    """Never substitute another run or resolve ambiguous directories."""
    if run_id is None or not str(run_id).isdigit():
        raise RuntimeError("Missing or invalid ResilientSims run id")
    suffix = f"_run{run_id}"
    matches = sorted({
        obj.object_name.rstrip("/") + "/"
        for obj in s3_resource.listPath(MPOX_API_RUN_PATH, bucket=MPOX_BUCKET)
        if obj.object_name.rstrip("/").endswith(suffix)
    })
    if len(matches) != 1:
        raise RuntimeError(f"Expected one directory for mpox run {run_id}; found {len(matches)}")
    return matches[0]


def _validate_mpox_release(summary, csv_file, as_of=None):
    """Fail closed before any public object is replaced. Do not repair dates here."""
    import csv
    import hashlib
    import math
    import re
    from datetime import date, datetime, timedelta
    from zoneinfo import ZoneInfo

    if summary.get("publishable") is not True:
        raise RuntimeError("Mpox release requires explicit publication approval")
    if summary.get("model_revision") != "251f78c8a82d52cf5095e8f3c36e9bdf5a1c0cd3":
        raise RuntimeError("Unexpected reference model revision")
    def normalize(j):
        return "LosAngelesCounty" if j in ("LA", "Los Angeles County") else j

    def jurisdictions(field):
        values = summary.get(field)
        if (not isinstance(values, list) or not values or
                any(not isinstance(j, str) or not j.strip() or
                    re.sub(r"[^a-z]", "", j.lower()) in
                    ("philadelphia", "philadelphiacounty", "philadelphiacity")
                    for j in values)):
            raise RuntimeError(f"Invalid {field}")
        normalized = {normalize(j) for j in values}
        if len(normalized) != len(values):
            raise RuntimeError(f"Duplicate {field}")
        return normalized

    predictors = jurisdictions("predictors")
    portal = jurisdictions("jurisdictions")
    expected_forecasts = jurisdictions("forecast_jurisdictions")
    if len(predictors) < 2 or not expected_forecasts <= portal <= predictors:
        raise RuntimeError("Invalid configured predictor/output relationship")
    with open(csv_file, "rb") as handle:
        if hashlib.sha256(handle.read()).hexdigest() != summary.get("forecast_csv_sha256"):
            raise RuntimeError("Forecast CSV fingerprint mismatch")
    if not re.fullmatch(r"[0-9a-f]{64}", str(summary.get("input_sha256", ""))):
        raise RuntimeError("Missing input fingerprint")
    today = as_of or datetime.now(ZoneInfo("America/Los_Angeles")).date()
    issue_week = today - timedelta(days=(today.weekday()+1)%7)

    def parse(value):
        try:
            day = date.fromisoformat(value)
            if day.isoformat() != value:
                raise ValueError("noncanonical date")
            return day
        except (ValueError, TypeError) as exc:
            raise RuntimeError("Invalid forecast date") from exc

    def sunday(value):
        day = parse(value)
        if day.weekday() != 6:
            raise RuntimeError("Forecast dates must be epidemiological Sundays")
        return day

    run_date = parse(summary.get("as_of"))
    if not issue_week <= run_date <= today:
        raise RuntimeError("Mpox forecast release is stale or future-issued")
    origin = sunday(summary.get("forecast_origin_date"))
    target = sunday(summary.get("forecast_date"))
    horizon = summary.get("horizon_weeks")
    if type(horizon) is not int or horizon != 2 or target != origin + timedelta(weeks=horizon):
        raise RuntimeError("Mpox reference origin/horizon mismatch")
    # The shared VAR origin can be stale while independent AR forecasts are valid.
    # Old single-origin manifests remain restricted to prospective joint VAR.
    manifest = summary.get("primary_forecasts")
    primary = {}
    if manifest is None:
        if origin >= issue_week or target <= issue_week:
            raise RuntimeError("Mpox target is not a future forecast")
        primary = {j: ("VAR_LASSO", origin, target) for j in expected_forecasts}
    else:
        if not isinstance(manifest, list):
            raise RuntimeError("Invalid per-location forecast metadata")
        for item in manifest:
            if not isinstance(item, dict):
                raise RuntimeError("Invalid primary forecast")
            j = normalize(item.get("jurisdiction"))
            method = item.get("method")
            start = sunday(item.get("origin"))
            end = sunday(item.get("target"))
            if (j not in expected_forecasts or j in primary or method not in ("VAR_LASSO", "AR_LASSO")
                    or start >= issue_week or end < issue_week or end != start + timedelta(weeks=2)
                    or item.get("classification") != ("future_week" if end > issue_week else "current_week")
                    or (method == "VAR_LASSO" and (start, end) != (origin, target))):
                raise RuntimeError("Invalid primary method, origin, or target")
            primary[j] = (method, start, end)
        if set(primary) != expected_forecasts:
            raise RuntimeError("Incomplete primary forecast metadata")
    observed = {}
    predictions = []
    seen = set()
    with open(csv_file, newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            kind = row.get("type")
            jurisdiction = normalize(row.get("jurisdiction"))
            day = sunday(row.get("epiweek_start"))
            if jurisdiction not in portal:
                raise RuntimeError("Unexpected output jurisdiction")
            if kind == "observation":
                value = row.get("cases", "")
                if value in ("", None, "NA"):
                    continue
                try:
                    count = float(value)
                except ValueError as exc:
                    raise RuntimeError("Invalid observation") from exc
                if not math.isfinite(count) or count < 0 or not count.is_integer():
                    raise RuntimeError("Invalid observation")
                observed[jurisdiction] = max(day, observed.get(jurisdiction, day))
            elif kind == "forecast":
                method = row.get("method")
                key = (jurisdiction, method, day)
                if jurisdiction not in primary or method not in ("VAR_LASSO","AR_LASSO","NAIVE") or key in seen:
                    raise RuntimeError("Missing or duplicate forecast method")
                seen.add(key)
                try:
                    value = float(row.get("predicted", ""))
                except (ValueError, TypeError) as exc:
                    raise RuntimeError("Invalid prediction") from exc
                preferred, start, end = primary[jurisdiction]
                if (not math.isfinite(value) or value < 0 or day != end
                        or (preferred == "AR_LASSO" and method != preferred)
                        or row.get("forecast_origin") != start.isoformat()
                        or row.get("horizon_weeks") != str(horizon)
                        or row.get("model_version") != summary["model_revision"]):
                    raise RuntimeError("Forecast row violates release metadata")
                predictions.append((jurisdiction, method, day))
            else:
                raise RuntimeError("Unknown forecast CSV row type")
    if {jur for jur, method, _ in predictions if method == primary[jur][0]} != expected_forecasts:
        raise RuntimeError("Missing or unexpected primary native model outputs")
    if any(jur not in expected_forecasts for jur, _, _ in predictions):
        raise RuntimeError("Prediction outside admitted forecast jurisdictions")
    for jurisdiction, _, day in predictions:
        if (jurisdiction not in observed or day <= observed[jurisdiction]
                or (primary[jurisdiction][0] == "AR_LASSO" and primary[jurisdiction][1] != observed[jurisdiction])):
            raise RuntimeError("Forecast overlaps or lacks observed history")


# ── Assets ────────────────────────────────────────────────────────────────────


@asset(
    group_name="mpox",
    key_prefix="mpox",
    name="mpox_simulation",
    required_resource_keys={"mpox_resilientsims", "slack", "s3"},
    # deps declares lineage without requiring the value to be passed in;
    # the actual trigger comes from mpox_aggregated_sensor.
    deps=[AssetKey(["mpox", "mpox_aggregated"])],
)
def run_mpox_simulation(context) -> Output:
    """Trigger the ResilientSIMS mpox simulator and block until completion.

    Returns the S3 run path (``api_run/<timestamp>_run<id>/``) where the
    simulator wrote its outputs.
    """
    sims = context.resources.mpox_resilientsims
    slack = context.resources.slack
    s3_resource = context.resources.s3
    logger = get_dagster_logger()

    run_data = {
       # "config": sims.RESILIENTSIMS_CONFIGURATION_ID, # this was SIMULATOR
        "config": 49,
        "output_template": {
            "type": "cloud_storage",
            "provider": "s3",
            "bucket": MPOX_BUCKET,
            "key_prefix": f"{MPOX_API_RUN_PATH}{{timestamp}}_run{{run_id}}",
        },
        "cloud_credentials": {
            "s3": {
                "access_key_id": s3_resource.S3_ACCESS_KEY,
                "secret_access_key": s3_resource.S3_SECRET_KEY,
                "endpoint_url": s3_resource.baseUrl(),
            }
        },
    }
    # run_data={
    #       "name": "Mpox CDC Data 2023-2024",
    #       "description": "Weekly Mpox case counts from CDC surveillance for high-incidence U.S. jurisdictions",
    #       "content": {
    #         "mpox_combined_weekly.csv": {
    #           "type": "cloud_storage",
    #           "provider": "s3",
    #           "bucket": MPOX_BUCKET,
    #           "key": "latest/pathogens/mpox/aggregated/mpox_aggregated.csv"
    #         }
    #       },
    #       "cloud_credentials": {
    #         "s3": {
    #           "access_key_id": sims.RESILIENTSIMS_USERNAME,
    #           "secret_access_key": sims.RESILIENTSIMS_PASSWORD,
    #           "endpoint_url": sims.RESILIENTSIMS_SERVER_URL
    #         }
    #       }
    #     }

    logger.info(f"Starting mpox simulation with simulator {sims.RESILIENTSIMS_SIMULATOR_ID}")
    result = sims.run_simulator_workflow(
        simulator_pk=sims.RESILIENTSIMS_SIMULATOR_ID,
        asset_key=context.asset_key,
        run_data=run_data,
        slack_resource=slack,
        monitor=True,
    )

    # Never publish the wrong run when a completed run's outputs are missing.
    run_id = (result.get("run_info") or {}).get("id")
    run_path = _find_exact_mpox_run_path(s3_resource, run_id)
    logger.info(f"Mpox simulation complete. Run path: {run_path}")

    run_files: list[dict] = []
    try:
        run_files = list_run_files(s3_resource, run_path, bucket=MPOX_BUCKET)
    except Exception as e:
        logger.warning(f"Could not list S3 outputs under {MPOX_BUCKET}/{run_path}: {e}")

    metadata = simulation_run_metadata(
        s3_resource, result, sims.RESILIENTSIMS_SIMULATOR_ID, MPOX_BUCKET,
        run_path, run_files, config_id=run_data["config"],
    )
    metadata["run_path"] = run_path
    return Output(run_path, metadata=metadata)


@asset(
    group_name="mpox",
    key_prefix="mpox",
    name="mpox_latest",
    required_resource_keys={"s3", "slack"},
    ins={"mpox_simulation": AssetIn(key=AssetKey(["mpox", "mpox_simulation"]))},
    automation_condition=AutomationCondition.eager(),
)
def copy_mpox_latest(context, mpox_simulation: str):
    """Copy the most recent mpox run outputs to the S3 ``latest/`` path."""
    s3_resource = context.resources.s3
    slack_resource = context.resources.slack
    logger = get_dagster_logger()
    run_path = mpox_simulation

    for_airtable_path = f"{run_path}"
    files = list(s3_resource.listPath(for_airtable_path, bucket=MPOX_BUCKET))
    logger.info(f"Found {len(files)} files to copy to {MPOX_LATEST_PATH}")
    # Verify a completed output pair before any copy. An explicit nonpublishable
    # candidate must not replace the live feed.
    keys = {f.object_name for f in files}
    required = {run_path + "results.json", run_path + "mpox_forecasts.csv"}
    if not required <= keys:
        raise RuntimeError("Exact mpox run lacks required output files")
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, "results.json")
        s3_resource.downloadFile(bucket=MPOX_BUCKET, path=run_path+"results.json", filename=local)
        with open(local) as fh:
            summary = json.load(fh)["summary"]
        forecast_csv = os.path.join(tmp, "mpox_forecasts.csv")
        s3_resource.downloadFile(bucket=MPOX_BUCKET, path=run_path+"mpox_forecasts.csv", filename=forecast_csv)
        _validate_mpox_release(summary, forecast_csv)

    s3_client = s3_resource.getClient()
    updated_files = []
    for f in files:
        source_object = CopySource(MPOX_BUCKET, f.object_name)
        object_name = Path(f.object_name).name.replace("mpox_forecasts", "mpox_case_reports")
        dest_path = f"{MPOX_LATEST_PATH}forecast/{object_name}"
        s3_client.copy_object(s3_resource.S3_BUCKET, dest_path, source_object)
        updated_files.append(dest_path)

    files_str = " ".join(f"• `{f}`" for f in updated_files)
    logger.info(f"Copied {len(updated_files)} files to {files_str}")

    try:
        message = (
            f"Mpox simulation outputs copied to latest path `{MPOX_LATEST_PATH}`. "
            f"{len(updated_files)} files updated:\n{files_str}"
        )
        slack_resource.get_client().chat_postMessage(
            channel=SLACK_CHANNEL, text=message
        )
    except Exception as e:
        logger.warning(f"Slack notification failed: {e}")

    return {"files": updated_files, "latest_path": MPOX_LATEST_PATH}


@asset(
    group_name="mpox",
    key_prefix="mpox",
    name="mpox_github",
    required_resource_keys={"s3", "slack"},
    ins={"mpox_simulation": AssetIn(key=AssetKey(["mpox", "mpox_simulation"]))},
    automation_condition=AutomationCondition.eager(),
)
def copy_mpox_to_github(context, mpox_simulation: str):
    """Clone ResilientDataProducts and commit mpox outputs to ``mpox_output/``.

    Reuses ``FORECAST_GITHUB_RT`` and ``FORECAST_GITHUB_RT_TOKEN``; mpox files
    go into a separate ``MPOX_GITHUB_PATH`` subdirectory (default:
    ``mpox_output/``) alongside the existing ``sandiego_rt/`` directory.
    """
    s3_resource = context.resources.s3
    logger = get_dagster_logger()
    run_path = mpox_simulation

    try:
        g = Github(MPOX_GITHUB_TOKEN)
        user = g.get_user()
        logger.info(f"Authenticated as GitHub user: {user.login}")
    except Exception as e:
        logger.error(f"Error authenticating to GitHub: {e}")
        raise Exception("Cannot authenticate to GitHub") from e

    for_airtable_path = f"{run_path}ForAirTable/"
    all_files = list(s3_resource.listPath(for_airtable_path, bucket=MPOX_BUCKET))
    csv_files = [f for f in all_files if f.object_name.endswith(".csv")]
    logger.info(f"Found {len(csv_files)} CSV files to push to GitHub")

    if not csv_files:
        logger.warning("No CSV files found — skipping GitHub push")
        return {"files": [], "message": "No files to push", "github": MPOX_GITHUB_URL}

    commit_message = f"Add mpox outputs from run {run_path}"
    updated_files = []

    with tempfile.TemporaryDirectory() as tempdir:
        if MPOX_GITHUB_URL.startswith("https://github.com/"):
            auth_url = MPOX_GITHUB_URL.replace(
                "https://github.com/", f"https://{MPOX_GITHUB_TOKEN}@github.com/"
            )
        else:
            raise Exception(f"Unsupported GitHub URL format: {MPOX_GITHUB_URL}")

        try:
            repo = Repo.clone_from(auth_url, tempdir)
            logger.info(f"Cloned repository to {tempdir}")
        except Exception as e:
            logger.error(f"Error cloning repository: {e}")
            raise Exception(f"Failed to clone repository: {MPOX_GITHUB_URL}") from e

        target_dir = os.path.join(tempdir, MPOX_GITHUB_PATH)
        os.makedirs(target_dir, exist_ok=True)

        for f in csv_files:
            object_name = Path(f.object_name).name
            local_file_path = os.path.join(target_dir, object_name)
            try:
                s3_resource.downloadFile(
                    bucket=MPOX_BUCKET, path=f.object_name, filename=local_file_path
                )
                repo.index.add([local_file_path])
                updated_files.append(f.object_name)
                logger.info(f"Added file to git index: {local_file_path}")
            except Exception as e:
                logger.error(f"Error downloading/adding {f.object_name}: {e}")
                continue

        if not updated_files:
            logger.warning("No files were successfully added to the repository")
            return {"files": [], "message": "No files were added", "github": MPOX_GITHUB_URL}

        if repo.index.diff("HEAD") or repo.untracked_files:
            try:
                repo.index.commit(commit_message)
                logger.info(f"Committed: {commit_message}")
                origin = repo.remote(name="origin")
                origin.push()
                logger.info("Pushed changes to GitHub")
            except Exception as e:
                logger.error(f"Error committing/pushing to GitHub: {e}")
                raise Exception("Failed to push changes to GitHub") from e
        else:
            logger.info("No changes to commit")

    return {"files": updated_files, "message": commit_message, "github": MPOX_GITHUB_URL}


@asset(
    group_name="mpox",
    key_prefix="mpox",
    name="mpox_llm",
    required_resource_keys={"resilientllm", "slack", "s3"},
    deps=[AssetKey(["mpox", "mpox_latest"])],
    automation_condition=AutomationCondition.eager(),
)
def mpox_llm_asset(context):
    """Generate an LLM summary for mpox using the latest forecast outputs.

    Skips gracefully if ``MPOX_RESILIENTLLM_WEBHOOK_UUID`` is not configured.
    """
    llm = context.resources.resilientllm
    slack_resource = context.resources.slack
    s3_resource = context.resources.s3
    logger = get_dagster_logger()

    if not MPOX_RESILIENTLLM_WEBHOOK_UUID:
        logger.info("MPOX_RESILIENTLLM_WEBHOOK_UUID not configured — skipping LLM step")
        return Output(None, metadata={"skipped": True, "reason": "MPOX_RESILIENTLLM_WEBHOOK_UUID not set"})

    base_url = f"{MPOX_PUBLIC_BASE_URL}{MPOX_LATEST_PATH}"
    diseases_config = {
        "mpox": [
            {"url": f"{base_url}mpox_case_reports.csv", "description": "reported cases"},
            {"url": f"{base_url}mpox_case_Rt.csv", "description": "Rt estimates"},
        ]
    }

    try:
        llm_response = llm.execute_with_data(MPOX_RESILIENTLLM_WEBHOOK_UUID, diseases_config)
        llm_response_json = json.dumps(llm_response, indent=2)

        date_path = datetime.today().strftime("%Y%m%d")
        name = "mpox_llm_forecast_summary"
        description = "Mpox forecast summary generated by ResilientLLM"
        metadata = store_assets.objectMetadata(name=name, description=description)

        s3_json_key = f"{MPOX_OUTPUT_PATH}llm/{date_path}/forecast_summary.json"
        s3_json_latest_key = f"{MPOX_LATEST_PATH}forecast_summary.json"
        store_assets.text_to_s3(
            llm_response_json, s3_json_key, s3_resource,
            contenttype="application/json", metadata=metadata,
        )
        store_assets.text_to_s3(
            llm_response_json, s3_json_latest_key, s3_resource,
            contenttype="application/json", metadata=metadata,
        )

        logger.info("Mpox LLM summary stored to S3")
        return Output(llm_response_json, metadata={"date": date_path, "s3_key": s3_json_key})

    except Exception as e:
        logger.error(f"Error in mpox_llm_asset: {e}")
        try:
            slack_resource.get_client().chat_postMessage(
                channel=SLACK_CHANNEL, text=f"Error in mpox LLM step: {e}"
            )
        except Exception:
            pass
        raise e


@asset(
    group_name="mpox",
    key_prefix="mpox",
    name="mpox_deploy",
    required_resource_keys={"slack"},
    deps=[AssetKey(["mpox", "mpox_latest"])],
    automation_condition=AutomationCondition.eager(),
)
def mpox_website_deploy(context):
    """Trigger the mpox website build, send Slack notification, and
    optionally POST to an email webhook (n8n/Zapier).
    """
    slack_resource = context.resources.slack
    logger = get_dagster_logger()
    date_path = datetime.today().strftime("%Y%m%d")

    # Website build webhook
    if MPOX_DEPLOY_HOOK:
        try:
            response = requests.post(f"{MPOX_DEPLOY_HOOK}?trigger_title=triggered+by+Dagster")
            if response.status_code == 200:
                logger.info("Mpox deploy hook triggered successfully")
            else:
                logger.error(f"Mpox deploy hook returned status {response.status_code}")
        except Exception as e:
            logger.error(f"Error triggering mpox deploy hook: {e}")
    else:
        logger.info("MPOX_DEPLOY_HOOK not configured — skipping website build trigger")

    # Slack notification
    try:
        slack_resource.get_client().chat_postMessage(
            channel=SLACK_CHANNEL,
            text=f"Mpox simulation pipeline complete ({date_path}). Website build triggered.",
        )
    except Exception as e:
        logger.warning(f"Slack notification failed: {e}")

    # Email notification via webhook (n8n/Zapier)
    if MPOX_EMAIL_WEBHOOK:
        try:
            payload = {
                "subject": f"Mpox Simulation Complete ({date_path})",
                "body": (
                    "The mpox simulation pipeline has completed. "
                    "New forecast outputs are available."
                ),
                "date": date_path,
            }
            response = requests.post(MPOX_EMAIL_WEBHOOK, json=payload)
            if response.status_code == 200:
                logger.info("Mpox email webhook triggered successfully")
            else:
                logger.error(f"Mpox email webhook returned status {response.status_code}")
        except Exception as e:
            logger.error(f"Error triggering mpox email webhook: {e}")
    else:
        logger.info("MPOX_EMAIL_WEBHOOK not configured — skipping email notification")

    return {"date": date_path, "deploy_hook_triggered": MPOX_DEPLOY_HOOK is not None}


# ── Job ───────────────────────────────────────────────────────────────────────

mpox_simulation_job = define_asset_job(
    name="mpox_simulation_job",
    selection=[
        AssetKey(["mpox", "mpox_simulation"]),
        AssetKey(["mpox", "mpox_latest"]),
        AssetKey(["mpox", "mpox_github"]),
    ],
)


# ── Sensor ────────────────────────────────────────────────────────────────────


@asset_sensor(
    asset_key=AssetKey(["mpox", "mpox_aggregated"]),
    job=mpox_simulation_job,
    name="mpox_aggregated_sensor",
    minimum_interval_seconds=60,
    required_resource_keys={"slack"},
)
def mpox_aggregated_sensor(context: SensorEvaluationContext, asset_event: EventLogEntry):
    """Fire when ``mpox_aggregated`` (pathogens code location) materializes.

    Triggers ``mpox_simulation_job`` which runs the ResilientSIMS mpox
    simulator. Downstream assets then fan out via ``AutomationCondition.eager()``.
    """
    logger = get_dagster_logger()
    slack_resource = context.resources.slack

    run_key = f"mpox_run_{asset_event.run_id}"
    logger.info(
        f"mpox_aggregated materialized (run_id={asset_event.run_id}), "
        "triggering mpox simulation"
    )

    try:
        slack_resource.get_client().chat_postMessage(
            channel=SLACK_CHANNEL,
            text="mpox_aggregated materialized — starting mpox simulation pipeline",
        )
    except Exception as e:
        logger.warning(f"Slack notification failed: {e}")

    yield RunRequest(run_key=run_key)
