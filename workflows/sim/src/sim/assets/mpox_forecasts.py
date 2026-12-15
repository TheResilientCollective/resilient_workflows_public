import json
import hashlib
import re
from zoneinfo import ZoneInfo
import os
from datetime import datetime

import requests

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
from .mpox_release_guard import exact_run_path, validate_release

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


def _read_bytes(s3_resource, bucket, key):
    response = s3_resource.getClient().get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _release_settings():
    config = os.environ.get("MPOX_REFERENCE_CONFIG_ID")
    key = os.environ.get("MPOX_REFERENCE_INPUT_KEY")
    sha = os.environ.get("MPOX_REFERENCE_INPUT_SHA256")
    release = os.environ.get("MPOX_REFERENCE_SOURCE_RELEASE")
    if not config or not config.isdigit() or not key or not sha or not re.fullmatch(r"[0-9a-f]{64}", sha) or not release:
        raise RuntimeError("Explicit certified reference configuration and immutable input release are required")
    if "/latest/" in "/"+key or sha not in key:
        raise RuntimeError("Reference input must use a content-addressed snapshot key")
    return int(config), key, sha, release


def _validate_run_outputs(s3_resource, path, issue_date):
    config, key, sha, release = _release_settings()
    csv_bytes = _read_bytes(s3_resource, MPOX_BUCKET, path+"mpox_forecasts.csv")
    json_bytes = _read_bytes(s3_resource, MPOX_BUCKET, path+"reference-receipt.json")
    validate_release(csv_bytes, json_bytes, input_sha=sha, issue_date=issue_date, source_release_id=release, staging=True)
    return csv_bytes, json_bytes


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

    config, input_key, input_sha, source_release = _release_settings()
    snapshot = _read_bytes(s3_resource, MPOX_BUCKET, input_key)
    if hashlib.sha256(snapshot).hexdigest() != input_sha:
        raise RuntimeError("Reference snapshot hash mismatch")
    issue_date = datetime.now(ZoneInfo("America/Los_Angeles")).date().isoformat()
    run_data = {
        "config": config,
        "parameters": {"input_semantics":"raw_weekly_counts", "as_of":issue_date,
                       "input_sha256":input_sha, "source_release_id":source_release},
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
    logger.info(f"Starting mpox simulation with simulator {sims.RESILIENTSIMS_SIMULATOR_ID}")
    result = sims.run_simulator_workflow(
        simulator_pk=sims.RESILIENTSIMS_SIMULATOR_ID,
        asset_key=context.asset_key,
        run_data=run_data,
        slack_resource=slack,
        monitor=True,
    )

    run_id = (result.get("run_info") or {}).get("id")
    if (result.get("final_status") or {}).get("task_status") != "SUCCESS":
        raise RuntimeError("Simulator did not complete successfully")
    if not run_id:
        raise RuntimeError("Simulator response has no run id")
    matches = [obj.object_name for obj in s3_resource.listPath(MPOX_API_RUN_PATH, bucket=MPOX_BUCKET)
               if obj.object_name.rstrip("/").endswith("_run"+str(run_id))]
    if len(matches) != 1:
        raise RuntimeError("Expected exactly one output directory for run "+str(run_id))
    run_path = exact_run_path(matches[0], run_id)
    run_files = list_run_files(s3_resource, run_path, bucket=MPOX_BUCKET)
    logger.info(f"Mpox simulation complete. Exact run path: {run_path}")

    metadata = simulation_run_metadata(
        s3_resource, result, sims.RESILIENTSIMS_SIMULATOR_ID, MPOX_BUCKET,
        run_path, run_files, config_id=run_data["config"],
    )
    csv_bytes, json_bytes = _validate_run_outputs(s3_resource, run_path, issue_date)
    metadata["run_path"] = run_path
    metadata["input_sha256"] = input_sha
    metadata["forecast_sha256"] = hashlib.sha256(csv_bytes).hexdigest()
    metadata["results_sha256"] = hashlib.sha256(json_bytes).hexdigest()
    metadata["source_release_id"] = source_release
    metadata["publication"] = "withheld; verified staging artifact only"
    return Output(run_path, metadata=metadata)


@asset(
    group_name="mpox",
    key_prefix="mpox",
    name="mpox_latest",
    required_resource_keys={"s3", "slack"},
    ins={"mpox_simulation": AssetIn(key=AssetKey(["mpox", "mpox_simulation"]))},
    # No eager public publication on the reference staging branch.
)
def copy_mpox_latest(context, mpox_simulation: str):
    """Public promotion disabled in the reference staging branch."""
    s3_resource = context.resources.s3
    slack_resource = context.resources.slack
    logger = get_dagster_logger()
    run_path = mpox_simulation

    # Validate exact run contents before any copy; reference adapter remains
    # unpublishable until the data owner certifies the eleven-series release.
    run_path = run_path.rstrip("/")+"/"
    # Reference output is SD-only. Never replace the multi-region public feed
    # with it. Stage the validated run separately; promotion requires a
    # reviewed composition step preserving all other jurisdiction observations.
    raise RuntimeError("Reference-only output cannot replace the multi-region public feed; promotion withheld")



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

    raise RuntimeError("Reference-only output promotion disabled pending multi-region composition review")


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
    selection=[AssetKey(["mpox", "mpox_simulation"])],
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
