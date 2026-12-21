import json
import os
import smtplib
import tempfile
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from io import StringIO
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd
import requests
import yaml
from git import Repo
from github import Github
from minio.commonconfig import CopySource
import dagster
from dagster import AssetIn, AssetKey, AutomationCondition, Config, MetadataValue, Output, asset, define_asset_job, get_dagster_logger
from epiweeks import Week
from jinja2 import Environment, FileSystemLoader, select_autoescape
from pydantic import BaseModel

from resilient_core.utils import store_assets

from .forecast_freshness import FORECAST_FRESHNESS_POLICY
# S3 paths
FORECAST_API_RUN_PATH = os.environ.get("FORECAST_API_RUN_PATH", "api_run/")
FORECAST_BUCKET=os.environ.get("RESILIENTSIMS_BUCKET", 'resilientseasonal')

FORECAST_NETLIFY_PREVIEW_HOOK=os.environ.get("FORECAST_NETLIFY_PREVIEW_HOOK")
FORECAST_NETLIFY_PRODUCTION_HOOK=os.environ.get("FORECAST_NETLIFY_PRODUCTION_HOOK")
FORECAST_NETLIFY_PREVIEW_URL=os.environ.get("FORECAST_NETLIFY_PREVIEW_URL")
FORECAST_NETLIFY_PRODUCTION_URL=os.environ.get("FORECAST_NETLIFY_PRODUCTION_URL")
FORECAST_NETLIFY_PREVIEW_2_HOOK=os.environ.get("FORECAST_NETLIFY_PREVIEW_2_HOOK")
FORECAST_NETLIFY_PRODUCTION_2_HOOK=os.environ.get("FORECAST_NETLIFY_PRODUCTION_2_HOOK")
FORECAST_NETLIFY_PREVIEW_2_URL=os.environ.get("FORECAST_NETLIFY_PREVIEW_2_URL")
FORECAST_NETLIFY_PRODUCTION_2_URL=os.environ.get("FORECAST_NETLIFY_PRODUCTION_2_URL")
FORECAST_NETLIFY_REJECT_MESSAGE=os.environ.get("FORECAST_NETLIFY_REJECT_MESSAGE","Please edit the prompts in Airtable and trigger a new preview when ready." )
FORECAST_NETLIFY_REJECT_2_MESSAGE=os.environ.get("FORECAST_NETLIFY_REJECT_2_MESSAGE","Editing interface is being worked on." )

FORECAST_AIRTABLE_RSV_PORTAL_RECORDID=os.environ.get("FORECAST_AIRTABLE_RSV_PORTAL_RECORDID","rec4NITTQNAONirhd")
FORECAST_AIRTABLE_RSV_PORTAL_RECORDNAME=os.environ.get("FORECAST_AIRTABLE_RSV_PORTAL_RECORDNAME","CoSD-ILI-Report")
FORECAST_AIRTABLE_RSV_UPDATES_TABLE_ID=os.environ.get("FORECAST_AIRTABLE_UPDATES_TABLE_ID","Updates") # Updates
FORECAST_AIRTABLE_WIDGETS_TABLE_ID=os.environ.get("FORECAST_AIRTABLE_WIDGETS_TABLE_ID","Widgets") # Widgets
FORECAST_AIRTABLE_WIDGETS_RECORDID=os.environ.get("FORECAST_AIRTABLE_WIDGETS_RECORDID","recowLGi7NgFdWX7B") # "recowLGi7NgFdWX7B"

FORECAST_GITHUB_RT=os.environ.get("FORECAST_GITHUB_RT", 'https://github.com/TheResilientCollective/ResilientDataProducts.git')
FORECAST_GITHUB_RT_PATH="sandiego_rt"
FORECAST_GITHUB_RT_TOKEN=os.environ.get("FORECAST_GITHUB_RT_TOKEN")

SLACK_CHANNEL = os.environ.get("SLACK_SIMS_CHANNEL", "#test")
s3_output_path='pathogens/sandiego/sandiego_epidemiology/'
s3_latest_path='latest/sandiego_epidemiology_ili/llm/'


class DeployConfig(BaseModel):
    """Pydantic model for deployment configuration data"""
    asset_name: str
    metadata: Optional[str] = "optional-metadata"
    preview_hook: Optional[str] = None
    deploy_hook: Optional[str] = None
    preview_url: Optional[str] = None
    deploy_url: Optional[str] = None
    reject_message: Optional[str] = None


def find_run_directory(s3_resource, run_id, bucket: str = FORECAST_BUCKET, prefix: str = FORECAST_API_RUN_PATH) -> str | None:
    """Return the S3 directory (``api_run/<timestamp>_run<id>/``) written by a ResilientSIMS run.

    The server fills in the timestamp, so the exact prefix isn't known up front; match on the
    ``_run<id>`` suffix the run template uses.
    """
    suffix = f"_run{run_id}"
    matches = [
        obj.object_name
        for obj in s3_resource.listPath(prefix, bucket=bucket)
        if obj.object_name.rstrip("/").endswith(suffix)
    ]
    if not matches:
        return None
    return sorted(matches)[-1]


def list_run_files(s3_resource, run_dir: str, bucket: str = FORECAST_BUCKET) -> list[dict]:
    """List every object under a run directory with its public URL and size."""
    client = s3_resource.getClient()
    files = []
    for obj in client.list_objects(bucket, prefix=run_dir, recursive=True):
        if obj.is_dir:
            continue
        files.append({
            "path": obj.object_name,
            "url": s3_resource.publicUrl(obj.object_name, bucket=bucket),
            "size_bytes": obj.size,
        })
    return files


def simulation_run_metadata(s3_resource, result: dict, simulator_id, bucket: str,
                            run_dir: str | None, run_files: list[dict],
                            config_id=None, config_s3_url: str | None = None) -> dict:
    """Materialization metadata shared by the ResilientSIMS simulation assets:
    runtime, run/config identifiers, and links to the files written to S3."""
    duration = result.get("duration_seconds")
    return {
        "run_id": str((result.get("run_info") or {}).get("id")),
        "config_id": str(config_id),
        "simulator": f"{simulator_id} ({result.get('simulator_name', '')})",
        "task_status": str((result.get("final_status") or {}).get("task_status")),
        "started_at": str(result.get("started_at")),
        "runtime_seconds": MetadataValue.float(float(duration)) if duration is not None else "unknown",
        "runtime_minutes": MetadataValue.float(round(float(duration) / 60, 2)) if duration is not None else "unknown",
        "s3_bucket": bucket,
        "s3_run_dir": run_dir or "not found",
        "s3_run_url": MetadataValue.url(s3_resource.publicUrl(run_dir, bucket=bucket)) if run_dir else "not found",
        "s3_file_count": len(run_files),
        "s3_files": MetadataValue.md(
            "\n".join(f"- [{f['path']}]({f['url']}) ({f['size_bytes']} bytes)" for f in run_files)
        ) if run_files else "none",
        "config_s3_url": MetadataValue.url(config_s3_url) if config_s3_url else "not stored",
    }


class forecastsS3AssetConfig(Config):
    forecast_run_path: str
    github_rt_url: str

SANDIEGO_TESTING_OUTPUT_PATH = 'pathogens/sandiego/sandiego_epidemiology/output/sandiego_epidemiology_testing_v2'
SANDIEGO_TESTING_API_RUN_PATH = os.environ.get("SANDIEGO_TESTING_API_RUN_PATH", "sandiego_ca/testing/api_run/")
SIMULATOR_DISEASES = ['COVID', 'FLU', 'RSV']
SIMULATOR_COLUMNS = ['disease_year', 'disease_week', 'epiweek_start', 'epiweek_end',
                     'cases', 'weekly_admissions', 'deaths']
# validated epi-schema metric -> simulator column; hospitalizations define the epiweeks
SIMULATOR_METRICS = {'hospitalizations': 'weekly_admissions', 'ed_visits_cases': 'cases', 'deaths': 'deaths'}
SANDIEGO_TESTING_FORECAST_LATEST_PATH = "latest/sandiego_epidemiology_testing_v2/forecast"

TRIGGER_PREVIEW_HOOK=os.environ.get("TRIGGER_PREVIEW_HOOK")

# Email configuration
EMAIL_SMTP_SERVER = os.environ.get("EMAIL_SMTP_SERVER", "smtp.gmail.com")
EMAIL_SMTP_PORT = int(os.environ.get("EMAIL_SMTP_PORT", 587))
EMAIL_FROM = os.environ.get("EMAIL_FROM")
EMAIL_PASSWORD = os.environ.get("EMAIL_PASSWORD")
EMAIL_TO = os.environ.get("EMAIL_TO")
EMAIL_ENABLED = os.environ.get("EMAIL_ENABLED", "false").lower() == "true"


def to_simulator_frame(epi_df: pd.DataFrame) -> pd.DataFrame:
    """Map one disease's validated epi-schema rows to the simulator input columns.

    Dates are snapped to CDC epiweeks. Hospitalizations give weekly_admissions, ed_visits_cases
    gives cases and deaths gives deaths. Weeks without a cases or deaths value are zero-filled.
    ed_visits_cases is visits * percent, so cases are floored to the whole counts the model needs.
    """
    metrics = epi_df[epi_df['metric'].isin(SIMULATOR_METRICS)].copy()
    weeks = metrics['date'].apply(lambda d: Week.fromdate(pd.to_datetime(d).date(), system='cdc'))
    metrics['disease_year'] = weeks.apply(lambda w: w.year)
    metrics['disease_week'] = weeks.apply(lambda w: w.week)
    metrics['epiweek_start'] = weeks.apply(lambda w: w.startdate().strftime('%Y-%m-%d'))
    metrics['epiweek_end'] = weeks.apply(lambda w: w.enddate().strftime('%Y-%m-%d'))
    keys = ['disease_year', 'disease_week', 'epiweek_start', 'epiweek_end']

    # keep the last value if more than one row falls in the same epiweek
    frames = {}
    for metric, column in SIMULATOR_METRICS.items():
        part = metrics[metrics['metric'] == metric].sort_values('date')
        frames[column] = (part.groupby(keys, as_index=False)['count'].last()
                              .rename(columns={'count': column}))

    out = frames['weekly_admissions']
    for column in ['cases', 'deaths']:
        out = out.merge(frames[column], on=keys, how='left')
    out[['cases', 'deaths']] = out[['cases', 'deaths']].fillna(0.0).astype(float)
    out['cases'] = np.floor(out['cases'])
    out['weekly_admissions'] = out['weekly_admissions'].astype(float)
    return out[SIMULATOR_COLUMNS].sort_values(['disease_year', 'disease_week']).reset_index(drop=True)


@asset(
    group_name="health",
    key_prefix="sandiego",
    name="sandiego_epidemiology_testing_forecast",
    freshness_policy=FORECAST_FRESHNESS_POLICY,
    required_resource_keys={"resilientsims", "slack", "s3"},
    ins={
        "sd_testing_v2": AssetIn(key=AssetKey(["sandiego", "sd_testing_v2"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def sandiego_epidemiology_testing_forecast(context, sd_testing_v2: dict):
    sims = context.resources.resilientsims
    s3_resource = context.resources.s3
    logger = get_dagster_logger()
    date_path = sd_testing_v2.get("date_path")
    if date_path is None:
        raise Exception("No date_path found in sd_testing_v2 run. Rerun AssetKey([sandiego, sd_testing_v2])")

    # The simulator needs the epiweek layout, so convert the validated epi-schema files per disease
    base_path = f"{SANDIEGO_TESTING_OUTPUT_PATH}/{date_path}"
    for disease in SIMULATOR_DISEASES:
        epi_csv = f"{base_path}/validated_epi_schema/{disease}_testing.csv"
        epi_df = pd.read_csv(StringIO(s3_resource.getFile(epi_csv).decode('utf-8')))
        sim_df = to_simulator_frame(epi_df)
        store_assets.store_dataframe_to_s3(
            df=sim_df,
            s3_resource=s3_resource,
            path=f"{base_path}/processed_by_disease/",
            dataset_identifier=disease,
            metadata=store_assets.objectMetadata(
                name=f'sandiego_testing_processed_{disease}_{date_path}',
                description=f'San Diego testing v2 {disease} simulator input on {date_path}',
                source_url=epi_csv),
        )
        logger.info(f"Stored simulator input for {disease}: {len(sim_df)} weeks")

    templateLoader = FileSystemLoader(searchpath=["templates", "sim/templates", "src/sim/templates",
                                                  "sim/src/sim/templates", "workflows/sim/src/sim/templates"])
    jinja = Environment(loader=templateLoader, autoescape=select_autoescape())
    template_config = jinja.get_template("sandiego_testing_forecast_config.yaml")
    config_config_str = template_config.render(DATE="variables", LONG_DATE="here", RUNID=date_path, sims=sims,
                                               PUBLIC_BUCKET=os.environ.get("PUBLIC_BUCKET"),
                                               RESILIENTSIMS_BUCKET=os.environ.get("RESILIENTSIMS_BUCKET"))
    config_config_yaml = yaml.safe_load(config_config_str)
    config_info = sims.create_configuration(sims.RESILIENTSIMS_SIMULATOR_ID, config_config_yaml, asset_key=context.asset_key)

    runs_path = f'sims/configs/sandiego_testing_epi2/config_{date_path}.yaml'
    config_s3_url = None
    try:
        store_assets.text_to_s3(config_config_str, runs_path, s3_resource)
        config_s3_url = s3_resource.publicUrl(runs_path)
    except Exception as e:
        logger.error(f"Error storing sandiego testing forecast config to s3: {runs_path} {e}")

    template_run = jinja.get_template("forecast_run.yaml")
    config_run_yaml = yaml.safe_load(template_run.render(s3=s3_resource, sims=sims,
                                                         CONFIG_ID=config_info.get('id')))
    config_run_yaml["output_template"]["key_prefix"] = f"{SANDIEGO_TESTING_API_RUN_PATH}{{timestamp}}_run{{run_id}}"
    result = sims.run_simulator_workflow(
        simulator_pk=sims.RESILIENTSIMS_SIMULATOR_ID,
        asset_key=context.asset_key,
        run_data=config_run_yaml,
        slack_resource=context.resources.slack,
    )
    run_id = (result.get("run_info") or {}).get("id")

    run_dir = None
    run_files: list[dict] = []
    try:
        run_dir = find_run_directory(s3_resource, run_id, prefix=SANDIEGO_TESTING_API_RUN_PATH)
        if run_dir:
            run_files = list_run_files(s3_resource, run_dir)
        else:
            logger.warning(f"No S3 run directory found for run {run_id} under {FORECAST_BUCKET}/{SANDIEGO_TESTING_API_RUN_PATH}")
    except Exception as e:
        logger.warning(f"Could not list S3 outputs for run {run_id}: {e}")

    result["run_dir"] = run_dir
    result["run_files"] = run_files
    metadata = simulation_run_metadata(
        s3_resource, result, sims.RESILIENTSIMS_SIMULATOR_ID, FORECAST_BUCKET,
        run_dir, run_files, config_id=config_info.get("id"), config_s3_url=config_s3_url,
    )
    return Output(result, metadata=metadata)


def latest_forecast_key(object_name: str) -> str:
    """Destination key under the latest path, renaming Influenza to FLU as the original San Diego chain does."""
    return f"{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/{Path(object_name).name.replace('Influenza', 'FLU')}"


def copy_forecast_to_latest(s3_resource, run_dir: str | None, bucket: str = FORECAST_BUCKET) -> list[str]:
    """Copy the ForAirTable portal CSVs of a testing forecast run to the latest path in S3_BUCKET."""
    if not run_dir:
        raise Exception("No run_dir found in sandiego_epidemiology_testing_forecast output. Rerun the forecast asset")
    for_airtable_path = f"{run_dir.rstrip('/')}/ForAirTable/"
    files = [f for f in s3_resource.listPath(for_airtable_path, bucket=bucket)
             if not f.object_name.endswith('/')]
    if not files:
        raise Exception(f"No ForAirTable files found under {bucket}/{for_airtable_path}")
    client = s3_resource.getClient()
    copied = []
    for f in files:
        dest = latest_forecast_key(f.object_name)
        client.copy_object(s3_resource.S3_BUCKET, dest, CopySource(bucket, f.object_name))
        copied.append(dest)
    return copied


@asset(
    group_name="health",
    key_prefix="sandiego",
    name="sandiego_epidemiology_testing_forecast_latest",
    required_resource_keys={"s3"},
    ins={
        "sandiego_epidemiology_testing_forecast": AssetIn(key=AssetKey(["sandiego", "sandiego_epidemiology_testing_forecast"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def sandiego_epidemiology_testing_forecast_latest(context, sandiego_epidemiology_testing_forecast: dict):
    logger = get_dagster_logger()
    run_dir = sandiego_epidemiology_testing_forecast.get("run_dir")
    copied = copy_forecast_to_latest(context.resources.s3, run_dir)
    logger.info(f"Copied {len(copied)} testing forecast files from {run_dir} to {SANDIEGO_TESTING_FORECAST_LATEST_PATH}")
    return {"run_dir": run_dir, "files": copied}


@asset(
    group_name="health",
    key_prefix="sandiego",
    name="sandiego_epidemiology_github_rt",
    required_resource_keys={"s3",  "slack"},
    automation_condition=AutomationCondition.eager()
)
def copy_rt_to_github(context, config: forecastsS3AssetConfig):
    s3_resource = context.resources.s3
    slack_resource = context.resources.slack
    logger = get_dagster_logger()
    run_runpath: str = config.forecast_run_path
    github_url: str = config.github_rt_url

    # Validate GitHub token
    try:
        g = Github(FORECAST_GITHUB_RT_TOKEN)
        user = g.get_user()
        logger.info(f"Authenticated as GitHub user: {user.login}")
    except Exception as e:
        logger.error(f"Error authenticating to GitHub: {e}")
        raise Exception("Cannot authenticate to GitHub") from e

    bucket_name = FORECAST_BUCKET
    commit_message = f"Add files from S3 for {run_runpath}"

    # Find S3 files
    for_airtable_path = f"{run_runpath}ForAirTable/"
    rt_files = s3_resource.listPath(for_airtable_path, bucket=bucket_name)
    csv_files = [f for f in rt_files if f.object_name.endswith('_case_Rt.csv')]
    logger.info(f"Found {len(csv_files)} _case_Rt.csv files")

    if not csv_files:
        logger.warning("No CSV files found to push to GitHub")
        return {"files": [], "message": "No files to push", "github": github_url}

    updated_files = []

    with tempfile.TemporaryDirectory() as tempdir:
        # Configure Git with token for authentication
        # Use token in clone URL for authentication
        if github_url.startswith('https://github.com/'):
            # Insert token into URL for authentication
            auth_url = github_url.replace('https://github.com/', f'https://{FORECAST_GITHUB_RT_TOKEN}@github.com/')
        else:
            raise Exception(f"Unsupported GitHub URL format: {github_url}")

        # Clone repository with authentication
        try:
            repo = Repo.clone_from(auth_url, tempdir)
            logger.info(f"Successfully cloned repository to {tempdir}")
        except Exception as e:
            logger.error(f"Error cloning repository: {e}")
            raise Exception(f"Failed to clone repository: {github_url}") from e

        # Ensure target directory exists
        target_dir = os.path.join(tempdir, FORECAST_GITHUB_RT_PATH)
        os.makedirs(target_dir, exist_ok=True)

        # Download and add files
        for rt in csv_files:
            object_name = Path(rt.object_name).name
            local_file_path = os.path.join(target_dir, object_name)

            try:
                s3_resource.downloadFile(bucket=FORECAST_BUCKET, path=rt.object_name, filename=local_file_path)
                repo.index.add([local_file_path])
                updated_files.append(rt.object_name)
                logger.info(f"Added file to git: {local_file_path}")
            except Exception as e:
                logger.error(f"Error downloading/adding file {rt.object_name}: {e}")
                continue

        if not updated_files:
            logger.warning("No files were successfully added to repository")
            return {"files": [], "message": "No files were added", "github": github_url}

        # Check if there are changes to commit
        if repo.index.diff("HEAD") or repo.untracked_files:
            try:
                repo.index.commit(commit_message)
                logger.info(f"Committed changes: {commit_message}")

                # Push to GitHub
                origin = repo.remote(name="origin")
                origin.push()
                logger.info("Successfully pushed changes to GitHub")

            except Exception as e:
                logger.error(f"Error committing/pushing to GitHub: {e}")
                raise Exception("Failed to push changes to GitHub") from e
        else:
            logger.info("No changes to commit")

    return {
        "files": updated_files,
        "message": commit_message,
        "github": github_url
    }


def send_email(subject: str, body: str, html_body: str | None = None, to: str | None = None) -> bool:
    """Send an email notification via SMTP. ``to`` is a comma separated list that overrides EMAIL_TO."""
    logger = get_dagster_logger()
    to_addresses = to or EMAIL_TO
    if not EMAIL_ENABLED or not EMAIL_FROM or not to_addresses:
        logger.info("Email not configured or disabled, skipping email notification")
        return False
    if not EMAIL_PASSWORD:
        logger.error("EMAIL_PASSWORD not configured")
        return False
    try:
        msg = MIMEMultipart('alternative')
        msg['From'] = EMAIL_FROM
        msg['Subject'] = subject
        recipients = [addr.strip() for addr in to_addresses.split(',')]
        msg['To'] = ', '.join(recipients)
        msg.attach(MIMEText(body, 'plain'))
        if html_body:
            msg.attach(MIMEText(html_body, 'html'))
        with smtplib.SMTP(EMAIL_SMTP_SERVER, EMAIL_SMTP_PORT) as server:
            server.starttls()
            server.login(EMAIL_FROM, EMAIL_PASSWORD)
            server.send_message(msg, to_addrs=recipients)
        logger.info(f"Email sent to {', '.join(recipients)}")
        return True
    except Exception as e:
        logger.error(f"Error sending email: {e}")
        return False


def trigger_deploy(config: DeployConfig) -> bool:
    """
    Trigger a Netlify deployment workflow using the provided configuration.

    Args:
        config: DeployConfig model containing deployment configuration

    Returns:
        bool: True if deployment was triggered successfully, False otherwise
    """
    logger = get_dagster_logger()
    logger.debug(f"Triggering Netlify Deploy Workflow for {config.asset_name}")

    # for local development issues, do not set a FORECAST_NETLIFY_PREVIEW_HOOK and slack workflow will not run.
    if config.preview_hook is None:
        logger.debug(f"No PREVIEW hook configured - skipping Netlify Deploy Workflow")
        return False

    response = requests.post(f"{config.preview_hook}?trigger_title=triggered+by+Dagster")
    if response.status_code == 200:
        logger.info(f'Netlify Preview Hook called successfully')
        logger.info(f'calling slack workflow: {TRIGGER_PREVIEW_HOOK}')

        if TRIGGER_PREVIEW_HOOK is not None:
            # Convert Pydantic model to dict for JSON payload
            data = config.model_dump()

            response = requests.post(
                f"{TRIGGER_PREVIEW_HOOK}?trigger_title=triggered+by+Dagster",
                json=data
            )
            if response.status_code == 200:
                logger.info(f'Slack workflow triggered successfully {TRIGGER_PREVIEW_HOOK}')
            else:
                logger.error(f'Failed to trigger Slack workflow {TRIGGER_PREVIEW_HOOK}')
        else:
            logger.error(f'trigger not configured no TRIGGER_PREVIEW_HOOK environment variable')

        return True

    logger.error(f'Failed to call Netlify Preview Hook')
    return False


@asset(
    group_name="health",
    key_prefix="sandiego",
    name="resilientllm_sd",
    required_resource_keys={"resilientllm", "slack", "airtable", "s3"},
    ins={
        "resilientllm_sd_disease": AssetIn(key=AssetKey([f"sandiego", "resilientllm_sd_disease"])),
    },
automation_condition=AutomationCondition.eager()
)
def resilientllm_asset(context, resilientllm_sd_disease: str):
    """
    Calls the ResilientLLM API Forecast Update.
    """
    try:
        slack_resource = context.resources.slack
        llm = context.resources.resilientllm
        name = 'sandiego_epidemiology_sd_llm_generate_content'
        description = '''
                  San Diego Epidemiology Content Generated from ResilientLLM
                  '''
        metadata = store_assets.objectMetadata(name=name, description=description)
        s3_resource = context.resources.s3

        airtable_resource = context.resources.airtable
        #llm_response =  llm.execute(llm.webhook_uuid)
        llm_response_all = json.loads(resilientllm_sd_disease)
        llm_response = llm_response_all['en']
        shortsummry=  llm_response['summary-short'].replace('```', '')
        summary = llm_response['summary'].replace('```', '')
        update = llm_response['updates'].replace('```', '')
        try:
            # the update is now a long volume. just use the summary
            #update_update_table(airtable_resource, summary, update,shortsummry)
            update_update_table(airtable_resource, summary, summary, shortsummry)
            update_portal_record(airtable_resource, summary)
        except Exception as e:
            dagster.get_dagster_logger().error(f"Error in resilientllm_asset: {e}")
            raise e
        date_path = datetime.today().strftime('%Y%m%d')
        s3_updates_key = f"{s3_output_path}output/llm/{date_path}/updates.md"
        s3_summary_key = f"{s3_output_path}output/llm/{date_path}/summary.md"
        s3_short_key = f"{s3_output_path}output/llm/{date_path}/summary-short.md"
        store_assets.text_to_s3(update, s3_updates_key, s3_resource
                               , contenttype='text/markdown',
                               metadata=metadata
                               )
        store_assets.text_to_s3(summary, s3_summary_key, s3_resource
                               , contenttype='text/markdown',
                               metadata=metadata
                               )
        store_assets.text_to_s3(shortsummry, s3_short_key, s3_resource
                               , contenttype='text/markdown',
                               metadata=metadata
                               )



        try:

            # update is now long. Do not slack it
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                         markdown_text=f"# LLM summary-short for San Diego : \n {shortsummry}")
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                         markdown_text=f"# LLM summary for San Diego : \n {summary}")
        except:
            pass

        # Create deployment configuration and trigger deploy

        deploy_config = DeployConfig(
            asset_name=f"sd_epidemiology_forecast original {date_path}",
            #metadata=metadata,
            preview_hook=FORECAST_NETLIFY_PREVIEW_HOOK,
            deploy_hook=FORECAST_NETLIFY_PRODUCTION_HOOK,
            preview_url=FORECAST_NETLIFY_PREVIEW_URL,
            deploy_url=FORECAST_NETLIFY_PRODUCTION_URL,
            reject_message=FORECAST_NETLIFY_REJECT_MESSAGE
         )

        trigger_deploy(deploy_config)

        return summary, update
    except Exception as e:
        try:
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                         markdown_text=f"Error in update_resilientllm_asset: {e}")
        except:
            pass
        dagster.get_dagster_logger().error(f"Error in update_resilientllm_asset: {e}")
        raise e
LLM_REQUEST_ASSET_KEY = AssetKey(["sandiego", "resilientllm_sd_disease_request"])
LLM_DISEASE_ASSET_KEY = AssetKey(["sandiego", "resilientllm_sd_disease"])

DISEASES_CONFIG = { "COVID": [
    { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/COVID_case_reports.csv", "description": "reported cases" },
     { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/COVID_hosp_reports.csv", "description": "hospitalizations" },
     { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/COVID_hosp_Rt.csv", "description": "Rt for hospitalizations" }
     ], "Influenza": [
      { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/FLU_case_reports.csv", "description": "reported cases" },
       { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/FLU_hosp_reports.csv", "description": "hospitalizations" },
        { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/FLU_hosp_Rt.csv", "description": "Rt for hospitalizations" }
        ], "RSV": [
        { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/RSV_case_reports.csv", "description": "reported cases" },
         { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/RSV_hosp_reports.csv", "description": "hospitalizations" },
          { "url": f"https://oss.resilientservice.mooo.com/resilentpublic/{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/RSV_hosp_Rt.csv", "description": "Rt for hospitalizations" }
          ] }


@asset(
    group_name="health",
    key_prefix="sandiego",
    name="resilientllm_sd_disease_request",
    required_resource_keys={"resilientllm", "slack", "s3"},
    deps=[AssetKey(["sandiego", "sandiego_epidemiology_testing_forecast_latest"])],
    automation_condition=AutomationCondition.eager(),
)
def resilientllm_by_disease_request(context) -> Output[dict]:
    """
    Submit the by-disease forecast summary request to ResilientLLM.

    The webhook now runs asynchronously: this asset starts the run, emails that the
    forecast simulation completed and the summary was requested, and records the run
    id. ``resilientllm_status_sensor`` polls the run and, once it is done, launches
    ``resilientllm_sd_disease`` to parse and store the result.
    """
    slack_resource = context.resources.slack
    llm = context.resources.resilientllm
    name = 'sandiego_epidemiology_sd_llm_generate_content_by_disease'
    description = '''
                      San Diego Epidemiology Content Generated from ResilientLLM by_disease
                      '''
    metadata = store_assets.objectMetadata(name=name, description=description)
    s3_resource = context.resources.s3
    logger = get_dagster_logger()
    report_id = llm.webhook_uuid
    try:
        handle = llm.submit(report_id, DISEASES_CONFIG)
    except Exception as e:
        try:
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                         text=f"Error submitting ResilientLLM by-disease request: {e}")
        except Exception:
            pass
        logger.error(f"Error submitting ResilientLLM by-disease request: {e}")
        raise e

    submitted_at = datetime.now().astimezone()
    date_path = submitted_at.strftime('%Y%m%d')
    request_record = {
        "id": handle.id,
        "report_id": report_id,
        "status": handle.status,
        "submitted_at": submitted_at.isoformat(),
        "diseases": list(DISEASES_CONFIG.keys()),
    }
    metadata = store_assets.objectMetadata(
        name='sandiego_epidemiology_sd_llm_request_by_disease',
        description='ResilientLLM by_disease run handle for San Diego epidemiology',
    )
    store_assets.text_to_s3(json.dumps(request_record, indent=2),
                            f"{s3_output_path}output/llm/{date_path}/llm_request.json",
                            s3_resource, contenttype='application/json', metadata=metadata)

    try:
        email_subject = f"San Diego forecast simulation completed — LLM summary requested — {date_path}"
        email_body = (f"The San Diego epidemiology forecast simulation completed on {date_path} and the "
                      f"ResilientLLM summary has been requested (run id {handle.id}).\n\n"
                      f"Diseases: {', '.join(DISEASES_CONFIG.keys())}\n\n"
                      "The summary will be published automatically once the LLM run finishes.\n\n"
                      "This is an automated notification from the Resilient Workflows system.")
        email_html = f"""<!DOCTYPE html>
<html>
<body>
    <p>The San Diego epidemiology forecast simulation completed on {date_path} and the ResilientLLM summary has been requested (run id <code>{handle.id}</code>).</p>
    <p><strong>Diseases:</strong> {', '.join(DISEASES_CONFIG.keys())}</p>
    <p><a href="{FORECAST_NETLIFY_PRODUCTION_2_URL}" target="_blank">View the forecast</a></p>
    <p>The summary will be published automatically once the LLM run finishes.</p>
    <hr>
    <small>This is an automated notification from the Resilient Workflows system.</small>
</body>
</html>"""
        send_email(email_subject, email_body, email_html)
    except Exception as e:
        logger.error(f"Email notification failed: {e}")

    return Output(request_record, metadata={"llm_run_id": handle.id,
                                            "llm_report_id": report_id,
                                            "llm_status": handle.status,
                                            "submitted_at": request_record["submitted_at"]})


class LLMRunConfig(Config):
    """Identifies the finished ResilientLLM run to parse; set by ``resilientllm_status_sensor``.

    ``report_id`` is the webhook UUID the run was submitted to. Empty means the
    resource's configured ``webhook_uuid``.
    """
    run_id: str
    report_id: str = ""


resilientllm_sd_disease_job = define_asset_job(
    name="resilientllm_sd_disease_job",
    selection=[LLM_DISEASE_ASSET_KEY],
)


@asset(
    group_name="health",
    key_prefix="sandiego",
    name="shield_ili_publication_shadow",
    required_resource_keys={"s3"},
    ins={"sandiego_epidemiology_testing_forecast": AssetIn(key=AssetKey(["sandiego", "sandiego_epidemiology_testing_forecast"]))},
)
def shield_ili_publication_shadow(context, sandiego_epidemiology_testing_forecast: dict):
    """Manual pilot: do not enable automation until producer/County review."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from sim.utils.ili_publication import publish_shadow
    result = sandiego_epidemiology_testing_forecast
    return publish_shadow(context.resources.s3, FORECAST_BUCKET, result.get("run_dir"),
                          (result.get("run_info") or {}).get("id"),
                          datetime.now(ZoneInfo("America/Los_Angeles")).date())


@asset(
    group_name="health",
    key_prefix="sandiego",
    name="resilientllm_sd_disease",
    required_resource_keys={"resilientllm", "slack",  "s3"},
    deps=[LLM_REQUEST_ASSET_KEY],
)
def resilientllm_by_disease_asset(context, config: LLMRunConfig):
    """
    Fetch a finished ResilientLLM by-disease run and store its ``data`` element.

    Launched by ``resilientllm_status_sensor`` via ``resilientllm_sd_disease_job`` once
    the run reports ``done``. The stored JSON is the ``data`` element, which is what
    ``resilientllm_asset`` downstream parses.
    """
    diseases_config = DISEASES_CONFIG
    try:
        slack_resource = context.resources.slack
        llm = context.resources.resilientllm
        name = 'sandiego_epidemiology_sd_llm_generate_content_by_disease'
        description = '''
                  San Diego Epidemiology Content Generated from ResilientLLM by_disease
                  '''
        metadata = store_assets.objectMetadata(name=name, description=description)
        s3_resource = context.resources.s3

        report_id = config.report_id or llm.webhook_uuid
        handle = llm.get_status(report_id, config.run_id)
        if not handle.is_done:
            raise Exception(f"ResilientLLM run {config.run_id} is not done (status={handle.status})")
        if not handle.data:
            raise Exception(f"ResilientLLM run {config.run_id} is done but returned no data")
        llm_response = handle.data

        llm_response_json=json.dumps(llm_response, indent=2)
        date_path = datetime.today().strftime('%Y%m%d')
        s3_json_key = f"{s3_output_path}output/llm/{date_path}/forecast_summary.json"
        s3_json_latest_key = f"{s3_latest_path}forecast_summary.json"
        store_assets.text_to_s3(llm_response_json, s3_json_key, s3_resource
                                , contenttype='application/json',
                                metadata=metadata
                                )
        store_assets.text_to_s3(llm_response_json, s3_json_latest_key, s3_resource
                                , contenttype='application/json',
                                metadata=metadata
                                )
        languages = llm_response.keys()
        get_dagster_logger().debug('languages in response: {}'.format(languages))
        # Post aggregate Slack notification (keep for backward compatibility)
        # disabled for now. grab a sample at one point...
        # try:
        #     slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
        #                                                  markdown_text=f"# LLM Update for San Diego : \n {update}")
        #     slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
        #                                                  markdown_text=f"# LLM summary for San Diego : \n {summary}")
        # except:
        #     pass

        # Create deployment configuration and trigger deploy
        deploy_config = DeployConfig(
            asset_name=f"resilientllm_sd_disease new layout {date_path}",
            #metadata=metadata,
            preview_hook=FORECAST_NETLIFY_PREVIEW_2_HOOK,
            deploy_hook=FORECAST_NETLIFY_PRODUCTION_2_HOOK,
            preview_url=FORECAST_NETLIFY_PREVIEW_2_URL,
            deploy_url=FORECAST_NETLIFY_PRODUCTION_2_URL,
            reject_message=FORECAST_NETLIFY_REJECT_2_MESSAGE
         )
        try:
            trigger_deploy(deploy_config)
        except Exception as e:
            get_dagster_logger().error(f"Slack Workflow trigger Failed: {e}")
            try:
                slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                             markdown_text=f"Processing ok, but Slack Workflow trigger Failed in update_resilientllm_asset: {e}")
            except:
                pass

        asset_metadata={'date':date_path, 'diseases': list(diseases_config.keys()), 'llm_run_id': config.run_id}
        return Output(llm_response_json, metadata=asset_metadata)
    except Exception as e:
        try:
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                         markdown_text=f"Error in update_resilientllm_asset: {e}")
        except:
            pass
        dagster.get_dagster_logger().error(f"Error in update_resilientllm_asset: {e}")
        raise e


def update_portal_record(airtable_resource, summary ):
    try:
        recordId = FORECAST_AIRTABLE_WIDGETS_RECORDID
        tableId = FORECAST_AIRTABLE_WIDGETS_TABLE_ID
        widgets_table = airtable_resource.getTable(tableId)
        data = {
            'Text': summary
        }
        updated_record = widgets_table.update(recordId, data)
        dagster.get_dagster_logger().info(f"llm summary: {summary}")
        dagster.get_dagster_logger().info(f"llm summary record updated: {str(updated_record)}")
    except Exception as e:
        dagster.get_dagster_logger().error(f"Error in update_resilientllm_asset: {e}")
        raise e

def update_update_table(airtable_resource, summary, update,short_summary):
    try:
        RsvPortalRecordId = FORECAST_AIRTABLE_RSV_PORTAL_RECORDID
        RsvPortalRecordName = FORECAST_AIRTABLE_RSV_PORTAL_RECORDNAME
        update_table = airtable_resource.getTable(FORECAST_AIRTABLE_RSV_UPDATES_TABLE_ID)
        date = datetime.today().strftime('%Y-%m-%d')
        #  formula = "AND(FIND('rec4NITTQNAONirhd', ARRAYJOIN({Portal})) > 0, IS_SAME({Date}, '2025-10-08', 'day'))"
        # formula = "AND(SEARCH('"+ RsvPortalRecordId + "', ARRAYJOIN({Portal} )) , IS_SAME({Date}, '"+ date +"', 'day'))"
        # formula = " IS_SAME({Date}, '"+ date +"', 'day')"
        # formula = "FIND('" + "rec4NITTQNAONirhd" + "', ARRAYJOIN({Portal} )) >0"
        # formula = "FIND('" + RsvPortalRecordName+ "', {Portal slug} )"
        formula = "AND(FIND('" + RsvPortalRecordName + "', {Portal slug} ) >0 , IS_SAME({Date}, '" + date + "', 'day'))"
        existing_record = update_table.first(formula=formula)
        if existing_record is not None:
            # existing_record["fields"]['Status']=content
            fields = {"Update": update}
            update_table.update(existing_record['id'], fields)
        else:
            data = {
                "Portal": [RsvPortalRecordId],
                "Update": update,
                "Summary": summary,
                "Status": "Published",
                "Date": date,
                # "Portal slug":"CoSD-ILI-Report"
            }
            record = update_table.create(data)
        # attempt to upsert if this gets run more than once a day
    # records = [{ "fields":data}]
    # key_fields=['Date', 'Portal']
    # key_fields = ['Date', 'Portal slug']
    # record = update_table.batch_upsert(records, key_fields)

    except Exception as e:
        dagster.get_dagster_logger().error(f"Error in update_resilientllm_asset: {e}")
        raise e
    return True
