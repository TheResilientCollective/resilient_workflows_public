import os
from io import StringIO
from pathlib import Path

import pandas as pd
import yaml
from dagster import (
    AssetIn,
    AssetKey,
    AutomationCondition,
    Config,
    Output,
    RunConfig,
    RunRequest,
    SensorEvaluationContext,
    SkipReason,
    asset,
    define_asset_job,
    get_dagster_logger,
    sensor,
)
from epiweeks import Week
from jinja2 import Environment, FileSystemLoader, select_autoescape
from minio.commonconfig import CopySource

from resilient_core.utils import store_assets

from .sandiego_epidemiology_testing_forecasts import (
    FORECAST_BUCKET,
    find_run_directory,
    list_run_files,
    send_email,
    simulation_run_metadata,
)

ORANGE_NY_OUTPUT_PATH = 'pathogens/orange_ny/ili/output'
ORANGE_NY_API_RUN_PATH = os.environ.get("ORANGE_NY_API_RUN_PATH", "orange_ny/api_run/")
ORANGE_NY_FORECAST_LATEST_PATH = "latest/epi/orange_ny/forecast"
ORANGE_NY_EMAIL_TO = os.environ.get("ORANGE_NY_EMAIL_TO")
SIMULATOR_DISEASES = ['COVID', 'FLU', 'RSV', 'ILI']
SIMULATOR_METRICS = {'hospitalizations': 'weekly_admissions', 'ed_visits_cases': 'cases'}
SIMULATOR_COLUMNS = ['disease_year', 'disease_week', 'epiweek_start', 'epiweek_end',
                     'cases', 'weekly_admissions', 'deaths']


def to_simulator_frame(epi_df: pd.DataFrame) -> pd.DataFrame:
    """Map one disease's validated epi-schema metrics to the simulator input columns.

    Dates are snapped to CDC epiweeks. Metrics a disease does not publish (e.g. ILI has no
    hospitalizations, COVID/FLU/RSV have no ed_visits_cases) are zero-filled, as are deaths.
    """
    metrics = epi_df[epi_df['metric'].isin(SIMULATOR_METRICS)].copy()
    weeks = metrics['date'].apply(lambda d: Week.fromdate(pd.to_datetime(d).date(), system='cdc'))
    metrics['disease_year'] = weeks.apply(lambda w: w.year)
    metrics['disease_week'] = weeks.apply(lambda w: w.week)
    metrics['epiweek_start'] = weeks.apply(lambda w: w.startdate().strftime('%Y-%m-%d'))
    metrics['epiweek_end'] = weeks.apply(lambda w: w.enddate().strftime('%Y-%m-%d'))
    metrics['simulator_column'] = metrics['metric'].map(SIMULATOR_METRICS)
    metrics['value'] = metrics['count'].astype(float)
    # keep the last value if more than one row falls in the same epiweek and metric
    wide = (metrics.sort_values('date')
                   .groupby(['disease_year', 'disease_week', 'epiweek_start', 'epiweek_end', 'simulator_column'])['value']
                   .last()
                   .unstack('simulator_column')
                   .reindex(columns=list(SIMULATOR_METRICS.values()))
                   .fillna(0.0)
                   .reset_index())
    wide['deaths'] = 0.0
    return wide[SIMULATOR_COLUMNS].sort_values(['disease_year', 'disease_week']).reset_index(drop=True)


@asset(
    group_name="health",
    key_prefix="orange_ny",
    name="orange_ny_ili_forecast",
    required_resource_keys={"resilientsims", "slack", "s3"},
    ins={
        "orange_ny_ili": AssetIn(key=AssetKey(["orange_ny", "orange_ny_ili"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def orange_ny_ili_forecast(context, orange_ny_ili: dict):
    sims = context.resources.resilientsims
    s3_resource = context.resources.s3
    logger = get_dagster_logger()
    date_path = orange_ny_ili["date_path"]
    if date_path is None:
        raise Exception("No date_path found in orange_ny_ili run. Rerun AssetKey([orange_ny, orange_ny_ili])")

    # The simulator needs the epiweek layout, so convert the validated epi-schema files per disease
    base_path = f"{ORANGE_NY_OUTPUT_PATH}/{date_path}"
    for disease in SIMULATOR_DISEASES:
        epi_csv = f"{base_path}/validated_epi_schema/{disease}_ili.csv"
        epi_df = pd.read_csv(StringIO(s3_resource.getFile(epi_csv).decode('utf-8')))
        sim_df = to_simulator_frame(epi_df)
        store_assets.store_dataframe_to_s3(
            df=sim_df,
            s3_resource=s3_resource,
            path=f"{base_path}/processed_by_disease/",
            dataset_identifier=disease,
            metadata=store_assets.objectMetadata(
                name=f'orange_ny_ili_processed_{disease}_{date_path}',
                description=f'Orange County NY {disease} simulator input on {date_path}',
                source_url=epi_csv),
        )
        logger.info(f"Stored simulator input for {disease}: {len(sim_df)} weeks")

    templateLoader = FileSystemLoader(searchpath=["templates", "sim/templates", "src/sim/templates",
                                                  "sim/src/sim/templates", "workflows/sim/src/sim/templates"])
    jinja = Environment(loader=templateLoader, autoescape=select_autoescape())
    template_config = jinja.get_template("orange_ny_forecast_config.yaml")
    config_config_str = template_config.render(DATE="variables", LONG_DATE="here", RUNID=date_path, sims=sims,
                                               PUBLIC_BUCKET=os.environ.get("PUBLIC_BUCKET"),
                                               RESILIENTSIMS_BUCKET=os.environ.get("RESILIENTSIMS_BUCKET"))
    config_config_yaml = yaml.safe_load(config_config_str)
    config_info = sims.create_configuration(sims.RESILIENTSIMS_SIMULATOR_ID, config_config_yaml, asset_key=context.asset_key)

    runs_path = f'sims/configs/orange_ny_epi2/config_{date_path}.yaml'
    config_s3_url = None
    try:
        store_assets.text_to_s3(config_config_str, runs_path, s3_resource)
        config_s3_url = s3_resource.publicUrl(runs_path)
    except Exception as e:
        logger.error(f"Error storing orange_ny forecast config to s3: {runs_path} {e}")

    template_run = jinja.get_template("forecast_run.yaml")
    config_run_yaml = yaml.safe_load(template_run.render(s3=s3_resource, sims=sims,
                                                         CONFIG_ID=config_info.get('id')))
    config_run_yaml["output_template"]["key_prefix"] = f"{ORANGE_NY_API_RUN_PATH}{{timestamp}}_run{{run_id}}"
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
        run_dir = find_run_directory(s3_resource, run_id, prefix=ORANGE_NY_API_RUN_PATH)
        if run_dir:
            run_files = list_run_files(s3_resource, run_dir)
        else:
            logger.warning(f"No S3 run directory found for run {run_id} under {FORECAST_BUCKET}/{ORANGE_NY_API_RUN_PATH}")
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
    """Destination key under the latest path, renaming Influenza to FLU as the San Diego chain does."""
    return f"{ORANGE_NY_FORECAST_LATEST_PATH}/{Path(object_name).name.replace('Influenza', 'FLU')}"


def copy_forecast_to_latest(s3_resource, run_dir: str | None, bucket: str = FORECAST_BUCKET) -> list[str]:
    """Copy the ForAirTable portal CSVs of an Orange County forecast run to the latest path."""
    if not run_dir:
        raise Exception("No run_dir found in orange_ny_ili_forecast output. Rerun the forecast asset")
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


def email_forecast_available(s3_resource, run_dir: str, copied: list[str]) -> bool:
    """Email the Orange County recipients links to the latest forecast files. Skipped while ORANGE_NY_EMAIL_TO is unset."""
    logger = get_dagster_logger()
    if not ORANGE_NY_EMAIL_TO:
        logger.info("ORANGE_NY_EMAIL_TO not set, skipping orange_ny forecast email")
        return False
    links = [(Path(key).name, s3_resource.publicUrl(key)) for key in copied]
    subject = "Orange County NY forecast available"
    intro = f"The Orange County NY forecast from {run_dir} is available in the latest folder:"
    body = "\n".join([intro, ""] + [f"{name}: {url}" for name, url in links])
    items = "".join(f'<li><a href="{url}">{name}</a></li>' for name, url in links)
    html_body = f"<p>{intro}</p><ul>{items}</ul>"
    return send_email(subject, body, html_body, to=ORANGE_NY_EMAIL_TO)


class OrangeNyForecastLatestConfig(Config):
    forecast_run_path: str


@asset(
    group_name="health",
    key_prefix="orange_ny",
    name="orange_ny_ili_forecast_latest",
    required_resource_keys={"s3"},
    # deps declares lineage without requiring the value to be passed in;
    # the actual trigger comes from orange_ny_forecast_sensor.
    deps=[AssetKey(["orange_ny", "orange_ny_ili_forecast"])],
)
def orange_ny_ili_forecast_latest(context, config: OrangeNyForecastLatestConfig):
    logger = get_dagster_logger()
    s3_resource = context.resources.s3
    run_dir = config.forecast_run_path
    copied = copy_forecast_to_latest(s3_resource, run_dir)
    logger.info(f"Copied {len(copied)} orange_ny forecast files from {run_dir} to {ORANGE_NY_FORECAST_LATEST_PATH}")
    try:
        email_forecast_available(s3_resource, run_dir, copied)
    except Exception as e:
        logger.error(f"Could not send orange_ny forecast email: {e}")
    return {"run_dir": run_dir, "files": copied}


orange_ny_forecast_latest_job = define_asset_job(
    name="orange_ny_forecast_latest_job",
    selection=[AssetKey(["orange_ny", "orange_ny_ili_forecast_latest"])],
)


@sensor(
    job=orange_ny_forecast_latest_job,
    name="orange_ny_forecast_sensor",
    minimum_interval_seconds=600,
    required_resource_keys={"s3"},
)
def orange_ny_forecast_sensor(context: SensorEvaluationContext):
    """Watch the Orange County ResilientSIMS run directories and copy each new complete run to latest."""
    s3_resource = context.resources.s3
    run_objects = list(s3_resource.listPath(ORANGE_NY_API_RUN_PATH, bucket=FORECAST_BUCKET))
    if not run_objects:
        yield SkipReason("No orange_ny run directories found")
        return
    run_path = sorted(run_objects, key=lambda x: x.object_name)[-1].object_name
    if run_path == (context.cursor or ""):
        yield SkipReason(f"Run {run_path} already processed")
        return
    ready = [f for f in s3_resource.listPath(f"{run_path.rstrip('/')}/ForAirTable/", bucket=FORECAST_BUCKET)
             if not f.object_name.endswith('/')]
    if not ready:
        yield SkipReason(f"Run {run_path} has no ForAirTable files yet")
        return
    context.update_cursor(run_path)
    yield RunRequest(
        run_key=f"orange_ny_forecast_latest_{Path(run_path.rstrip('/')).name}",
        tags={"forecast_run_path": run_path},
        run_config=RunConfig(
            ops={
                "orange_ny__orange_ny_ili_forecast_latest": {
                    "config": {"forecast_run_path": run_path}
                }
            }
        ),
    )
