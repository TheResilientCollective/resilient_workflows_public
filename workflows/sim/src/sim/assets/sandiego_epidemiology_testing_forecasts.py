import os
from io import StringIO
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from minio.commonconfig import CopySource
from dagster import AssetIn, AssetKey, AutomationCondition, Output, asset, get_dagster_logger
from epiweeks import Week
from jinja2 import Environment, FileSystemLoader, select_autoescape

from resilient_core.utils import store_assets

from .sandiego_epidemiology_forecasts import (
    FORECAST_BUCKET,
    find_run_directory,
    list_run_files,
    simulation_run_metadata,
)

SANDIEGO_TESTING_OUTPUT_PATH = 'pathogens/sandiego/sandiego_epidemiology/output/sandiego_epidemiology_testing_v2'
SANDIEGO_TESTING_API_RUN_PATH = os.environ.get("SANDIEGO_TESTING_API_RUN_PATH", "sandiego_ca/testing/api_run/")
SIMULATOR_DISEASES = ['COVID', 'FLU', 'RSV']
SIMULATOR_COLUMNS = ['disease_year', 'disease_week', 'epiweek_start', 'epiweek_end',
                     'cases', 'weekly_admissions', 'deaths']
# validated epi-schema metric -> simulator column; hospitalizations define the epiweeks
SIMULATOR_METRICS = {'hospitalizations': 'weekly_admissions', 'ed_visits_cases': 'cases', 'deaths': 'deaths'}
SANDIEGO_TESTING_FORECAST_LATEST_PATH = "latest/sandiego_epidemiology_testing_v2/forecast"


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
