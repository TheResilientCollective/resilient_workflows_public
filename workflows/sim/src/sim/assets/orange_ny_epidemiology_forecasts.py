import os
from io import StringIO

import pandas as pd
import yaml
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

ORANGE_NY_OUTPUT_PATH = 'pathogens/orange_ny/ili/output'
ORANGE_NY_API_RUN_PATH = os.environ.get("ORANGE_NY_API_RUN_PATH", "orange_ny/api_run/")
SIMULATOR_DISEASES = ['COVID', 'FLU', 'RSV']
SIMULATOR_COLUMNS = ['disease_year', 'disease_week', 'epiweek_start', 'epiweek_end',
                     'cases', 'weekly_admissions', 'deaths']


def to_simulator_frame(epi_df: pd.DataFrame) -> pd.DataFrame:
    """Map one disease's validated epi-schema hospitalizations to the simulator input columns.

    Dates are snapped to CDC epiweeks. Orange County does not publish case or death counts,
    so those columns are zero-filled as in the San Diego inputs.
    """
    hosp = epi_df[epi_df['metric'] == 'hospitalizations'].copy()
    weeks = hosp['date'].apply(lambda d: Week.fromdate(pd.to_datetime(d).date(), system='cdc'))
    hosp['disease_year'] = weeks.apply(lambda w: w.year)
    hosp['disease_week'] = weeks.apply(lambda w: w.week)
    hosp['epiweek_start'] = weeks.apply(lambda w: w.startdate().strftime('%Y-%m-%d'))
    hosp['epiweek_end'] = weeks.apply(lambda w: w.enddate().strftime('%Y-%m-%d'))
    hosp['weekly_admissions'] = hosp['count'].astype(float)
    # keep the last value if more than one row falls in the same epiweek
    out = (hosp.sort_values('date')
               .groupby(['disease_year', 'disease_week', 'epiweek_start', 'epiweek_end'], as_index=False)
               .agg(weekly_admissions=('weekly_admissions', 'last')))
    out['cases'] = 0.0
    out['deaths'] = 0.0
    return out[SIMULATOR_COLUMNS].sort_values(['disease_year', 'disease_week']).reset_index(drop=True)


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
    config_info = sims.create_configuration(sims.RESILIENTSIMS_SIMULATOR_ID, config_config_yaml)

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
