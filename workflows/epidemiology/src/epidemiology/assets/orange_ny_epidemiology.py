import hashlib
import json
import os
from typing import Any, Dict

import pandas as pd
import requests
from dagster import (
    asset, get_dagster_logger, define_asset_job, AssetKey, sensor, RunRequest,
    SensorEvaluationContext, AssetIn, AutomationCondition,
)

from resilient_core.utils import store_assets
from resilient_core.utils.resilient_epi_schemas import ResilientEpiProcessor, EpidemiologyValidationError
from resilient_core.utils.store_assets import store_dataframe_to_s3

from .sandiego_epidemiology_testing import dates3Path

s3_output_path = 'pathogens/orange_ny/ili/'
SLACK_CHANNEL = os.environ.get("SLACK_CHANNEL_UPDATES", "#test")

# Orange County (NY) DOH Respiratory Illness Dashboard, the page loads a single json file
DASHBOARD_URL = "https://ocdoh-epidemiology.github.io/Respiratory-Dashboard/"
SOURCE_URL = f"{DASHBOARD_URL}data/weekly.json"
REQUEST_TIMEOUT = 60

# weekly.json key suffix -> disease name (same names as the San Diego outputs)
DISEASE_NAMES = {'covid': 'COVID', 'flu': 'FLU', 'rsv': 'RSV'}
# edAcuteRespiratory is a count of all acute respiratory ED visits, not split by disease
ACUTE_RESPIRATORY = 'ILI'


def to_epi_frame(data: Dict[str, Any]) -> pd.DataFrame:
    """Map weekly.json to StatisticalExtensionSchema rows.

    weeks[].edCovid/edFlu/edRsv  -> metric 'ed_visits': rate = percent of all ED visits / 100 (fraction, as in San Diego)
    weeks[].edAcuteRespiratory   -> metric 'ed_visits_cases', disease 'ILI': count = acute respiratory ED visits
    hospitalizations.past[]      -> metric 'hospitalizations': count, date = weekEnding
    hospitalizations.current[]   -> metric 'hospitalizations': count, date = Saturday ending the week of dateUpdated
        (dateUpdated is a Wednesday; every other date here and in the San Diego outputs is a week-ending Saturday)
    Not mapped: schoolAbsenteeism, vaccinations (season snapshot, not a weekly series), activity level/trend.
    """
    rows = []

    def add(date, disease, metric, count=None, rate=None):
        if date is None or (count is None and rate is None):
            return
        rows.append({'Jurisdiction': f'OrangeNY{disease}', 'date': date, 'disease': disease, 'metric': metric,
                     'observation_type': 'actual', 'count': count, 'rate': rate})

    for week in data.get('weeks') or []:
        date = week.get('weekEnding')
        for key, disease in DISEASE_NAMES.items():
            percent = week.get(f'ed{key.capitalize()}')
            add(date, disease, 'ed_visits', rate=None if percent is None else percent / 100)
        add(date, ACUTE_RESPIRATORY, 'ed_visits_cases', count=week.get('edAcuteRespiratory'))

    hospitalizations = data.get('hospitalizations') or {}
    for date_field, section in (('weekEnding', 'past'), ('dateUpdated', 'current')):
        for week in hospitalizations.get(section) or []:
            for key, disease in DISEASE_NAMES.items():
                add(week.get(date_field), disease, 'hospitalizations', count=week.get(key))

    cols = ['Jurisdiction', 'date', 'disease', 'metric', 'observation_type', 'count', 'rate']
    out = pd.DataFrame(rows, columns=cols)
    dates = pd.to_datetime(out['date'])
    out['date'] = (dates + pd.to_timedelta((5 - dates.dt.weekday) % 7, unit='D')).dt.strftime('%Y-%m-%d')
    out[['count', 'rate']] = out[['count', 'rate']].astype(float)
    return out.drop_duplicates(['disease', 'metric', 'date'], keep='last').sort_values(['disease', 'metric', 'date']).reset_index(drop=True)


@asset(group_name="health",
    key_prefix="orange_ny",
    name="orange_ny_ili_download",
    required_resource_keys={"s3"},
    description="Download Orange County NY respiratory dashboard weekly.json and store the raw file in S3",
    automation_condition=AutomationCondition.eager(),
)
def orange_ny_ili_download(context) -> Dict[str, Any]:
    date_path = dates3Path()
    logger = get_dagster_logger()
    s3_resource = context.resources.s3

    response = requests.get(SOURCE_URL, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    data = response.json()  # fail here if the source is not valid json

    metadata = store_assets.objectMetadata(
        name=f'orange_ny_ili_download_{date_path}',
        description=f'Orange County NY Respiratory Illness Dashboard weekly.json on {date_path}',
        source_url=SOURCE_URL)
    s3_key = f"{s3_output_path}raw/orange_ny_weekly_{date_path}.json"
    store_assets.raw_to_s3(response.content, s3_key, s3_resource,
                           contenttype='application/json', metadata=metadata)
    logger.info(f"Stored raw json in S3: s3://{s3_resource.S3_BUCKET}/{s3_key} ({len(response.content)} bytes)")

    return {
        "s3_key": s3_key,
        "file_size": len(response.content),
        "url": SOURCE_URL,
        "last_updated": (data.get('meta') or {}).get('lastUpdated'),
    }


@asset(
    group_name="health",
    key_prefix="orange_ny",
    name="orange_ny_ili",
    deps=[AssetKey(['orange_ny', 'orange_ny_ili_download'])],
    required_resource_keys={"s3"},
    description="Process Orange County NY weekly.json into resilient statistical-extension epi schema for COVID, FLU, RSV, ILI",
    ins={
        "orange_ny_ili_download": AssetIn(key=AssetKey(['orange_ny', 'orange_ny_ili_download']))
    },
    automation_condition=AutomationCondition.eager(),
)
def orange_ny_ili(context, orange_ny_ili_download: Dict[str, Any]) -> Dict[str, Any]:
    """Read the raw json from S3, map to epi schema per disease/metric, validate and store."""
    logger = get_dagster_logger()
    s3_resource = context.resources.s3
    epi_processor = ResilientEpiProcessor()
    date_path = dates3Path()

    s3_key = orange_ny_ili_download["s3_key"]
    logger.info(f"Reading raw json from S3: {s3_key}")
    data = json.loads(s3_resource.getFile(s3_key).decode('utf-8'))

    epi_df = to_epi_frame(data)
    results = {}
    for disease, disease_df in epi_df.groupby('disease'):
        try:
            # count/rate are non-nullable when present, so validate each metric slice on its own columns
            validated_df = pd.concat([
                epi_processor.process_statistical_extension_data(part.dropna(axis=1, how='all'), validate=True)
                for _, part in disease_df.groupby(['metric', disease_df['count'].notna()])
            ], ignore_index=True)
            metadata = store_assets.objectMetadata(
                name=f'orange_ny_ili_validated_{disease}_{date_path}',
                description=f'Orange County NY {disease} respiratory illness data in validated epi schema on {date_path}',
                source_url=SOURCE_URL)
            store_dataframe_to_s3(
                df=validated_df,
                s3_resource=s3_resource,
                path=f"{s3_output_path}output/{date_path}/",
                dataset_identifier=f"validated_epi_schema/{disease}_ili",
                metadata=metadata,
                latestdatasetpath="epi/orange_ny/",
                enable_latest_path=True,
            )
            logger.info(f"Stored validated epi schema for {disease}: {len(validated_df)} rows")
            results[disease] = {"rows": len(disease_df), "validated_rows": len(validated_df), "status": "success"}
        except EpidemiologyValidationError as ve:
            logger.error(f"Validation failed for {disease}: {ve}")
            results[disease] = {"rows": len(disease_df), "validated_rows": 0, "status": "validation_error", "error": str(ve)}
        except Exception as e:
            logger.error(f"Error processing {disease}: {e}")
            results[disease] = {"rows": len(disease_df), "validated_rows": 0, "status": "error", "error": str(e)}

    logger.info(f"orange_ny_ili complete: {results}")
    return {"date_path": date_path, "diseases": results}


orange_ny_ili_job = define_asset_job(
    "orange_ny_ili",
    selection=[
        AssetKey(["orange_ny", "orange_ny_ili_download"]),
        AssetKey(["orange_ny", "orange_ny_ili"]),
    ],
)


@sensor(
    job=orange_ny_ili_job,
    minimum_interval_seconds=3600,
    required_resource_keys={"slack"},
)
def orange_ny_ili_sensor(context: SensorEvaluationContext):
    """Triggers the job when the content of weekly.json changes."""
    logger = get_dagster_logger()
    slack = context.resources.slack
    try:
        response = requests.get(SOURCE_URL, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        last_updated = (response.json().get('meta') or {}).get('lastUpdated')
        # hospitalizations and vaccinations are updated on other days than meta.lastUpdated, so hash the whole file
        content_hash = hashlib.sha256(response.content).hexdigest()

        if (context.cursor or None) == content_hash:
            logger.info(f"No change in orange_ny weekly.json (lastUpdated {last_updated})")
            return

        logger.info(f"orange_ny weekly.json changed (lastUpdated {last_updated})")
        try:
            slack.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                text=f'orange_ny_ili updated, lastUpdated {last_updated}')
        except Exception:
            logger.error('Slack post error for orange_ny_ili updated')
        yield RunRequest(
            run_key=f"orange_ny_ili_{content_hash[:16]}",
            run_config={},
        )
        context.update_cursor(content_hash)
    except Exception as e:
        logger.error(f"Error checking orange_ny weekly.json: {e}")
