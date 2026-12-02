import io
import os
import tempfile
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from operator import truediv

import dagster
import pandas as pd
from pathlib import Path
from typing import Dict, Any, List
from datetime import datetime
import re
from minio.commonconfig import REPLACE, CopySource

import requests
import yaml
import json

from dagster_aws.s3 import s3_resource
from jinja2 import Environment, PackageLoader,FileSystemLoader, select_autoescape

from dagster import (
    asset,
    sensor,
    RunRequest,
    SensorEvaluationContext,
    get_dagster_logger,
    define_asset_job,
    AssetKey,
    AutomationCondition, RunConfig, Config, EnvVar,
Output, AssetIn, MetadataValue, SkipReason
)
from pydantic import BaseModel, Field
from typing import Optional
from pyairtable.formulas import AND, GTE, Field, match, EQ

from icecream import ic


from resilient_core.resources import minio
from resilient_core.utils import store_assets
from resilient_core.utils.resilient_epi_schemas import (
    StatisticalExtensionSchema,
    ResilientEpiProcessor,
    EpidemiologyValidationError,
    create_statistical_extension_record
)
import boto3

from git import Repo
from github import Github

from .sandiego_epidemiology_testing_forecasts import (
    FORECAST_API_RUN_PATH,
    FORECAST_AIRTABLE_RSV_PORTAL_RECORDID,
    FORECAST_AIRTABLE_RSV_PORTAL_RECORDNAME,
    FORECAST_AIRTABLE_RSV_UPDATES_TABLE_ID,
    FORECAST_AIRTABLE_WIDGETS_RECORDID,
    FORECAST_AIRTABLE_WIDGETS_TABLE_ID,
    FORECAST_BUCKET,
    FORECAST_GITHUB_RT,
    FORECAST_GITHUB_RT_PATH,
    FORECAST_GITHUB_RT_TOKEN,
    FORECAST_NETLIFY_PREVIEW_2_HOOK,
    FORECAST_NETLIFY_PREVIEW_2_URL,
    FORECAST_NETLIFY_PREVIEW_HOOK,
    FORECAST_NETLIFY_PREVIEW_URL,
    FORECAST_NETLIFY_PRODUCTION_2_HOOK,
    FORECAST_NETLIFY_PRODUCTION_2_URL,
    FORECAST_NETLIFY_PRODUCTION_HOOK,
    FORECAST_NETLIFY_PRODUCTION_URL,
    FORECAST_NETLIFY_REJECT_2_MESSAGE,
    FORECAST_NETLIFY_REJECT_MESSAGE,
    SLACK_CHANNEL,
    DeployConfig,
    copy_rt_to_github,
    find_run_directory,
    forecastsS3AssetConfig,
    list_run_files,
    s3_latest_path,
    s3_output_path,
    send_email,
    simulation_run_metadata,
    trigger_deploy,
)

FORECAST_OUTPUT_DIRECTORY =  os.environ.get("FORECAST_OUTPUT_DIRECTORY", "pathogens/sandiego/sandiego_epidemiology/output")
FORECAST_SIMULATION_ENABLED = os.environ.get("FORECAST_SIMULATION_ENABLED", "true").lower() == "true"
FORECAST_AIRTABLE_ENABLED=os.environ.get("FORECAST_AIRTABLE_ENABLE", "false").lower() == "true"
# File to Airtable table mapping - update these UUIDs with actual Airtable table IDs
#AIRTABLE_EPI_DISEASE_TABLE_ID=tblgC8jeTS4c6LPTO
#AIRTABLE_EPI_REPORTS_TABLE_ID=
#AIRTABLE_EPI_INFECTIONS_TABLE_ID=
#AIRTABLE_EPI_RT_ESTIMATES_TABLE_ID=
#AIRTABLE_EPI_HOSPITAL_TABLE_ID=


COLUMN_RENAME_MAPPING={
    "date":"Date",
    "epiweek_start":"Date", # _reports
    "epiweek_end":"Date", # _reports
    "Observations":"Reported hospital admissions", #hosp report
    "cases":"New cases", # reports
    "type":"Type",
    "variable":"Variable",
    "median":"Median",
  # "median":"Estimated mean hospital admissions", # hosp reports
    "mean":"Mean",
    "sd":"Sd",
    "lower_90":"Lower 90",
    "lower_50":"Lower 50",
    "lower_20":"Lower 20",
    "upper_20":"Upper 20",
    "upper_50":"Upper 50",
    "upper_90":"Upper 90"

}

# COLUMN_RENAME_MAPPING_ACTIVE={
#     "date":"Date",
#     "epiweek_start":"Date", # _reports
#     "cases":"Active Cases", # reports
# }
# COLUMN_SUBSET_ACTIVE={
#     "Disease":"Disease",
#     "date":"Date",
#     "epiweek_start":"Date", # _reports
#     "cases":"Active Cases", # reports
# }

COLUMN_RENAME_MAPPING_NEW={
    "epiweek_start":"Date", # _reports
"epiweek_end":"Date",
    "cases":"New cases", # reports
    "Type":"Type",
    "Lower90":"Lower 90",
    "Lower50":"Lower 50",
    "Lower20":"Lower 20",
    "Upper20":"Upper 20",
    "Upper50":"Upper 50",
    "Upper90":"Upper 90"

}

COLUMN_RENAME_MAPPING_HOSPITAL_ADMISSIONS={
    "epiweek_end":"epiweek_start", #@ airtable usese start
    "date":"Date",
    "Observations":"Reported hospital admissions", #hosp report
    "type":"Type",
   "median":"Estimated mean hospital admissions", # hosp reports
    "lower_90":"Lower 90",
    "lower_50":"Lower 50",
    "lower_20":"Lower 20",
    "upper_20":"Upper 20",
    "upper_50":"Upper 50",
    "upper_90":"Upper 90"

}

COLUMN_RENAME_MAPPING_RT_ESTIMATES={
    "epiweek_end":"epiweek_start", #@ airtable usese start
    "date":"Date",
    "variable": "Variable",
    "type": "Type",
    "median":"Median",
    "mean":"Mean",
    "sd":"Sd",
    "lower_90":"Lower 90",
    "lower_50":"Lower 50",
    "lower_20":"Lower 20",
    "upper_20":"Upper 20",
    "upper_50":"Upper 50",
    "upper_90":"Upper 90"

}
# COVID_reports --- pasted to --->  "New cases" in AirTable
# COVID_Rt     --- pasted to --->  "Rt estimates" in AirTable
# COVIDhosp   --- pasted to ---> "Hospital admissions" in AirTable
# COVIDhost_Rt  --- pasted to ---> This was not being used in the portal or AirTable
# FILE_TO_TABLE_MAPPING = {
#     # Example mappings - replace with actual file names and table UUIDs
#     "COVID_reports.csv": {"table":  os.environ.get("AIRTABLE_EPI_NEW_CASES_TABLE_ID") ,"keyfields":["Disease", "Date", "Type"],"mapping":COLUMN_RENAME_MAPPING_NEW }, # new cases
#     "COVID_Rt.csv": {"table" :os.environ.get("AIRTABLE_EPI_RT_ESTIMATES_TABLE_ID"),  "keyfields":["Disease", "Date", "Type",] , "mapping":COLUMN_RENAME_MAPPING_RT_ESTIMATES},     # Infections Epi , Rt Estimates
#     "COVIDhosp_reports.csv":{"table":  os.environ.get("AIRTABLE_EPI_HOSPITAL_ADMISSIONS_TABLE_ID"), "keyfields":["Disease", "Date", "Type"], "mapping":COLUMN_RENAME_MAPPING_HOSPITAL_ADMISSIONS}, # hosptial Admissions
#     #
#     "Influenza_reports.csv": {"table": os.environ.get("AIRTABLE_EPI_NEW_CASES_TABLE_ID"),"keyfields":["Disease", "Date", "Type"],"mapping":COLUMN_RENAME_MAPPING_NEW }, # new cases
#     "Influenza_Rt.csv": {"table": os.environ.get("AIRTABLE_EPI_RT_ESTIMATES_TABLE_ID"),  "keyfields":["Disease",  "Date", "Type"] , "mapping":COLUMN_RENAME_MAPPING_RT_ESTIMATES},     # Infections Epi , Rt Estimates
#     "Influenza_hosp_reports.csv":{"table":  os.environ.get("AIRTABLE_EPI_HOSPITAL_ADMISSIONS_TABLE_ID"), "keyfields":["Disease",  "Date", "Type"], "mapping":COLUMN_RENAME_MAPPING_HOSPITAL_ADMISSIONS}, # hosptial Admissions
#     #
#     "RSV_reports.csv": {"table":  os.environ.get("AIRTABLE_EPI_NEW_CASES_TABLE_ID"),"keyfields":["Disease", "Date", "Type"],"mapping":COLUMN_RENAME_MAPPING_NEW }, # new cases
#     "RSV_Rt.csv": {"table": os.environ.get("AIRTABLE_EPI_RT_ESTIMATES_TABLE_ID"),  "keyfields":["Disease",  "Date", "Type"] , "mapping":COLUMN_RENAME_MAPPING_RT_ESTIMATES},     # Infections Epi , Rt Estimates
#     "RSVhosp_reports.csv":{"table":  os.environ.get("AIRTABLE_EPI_HOSPITAL_ADMISSIONS_TABLE_ID"), "keyfields":["Disease",  "Date", "Type"], "mapping":COLUMN_RENAME_MAPPING_HOSPITAL_ADMISSIONS}, # hosptial Admissions
#
#     # hosptial Admissions
#    # "COVIDhosp_Rt.csv": "tblMNO345PQR678", # not sure
#     # Add more mappings as needed
# }
GENERIC_FILE_TO_TABLE_MAPPING = {
    # Example mappings - replace with actual file names and table UUIDs
    "_case_reports.csv": {"table":  os.environ.get("AIRTABLE_EPI_NEW_CASES_TABLE_ID") ,"mapping":COLUMN_RENAME_MAPPING_NEW }, # new cases
    "_case_Rt.csv": {"table" :os.environ.get("AIRTABLE_EPI_RT_ESTIMATES_TABLE_ID"),   "mapping":COLUMN_RENAME_MAPPING_RT_ESTIMATES},     # Infections Epi , Rt Estimates
    "_hosp_reports.csv":{"table":  os.environ.get("AIRTABLE_EPI_HOSPITAL_ADMISSIONS_TABLE_ID"),  "mapping":COLUMN_RENAME_MAPPING_HOSPITAL_ADMISSIONS}, # hosptial Admissions

}
TABLES_TO_CLEAR=[os.environ.get("AIRTABLE_EPI_NEW_CASES_TABLE_ID"),
    os.environ.get("AIRTABLE_EPI_RT_ESTIMATES_TABLE_ID"),
    os.environ.get("AIRTABLE_EPI_HOSPITAL_ADMISSIONS_TABLE_ID")
]




def parse_run_id(run_path: str) -> tuple[datetime, str]:
    """
    Parse run ID from path like '2025-09-07T00-07-25_run15'
    Returns (datetime, run_id)
    """
    run_name = run_path
    match = re.match(r'(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2})_(.+)', run_name)
    if match:
        date_str = match.group(1).replace('-', ':')  # Convert back to standard format for last two parts
        date_str = date_str[:10] + 'T' + date_str[11:].replace('-', ':')  # Only fix the time part
        run_id = match.group(2)
        try:
            run_datetime = datetime.fromisoformat(date_str)
            return run_datetime, run_id
        except ValueError:
            get_dagster_logger().warning(f"Could not parse datetime from {date_str}")
            return None, run_id
    return None, run_name



@asset(group_name="health",
    key_prefix="sandiego",
    name="sandiego_epidemiology_forecast",
       required_resource_keys={"resilientsims", "slack", "s3"},
       ins={
           "sandiego_epidemiology_hyper_extraction": AssetIn(key=AssetKey([f"sandiego", "sandiego_epidemiology_hyper_extraction"])),
       },
       automation_condition=AutomationCondition.eager() if FORECAST_SIMULATION_ENABLED else None
       )
def run_epidemic_simulation(context, sandiego_epidemiology_hyper_extraction: dict):
  sims = context.resources.resilientsims
  s3_resource=context.resources.s3
  slack = context.resources.slack
  hyper_metadata = sandiego_epidemiology_hyper_extraction
  date_path = hyper_metadata["date_path"]
  if date_path is None:
      raise Exception("No date+_path found in sandiego_epidemiology_hyper_extraction run. Rerun AssetKey([sandiego, sandiego_epidemiology_hyper_extraction]")
  templateLoader = FileSystemLoader(searchpath=["templates", "sim/templates","src/sim/templates","sim/src/sim/templates", "workflows/sim/src/sim/templates" ])
  jinja = Environment(
      loader=templateLoader,
      autoescape=select_autoescape()
  )
  logger = get_dagster_logger()
  try:
      template_config = jinja.get_template("forecast_config.yaml")
      config_config_str=template_config.render(DATE="variables",
                                  LONG_DATE="here",
                                               RUNID=date_path,
                                  sims=sims,
                                  PUBLIC_BUCKET=os.environ.get("PUBLIC_BUCKET"),
                                  RESILIENTSIMS_BUCKET=os.environ.get("RESILIENTSIMS_BUCKET"))
      config_config_yaml=yaml.safe_load(config_config_str)
  except Exception as e:
      logger.error(f"Error rendering forecast_config.yaml: {e} ")
      #logger.error(f"config file: {config_config_yaml} ")
      raise e
  config_info = sims.create_configuration(sims.RESILIENTSIMS_SIMULATOR_ID, config_config_yaml, asset_key=context.asset_key)
  runs_path = f'sims/configs/epi2/config_{date_path}.yaml'
  config_s3_url = None
  try:
      store_assets.text_to_s3(config_config_str,runs_path,s3_resource)
      config_s3_url = s3_resource.publicUrl(runs_path)
  except Exception as e:
      logger.error(f"Error storing forecast_config.yaml to s3: {runs_path} {e} ")
      logger.error(f"config file: {config_config_str} ")

  logger.info(f"Created configuration: {config_info.get('id')}")

  template_run = jinja.get_template("forecast_run.yaml")
  config_run_str = template_run.render(s3=s3_resource, sims=sims,
                               CONFIG_ID=config_info.get('id'),
        )
  config_run_yaml = yaml.safe_load(config_run_str)

  # Complete workflow
  result = sims.run_simulator_workflow(
      simulator_pk=sims.RESILIENTSIMS_SIMULATOR_ID,
      asset_key=context.asset_key,
      #config_data=config_yaml,
      run_data=config_run_yaml,
      slack_resource=slack
  )
  run_id = (result.get("run_info") or {}).get("id")

  # Locate what the simulator wrote to S3 so the materialization links straight to it.
  run_dir = None
  run_files: list[dict] = []
  try:
      run_dir = find_run_directory(s3_resource, run_id)
      if run_dir:
          run_files = list_run_files(s3_resource, run_dir)
      else:
          logger.warning(f"No S3 run directory found for run {run_id} under {FORECAST_BUCKET}/{FORECAST_API_RUN_PATH}")
  except Exception as e:
      logger.warning(f"Could not list S3 outputs for run {run_id}: {e}")

  result["run_dir"] = run_dir
  result["run_files"] = run_files

  metadata = simulation_run_metadata(
      s3_resource, result, sims.RESILIENTSIMS_SIMULATOR_ID, FORECAST_BUCKET,
      run_dir, run_files, config_id=config_info.get("id"), config_s3_url=config_s3_url,
  )
  return Output(result, metadata=metadata)




@asset(
    group_name="health",
    key_prefix="sandiego",
    name="sandiego_epidemiology_airtable",
    required_resource_keys={"s3", "airtable", "slack"},
    automation_condition=AutomationCondition.eager()
)
def process_epidemiology_forecasts(context, config: forecastsS3AssetConfig) -> Dict[str, Any]:
    """
    Process CSV files from ForAirTable directory and upsert to Airtable tables
    """
    logger = get_dagster_logger()
    s3_resource = context.resources.s3
    airtable_resource = context.resources.airtable
    slack_resource = context.resources.slack
    AIRTABLE_EPI_DISEASE_TABLE_ID = os.environ.get("AIRTABLE_EPI_DISEASE_TABLE_ID")
    results = {
        "processed_files": [],
        "failed_files": [],
        "run_info": {}
    }

    try:
        # Get the latest run directory from sensor context or find latest
        run_key = config.forecast_run_path
        if not run_key:
            logger.warning("No forecast_run_path found in run tags")
            return results

        for_airtable_path = f"{run_key}ForAirTable/"
        logger.info(f"Processing files from: {for_airtable_path}")

        # Parse run information
        run_datetime, run_id = parse_run_id(run_key)
        results["run_info"] = {
            "run_path": run_key,
            "run_datetime": run_datetime.isoformat() if run_datetime else None,
            "run_id": run_id
        }
        try:
            filtered_records = airtable_resource.getTable(AIRTABLE_EPI_DISEASE_TABLE_ID).all(

                sort=["Name"],
                fields=["Name", "Id"]
                )
        except Exception as e:
            logger.error(f"Error listing files in {for_airtable_path}: {e}")
            raise "Cannot find Diseases Table"
        # List CSV files in ForAirTable directory
        try:
            files = s3_resource.listPath(for_airtable_path, bucket=FORECAST_BUCKET)
            csv_files = [f for f in files if f.object_name.endswith('.csv')]
            logger.info(f"Found {len(csv_files)} CSV files: {csv_files}")

            # Create list of files that match GENERIC_FILE_TO_TABLE_MAPPING
            matching_files = []
            for csv_file in csv_files:
                object_name = Path(csv_file.object_name).name

                # Find matching mapping based on filename ending
                matched_mapping = None
                for file_ending, mapping_info in GENERIC_FILE_TO_TABLE_MAPPING.items():
                    if object_name.endswith(file_ending):
                        matched_mapping = mapping_info
                        break

                if matched_mapping is not None:
                    matching_files.append((csv_file, matched_mapping))

            logger.info(f"Found {len(matching_files)} files matching GENERIC_FILE_TO_TABLE_MAPPING")

            # Only clear tables if there are files that will be uploaded
            if len(matching_files) > 0:
                for t in TABLES_TO_CLEAR:
                    airtable_resource.emptyTable(t)
                    dagster.get_dagster_logger().info(f"Cleared table {t}")
            else:
                logger.info("No matching files found - skipping table clearing and processing")
                return results

        except Exception as e:
            logger.error(f"Error listing files in {for_airtable_path}: {e}")
            return results

        # Process each CSV file that has a mapping
        for csv_file, matched_mapping in matching_files:
            object_name = Path(csv_file.object_name).name

            table_id = matched_mapping["table"]
            mappings = matched_mapping["mapping"]
            linked_field_mappings=[{
                "field_in_record": "Disease",
                "filtered_records" : filtered_records,
                 "name_to_match_in_table":"Name"
            }]
            file_path = f"{for_airtable_path}{object_name}"

            try:
                # Read CSV from S3
                csv_content = s3_resource.getFile(csv_file.object_name, bucket=FORECAST_BUCKET)
                df = pd.read_csv(io.StringIO(csv_content.decode("utf-8")))

                if df.empty:
                    logger.warning(f"Empty dataframe for {csv_file.object_name}")
                    results["failed_files"].append({
                        "file": csv_file.object_name,
                        "error": "Empty dataframe"
                    })
                    continue
                df= df.rename(columns=mappings)

                logger.info(f"📊 Processing {csv_file.object_name} for {object_name} with {len(df)} rows for table {table_id}")

                # Process through resilient epi schemas - Statistical Extension Model
                epi_processor = ResilientEpiProcessor()

                try:
                    logger.info(f"🔬 Integrating statistical extension schema for forecast data: {object_name}")

                    # Determine the metric type from filename
                    metric_type = 'cases'
                    if 'hosp' in object_name.lower():
                        metric_type = 'hospitalizations'

                    # Determine observation type from the data type
                    observation_type = 'forecast'
                    if 'reports' in object_name.lower():
                        observation_type = 'actual'  # Historical data
                    elif 'Rt' in object_name:
                        observation_type = 'prediction'  # Rt estimates

                    # Process each row to create statistical extension records
                    statistical_extension_records = []

                    for _, row in df.iterrows():
                        if 'Disease' in row and 'Date' in row:
                            disease = row['Disease']
                            date_str = pd.to_datetime(row['Date']).strftime('%Y-%m-%d')
                            jurisdiction = f"SanDiego{disease.replace(' ', '').replace('/', '')}"

                            # Create base record with required fields
                            base_fields = {
                                'jurisdiction': jurisdiction,
                                'date': date_str,
                                'disease': disease,
                                'metric': metric_type,
                                'observation_type': observation_type
                            }

                            # Add statistical fields if present
                            statistical_fields = {}

                            # Map statistical columns to our schema fields
                            field_mappings = {
                                'Mean': 'mean',
                                'Median': 'median',
                                'Lower 90': 'lower_90',
                                'Upper 90': 'upper_90',
                                'Lower 50': 'lower_50',
                                'Upper 50': 'upper_50',
                                'Lower 20': 'lower_20',
                                'Upper 20': 'upper_20',
                                'New cases': 'count',
                                'Reported hospital admissions': 'count',
                                'Estimated mean hospital admissions': 'mean'
                            }

                            for df_col, schema_field in field_mappings.items():
                                if df_col in row and pd.notna(row[df_col]):
                                    try:
                                        value = float(row[df_col])
                                        if value >= 0:  # Ensure non-negative values
                                            statistical_fields[schema_field] = value
                                    except (ValueError, TypeError):
                                        continue

                            # Only create record if we have at least one statistical field
                            if statistical_fields:
                                try:
                                    stat_record = create_statistical_extension_record(
                                        **base_fields,
                                        **statistical_fields
                                    )

                                    if not stat_record.empty:
                                        # Add metadata about the forecast
                                        stat_record['forecast_run_id'] = run_id
                                        stat_record['forecast_file'] = object_name
                                        stat_record['data_source'] = 'ResilientSims'
                                        if 'Type' in row:
                                            stat_record['forecast_type'] = row['Type']
                                        if 'Variable' in row:
                                            stat_record['forecast_variable'] = row['Variable']

                                        statistical_extension_records.append(stat_record)

                                except EpidemiologyValidationError as ve:
                                    logger.warning(f"⚠️  Validation error for {disease} on {date_str}: {ve}")
                                except Exception as e:
                                    logger.warning(f"⚠️  Error creating statistical record for {disease}: {e}")

                    # Combine and store validated statistical extension data
                    if statistical_extension_records:
                        combined_statistical = pd.concat(statistical_extension_records, ignore_index=True)
                        logger.info(f"✅ Created {len(combined_statistical)} validated statistical extension records from {object_name}")

                        # Store validated statistical extension data
                        stat_filename = f"{s3_output_path}output/validated_epi_schema/forecasts/{run_id}/{object_name.replace('.csv', '_statistical')}"
                        stat_metadata = store_assets.objectMetadata(
                            name=f"forecast_statistical_extension_{object_name}",
                            description=f"San Diego epidemiology forecast data in statistical extension schema format from {object_name}",
                            source_url="ResilientSims_Forecast"
                        )

                        # store_assets.dataframe_to_s3(combined_statistical, stat_filename, s3_resource,
                        #                            metadata=stat_metadata, formats=['csv', 'json'])
                        store_assets.store_dataframe_to_s3(combined_statistical, stat_filename,object_name, s3_resource,
                                                     metadata=stat_metadata, formats=['csv', 'json'])
                        logger.info(f"📋 Stored validated statistical extension forecast data: {len(combined_statistical)} rows")
                    else:
                        logger.warning(f"⚠️  No valid statistical extension records created from {object_name}")

                except Exception as e:
                    logger.error(f"❌ Error processing {object_name} with statistical extension schema: {e}")
                    # Continue with original processing even if validation fails

                #try:
                at_result=airtable_resource.batch_create2Table(
                    tableid=table_id,
                    df=df,

                    linked_field_mappings=linked_field_mappings,
                )
                # # Upsert to Airtable
                # at_result = airtable_resource.upsert2Table(
                #     tableid=table_id,
                #     df=df,
                #     keyfields=keyfields, # You may want to specify key fields for proper upserts
                # linked_field_mappings=linked_field_mappings,
                #     empty_first=False
                #
                # )
                # except Exception as e:
                #     logger.error(f"Error processing {csv_file.object_name}: {e}")
                #     at_result="error"

                results["processed_files"].append({
                    "file": csv_file.object_name,
                    "table_id": table_id,
                    "rows_processed": len(df),
                    "airtable_result": str(at_result)
                })

                # Store processed data to S3 for backup/audit


            except Exception as e:
                logger.error(f"Error processing {csv_file.object_name}: {e}")
                slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL, text=f"Error processing {csv_file.object_name}: {e}")
                results["failed_files"].append({
                    "file": csv_file.object_name,
                    "error": str(e)
                })

        # Send Slack notification
        total_processed = len(results["processed_files"])
        total_failed = len(results["failed_files"])

        slack_message = f"""
📊 Epidemiology Forecasts Processed
Run: {run_id}
✅ Processed: {total_processed} files
❌ Failed: {total_failed} files
        """

        try:
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL, text=slack_message)
        except Exception as e:
            logger.warning(f"Failed to send Slack notification: {e}")

    except Exception as e:
        logger.error(f"Error in process_epidemiology_forecasts: {e}")
        results["error"] = str(e)

    return results



@asset(
    group_name="health",
    key_prefix="sandiego",
    name="sandiego_epidemiology_forecast_latest",
    required_resource_keys={"s3",  "slack"},
    automation_condition=AutomationCondition.eager()
)
def copy_forecast_latest(context, config: forecastsS3AssetConfig ):
    s3_resource = context.resources.s3
    slack_resource = context.resources.slack
    logger=get_dagster_logger()
    run_runpath: str= config.forecast_run_path

    bucket_name = FORECAST_BUCKET
    s3_latest_path = "latest/sandiego_epidemiology_ili/forecast"

    # --- STEP 1: find S3 ---
    for_airtable_path = f"{run_runpath}ForAirTable/"
    rt_files = list(s3_resource.listPath(for_airtable_path, bucket=bucket_name))
    logger.info(f"Found {len(rt_files)}  files")
    updated_files=[]
    s3_client = s3_resource.getClient()
    for rt in rt_files:
        source_object =CopySource(bucket_name,rt.object_name)
        object_name = Path(rt.object_name).name.replace("Influenza","FLU")
        dest_path = f"{s3_latest_path}/{object_name}"
        s3_client.copy_object(s3_resource.S3_BUCKET,dest_path,source_object )
    return { "files": updated_files
             }
# Define asset job
epidemiology_forecasts_job = define_asset_job(
    name="epidemiology_forecasts_job",
    selection=[
        AssetKey(["sandiego", "sandiego_epidemiology_github_rt"]),
        AssetKey(["sandiego", "sandiego_epidemiology_forecast_latest"])
    ]
)


@sensor(
    job=epidemiology_forecasts_job,
    name="epidemiology_forecasts_sensor",
    minimum_interval_seconds=600,  # Check every 10
    required_resource_keys={"s3", "slack"}
)
def epidemiology_forecasts_sensor(context: SensorEvaluationContext):
    """
    Sensor to watch for new forecast runs in S3 path /seasonal_forecast/api_run
    Triggers when new run directories matching pattern YYYY-mm-ddTHH-MM-SS_runXX are found
    """
    if not FORECAST_SIMULATION_ENABLED:
        yield SkipReason("Sandiego epidemiology forecast simulation disabled via FORECAST_SIMULATION_ENABLED")
        return

    logger = get_dagster_logger()
    s3_resource = context.resources.s3
    slack_resource = context.resources.slack

    try:
        # List directories in the forecast base path
        run_directories = s3_resource.listPath(FORECAST_API_RUN_PATH, bucket=FORECAST_BUCKET)
        #run_directories = list(run_directories)
        #ic(run_directories)
        if not run_directories:
            logger.info("No run directories found")
            return

        # Filter for run directories matching the expected pattern
        # run_pattern = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}_run\d+')
        # valid_runs= []
        # for d in run_directories:
        #    if run_pattern.match(d.object_name.strip("/")):
        #        valid_runs.append(d)
        #
        # if not valid_runs:
        #     logger.info("No valid run directories found")
        #     return

        # Sort by name (which corresponds to timestamp) and get the latest
        latest_run = sorted(run_directories, key=lambda x: x.object_name)[-1]
        run_path = f"{latest_run.object_name}"

        logger.info(f"Latest run found: {run_path}")

        # Check if this run has been processed before using cursor
        cursor_key = f"last_processed_run"
        last_processed = context.cursor or ""

        if run_path == last_processed:
            logger.info(f"Run {run_path} already processed")
            return
        # Parse run info for notification
        run_datetime, run_id = parse_run_id(latest_run.object_name)

        # Send Slack notification about new run
        try:
            slack_message = f"""
🆕 New Epidemiology Forecast Run Detected
Run: {run_id}
Path: {run_path}
Starting processing...
            """
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                         text=slack_message)
        except Exception as e:
            logger.warning(f"Failed to send Slack notification: {e}")

        # Update cursor and yield run request
        context.update_cursor(run_path)

        yield RunRequest(
            run_key=f"forecast_run_{run_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            tags={"forecast_run_path": run_path},
            run_config=RunConfig(
                ops={
                    "sandiego__sandiego_epidemiology_github_rt": {
                        "config": {
                            "forecast_run_path": run_path,
                            "github_rt_url":FORECAST_GITHUB_RT
                        }
                    },
                    "sandiego__sandiego_epidemiology_forecast_latest": {
                    "config": {
                        "forecast_run_path": run_path,
                        "github_rt_url": FORECAST_GITHUB_RT
                    }
        }
                }
            )
        )

    except Exception as e:
        logger.error(f"Error in epidemiology_forecasts_sensor: {e}")
        try:
            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                text=f"❌ Error in epidemiology forecasts sensor: {e}")
        except:
            pass


def create_deploy_config(asset_name: str, metadata: Optional[str] = "optional-metadata") -> DeployConfig:
    """
    Create a DeployConfig with default values from environment variables.

    Args:
        asset_name: Name of the asset being deployed
        metadata: Optional metadata for the deployment

    Returns:
        DeployConfig: Configured deployment model
    """
    return DeployConfig(
        asset_name=asset_name,
        metadata=metadata,
        preview_hook=FORECAST_NETLIFY_PREVIEW_HOOK,
        deploy_hook=FORECAST_NETLIFY_PRODUCTION_HOOK,
        preview_url=FORECAST_NETLIFY_PREVIEW_URL,
        deploy_url=FORECAST_NETLIFY_PRODUCTION_URL,
        reject_message=FORECAST_NETLIFY_REJECT_MESSAGE
    )




#

"""
{
  "preview_hook": "Example text",
  "deploy_hook": "Example text",
  "preview_url": "Example text",
  "deploy_url": "Example text"
}
"""
