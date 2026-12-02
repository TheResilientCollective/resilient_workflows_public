import pandas as pd
import pytest
from minio.commonconfig import CopySource

from sim.assets.sandiego_epidemiology_forecasts import FORECAST_BUCKET
from sim.assets.sandiego_epidemiology_testing_forecasts import (
    SANDIEGO_TESTING_FORECAST_LATEST_PATH,
    SIMULATOR_COLUMNS,
    copy_forecast_to_latest,
    latest_forecast_key,
    to_simulator_frame,
)

RUN_DIR = 'sandiego_ca/testing/api_run/2026-12-02T04-27-01_run190/'


class _FakeObject:
    def __init__(self, object_name):
        self.object_name = object_name


class _FakeClient:
    def __init__(self):
        self.copies = []

    def copy_object(self, bucket, key, source):
        assert isinstance(source, CopySource)
        self.copies.append((bucket, key))


class _FakeS3:
    S3_BUCKET = 'dest-bucket'

    def __init__(self, listing):
        self.listing = listing
        self.listed = []
        self.client = _FakeClient()

    def listPath(self, path, bucket):
        self.listed.append((path, bucket))
        return [_FakeObject(name) for name in self.listing.get(path, [])]

    def getClient(self):
        return self.client


def _epi_rows(rows):
    return pd.DataFrame(rows, columns=['Jurisdiction', 'date', 'disease', 'metric', 'observation_type', 'count', 'rate'])


def test_hospitalizations_cases_and_deaths_map_to_epiweek_columns():
    epi_df = _epi_rows([
        ['SanDiegoFLU', '2025-10-04', 'FLU', 'hospitalizations', 'actual', 12.0, None],
        ['SanDiegoFLU', '2025-10-11', 'FLU', 'hospitalizations', 'actual', 15.0, None],
        ['SanDiegoFLU', '2025-10-04', 'FLU', 'ed_visits_cases', 'calculated', 3.5, 0.02],
        ['SanDiegoFLU', '2025-10-04', 'FLU', 'deaths', 'actual', 1.0, None],
    ])

    out = to_simulator_frame(epi_df)

    assert list(out.columns) == SIMULATOR_COLUMNS
    assert len(out) == 2
    first = out.iloc[0]
    assert (first['disease_year'], first['disease_week']) == (2025, 40)
    assert first['epiweek_start'] == '2025-09-28'
    assert first['epiweek_end'] == '2025-10-04'
    assert first['weekly_admissions'] == 12.0
    assert first['cases'] == 3.0
    assert first['deaths'] == 1.0


def test_weeks_without_ed_visits_cases_or_deaths_are_zero_filled():
    epi_df = _epi_rows([
        ['SanDiegoRSV', '2025-10-04', 'RSV', 'hospitalizations', 'actual', 4.0, None],
        ['SanDiegoRSV', '2025-10-11', 'RSV', 'hospitalizations', 'actual', 6.0, None],
        ['SanDiegoRSV', '2025-10-11', 'RSV', 'ed_visits_cases', 'calculated', 2.0, 0.01],
    ])

    out = to_simulator_frame(epi_df)

    assert len(out) == 2
    assert out.iloc[0]['cases'] == 0.0
    assert out.iloc[0]['deaths'] == 0.0
    assert out.iloc[1]['cases'] == 2.0
    assert out.iloc[1]['deaths'] == 0.0


def test_fractional_ed_visits_cases_are_floored():
    epi_df = _epi_rows([
        ['SanDiegoCOVID', '2025-10-04', 'COVID', 'hospitalizations', 'actual', 7.0, None],
        ['SanDiegoCOVID', '2025-10-11', 'COVID', 'hospitalizations', 'actual', 8.0, None],
        ['SanDiegoCOVID', '2025-10-04', 'COVID', 'ed_visits_cases', 'calculated', 3.99, 0.02],
        ['SanDiegoCOVID', '2025-10-11', 'COVID', 'ed_visits_cases', 'calculated', 0.4, 0.01],
    ])

    out = to_simulator_frame(epi_df)

    assert list(out['cases']) == [3.0, 0.0]
    assert list(out['weekly_admissions']) == [7.0, 8.0]


def test_other_metrics_are_ignored():
    epi_df = _epi_rows([
        ['SanDiegoCOVID', '2025-10-04', 'COVID', 'hospitalizations', 'actual', 7.0, None],
        ['SanDiegoCOVID', '2025-10-04', 'COVID', 'tests', 'actual', 500.0, None],
        ['SanDiegoCOVID', '2025-10-04', 'COVID', 'test_positivity', 'calculated', 20.0, 0.04],
        ['SanDiegoCOVID', '2025-10-04', 'COVID', 'ed_visits', 'actual', 900.0, 0.1],
    ])

    out = to_simulator_frame(epi_df)

    assert len(out) == 1
    assert out.iloc[0]['weekly_admissions'] == 7.0
    assert out.iloc[0]['cases'] == 0.0


def test_latest_key_renames_influenza_to_flu_and_keeps_basename():
    key = latest_forecast_key(f'{RUN_DIR}ForAirTable/Influenza_hosp_Rt.csv')

    assert key == f'{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/FLU_hosp_Rt.csv'


def test_copy_forecast_to_latest_copies_every_for_airtable_file():
    files = [f'{RUN_DIR}ForAirTable/COVID_case_reports.csv', f'{RUN_DIR}ForAirTable/Influenza_hosp_reports.csv']
    s3 = _FakeS3({f'{RUN_DIR}ForAirTable/': files + [f'{RUN_DIR}ForAirTable/']})

    copied = copy_forecast_to_latest(s3, RUN_DIR)

    assert s3.listed == [(f'{RUN_DIR}ForAirTable/', FORECAST_BUCKET)]
    expected = [
        f'{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/COVID_case_reports.csv',
        f'{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/FLU_hosp_reports.csv',
    ]
    assert copied == expected
    assert s3.client.copies == [('dest-bucket', key) for key in expected]


def test_copy_forecast_to_latest_accepts_run_dir_without_trailing_slash():
    s3 = _FakeS3({f'{RUN_DIR}ForAirTable/': [f'{RUN_DIR}ForAirTable/RSV_hosp_Rt.csv']})

    copied = copy_forecast_to_latest(s3, RUN_DIR.rstrip('/'))

    assert copied == [f'{SANDIEGO_TESTING_FORECAST_LATEST_PATH}/RSV_hosp_Rt.csv']


def test_copy_forecast_to_latest_raises_without_run_dir():
    with pytest.raises(Exception, match='No run_dir'):
        copy_forecast_to_latest(_FakeS3({}), None)


def test_copy_forecast_to_latest_raises_on_empty_for_airtable_folder():
    with pytest.raises(Exception, match='No ForAirTable files'):
        copy_forecast_to_latest(_FakeS3({}), RUN_DIR)
