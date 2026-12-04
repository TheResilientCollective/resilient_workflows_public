import smtplib

import pandas as pd
from dagster import build_asset_context, build_sensor_context

from sim.assets import orange_ny_epidemiology_forecasts as orange_ny
from sim.assets import sandiego_epidemiology_testing_forecasts as sandiego_testing
from sim.assets.sandiego_epidemiology_testing_forecasts import FORECAST_BUCKET
from sim.assets.orange_ny_epidemiology_forecasts import (
    ORANGE_NY_API_RUN_PATH,
    ORANGE_NY_FORECAST_LATEST_PATH,
    OrangeNyForecastLatestConfig,
    copy_forecast_to_latest,
    email_forecast_available,
    latest_forecast_key,
    orange_ny_forecast_sensor,
    orange_ny_ili_forecast_latest,
    to_simulator_frame,
    SIMULATOR_COLUMNS,
)


class _Obj:
    def __init__(self, object_name):
        self.object_name = object_name


class _FakeClient:
    def __init__(self):
        self.copies = []

    def copy_object(self, bucket, dest, source):
        self.copies.append((bucket, dest, source.bucket_name, source.object_name))


class _FakeS3:
    S3_BUCKET = 'public'

    def __init__(self, objects):
        self.objects = objects
        self.client = _FakeClient()

    def listPath(self, path, bucket=None):
        return [_Obj(o) for o in self.objects if o.startswith(path)]

    def getClient(self):
        return self.client

    def publicUrl(self, key):
        return f'https://public.example/{key}'


class _ListingS3:
    def __init__(self, listing):
        self.listing = listing

    def listPath(self, path, bucket=None):
        return [_Obj(o) for o in self.listing.get(path, [])]


def _epi_rows(rows):
    return pd.DataFrame(rows, columns=['Jurisdiction', 'date', 'disease', 'metric', 'observation_type', 'count', 'rate'])


def test_hospitalizations_map_to_epiweeks_with_zero_filled_cases_and_deaths():
    epi_df = _epi_rows([
        ['OrangeNYFLU', '2025-10-04', 'FLU', 'hospitalizations', 'actual', 12.0, None],
        ['OrangeNYFLU', '2025-10-11', 'FLU', 'hospitalizations', 'actual', 15.0, None],
        ['OrangeNYFLU', '2025-10-04', 'FLU', 'ed_visits', 'actual', None, 0.02],
    ])

    out = to_simulator_frame(epi_df)

    assert list(out.columns) == SIMULATOR_COLUMNS
    assert len(out) == 2
    first = out.iloc[0]
    assert (first['disease_year'], first['disease_week']) == (2025, 40)
    assert first['epiweek_start'] == '2025-09-28'
    assert first['epiweek_end'] == '2025-10-04'
    assert first['weekly_admissions'] == 12.0
    assert first['cases'] == 0.0
    assert first['deaths'] == 0.0


def test_wednesday_and_saturday_in_same_epiweek_keep_last_value():
    epi_df = _epi_rows([
        ['OrangeNYRSV', '2025-10-08', 'RSV', 'hospitalizations', 'actual', 3.0, None],
        ['OrangeNYRSV', '2025-10-11', 'RSV', 'hospitalizations', 'actual', 5.0, None],
    ])

    out = to_simulator_frame(epi_df)

    assert len(out) == 1
    assert out.iloc[0]['weekly_admissions'] == 5.0


def test_ili_ed_visit_cases_map_to_cases_with_zero_admissions_and_deaths():
    epi_df = _epi_rows([
        ['OrangeNYILI', '2025-10-04', 'ILI', 'ed_visits_cases', 'actual', 40.0, None],
        ['OrangeNYILI', '2025-10-11', 'ILI', 'ed_visits_cases', 'actual', 55.0, None],
    ])

    out = to_simulator_frame(epi_df)

    assert list(out.columns) == SIMULATOR_COLUMNS
    assert list(out['cases']) == [40.0, 55.0]
    assert list(out['weekly_admissions']) == [0.0, 0.0]
    assert list(out['deaths']) == [0.0, 0.0]
    assert list(out['disease_week']) == [40, 41]


def test_ili_combines_ed_visit_cases_with_hospitalizations_per_epiweek():
    epi_df = _epi_rows([
        ['OrangeNYILI', '2025-10-04', 'ILI', 'ed_visits_cases', 'actual', 40.0, None],
        ['OrangeNYILI', '2025-10-04', 'ILI', 'hospitalizations', 'actual', 7.0, None],
    ])

    out = to_simulator_frame(epi_df)

    assert len(out) == 1
    assert out.iloc[0]['cases'] == 40.0
    assert out.iloc[0]['weekly_admissions'] == 7.0


def test_ili_without_rows_produces_empty_frame_with_simulator_columns():
    epi_df = _epi_rows([
        ['OrangeNYILI', '2025-10-04', 'ILI', 'ed_visits', 'actual', None, 0.02],
    ])

    out = to_simulator_frame(epi_df)

    assert list(out.columns) == SIMULATOR_COLUMNS
    assert len(out) == 0


def test_latest_forecast_key_renames_influenza_to_flu_under_latest_path():
    key = latest_forecast_key('orange_ny/api_run/2025-10-04T10-00-00_run7/ForAirTable/Influenza_forecast.csv')

    assert key == f'{ORANGE_NY_FORECAST_LATEST_PATH}/FLU_forecast.csv'


def test_copy_forecast_to_latest_copies_only_for_airtable_files():
    run_dir = 'orange_ny/api_run/2025-10-04T10-00-00_run7/'
    objects = [
        f'{run_dir}ForAirTable/Influenza_forecast.csv',
        f'{run_dir}ForAirTable/COVID_forecast.csv',
        f'{run_dir}raw/other.csv',
    ]
    s3 = _FakeS3(objects)

    copied = copy_forecast_to_latest(s3, run_dir)

    assert copied == [
        f'{ORANGE_NY_FORECAST_LATEST_PATH}/FLU_forecast.csv',
        f'{ORANGE_NY_FORECAST_LATEST_PATH}/COVID_forecast.csv',
    ]
    assert [c[1] for c in s3.client.copies] == copied
    assert all(c[0] == 'public' for c in s3.client.copies)
    assert all(c[2] == FORECAST_BUCKET for c in s3.client.copies)


OLD_RUN = f'{ORANGE_NY_API_RUN_PATH}2025-10-04T10-00-00_run7/'
NEW_RUN = f'{ORANGE_NY_API_RUN_PATH}2025-10-11T10-00-00_run8/'


def _air_table_files(run_dir):
    return [f'{run_dir}ForAirTable/Influenza_forecast.csv', f'{run_dir}ForAirTable/COVID_forecast.csv']


def _sensor_s3(runs, air_table_by_run):
    listing = {ORANGE_NY_API_RUN_PATH: list(runs)}
    for run_dir, files in air_table_by_run.items():
        listing[f'{run_dir.rstrip("/")}/ForAirTable/'] = files
    return _ListingS3(listing)


def _tick(s3, cursor=None):
    context = build_sensor_context(resources={'s3': s3}, cursor=cursor)
    return orange_ny_forecast_sensor.evaluate_tick(context)


def test_sensor_skips_when_no_run_directories():
    tick = _tick(_sensor_s3([], {}))

    assert not tick.run_requests


def test_sensor_skips_run_already_in_cursor():
    s3 = _sensor_s3([OLD_RUN, NEW_RUN], {NEW_RUN: _air_table_files(NEW_RUN)})

    tick = _tick(s3, cursor=NEW_RUN)

    assert not tick.run_requests
    assert tick.cursor == NEW_RUN


def test_sensor_waits_for_forairtable_files_and_keeps_cursor():
    s3 = _sensor_s3([OLD_RUN, NEW_RUN], {OLD_RUN: _air_table_files(OLD_RUN)})

    tick = _tick(s3, cursor=OLD_RUN)

    assert not tick.run_requests
    assert tick.cursor == OLD_RUN


def test_sensor_requests_newest_complete_run_and_updates_cursor():
    s3 = _sensor_s3([OLD_RUN, NEW_RUN], {
        OLD_RUN: _air_table_files(OLD_RUN),
        NEW_RUN: _air_table_files(NEW_RUN),
    })

    tick = _tick(s3, cursor=OLD_RUN)

    assert len(tick.run_requests) == 1
    request = tick.run_requests[0]
    assert request.run_key == 'orange_ny_forecast_latest_2025-10-11T10-00-00_run8'
    assert request.tags['forecast_run_path'] == NEW_RUN
    assert tick.cursor == NEW_RUN


def test_email_forecast_available_skipped_when_recipients_unset(monkeypatch):
    sent = []
    monkeypatch.setattr(orange_ny, 'ORANGE_NY_EMAIL_TO', None)
    monkeypatch.setattr(orange_ny, 'send_email', lambda *a, **k: sent.append((a, k)) or True)

    result = email_forecast_available(_FakeS3([]), NEW_RUN, [f'{ORANGE_NY_FORECAST_LATEST_PATH}/FLU_forecast.csv'])

    assert result is False
    assert sent == []


def test_email_forecast_available_sends_links_to_orange_recipients(monkeypatch):
    sent = []

    def fake_send_email(subject, body, html_body=None, to=None):
        sent.append({'subject': subject, 'body': body, 'html_body': html_body, 'to': to})
        return True

    monkeypatch.setattr(orange_ny, 'ORANGE_NY_EMAIL_TO', 'a@orange.gov, b@orange.gov')
    monkeypatch.setattr(orange_ny, 'send_email', fake_send_email)
    key = f'{ORANGE_NY_FORECAST_LATEST_PATH}/FLU_forecast.csv'

    result = email_forecast_available(_FakeS3([]), NEW_RUN, [key])

    assert result is True
    assert len(sent) == 1
    assert sent[0]['to'] == 'a@orange.gov, b@orange.gov'
    assert sent[0]['subject'] == 'Orange County NY forecast available'
    assert f'FLU_forecast.csv: https://public.example/{key}' in sent[0]['body']
    assert f'<a href="https://public.example/{key}">FLU_forecast.csv</a>' in sent[0]['html_body']


class _FakeSMTP:
    servers = []

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.tls = False
        self.logged_in = None
        self.sent = []
        _FakeSMTP.servers.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starttls(self):
        self.tls = True

    def login(self, user, password):
        self.logged_in = (user, password)

    def send_message(self, msg, to_addrs=None):
        self.sent.append((msg, to_addrs))


def _configure_email(monkeypatch, enabled=True, to='sd@example.com'):
    _FakeSMTP.servers = []
    monkeypatch.setattr(sandiego_testing, 'EMAIL_ENABLED', enabled)
    monkeypatch.setattr(sandiego_testing, 'EMAIL_FROM', 'from@example.com')
    monkeypatch.setattr(sandiego_testing, 'EMAIL_PASSWORD', 'secret')
    monkeypatch.setattr(sandiego_testing, 'EMAIL_TO', to)
    monkeypatch.setattr(sandiego_testing, 'EMAIL_SMTP_SERVER', 'smtp.test')
    monkeypatch.setattr(sandiego_testing, 'EMAIL_SMTP_PORT', 587)
    monkeypatch.setattr(smtplib, 'SMTP', _FakeSMTP)


def test_send_email_to_overrides_email_to(monkeypatch):
    _configure_email(monkeypatch)

    ok = sandiego_testing.send_email('subj', 'body', to='a@orange.gov, b@orange.gov')

    assert ok is True
    server = _FakeSMTP.servers[0]
    assert server.tls is True
    assert server.logged_in == ('from@example.com', 'secret')
    msg, to_addrs = server.sent[0]
    assert to_addrs == ['a@orange.gov', 'b@orange.gov']
    assert msg['To'] == 'a@orange.gov, b@orange.gov'
    assert msg['Subject'] == 'subj'


def test_send_email_defaults_to_email_to_when_no_override(monkeypatch):
    _configure_email(monkeypatch, to='sd@example.com')

    ok = sandiego_testing.send_email('subj', 'body')

    assert ok is True
    _, to_addrs = _FakeSMTP.servers[0].sent[0]
    assert to_addrs == ['sd@example.com']


def test_send_email_skipped_when_disabled(monkeypatch):
    _configure_email(monkeypatch, enabled=False)

    ok = sandiego_testing.send_email('subj', 'body', to='a@orange.gov')

    assert ok is False
    assert _FakeSMTP.servers == []


def test_send_email_skipped_without_any_recipient(monkeypatch):
    _configure_email(monkeypatch, to=None)

    ok = sandiego_testing.send_email('subj', 'body')

    assert ok is False
    assert _FakeSMTP.servers == []


def test_send_email_returns_false_when_smtp_connection_fails(monkeypatch):
    _configure_email(monkeypatch)

    def failing_smtp(host, port):
        raise OSError('connection refused')

    monkeypatch.setattr(smtplib, 'SMTP', failing_smtp)

    assert sandiego_testing.send_email('subj', 'body', to='a@orange.gov') is False


def test_latest_asset_copies_then_emails_orange_recipients(monkeypatch):
    sent = []
    monkeypatch.setattr(orange_ny, 'ORANGE_NY_EMAIL_TO', 'a@orange.gov')
    monkeypatch.setattr(orange_ny, 'send_email', lambda *a, **k: sent.append(k) or True)
    s3 = _FakeS3(_air_table_files(NEW_RUN))
    context = build_asset_context(resources={'s3': s3})

    result = orange_ny_ili_forecast_latest(context, config=OrangeNyForecastLatestConfig(forecast_run_path=NEW_RUN))

    assert result['files'] == [
        f'{ORANGE_NY_FORECAST_LATEST_PATH}/FLU_forecast.csv',
        f'{ORANGE_NY_FORECAST_LATEST_PATH}/COVID_forecast.csv',
    ]
    assert len(sent) == 1
    assert sent[0]['to'] == 'a@orange.gov'


def test_latest_asset_succeeds_when_email_fails(monkeypatch):
    def failing_email(s3_resource, run_dir, copied):
        raise RuntimeError('smtp down')

    monkeypatch.setattr(orange_ny, 'email_forecast_available', failing_email)
    s3 = _FakeS3(_air_table_files(NEW_RUN))
    context = build_asset_context(resources={'s3': s3})

    result = orange_ny_ili_forecast_latest(context, config=OrangeNyForecastLatestConfig(forecast_run_path=NEW_RUN))

    assert len(result['files']) == 2
    assert len(s3.client.copies) == 2
