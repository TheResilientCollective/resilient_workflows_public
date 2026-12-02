import pandas as pd

from sim.assets.sandiego_epidemiology_testing_forecasts import to_simulator_frame, SIMULATOR_COLUMNS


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
