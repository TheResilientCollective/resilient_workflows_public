import pandas as pd

from sim.assets.orange_ny_epidemiology_forecasts import to_simulator_frame, SIMULATOR_COLUMNS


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
