# APCD air data v2 — implementation notes

The legacy feed (`http://jtimmer.digitalspacemail17.net/data/`, `yesterday_YYYYMMDD.CSV`) is offline.
v2 pulls from the new APCD data page instead and runs **in parallel** with the legacy assets until we cut over.

Code:
- `workflows/tijuana/src/tijuana/utils/apcd_v2.py` — fetch + normalize (no Dagster imports)
- `workflows/tijuana/src/tijuana/assets/sd_apcd_v2.py` — assets, schedules, freshness check
- `workflows/tijuana/tests/test_apcd_v2.py` — unit tests (no network)

## The data source

Page: <https://www.sdapcd.org/content/sdapcd/apcd-air-data.html?parameter=42402&station=6504&fromDate=2026-12-04&toDate=2026-12-05>

The page is a front end over a JSON endpoint, so **no Playwright and no DataTables CSV download is needed**:

```
GET https://www.sdapcd.org/bin/apcdsd/apcd-air-data?parameter=<code>&station=<site_id>&fromDate=YYYY-MM-DD&toDate=YYYY-MM-DD
```

(the bare path 301-redirects to `...apcd-air-data.html?...`; `requests` follows it and gets `application/json`)

Each row: `Date`, `Date_Time` (`2026-12-03 00:00:00.0`), `Value`, `Averaging_Period` (`1 HOUR`), `Units`,
`Parameter`, `Parameter_Code`, `Station`, `site_id`, `Lat`, `Long`, `final_data`, `Order`, `Hide`.

Other useful URLs:
- `/content/dam/sdapcd/apcdairdatadropdown.json` — every station / parameter code / unit (1,295 rows)
- `/content/dam/sdapcd/apcdairjobtime.json` — `{"lastRun":"20261205 07:28:34"}`, last data refresh (local time)

### Behaviours observed (2026-12-05)

| Behaviour | Consequence |
|---|---|
| One station and one parameter per call, ~3–5 s each | Pull per station, monthly; ~10 s per month for 3 stations |
| **Silent 10,000-row cap** (a 2-year request returned exactly 10,000 rows ending 2025-11-28) | `fetch_apcd` raises if a response has >= 10,000 rows. Monthly pulls never get near it |
| HTTP 204 + empty body when there is no data | Treated as `[]`. A 5xx with an empty body is an error (there was a bug here, covered by a test) |
| History starts ~2024-10-07 (June 2024 and earlier = 204) | Partitions start 2024-10 (`APCD_V2_EARLIEST`) |
| Source has genuine gaps (March 2026: 1, 3 and 5 hours missing on Mar 4, 23, 24; Nestor has many null values) | Not repaired. Null `Value` is kept as null |
| `final_data` was 0 on every row of a recent month | Meaning unknown (provisional vs validated?). Kept as a column; the monthly schedule re-pulls the previous month for the first 7 days in case values get revised |
| Dropdown says H2S units are "Parts per million"; the data rows say "Parts per billion" | Data rows win; thresholds in `h2s_guidance` are ppb |
| **DST transition hour labels are wrong**: 2026-03-08 has 24 rows labelled `00,01,03,03,04…` | See "Timestamps" |

## Stations and parameters

Configured in `apcd_v2.TARGETS` (site, parameter): H2S (`42402`) at

| site_id | Feed name | Legacy `SiteName` (kept for joins/alerts) |
|---|---|---|
| 6504 | Nestor – Berry Elementary School | `NESTOR - BES` |
| 6505 | Imperial Beach Civic Center | `IB CIVIC CTR` |
| 1025 | San Ysidro | `SAN YSIDRO` |

To add a station/pollutant: add the pair to `TARGETS` and, for a new pollutant, a legacy label to `PARAMETERS`
(SO2 `42401`, ozone `44201` are already mapped; El Cajon stations `0003`, `1018`, `1022` carry SO2/ozone/PM).
Parameter codes and which stations carry them are in the dropdown JSON.

## Timestamps — OPEN QUESTION, verify before cutover

Legacy `process_csv_files` took the hour columns as Pacific *standard* time and added `dst()` so the ISO string
carried the local offset. v2 defaults to the same (`APCD_V2_TIME_MODE=lst`): hour N of date D =
D + N hours at UTC-8, written as an ISO string in `America/Los_Angeles` (so a summer hour 0 shows `01:00-07:00`).
`APCD_V2_TIME_MODE=local` treats the labels as wall-clock time instead.

We have **not** confirmed which convention the new feed uses. To settle it, diff v2 against the legacy-derived
data for an overlapping period (2024-10 → the date the archive went offline), ideally across a DST change and
around a known H2S event, and look for a constant 1 h shift in summer.

On days where a station/parameter has exactly 24 rows but the labels are not 0..23 (DST days), the hour is taken from
row position instead of the label and `time_quality = dst_label_repaired`. Normal days are `ok`.

## S3 layout (parallel path)

```
tijuana/sd_apcd_air_v2/raw/{YYYY}/{YYYY-MM}/{site}_{param}.json   raw API response, per station
tijuana/sd_apcd_air_v2/monthly/{YYYY-MM}.csv                       normalized month  (source for everything below)
tijuana/sd_apcd_air_v2/output/yearly/all/{YYYY}/apcd_all_{YYYY}.{csv,parquet}
tijuana/sd_apcd_air_v2/output/yearly/h2s/{YYYY}/apcd_h2s_{YYYY}.{csv,parquet,geojson}
tijuana/sd_apcd_air_v2/output/all/all.{csv,parquet}
tijuana/sd_apcd_air_v2/output/h2s_all/h2s_all.{csv,parquet,geojson}
tijuana/sd_apcd_air_v2/output/current.{csv,json}          last 3 days
tijuana/sd_apcd_air_v2/output/hs2_current.*, hs2_lastday.* latest value per site / last days of H2S
```

`APCD_V2_ROOT` overrides the prefix.

## Dagster

Asset keys use prefix `apcd_v2` (functions are named `v2_*` so they don't collide with legacy ones in the package namespace).

| Asset | Partitions | Schedule (America/Los_Angeles) |
|---|---|---|
| `apcd_v2/monthly_raw` | monthly from 2024-10 | `apcd_v2_monthly` daily 03:15: current month, plus previous month on days 1–7 |
| `apcd_v2/yearly_all` → `apcd_v2/yearly_h2s` | yearly | `apcd_v2_yearly` daily 03:45: current year |
| `apcd_v2/all` (all + h2s_all) | none | `apcd_v2_all` daily 04:15 |
| `apcd_v2/current` (+ freshness check, 3 h) | none | `apcd_v2_current` hourly at :40 (source refreshes ~:28) |

Backfill: materialize `monthly_raw` for all partitions 2024-10 → now (~14 months x ~10 s), then `yearly_all`/`yearly_h2s` for 2024–2026, then `all`.

Not ported to v2 (on purpose, to avoid duplicate alerts while both run): the Slack H2S warnings (`apcd/h2s_warnings`),
`subset_h2s_s02` and the airnow `locations` asset. v2 takes lat/long from the feed.

## Cutover to `latest/tijuana/sd_apcd_air`

`APCD_V2_PROMOTE=true` makes `yearly_h2s` and `all` *also* write to the latest paths:

- `latest/tijuana/sd_apcd_air/h2s/apcd_h2s_{YYYY}.*`  ← what HYSPLIT `modeldata_h2s` reads (`h2s/*.parquet`)
- `latest/tijuana/sd_apcd_air/h2s_all/h2s_all.*`

(`LATEST_BASEPATH` env, default `latest`, is applied by `store_assets`.)

**Column contract.** HYSPLIT `modeldata_h2s` drops a fixed list of columns by name (`Original Value`, `Icons`, `level`,
`Parameter`, `LongName`, `Site Name`, `Latitude`, `Longitude`, `AgencyName`) and reads `SiteName`, `Result`, `Qualifier`,
`Date with time`; a missing one is a `KeyError`, an extra one leaks into the model frame. So the v2 H2S outputs carry
exactly the legacy yearly-h2s columns (`apcd_v2.LEGACY_H2S_COLUMNS` + `geometry`, `aggregation_year`, `date_processed`).
Extra feed fields (`Units`, `final_data`, `time_quality`, `site_id`, `Date_Time`) exist only in the `all` outputs.
There is a test (`test_h2s_columns_exactly_legacy`) guarding this.

Checklist before flipping `APCD_V2_PROMOTE`:
1. Backfill v2 and resolve the timestamp question above.
2. Compare v2 vs legacy H2S for the overlap (row counts per site/month, values, hour alignment).
3. Stop the legacy schedules `apcd_all`, `apcd_yearly_aggregation` (they would overwrite the same latest paths) and
   decide what to do with `apcd_current`, `apcd/h2s_warnings`, `apcd/hs2_latest` (they read `apcd/current_apcd`, which depends on the offline feed).
4. Flip the flag, materialize `yearly_h2s` for each year and `all`, then run `modeldata_h2s` and check its row counts.
5. Port the Slack warnings to v2 `current` (or re-point `apcd/h2s_warnings`).
6. Remove legacy `daily_raw_download`, `day`, `files_root`, `process_csv_files` once nothing depends on them.

## Known gaps / follow-ups
- `tijuana/pyproject.toml` does not declare `duckdb`, though `hysplit_forecasting.py` imports it (works under `uv sync --all-packages`).
- No S3-backed test of the assets yet; unit tests cover fetch/normalize/H2S schema only.
- `final_data` semantics and the timestamp convention are unverified (above).
