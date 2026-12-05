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
| **Max 185 days per request** (stated by APCD for the interface; the endpoint itself returned a 365-day range, but we don't rely on that) | `fetch_apcd` rejects ranges of 0 or > 185 days before any network call. We pull one month at a time |
| One station and one parameter per call, ~3–5 s each | Pull per station, monthly; ~10 s per month for 3 stations |
| **Silent 10,000-row cap** (a 2-year request returned exactly 10,000 rows ending 2025-11-28) | `fetch_apcd` raises if a response has >= 10,000 rows. Monthly pulls never get near it |
| HTTP 204 + empty body when there is no data | Treated as `[]`. A 5xx with an empty body is an error (there was a bug here, covered by a test) |
| History depth differs per station: San Ysidro from ~2024-09-12, Nestor ~2024-10-07, Imperial Beach ~2024-12-24; nothing earlier (204) | Partitions start 2024-09 (`APCD_V2_EARLIEST`) |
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

## Timestamps — verified

Legacy `process_csv_files` took the hour columns as Pacific *standard* time and added `dst()` so the ISO string
carried the local offset. v2 does the same (`APCD_V2_TIME_MODE=lst`, the default): hour N of date D = D + N hours at
UTC-8, written as an ISO string in `America/Los_Angeles` (a summer hour 0 shows `01:00-07:00`).
`APCD_V2_TIME_MODE=local` (wall-clock labels) exists but is **not** what the feed does.

Verified 2026-12-05 against the legacy raw files (see "Legacy comparison"): at shift 0, 99.9% of 3,897 PDT rows and
99.4% of 5,332 PST rows are equal; at ±1 h only ~12%. So the convention holds across DST.

On days where a station/parameter has exactly 24 rows but the labels are not 0..23 (DST days), the hour is taken from
row position instead of the label and `time_quality = dst_label_repaired`. Normal days are `ok`.

## S3 layout (parallel path)

```
tijuana/sd_apcd_air_v2/raw/{YYYY}/{YYYY-MM}/{site}_{param}.json   raw API response, per station
tijuana/sd_apcd_air_v2/monthly/{YYYY-MM}.csv                       normalized month from the endpoint (source = sdapcd_endpoint)
tijuana/sd_apcd_air_v2/legacy_import/monthly/{YYYY-MM}.csv         one-off import of the legacy archive (source = legacy_archive)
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
| `apcd_v2/monthly_raw` | monthly from 2024-09 (`end_offset=1`, so the in-progress month is a valid partition) | `apcd_v2_monthly` daily 03:15: current month, plus previous month on days 1–7 |
| `apcd_v2/yearly_all` → `apcd_v2/yearly_h2s` | yearly from 2023 (`APCD_V2_YEARLY_EARLIEST`) | `apcd_v2_yearly` daily 03:45: current year |
| `apcd_v2/all` (all + h2s_all) | none | `apcd_v2_all` daily 04:15 |
| `apcd_v2/current` (+ freshness check, 3 h) | none | `apcd_v2_current` hourly at :40 (source refreshes ~:28) |

Backfill: materialize `monthly_raw` for all partitions 2024-09 → now (~28 months x ~13 s), then `yearly_all`/`yearly_h2s` for 2024–2026, then `all`.

Not ported to v2 (on purpose, to avoid duplicate alerts while both run): the Slack H2S warnings (`apcd/h2s_warnings`),
`subset_h2s_s02` and the airnow `locations` asset. v2 takes lat/long from the feed.

## Legacy comparison (2026-12-05)

v2 backfilled for 2024-09 → 2026-12 (28 monthly partitions, 3 yearly, `all`); `APCD_V2_PROMOTE` off, nothing under
`latest/` modified. Legacy baseline = every legacy raw daily file since 2024-10-01 parsed with the legacy
`process_csv_files` (168 files, 9,740 H2S rows). Scripts were throwaway; the method is: join on (SiteName, UTC instant),
compare `Result`, test time shifts.

| Check | Result |
|---|---|
| Rows joined (non-null both sides) | 9,229; **99.6% equal** at shift 0 |
| Timestamp convention | confirmed `lst` (see above) |
| Months with legacy rows | 2024-10..12, 2025-12, 2026-02..06, 2026-08: all 99.8–100% equal except 2025-12 |
| 2025-12 (85.9%) | 30 rows, all SAN YSIDRO on 2025-12-06: v2 is exactly **+0.1 ppb** on every differing hour. Looks like a later revision at the source; other sites that day match. Unexplained, low impact |
| Legacy rows absent from v2 | 41 since 2024-10 (Mar 4/23/24 and Apr 8/20/22 2026): ~35 carry real numbers. The new feed **drops some hours legacy had**; ~6 are `M` (missing) |
| v2 rows absent from legacy | thousands: the legacy raw archive has only **3 files for all of 2025** and 73 for 2026, so v2 fills a large hole |
| Pre-feed history | legacy raw has 365 files (2023) + 366 (2024) but the endpoint has nothing before 2024-09-12 |

Qualifiers: legacy `Original Value` has `M` (455 rows) and one `P`; v2 gives null `Value` instead, and has no qualifier.

## Legacy import (2026-12-05)

The endpoint has nothing before ~2024-09-12, so the legacy archive is the only source for earlier history.
`scripts/import_apcd_legacy_to_v2.py` parses the legacy raw files (2023-01-01 → 2024-12-31, 731 files) with the legacy
parser, keeps H2S at the three v2 stations, and keeps only rows **strictly earlier than the first row the endpoint serves
for that station** (the endpoint wins wherever it has data). It writes `legacy_import/monthly/*.csv` with
`source = legacy_archive`. The aggregators (`yearly_all`, `yearly_h2s`, `all`) read both prefixes and drop duplicate
(station, instant) rows keeping the endpoint's. Idempotent; run it after the monthly backfill; it never touches `latest/`.

Result: 7,139 rows, **all San Ysidro, 2023-11-20 → 2024-09-12**. Nestor and Imperial Beach have no legacy rows before their
feed starts (those sensors came online later), so there is nothing to import for them. Validation:

| Check | Result |
|---|---|
| Pre-feed window (< 2024-09-12 19:00Z), v2 vs the legacy yearly h2s outputs production used | 7,139 vs 7,139 rows, none missing/extra; 100% of the 6,423 non-null values identical |
| All of 2023 + 2024: legacy yearly rows present in v2 | 11,816 of 11,816; 99.9% equal; v2 has 223 more rows (feed has Imperial Beach from Dec 2024) |
| Duplicates (site, instant) in `all` | 0 |
| Seam at 2024-09-12 11:00 → 12:00 PDT | continuous, no gap or overlap |
| `h2s_all` columns | exactly the legacy set |
| Remaining gap | **2026-01-08 → 2026-01-30** (548 h) at all three stations: it is in the endpoint and the legacy archive has nothing for it either |

Not imported, by decision (2026-12-05): the 33 hours in Mar/Apr 2026 that the legacy archive has and the endpoint dropped,
and legacy pollutants/stations other than H2S at the three sites. **Do not gap-fill from legacy**: v2 is the endpoint's
record after its start date. The dropped hours (27 real values, 6 `M`) are:
Mar 4 19:00 (all 3 sites); Mar 23 22:00-23:00 and Mar 24 00:00-02:00, 04:00-06:00 (Imperial Beach and San Ysidro; Nestor `M`);
Apr 8 13:00, Apr 20 12:00, Apr 22 09:00 (all 3 sites). Times are Pacific wall clock. None exceeded 19.1 ppb.

**Bug found while doing this:** `_read_monthly` read each monthly CSV with its own type inference, so numeric-only months
gave a float `Original Value` and months containing `M` or `.9` gave strings; concatenated, the mixed column could not be
written to parquet. Text-like columns are now read as strings.

## Cutover: legacy assets now run on the v2 feed (2026-12-05)

The legacy `apcd/*` assets keep their keys, schemas, S3 paths and triggers, so everything downstream (HYSPLIT, the portal,
Slack alerts) is untouched, but their data now comes from the v2 assets. **This is the promotion path.**

| Legacy asset | Now reads | Trigger | Writes (unchanged paths) |
|---|---|---|---|
| `apcd/current_apcd` | `apcd_v2/current` + `apcd/locations` | eager (v2 `current` refreshes hourly at :40) | `output/current`, `output/lastvalue_h2s` |
| `apcd/h2s_warnings` (Slack) , `apcd/hs2_latest` | `apcd/current_apcd` (unchanged code) | eager | `output/warnings/h2s`, `output/hs2_current`, `hs2_lastday` |
| `apcd/all_sd_airquality` | `apcd_v2/all` (current-year slice, as the legacy "all" was) | eager (v2 `all` runs daily 04:15) | `output/yearly/all/{year}`, `output/all` |
| `apcd/subset_h2s_s02` | `all_sd_airquality` (unchanged); SO2 branch now skipped when empty | eager | `latest/.../h2s/apcd_h2s_latest.*`, `output/h2s_30days` |
| `apcd/yearly_aggregated_all` | `apcd_v2/yearly_all` (same year) | eager | `output/yearly/all/{year}` |
| `apcd/yearly_aggregated_h2s` -> `apcd/h2s_all` | unchanged code, fed by the above | eager | `latest/tijuana/sd_apcd_air/h2s/apcd_h2s_{year}.*`, `latest/.../h2s_all/` |

HYSPLIT `modeldata_h2s` still depends on `apcd/yearly_aggregated_h2s` and reads `latest/tijuana/sd_apcd_air/h2s/*.parquet`,
so it needs no change. The legacy yearly partitions exclude the in-progress year (as before): the current year reaches HYSPLIT
through `apcd_h2s_latest`, and its `apcd_h2s_{year}` file appears when the year closes.
`daily_raw_download` has no automation any more (dead source). Legacy schedules stay unregistered (they were what polled the dead feed).

Tests: `tijuana/tests/test_apcd_legacy_adapters.py` runs the real legacy asset functions against a fake S3 and asserts the
schemas, the output paths (incl. `latest/tijuana/sd_apcd_air/h2s/apcd_h2s_2025.parquet`) and the HYSPLIT column contract.

**`APCD_V2_PROMOTE` is now redundant: leave it off.** It makes v2's own `yearly_h2s`/`all` also write to the latest paths; with the
adapters above that would be a second writer (and would add an in-progress `apcd_h2s_{current year}` file the legacy flow doesn't).

**Column contract.** HYSPLIT `modeldata_h2s` drops a fixed list of columns by name (`Original Value`, `Icons`, `level`,
`Parameter`, `LongName`, `Site Name`, `Latitude`, `Longitude`, `AgencyName`) and reads `SiteName`, `Result`, `Qualifier`,
`Date with time`; a missing one is a `KeyError`, an extra one leaks into the model frame. The legacy assets produce it by
reducing v2 frames to the legacy columns (`apcd_v2.to_legacy_columns`) and merging with `apcd/locations`.

### Behaviour changes to know about before deploying
1. **Scope is H2S only, by decision (2026-12-05).** The feed's station list (`apcdairdatadropdown.json`) has exactly three H2S
   sensors (San Ysidro `1025`, Nestor `6504`, Imperial Beach `6505`), all configured, so v2 covers every H2S sensor. Other
   pollutants/sites (ozone, SO2, PM, El Cajon...) are deliberately not pulled, and the `s02` output is retired.
   (Original note:) **Scope shrinks to what v2 pulls.** The old feed carried every pollutant at every site; v2 pulls only `TARGETS`
   (H2S at Nestor, Imperial Beach, San Ysidro). So `output/current`, `output/all` and `lastvalue_h2s` now hold H2S at those three
   sites only, and `output/s02` stops updating (skipped, not failed). To restore other pollutants/sites, extend `apcd_v2.TARGETS`
   (and `PARAMETERS`), then re-run the v2 backfill.
2. **Slack alert burst on the first run.** `h2s_warnings` alerts on rows newer than its own previous output's newest row. After
   the long outage that row is old, so the first run alerts every >= 30 ppb hour in v2 `current`'s 3-day window.
3. **Empty upstream fails loudly.** `current_apcd` ("No data for today") and `all_sd_airquality` (v2 `all` empty / no current-year rows)
   raise instead of returning an empty frame.
4. **Automation sensor required.** The chain only runs if Dagster's automation (declarative) sensor is on in the deployment; the v2
   schedules (default RUNNING) drive the sources.

Checklist:
1. ~~Backfill v2; timestamp convention; compare to legacy; import pre-feed history~~ done (above).
2. ~~Stop legacy schedules / dead-feed automation~~ done. Schedules in this repo have no `default_status` unless set, so they are
   STOPPED unless switched on in the UI; the four v2 schedules are `default_status=RUNNING`.
3. ~~Re-point legacy assets at v2~~ done (this section).
4. On deploy: confirm the v2 schedules show as running and the automation sensor is on; watch the first `apcd_v2_current` ->
   `apcd/current_apcd` -> `h2s_warnings` cycle (point 2 above) and the 04:15 `all` -> `all_sd_airquality` -> `subset_h2s_s02` cycle.
5. Materialize legacy `apcd/yearly_aggregated_all` + `yearly_aggregated_h2s` for 2023, 2024 and 2025 (and `apcd/h2s_all`) once, to
   rewrite those years from v2 (2023 - 2024-09 come from the legacy import); then run `modeldata_h2s` and check its row counts.
6. Later: delete legacy `daily_raw_download`, `day`, `files_root`, `process_csv_files`, the import script, once nothing depends on them.

## Known gaps / follow-ups
- `tijuana/pyproject.toml` does not declare `duckdb`, though `hysplit_forecasting.py` imports it (works under `uv sync --all-packages`).
- Tests use a fake S3 (no real-S3 test of the Dagster wiring beyond the manual backfill run).
- `final_data` was 0 on every row seen; semantics unknown. The +0.1 revision on 2025-12-06 suggests values can change after the fact.
