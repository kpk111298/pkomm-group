<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../brand/pkomm-motors/lockup-dark.svg">
  <img src="../../brand/pkomm-motors/lockup-light.svg" alt="Pkomm Motors" height="72">
</picture>

# Pkomm Motors

Five fictional car dealerships in Dallas, Chicago, Atlanta, Phoenix and Seattle, with a service bay at each. Part of [Pkomm Group](../../README.md). The data is simulated; the pipeline, tests and dashboard are real.

---

## What This Project Does

A dealer management system records each business day and delivers that day's files to a landing zone, the way a real DMS sends a nightly batch to S3. An auto loader checks each delivery against its control file and loads every file exactly once. dbt cleans, models and tests it before anything reaches the dashboard. Three rules hold it together:

- **Every file loads once, and only when it's complete.** No control file, no load. A file that doesn't match its checksum or row count sends the whole delivery to quarantine. A resend of the same files is skipped.
- **Bad data never reaches the dashboard.** A failing test stops the business tables, and the dashboard keeps the last good numbers.
- **A closed day stays closed.** Once a day has closed, a changed file for it is refused, and a test checks every build against the numbers recorded when it closed.

The warehouse isn't kept in git. It's rebuilt from the landing zone, and the repo holds code only.

**Live dashboard:** [pkomm-group.streamlit.app](https://pkomm-group.streamlit.app). Pick Executive, Branch manager or Salesperson, then open How it runs. Run the next day, press Break it, Rewrite the past, Send it twice or Cut a file short.

Or sign in by hand:
- Executive: `exec001` / `exec001`
- Branch Manager: `mgr001` through `mgr005` / same as username
- Salesperson: any salesperson ID from `EMP001` to `EMP035` / same as username

---

## Architecture
```
Dealer system (sources/dms)
One delivery per business day, seeded by the date, never rewritten
    ↓
Landing zone (S3 API: AWS S3, Cloudflare R2, or a local folder)
dms/business_date=YYYY-MM-DD/*.csv, closed by _control.json (rows, bytes, SHA-256)
    ↓
Auto loader (ingestion/autoload.py)
Complete deliveries only. Checksums and row counts checked. Each file once
Bad deliveries to quarantine/. Every outcome in control.file_loads
    ↓
Bronze layer (DuckDB)
Append-only, one batch per day: _batch_date, _ingested_at, _source_file
Closed days are refused (control.closed_days)
    ↓
Silver layer (dbt)
Cleaned, typed staging models. The newest version of each car wins
18 data tests, including the closed-days check
    ↓
Gold layer (dbt)
Daily sales, leaderboard, revenue vs target, inventory, service bay
6 more tests. A failing test upstream skips these (dbt build)
    ↓
Streamlit dashboard
Role based views, plus How it runs and Problems solved
```

---

## The dealer system

`sources/dms/dms.py` runs the dealership one day at a time from an opening lot on August 15, 2026. Each day is generated from its own seed (the date), so the same day always comes out the same. It delivers a day's files once and refuses to deliver that day again, unless it's told to resend.

It also behaves like a real dealership:

- Saturdays are the busiest day, and the last three days of a month see a push to hit targets
- No car sales on Sundays in Chicago (Illinois law) or Dallas, and the service bays close on Sundays
- Each branch has one salesperson who sells far more than the others
- A car is sold once, and cars that sit on the lot for more than 30 or 60 days are discounted
- New cars arrive on weekdays to keep each lot stocked

---

## The landing zone and the auto loader

Each night's delivery looks like this:

```
dms/business_date=2026-11-10/sales_transactions.csv
dms/business_date=2026-11-10/service_jobs.csv
dms/business_date=2026-11-10/vehicles.csv
dms/business_date=2026-11-10/_control.json     <- written last
```

The control file lists every file with its row count, size and SHA-256. It's the "done" signal: a delivery without one isn't finished, so the loader leaves it alone.

`ingestion/autoload.py` does the job Snowpipe does for S3:

| What arrives | What the loader does |
|---|---|
| A complete, new delivery | Checks every file, loads it, records each file in `control.file_loads` |
| Files without a control file yet | Waits |
| The same files sent again | Skips them, and records the skip |
| A file cut short, or a row count that doesn't match | Moves the whole delivery to `quarantine/` with the reason. Nothing from that night loads |
| A changed file for a closed day | Refuses it (problem 001) |
| A corrected file for a day that's still open | Loads it in place of the old one |

Where the landing zone lives is a setting:

| Setting | Meaning |
|---|---|
| `PKOMM_LANDING_BUCKET` | Bucket name. Not set means a local folder, `data/landing/` |
| `PKOMM_LANDING_ENDPOINT` | Leave out for AWS S3. For Cloudflare R2: `https://<account_id>.r2.cloudflarestorage.com` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION` | Read by boto3 the usual way. On Streamlit Cloud, from the app's secrets. Never in code |

The warehouse is a build output. `python -m orchestration.nightly rebuild` makes it again from the landing zone, and the dashboard does the same when it starts. Problem: [002, the warehouse lived in the code repo](../../problems/002-database-in-git). Design note: [0001](../../docs/decisions/0001-dealer-files-land-in-a-bucket.md). Runbook: [what to do when a delivery fails](../../problems/002-database-in-git/runbook.md).

---

## Closing a day

A business day closes once the next day has loaded and the build passed. At that moment the loader records each branch's units and revenue for it in `control.closed_day_totals`. From then on:

1. The loader refuses any changed file for that day, so bronze can't change.
2. The `closed_days_unchanged` test recounts every closed day from the cleaned sales on each build. A difference fails the test, and dbt skips every business table that depends on sales.
3. The business tables count "this month" and "the last 7 days" from the latest day in the data, not from the server's clock, so the same closed days give the same answer tomorrow.

Problem: [001, yesterday's sales changed overnight](../../problems/001-history-rewrites-itself).

---

## Tech Stack

| Layer | Technology |
|---|---|
| Source system | Python, Faker |
| Landing zone | S3 API through boto3 (AWS S3, Cloudflare R2), or a local folder |
| Loading | Auto loader with control files, checksums and a load history |
| Data Warehouse | DuckDB |
| Transformations | dbt Core, dbt-duckdb |
| Tests | dbt tests, pytest, moto (a local S3 API) |
| Dashboard | Streamlit, Plotly |
| Deployment | Streamlit Community Cloud |

---

## Data Model

**Reference tables:** locations, employees

**Daily tables:** sales_transactions, service_jobs, vehicles (one row per change to a car: arrived, sold)

**5 silver models:** fully typed and tested staging layers

**5 gold models:**
- `daily_sales_by_location`: revenue and unit trends per branch
- `salesperson_leaderboard`: ranked performance with commission tracking
- `revenue_vs_target`: monthly pacing against branch targets
- `inventory_status`: stock by make, status and location
- `service_center_utilization`: technician efficiency and revenue

---

## Data Quality

24 dbt tests covering:
- Primary key uniqueness
- Not null constraints on critical fields
- Accepted value validation
- Closed days matching the numbers recorded when they closed

The pipeline runs as one `dbt build`, so a table is tested before anything that depends on it gets built. If a test fails, the business tables are held back and the dashboard keeps the last good data. The How it runs tab shows this live: Break it plants 15 bad records and you can see which ones cleaning removes and which ones the tests stop.

Write-up: [Bad data will reach your raw layer. It just can't get past it.](https://pkomm.com/blog/stop-bad-data-before-the-dashboard/)

---

## Tests

```bash
python -m pytest -q
```

17 end-to-end tests. `test_closed_days.py` (8) builds the history from nothing in a temporary folder and checks that:

- the history builds and every dbt test passes
- the dealer system gives the same day every time, and never writes a day twice
- the next night closes yesterday and changes no closed day
- rerunning an open day replaces it instead of doubling it
- a closed day can't be loaded again
- a closed day changed behind the loader's back stops the business tables
- no business table reads the server's clock
- the dealership behaves like one: a car sells once, no Sunday sales in Illinois or Texas, Saturdays are busiest

`test_landing_zone.py` (9) runs against a real S3 API (moto) and checks that:

- the warehouse rebuilds from the bucket alone, and every file is in the load history once
- a rebuild from a local folder gives the same numbers as one from the bucket
- running the loader again loads nothing
- a delivery without its control file waits
- the same night sent twice loads once
- a file cut short in transit sends the whole delivery to quarantine, and a complete resend loads
- a control file with the wrong row count is caught
- a changed file for a closed day is refused, and the refusal is on record
- the warehouse isn't in git

---

## Running Locally
```bash
git clone https://github.com/kpk111298/pkomm-group
cd pkomm-group/divisions/pkomm-motors
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# The dealer system delivers its history to the landing zone, then the warehouse
# is rebuilt from it: auto load, dbt build, close the days
python -m orchestration.nightly history

# Rebuild the warehouse from the landing zone at any time
python -m orchestration.nightly rebuild

# One more night
python -m orchestration.nightly day 2026-11-14

# Use a real bucket instead of data/landing/ (AWS S3 shown; for R2 also set PKOMM_LANDING_ENDPOINT)
export PKOMM_LANDING_BUCKET=my-landing-bucket
python -m orchestration.nightly history

# Launch the dashboard
streamlit run dashboard/app.py
```
