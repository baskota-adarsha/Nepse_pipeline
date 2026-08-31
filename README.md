# NEPSE Data Pipeline

![Pipeline Status](https://github.com/baskota-adarsha/Nepse_pipeline/actions/workflows/daily_pipeline.yml/badge.svg)

An end-to-end data engineering pipeline that ingests daily stock price data
from the Nepal Stock Exchange (NEPSE), transforms it into analysis-ready
tables, and validates data quality automatically — every trading day,
running on a fully automated schedule with zero manual intervention.

## Why this project

Most portfolio projects use static Kaggle CSVs. This one uses live,
real-world, locally-relevant data (NEPSE), and demonstrates the full
lifecycle a Data Engineer is actually responsible for: ingestion,
orchestration, transformation, testing, and observability.

## See it running

**Live GitHub Actions pipeline** (runs daily, Mon-Fri, fully automated):
[View recent runs →](https://github.com/baskota-adarsha/Nepse_pipeline/actions)

### Airflow orchestration (local development/demo)

![Airflow DAG Graph](docs/screenshots/airflow_dag_graph.png)
_Task dependency graph: ingestion → dbt run → dbt test, all passing._

![Airflow Run History](docs/screenshots/airflow_run_history.png)
_Multiple successful scheduled runs over time._

### GitHub Actions (production scheduler)

![GitHub Actions Success](docs/screenshots/github_actions_success.png)
_Daily automated run: ingestion, dbt transformations, and all 6 data quality tests passing._

### dbt lineage graph

![dbt Docs Lineage](docs/screenshots/dbt_lineage_graph.png)
_Auto-generated lineage: raw source → staging → 3 mart models._

### Real output

![Top Movers Query](docs/screenshots/top_movers_query.png)
_Live query result from `marts.mart_top_movers` — real NEPSE data, not mocked._

## Architecture

```
NEPSE API  →  Python ingestion  →  raw.daily_prices (Supabase Postgres)
                                          │
                                          ▼
                              dbt: staging (stg_nepse_prices)
                                          │
                                          ▼
                    dbt: marts (daily_returns, top_movers, moving_averages)
                                          │
                                          ▼
                    dbt tests (not_null, unique_combination_of_columns,
                                accepted_values) — 6 tests, all passing
```

**Orchestration:** two layers, an intentional architecture choice matching
how real teams often split dev/demo tooling from production scheduling:

- **Airflow** (`airflow/dags/nepse_pipeline_dag.py`) — runs locally via a
  native install (WSL2/Ubuntu), used to design and demo the task
  dependency graph, retries, and orchestration logic a production team
  would rely on.
- **GitHub Actions** (`.github/workflows/daily_pipeline.yml`) — the
  lightweight scheduler that actually runs this pipeline daily in
  production, independent of any local machine being on. Same ingestion
  script, same dbt project, different scheduler — zero infrastructure cost.

## Stack

| Layer          | Tool                                                                  |
| -------------- | --------------------------------------------------------------------- |
| Ingestion      | Python, `nepse_scraper`                                               |
| Storage        | PostgreSQL (Supabase)                                                 |
| Orchestration  | Apache Airflow (local dev/demo), GitHub Actions (production schedule) |
| Transformation | dbt                                                                   |
| Data quality   | dbt tests (`dbt_utils`, built-in generic tests) — 6 tests             |
| Reliability    | Retry logic, DB reconciliation checks, ingestion audit log table      |
| Docs           | dbt-generated docs site (lineage graph, column-level descriptions)    |

## Data model

- `raw.daily_prices` — one row per (trade_date, symbol), loaded as-is from NEPSE.
- `raw.ingestion_audit` — audit trail of every ingestion run: records extracted,
  normalized, loaded, execution time, and status (success/warning/failed).
- `staging.stg_nepse_prices` — typed, cleaned, junk rows filtered.
- `marts.mart_daily_returns` — daily % change per stock vs previous close.
- `marts.mart_top_movers` — top 10 gainers/losers per trading day.
- `marts.mart_moving_averages` — 7-day and 30-day rolling average close price.

## Data quality checks

- `not_null` on trade_date, symbol, close_price
- `unique_combination_of_columns` on (trade_date, symbol) — enforced across
  staging AND all three mart models, so duplicates are caught anywhere in
  the pipeline, not just at the source
- `accepted_values` on mover_type (top_gainer / top_loser only)
- DB reconciliation check on every ingestion run — compares records scraped
  vs. records actually persisted, logs a WARNING status on any mismatch

Run `dbt test` to see all 6 checks execute against the latest data.

## Running it yourself

```bash
# 1. Ingestion
cd ingestion
python -m venv venv && source venv/bin/activate   # or venv\Scripts\activate on Windows
pip install -r requirements.txt
cp ../.env.example ../.env   # fill in your Supabase connection string
python fetch_nepse_data.py --date 2026-08-27   # or omit --date for latest available

# 2. Transformation
cd ../dbt_project
cp profiles.yml.example profiles.yml   # fill in real Supabase credentials
dbt deps
dbt run
dbt test
dbt docs generate && dbt docs serve   # view the lineage graph locally

# 3. Orchestration (optional — local Airflow, native install via WSL2/Ubuntu on Windows)
export AIRFLOW_HOME="$(pwd)/../airflow"
pip install apache-airflow==2.10.4 --constraint <airflow-constraints-url>
pip install dbt-postgres psycopg2-binary python-dotenv nepse-scraper
airflow standalone
# open http://localhost:8080 (or configured port), trigger nepse_daily_pipeline manually
```

## Production deployment

The pipeline runs automatically every trading day via GitHub Actions —
no server, no always-on infrastructure, no cost. See
`.github/workflows/daily_pipeline.yml`. Credentials are injected via
GitHub Secrets at runtime; nothing sensitive is committed to the repo.

## Status

✅ Fully operational — running daily in production via GitHub Actions.
Airflow orchestration built and demoed locally. See commit history for
build progress.

## Notes on data source

Uses the unofficial `nepse_scraper` Python package to talk to NEPSE's
endpoints, since NEPSE does not publish an official public API. This is for
educational/portfolio purposes only, not commercial use.
