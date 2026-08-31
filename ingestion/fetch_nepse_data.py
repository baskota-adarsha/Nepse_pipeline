import os
import sys
import logging
import time
import argparse
from datetime import datetime, timezone
from contextlib import closing
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from nepse_scraper import NepseScraper

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("nepse_ingestion")

SUPABASE_DB_URL = os.environ.get("SUPABASE_DB_URL")

if not SUPABASE_DB_URL:
    logger.error("SUPABASE_DB_URL environment variable not set. Exiting.")
    sys.exit(1)


def fetch_today_prices(business_date: str | None = None) -> list[dict]:
    label = business_date or "latest available"
    logger.info(f"Connecting to NEPSE and fetching price data for {label}...")
    scraper = NepseScraper(verify_ssl=False)
    try:
        raw_data = scraper.get_today_price(business_date=business_date)
    except Exception as e:
        logger.error(f"Failed to fetch data from NEPSE: {e}")
        raise

    if not raw_data:
        logger.warning(f"No records returned from NEPSE for {label}. Market may be closed that day.")
        return []

    logger.info(f"Fetched {len(raw_data)} records from NEPSE.")
    return raw_data


def normalize_records(records: list[dict]) -> list[tuple]:
    normalized = []
    for r in records:
        try:
            normalized.append(
                (
                    r.get("businessDate"),
                    r.get("symbol"),
                    r.get("securityName"),
                    r.get("openPrice"),
                    r.get("highPrice"),
                    r.get("lowPrice"),
                    r.get("closePrice") or r.get("lastUpdatedPrice"),
                    r.get("totalTradedQuantity"),
                    r.get("totalTradedValue"),
                    r.get("previousDayClosePrice"),
                    r.get("totalTrades"),
                    r.get("averageTradedPrice"),
                    r.get("marketCapitalization"),
                    r.get("fiftyTwoWeekHigh"),
                    r.get("fiftyTwoWeekLow"),
                    datetime.now(timezone.utc).isoformat()
                )
            )
        except Exception as e:
            logger.warning(f"Skipping malformed record: {r} ({e})")
            continue
    return normalized


CREATE_RAW_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.daily_prices (
    id BIGSERIAL PRIMARY KEY,
    trade_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    security_name TEXT,
    open_price NUMERIC,
    high_price NUMERIC,
    low_price NUMERIC,
    close_price NUMERIC,
    total_traded_quantity NUMERIC,
    total_traded_value NUMERIC,
    previous_close NUMERIC,
    total_trades NUMERIC,
    average_traded_price NUMERIC,
    market_capitalization NUMERIC,
    fifty_two_week_high NUMERIC,
    fifty_two_week_low NUMERIC,
    ingested_at TIMESTAMP WITH TIME ZONE NOT NULL,
    UNIQUE (trade_date, symbol)
);

CREATE TABLE IF NOT EXISTS raw.ingestion_audit (
    job_id BIGSERIAL PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    business_date DATE,
    extracted_count INT NOT NULL,
    normalized_count INT NOT NULL,
    db_row_count_after INT NOT NULL,
    status TEXT NOT NULL,
    error_message TEXT,
    execution_time_ms INT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
"""

INSERT_SQL = """
INSERT INTO raw.daily_prices (
    trade_date, symbol, security_name, open_price, high_price,
    low_price, close_price, total_traded_quantity, total_traded_value,
    previous_close, total_trades, average_traded_price, market_capitalization,
    fifty_two_week_high, fifty_two_week_low, ingested_at
)
VALUES %s
ON CONFLICT (trade_date, symbol) DO UPDATE SET
    close_price = EXCLUDED.close_price,
    high_price = EXCLUDED.high_price,
    low_price = EXCLUDED.low_price,
    total_traded_quantity = EXCLUDED.total_traded_quantity,
    total_traded_value = EXCLUDED.total_traded_value,
    total_trades = EXCLUDED.total_trades,
    average_traded_price = EXCLUDED.average_traded_price,
    market_capitalization = EXCLUDED.market_capitalization,
    ingested_at = EXCLUDED.ingested_at;
"""

AUDIT_INSERT_SQL = """
INSERT INTO raw.ingestion_audit (
    pipeline_name, business_date, extracted_count, normalized_count, 
    db_row_count_after, status, error_message, execution_time_ms
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
"""


def _write_audit_log(business_date, extracted_count, normalized_count, db_count, status, error_msg, execution_time_ms):
   
    try:
        with closing(psycopg2.connect(SUPABASE_DB_URL)) as conn:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(CREATE_RAW_TABLE_SQL)  # ensures audit table exists even if main pipeline never got that far
                    cur.execute(
                        AUDIT_INSERT_SQL,
                        (
                            "nepse_daily_ingestion",
                            business_date,
                            extracted_count,
                            normalized_count,
                            db_count,
                            status,
                            error_msg,
                            execution_time_ms,
                        ),
                    )
        logger.info(f"Ingestion audit log updated (status={status}).")
    except Exception as audit_err:
        logger.error(f"Failed to log audit details: {audit_err}")


def execute_pipeline(business_date: str | None = None) -> None:
    start_time = time.time()
    status = "SUCCESS"
    error_msg = None
    extracted_count = 0
    normalized_count = 0
    db_count = 0
    actual_trade_date = business_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    try:
        records = fetch_today_prices(business_date=business_date)
        extracted_count = len(records)
        rows = normalize_records(records)
        normalized_count = len(rows)

        if normalized_count > 0:
            actual_trade_date = rows[0][0]

        with closing(psycopg2.connect(SUPABASE_DB_URL)) as conn:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(CREATE_RAW_TABLE_SQL)
                    if rows:
                        execute_values(cur, INSERT_SQL, rows)

                    cur.execute(
                        "SELECT COUNT(*) FROM raw.daily_prices WHERE trade_date = %s;",
                        (actual_trade_date,)
                    )
                    db_count = cur.fetchone()[0]

            if normalized_count != db_count:
                status = "WARNING"
                error_msg = f"Discrepancy detected! Normalized: {normalized_count}, DB count for {actual_trade_date}: {db_count}"
                logger.warning(error_msg)
            else:
                logger.info(f"Reconciliation successful. Scraped count ({normalized_count}) matches DB count ({db_count}).")

    except Exception as e:
        status = "FAILED"
        error_msg = str(e)
        logger.error(f"Pipeline execution failed: {e}")
        raise

    finally:
   
        execution_time_ms = int((time.time() - start_time) * 1000)
        _write_audit_log(
            actual_trade_date, extracted_count, normalized_count,
            db_count, status, error_msg, execution_time_ms
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest NEPSE daily price data with audit logging.")
    parser.add_argument(
        "--date",
        dest="business_date",
        default=None,
        help="Business date to fetch, format YYYY-MM-DD. Defaults to latest available trading day.",
    )
    args = parser.parse_args()
    execute_pipeline(business_date=args.business_date)