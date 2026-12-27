"""
SEC EDGAR Pipeline: Pull annual capex + revenue from 10-K filings.

Replaces hardcoded AI_CAPEX in config.py with authoritative SEC data.
Runs quarterly to pick up each company's new 10-K within 3 months of filing.

Data source: SEC EDGAR Company Facts API (free, no auth key required).
  https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json

Writes to S3: fundamentals/cik={cik}/year={year}/data.json
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import logging
import requests
from collections import defaultdict
from datetime import datetime
from time import sleep
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd
from config import EDGAR_CIKS, GLUE_DATABASE, ATHENA_WORKGROUP, EDGAR_SCHEMA
from utils import (
    _s3_client, _athena_client, get_date_str, s3_read_json,
    s3_write_json, s3_write_parquet, log_failure,
)
from monitoring.data_quality import DataQualityError, validate_edgar_data

logger = logging.getLogger(__name__)


# Revenue tags vary by company — try in order, use first with data
REVENUE_TAGS = [
    'RevenueFromContractWithCustomerExcludingAssessedTax',
    'Revenues',
    'SalesRevenueNet',
]

# SEC requires User-Agent header to identify the requester
EDGAR_HEADERS = {'User-Agent': 'Eric Grynspan ericg@example.com'}

default_args = {
    'owner': 'eric',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'retries': 2,
    'on_failure_callback': log_failure,
}

dag = DAG(
    'edgar_pipeline',
    default_args=default_args,
    description='Pull annual capex + revenue from SEC EDGAR 10-K filings',
    schedule_interval='0 0 1 1,4,7,10 *',  # quarterly: Jan 1, Apr 1, Jul 1, Oct 1
    catchup=False,
)


def _extract_annual_records(facts, tag):
    """Extract annual (10-K FY) records for a given XBRL tag."""
    try:
        filings = facts['us-gaap'][tag]['units']['USD']
    except KeyError:
        return []

    return [
        f for f in filings
        if f.get('fp') == 'FY' and f.get('form') == '10-K'
    ]


def _latest_by_fiscal_year(filings):
    """One full-year record per fiscal year: {fy: filing}.

    A 10-K repeats the two prior years for comparison, and EDGAR labels all three
    with the fiscal year of the filing. The year that belongs to the filing is the
    one with the latest period end.
    """
    by_year = {}
    for f in filings:
        if f.get('start'):
            days = (datetime.fromisoformat(f['end']) - datetime.fromisoformat(f['start'])).days
            if not 340 <= days <= 380:
                continue  # a quarter reported inside the 10-K
        best = by_year.get(f['fy'])
        if best is None or (f['end'], f.get('filed') or '') > (best['end'], best.get('filed') or ''):
            by_year[f['fy']] = f
    return by_year


# Task 1: Extract raw company facts from EDGAR for all 4 companies
def extract_edgar_data():
    all_raw = {}
    symbols = list(EDGAR_CIKS.items())

    for i, (symbol, cik) in enumerate(symbols):
        try:
            url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
            logger.info(f"Fetching EDGAR data for {symbol} (CIK {cik})")

            response = requests.get(url, headers=EDGAR_HEADERS, timeout=30)
            response.raise_for_status()
            data = response.json()

            if 'facts' not in data:
                raise ValueError(f"No facts in EDGAR response for {symbol}")

            all_raw[symbol] = {
                'cik': cik,
                'entity_name': data.get('entityName', symbol),
                'facts': data['facts'],
            }
            logger.info(f"{symbol}: raw facts fetched successfully")

            # Rate limit: EDGAR throttles at ~10 req/sec; sleep between companies
            if i < len(symbols) - 1:
                sleep(1)

        except Exception as e:
            logger.error(f"{symbol} EDGAR fetch failed: {str(e)}")
            raise

    s3, bucket = _s3_client()
    date_str = get_date_str()
    tmp_key = f"tmp/edgar/raw/{date_str}.json"
    s3_write_json(s3, bucket, tmp_key, all_raw)
    logger.info(f"Raw EDGAR data written to s3://{bucket}/{tmp_key}")


# Task 2: Transform — extract annual capex + revenue per company per year
def transform_fundamentals():
    s3, bucket = _s3_client()
    date_str = get_date_str()

    all_raw = s3_read_json(s3, bucket, f"tmp/edgar/raw/{date_str}.json")

    extracted_at = datetime.now().isoformat()
    records = []

    for symbol, company in all_raw.items():
        cik = company['cik']
        facts = company['facts']

        # Extract annual capex records
        capex_filings = _extract_annual_records(facts, 'PaymentsToAcquirePropertyPlantAndEquipment')
        if not capex_filings:
            logger.warning(f"{symbol}: no annual capex records found")
            continue

        # Extract annual revenue — try tags in order
        revenue_filings = []
        revenue_tag_used = None
        for tag in REVENUE_TAGS:
            revenue_filings = _extract_annual_records(facts, tag)
            if revenue_filings:
                revenue_tag_used = tag
                break

        if not revenue_filings:
            logger.warning(
                f"{symbol}: no annual revenue records found "
                f"(tried: {', '.join(REVENUE_TAGS)})"
            )

        # Index revenue by fiscal year for easy lookup
        revenue_by_year = {fy: f['val'] for fy, f in _latest_by_fiscal_year(revenue_filings).items()}

        # Build one record per fiscal year
        for year, filing in sorted(_latest_by_fiscal_year(capex_filings).items()):
            if year < 2020:
                continue

            record = {
                'cik': cik,
                'symbol': symbol,
                'year': year,
                'capex_usd': filing['val'],
                'revenue_usd': revenue_by_year.get(year),
                'revenue_tag': revenue_tag_used,
                'period_end': filing['end'],
                'filed': filing.get('filed'),
                'extracted_at': extracted_at,
            }
            records.append(record)
            logger.info(
                f"{symbol} {year}: capex=${filing['val']/1e9:.1f}B "
                f"revenue=${revenue_by_year.get(year, 0)/1e9:.1f}B"
            )

    if not records:
        raise Exception("No fundamental records extracted")

    # Validate — rename to match validator's expected schema
    records_df = pd.DataFrame(records)
    validation_df = records_df.rename(columns={'capex_usd': 'capex', 'revenue_usd': 'revenue'})
    validation_df = validation_df.dropna(subset=['revenue'])  # revenue may be None when tag missing
    if not validation_df.empty:
        result = validate_edgar_data(validation_df)
        if not result['valid']:
            # Stop here: the load replaces good data, so bad data must not reach it
            raise DataQualityError("; ".join(result['errors']))

    transformed_key = f"tmp/edgar/transformed/{date_str}.json"
    s3_write_json(s3, bucket, transformed_key, records)
    logger.info(f"Transformed {len(records)} records to s3://{bucket}/{transformed_key}")


# Task 3: Load — write per-company per-year to S3, register Athena partitions
def load_to_s3():
    s3, bucket = _s3_client()
    date_str = get_date_str()

    records = s3_read_json(s3, bucket, f"tmp/edgar/transformed/{date_str}.json")

    # Group records by (cik, year) — one S3 file per partition
    partitions = defaultdict(list)
    for record in records:
        partitions[(record['cik'], record['year'])].append(record)

    athena = _athena_client()

    for (cik, year), partition_records in partitions.items():
        # Same key every run, so restated figures replace old ones and a rerun cannot duplicate rows
        key = f"fundamentals/cik={cik}/year={year}/data.parquet"
        s3_write_parquet(s3, bucket, key, partition_records, schema=EDGAR_SCHEMA)
        logger.info(f"Written {len(partition_records)} records to s3://{bucket}/{key}")

        # Multi-key partition — register directly (two partition columns)
        location = f"s3://{bucket}/fundamentals/cik={cik}/year={year}/"
        response = athena.start_query_execution(
            QueryString=(
                f"ALTER TABLE fundamentals ADD IF NOT EXISTS "
                f"PARTITION (cik='{cik}', year='{year}') LOCATION '{location}'"
            ),
            QueryExecutionContext={'Database': GLUE_DATABASE},
            WorkGroup=ATHENA_WORKGROUP,
        )
        logger.info(
            f"Athena query {response['QueryExecutionId']} submitted: "
            f"fundamentals cik={cik}/year={year}"
        )

    logger.info(f"Load complete. {len(partitions)} partitions written.")


# Define tasks
extract_task = PythonOperator(
    task_id='extract_edgar_data',
    python_callable=extract_edgar_data,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform_fundamentals',
    python_callable=transform_fundamentals,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_to_s3',
    python_callable=load_to_s3,
    dag=dag,
)

extract_task >> transform_task >> load_task
