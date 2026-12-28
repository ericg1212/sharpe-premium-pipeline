# Sharpe Premium: Own the Model, Own the Returns

[![CI](https://github.com/ericg1212/sharpe-premium-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ericg1212/sharpe-premium-pipeline/actions/workflows/ci.yml) [![CodeQL](https://github.com/ericg1212/sharpe-premium-pipeline/actions/workflows/codeql.yml/badge.svg)](https://github.com/ericg1212/sharpe-premium-pipeline/actions/workflows/codeql.yml) ![Tests](https://img.shields.io/badge/Tests-184-2E6A96?style=flat-square) ![Python](https://img.shields.io/badge/Python-3.12-92631E?style=flat-square&logo=python&logoColor=white) ![Airflow](https://img.shields.io/badge/Airflow-5%20DAGs-92631E?style=flat-square&logo=apacheairflow&logoColor=white) ![AWS](https://img.shields.io/badge/AWS-S3%20·%20Glue%20·%20Athena-2E6A96?style=flat-square) ![Terraform](https://img.shields.io/badge/Terraform-IaC-2E6A96?style=flat-square&logo=terraform&logoColor=white) ![License](https://img.shields.io/badge/License-MIT-000000?style=flat-square)

### At a glance

| | |
|:--|:--|
| **Problem** | Does building your own AI pay off in risk-adjusted returns versus renting it from a partner? |
| **Result** | 184 automated tests across five Airflow pipelines covering stock prices, SEC filings and economic data. Directional finding: AI builders (META, GOOGL) averaged a 1.77 Sharpe ratio vs. 0.92 for AI renters (MSFT, AMZN), which get it mainly from partners: +92% over 39 months, December 2022 to March 2026 (two companies per group). |
| **Stack** | Airflow (5 DAGs) · S3 · Glue · Athena · Power BI · Terraform |
| **Verify** | 184 pytest tests (AWS mocked) · CI + CodeQL green · `pytest tests/` |

**By [Eric B. Grynspan](https://www.linkedin.com/in/ericgrynspan/)** &nbsp;·&nbsp; [ericg1212.github.io](https://ericg1212.github.io/)

![Sharpe Premium results: 184 automated tests; companies that build their own AI averaged a 1.77 Sharpe ratio, 92% above those that rent it (0.92) and 6.5x legacy software (0.27); Nvidia, which sells the chips to both, reached 2.91](docs/sharpe_panel.png)

## Architecture

```mermaid
%%{init: {"theme":"base","fontFamily":"Segoe UI, Helvetica, Arial, sans-serif","flowchart":{"curve":"linear","nodeSpacing":22,"rankSpacing":30,"padding":8,"diagramPadding":20,"wrappingWidth":300},"themeVariables":{"fontFamily":"Segoe UI, Helvetica, Arial, sans-serif","fontSize":"13px","textColor":"#E8EEF6","primaryTextColor":"#E8EEF6","lineColor":"#8FA3BF","edgeLabelBackground":"#16263D","clusterBkg":"#0F1B2D","clusterBorder":"#33475F","titleColor":"#E8EEF6"}}}%%
flowchart TB
    classDef src fill:#16263D,stroke:#4A8FC2,stroke-width:2px,color:#E8EEF6
    classDef proc fill:#16263D,stroke:#34997C,stroke-width:2px,color:#E8EEF6
    classDef gate fill:#16263D,stroke:#B9853A,stroke-width:2px,color:#E8EEF6
    classDef key fill:#92631E,stroke:#92631E,stroke-width:2px,color:#FFFFFF
    classDef out fill:#16263D,stroke:#B56B4C,stroke-width:2px,color:#E8EEF6
    classDef orch fill:#16263D,stroke:#8FA3BF,stroke-width:1.5px,stroke-dasharray:4 3,color:#E8EEF6
    F["Airflow<br/>runs 5 DAGs"] -.-> P["Alpha Vantage<br/>daily prices"]
    F -.-> M["FRED<br/>&nbsp;&nbsp;&nbsp;macro data&nbsp;&nbsp;&nbsp;&zwnj;"]
    F -.-> E["&nbsp;&nbsp;&nbsp;SEC EDGAR&nbsp;&nbsp;&nbsp;&zwnj;<br/>10-K filings"]
    P & M & E --> Q{{"<b>Quality checks</b><br/>ranges, missing values"}}
    Q --> C[("<b>S3 data lake, built by Terraform</b><br/>SQL via Glue + Athena")]
    C -->|"Fed funds rate"| H["<b>Sharpe backtest</b><br/>Yahoo monthly prices"]
    H --> X["<b>Build vs. rent</b><br/>average Sharpe by group"]
    H --> Z["<b>Capex efficiency</b><br/>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Sharpe vs. AI spend&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&zwnj;"]
    X & Z --> V["Power BI<br/>dashboard"]
    class F orch
    class P,M,E src
    class Q gate
    class C,X,Z proc
    class H key
    class V out
```

### How it works

This pipeline measures risk-adjusted returns across a defined 10-stock AI value chain. The two proprietary-model builders (META, GOOGL) averaged a 1.77 Sharpe ratio against 0.92 for the two AI renters, which lean mainly on partners' models (MSFT, AMZN), a **92% higher average** over 39 months of market data. Five Airflow DAGs run it: three ingest market prices, SEC 10-K filings, and FRED macro indicators; one runs the analysis and one monitors the pipeline.


## Builders Led Renters in This Sample

<details><summary>Power BI dashboard (full view)</summary>

![Sharpe premium dashboard](docs/dashboard.png)

In this picture, AI Renters appear under their earlier label, AI Integrator.

</details>

Risk-adjusted returns for 10 major tech stocks, December 2022 to March 2026 (39 months), grouped by AI strategy:

| Tier | Companies | Avg Sharpe | AI Strategy |
|------|-----------|-----------|-------------|
| Infrastructure | NVDA | 2.910 | Sells the GPUs |
| **AI Builders** | META, GOOGL | **1.772** | Proprietary AI (Llama, Gemini, custom chips) |
| AI Renters | MSFT, AMZN | 0.923 | Third-party partnerships (OpenAI, Anthropic) |
| Control | AAPL, TSLA | 1.040 | Mixed AI exposure |
| Legacy Tech | CRM, ORCL, ADBE | 0.273 | Traditional software |

**Builder Premium: +92.0%** — In this sample, companies building proprietary AI show a 92% higher average Sharpe ratio than those renting it through partnerships.

**Limits:** one to three stocks per tier, so this is a directional signal, not a statistical result, and it does not show that building AI caused the returns. The window starts in December 2022, close to META's 2022 low, which favors the builders. The groups are a judgment call: Microsoft and Amazon also build some models of their own.

`data/exports/` holds the frozen run behind these figures; re-running the backtest pulls newer months and changes the figures. To rerun the published window, set `BACKTEST_END=2026-04-01` (Yahoo can still restate past prices slightly).

### Does the Premium Hold Through Rate Cycles?

Each month classified by FRED regime (GS10 vs. rolling mean, CPI YoY vs. 4%, UNRATE vs. 5.5%). This is a separate, longer analysis using trailing 12-month Sharpe ratios. The average premium is positive in three regimes covering 36 of the 62 months and negative in two covering 26.

| Regime | Avg Builder Premium | Months |
|--------|-------------------|--------|
| Falling rates, normal inflation | +0.502 | 12 |
| Rising rates, normal inflation | +0.454 | 21 |
| Rising rates, high inflation, elevated unemployment | +0.175 | 3 |
| Rising rates, normal inflation, elevated unemployment | -0.370 | 3 |
| Rising rates, high inflation | -0.481 | 23 |

The premium did not hold when rates and inflation were both high (23 months). Two of the regimes have only 3 months each.

## Pipelines

### Stock Pipeline (`stock_pipeline/stock_pipeline.py`)
Daily prices for the 10-stock universe, kept in the lake for SQL. The Sharpe backtest uses monthly adjusted closes from Yahoo Finance.
- **Stocks:** NVDA, MSFT, GOOGL, AMZN, META, CRM, ORCL, ADBE, AAPL, TSLA
- **Source:** Alpha Vantage API (Global Quote)
- **Schedule:** 5 PM ET Mon-Fri (after market close)
- **S3 path:** `stocks/date={date}/{timestamp}.parquet`

### SEC EDGAR Pipeline (`edgar_pipeline/edgar_pipeline.py`)
Authoritative capex from 10-K filings — what companies actually reported to regulators, not what they told analysts. The capex-efficiency analysis currently uses the hand-set 2026 capex and AI% estimates in `config.py` (`AI_CAPEX`), not this feed.
- **Source:** SEC EDGAR Company Facts API (free, no auth beyond User-Agent header)
- **Data:** Annual capex + revenue from 10-K filings for META, GOOGL, MSFT, AMZN
- **Schedule:** Quarterly (Jan/Apr/Jul/Oct 1) — picks up each company's 10-K within 3 months
- **S3 path:** `fundamentals/cik={cik}/year={year}/data.parquet`
- Rate-limit aware: 1-second sleep between company fetches (SEC 10 req/sec limit)

### FRED Macro Pipeline (`fred_pipeline/fred_pipeline.py`)
Macro regime classification — rates, inflation, and unemployment from the St. Louis Fed to answer whether the builder premium holds across monetary cycles, not just in calm conditions.
- **Source:** St. Louis Fed FRED API (free, API key required)
- **Series:** GS10 (10-yr Treasury), CPIAUCSL (CPI), UNRATE (unemployment), FEDFUNDS (fed funds rate)
- **Schedule:** 1st of every month (FRED releases with ~2-week lag)
- **S3 path:** `macro_indicators/series={series_id}/year={year}/data.parquet`

### Analysis Pipeline (`analysis_pipeline/analysis_pipeline.py`)
Recomputes the builder premium after each market close. The figures above are the frozen run, not a live feed.
- **Schedule:** 5:30 PM Mon-Fri (30 min after stock pipeline)

### Monitor (`monitoring/pipeline_monitor.py`)
Schedule-aware health checks across all pipelines — staleness thresholds vary by source cadence (daily/monthly/quarterly), with succeeded/failed symbol lists for targeted backfill. A failed quality check stops the load for prices, FRED and SEC data, so bad data never replaces good data.

## Historical Backtest (`stock_pipeline/historical_backtest.py`)

Pulls about 3 years of monthly adjusted close prices and calculates:
- Annualized return, volatility, and Sharpe ratio per stock
- Category-level averages across the AI value chain
- Build vs. Rent premium (proprietary AI vs. partnership AI)
- Capex efficiency (Sharpe per $B of AI spend, using the estimates in `config.py`)

## Design Decisions

| Decision | Why |
|---|---|
| **Parquet + Snappy on S3** | Columnar format for Athena pushdown; Snappy balances compression ratio and query speed for time-series financial data |
| **Hive-style S3 partitions** | `symbol/date/series` partitioning lets Athena prune entire partitions — avoids full-bucket scans on daily queries |
| **SEC EDGAR over earnings calls** | 10-K capex figures are audited and filed with regulators — not what companies told analysts. Authoritative source for historical capex; filings report no AI share, so AI% is a hand-set estimate in `config.py` |
| **moto for AWS mocks** | Mocks at the HTTP layer, not the SDK layer — tests exercise the real boto3 calls with no AWS account; no real AWS calls in CI |
| **CeleryExecutor** | Runs tasks on a separate worker that can scale out; LocalExecutor would also run tasks in parallel, but only on the scheduler's machine |
| **Airflow 2.x pinned** | 3.x is a breaking provider-line rewrite, not a version bump. Advisories with 3.x-only fixes are triaged individually in CI (pip-audit ignore list, each documented) — the right call for a single-user local deployment; revisit at the next major platform change |

## Stack

| Layer | Technology | Role |
|---|---|---|
| Orchestration | Apache Airflow 2.10.4 (CeleryExecutor) | Runs the 5 DAGs |
| Infrastructure | Docker Compose (6 containers, PostgreSQL 16) | One-command local Airflow deployment |
| Storage | AWS S3 (Parquet/Snappy, Hive-style partitions) | Columnar lake — Athena prunes partitions instead of scanning the bucket |
| Query Engine | AWS Athena (Presto SQL) | Serverless SQL directly over S3 |
| Visualization | Power BI | Premium + rate-cycle dashboards |
| IaC | Terraform | Reproducible AWS provisioning |
| CI/CD | GitHub Actions (lint, bandit, pip-audit, pytest, checkov) | Quality + security gates on every push |
| Language | Python 3.12 | All pipeline and analysis code |
| Key Libraries | boto3, pandas, numpy, pyarrow, requests | AWS SDK, transforms, Parquet I/O, API clients |
| Testing | pytest + moto (184 tests, AWS mocked at HTTP layer) | CI exercises the real boto3 calls with zero AWS traffic |

## Data Sources

| Source | API | Data | Rate Limit |
|--------|-----|------|-----------|
| [Alpha Vantage](https://www.alphavantage.co/) | Stock quotes + monthly history | Daily prices | 25 calls/day (free) |
| [SEC EDGAR](https://www.sec.gov/developer) | Company Facts API | Annual 10-K filings | 10 requests/sec (free) |
| [FRED](https://fred.stlouisfed.org/docs/api/fred/) | Observations API | Macro indicators | Free, key required |

---

## Infrastructure as Code

AWS resources defined in Terraform under `terraform/`:
- **S3 bucket** — data lake for all pipelines
- **Glue catalog database + tables** — schema definitions for Athena queries
- **Athena workgroup** — query engine with S3 results location

```bash
cd terraform
terraform init
terraform validate   # Verify configuration
terraform plan       # Preview resources (no changes applied)
```

## Testing

184 tests across all pipelines, using moto to mock AWS at the HTTP layer — no real AWS calls in CI.

```bash
pytest tests/ -v        # Run all 184 tests
pytest tests/test_edgar_pipeline.py -v   # Single pipeline
make lint               # flake8 across all source dirs
```

| Test File | Tests | Coverage |
|-----------|-------|---------|
| test_utils.py | 27 | s3_read/write_json/ndjson/parquet, Athena client, register partition |
| test_data_quality.py | 18 | validation rules |
| test_edgar_pipeline.py | 19 | extract helper, transform, load (Parquet) |
| test_historical_backtest.py | 16 | Sharpe ratio, category averages, build vs rent |
| test_finance_utils.py | 16 | annualized return, drawdown, beta, rolling Sharpe |
| test_portfolio_analysis.py | 17 | portfolio metrics, capex efficiency |
| test_macro_regime_analysis.py | 14 | regime classification, builder premium by macro regime |
| test_fred_pipeline.py | 14 | transform + load (Parquet) |
| test_stock_pipeline.py | 13 | transform + load (Parquet) |
| test_historical_backfill.py | 11 | format (list of dicts), write (Parquet), register |
| test_sharpe_calculation.py | 10 | Sharpe math |
| test_analysis_pipeline.py | 6 | DAG structure |
| test_integration.py | 3 | end-to-end pipeline integration |

## Security

| Layer | Controls |
|---|---|
| Credentials | Environment variables only — AWS keys + API keys injected via Docker Compose `.env`, never hardcoded |
| CI/CD | bandit (static analysis) · pip-audit (CVE scan) · checkov (Terraform IaC scan) on every push |
| Repo | Branch protection · secret scanning + push protection · Dependabot · pre-commit hooks · `SECURITY.md` |

## Project Structure

```
sharpe-premium-pipeline/
├── config.py                          # Central constants (symbols, S3 bucket, FRED series, EDGAR CIKs)
├── utils.py                           # Shared AWS/S3 + data helpers (27 tests)
├── stock_pipeline/                    # (ingest + analyze)
│   ├── stock_pipeline.py              # Airflow DAG: 10-stock daily ingestion
│   ├── historical_backtest.py         # 3-year Sharpe ratio analysis
│   ├── historical_backfill.py         # One-time S3 backfill script (Parquet output)
│   ├── portfolio_analysis.py          # Build vs Rent + capex efficiency CSVs
│   ├── finance_utils.py               # Pure finance functions: Sharpe, drawdown, beta
│   └── macro_regime_analysis.py       # Regime classification + builder premium by macro regime
├── data/exports/                      # Generated analysis CSVs/JSON — Power BI sources
├── docs/                              # dashboard.png, sharpe_panel.png
├── edgar_pipeline/                    # (ingest)
│   └── edgar_pipeline.py             # Airflow DAG: SEC 10-K capex + revenue
├── fred_pipeline/                     # (ingest)
│   └── fred_pipeline.py              # Airflow DAG: FRED macro indicators
├── analysis_pipeline/                 # (analyze)
│   └── analysis_pipeline.py          # Airflow DAG: automated backtest trigger
├── monitoring/                        # (monitor)
│   ├── pipeline_monitor.py           # Airflow DAG: health checks
│   └── data_quality.py               # Validation functions
├── tests/
│   ├── conftest.py                   # Shared moto S3/Athena fixtures + Airflow stubs
│   ├── test_utils.py                 # 27 tests for shared utils helpers
│   ├── test_finance_utils.py         # 16 tests for finance math functions
│   ├── test_stock_pipeline.py
│   ├── test_edgar_pipeline.py
│   ├── test_fred_pipeline.py
│   ├── test_historical_backfill.py
│   ├── test_historical_backtest.py
│   ├── test_analysis_pipeline.py
│   ├── test_macro_regime_analysis.py
│   ├── test_sharpe_calculation.py
│   ├── test_data_quality.py
│   ├── test_portfolio_analysis.py
│   └── test_integration.py
├── queries/
│   └── sample_queries.sql            # Athena SQL showcase queries
├── terraform/
│   ├── main.tf                       # S3, Glue, Athena resource definitions
│   ├── variables.tf
│   └── outputs.tf
├── docker-compose.yaml               # Airflow cluster (6 containers)
├── Makefile                          # make up/down/test/lint/analyze/demo
├── requirements.txt                  # Pinned runtime dependencies
├── SECURITY.md                       # Vulnerability reporting + triage policy
├── LICENSE                           # MIT
├── .github/workflows/ci.yml          # CI: lint, pytest, bandit, pip-audit, checkov, terraform fmt
├── .env.example                      # Credential template
└── README.md
```

## Quickstart

### Prerequisites
- Docker Desktop
- Python 3.12+
- AWS account (S3, Athena, Glue)
- API keys: Alpha Vantage, FRED (free at fred.stlouisfed.org/docs/api/api_key.html)

### Run It
```bash
# 1. Clone the repo
git clone https://github.com/ericg1212/sharpe-premium-pipeline.git
cd sharpe-premium-pipeline

# 2. Create .env file with your credentials
cp .env.example .env
# Edit .env with your API keys and AWS credentials

# 3. Start Airflow
docker compose up -d

# 4. Access Airflow UI
# http://localhost:8090 (airflow/airflow)

# 5. Run the historical backtest + portfolio analysis
make analyze
```

### Makefile Commands
```bash
make setup    # Create .env from template
make up       # Start Airflow stack
make down     # Stop Airflow stack
make test     # Run pytest
make lint     # flake8 across all source dirs
make analyze  # Run backtest + portfolio analysis, refresh all CSVs
make demo     # Run full analysis in local mode (no AWS required)
make logs     # Tail scheduler + worker logs
make clean    # Remove __pycache__, logs, stopped containers
```

## Author

**Eric B. Grynspan** — Data Engineer · Healthcare & Fintech

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Eric%20Grynspan-0A66C2?style=flat-square)](https://www.linkedin.com/in/ericgrynspan/)

---

**More from Eric B. Grynspan** · Healthcare: [Cleared](https://github.com/ericg1212/agentic-rcm-pipeline) · [Denied](https://github.com/ericg1212/healthcare-claims-pipeline) · [Trust but Verify](https://github.com/ericg1212/ai-healthcare-pipeline) · Finance: **Sharpe Premium** · [ericg1212.github.io](https://ericg1212.github.io/)
