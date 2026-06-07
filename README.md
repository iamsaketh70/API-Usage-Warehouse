# AI Inference Usage & Billing Data Warehouse

A production-grade data engineering project that simulates the backend data platform of an AI API provider (similar to Together AI / OpenRouter). Built with **PySpark**, **Delta Lake**, and the **Medallion Architecture** pattern.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        MEDALLION ARCHITECTURE                          │
│                                                                        │
│  ┌──────────────┐    ┌──────────────────┐    ┌────────────────────┐   │
│  │   BRONZE     │    │     SILVER       │    │      GOLD          │   │
│  │  (Raw Data)  │───>│ (Clean/Enriched) │───>│  (Business Metrics)│   │
│  └──────────────┘    └──────────────────┘    └────────────────────┘   │
│                                                                        │
│  - Schema enforce    - Deduplication        - Daily Billing Summary   │
│  - Ingest metadata   - Cost calculation     - Monthly Invoices       │
│  - Partitioning      - SCD Type 2           - Model Usage Reports    │
│  - Delta format      - Time dimensions      - Platform KPIs          │
│                      - Model enrichment     - Anomaly Detection      │
└─────────────────────────────────────────────────────────────────────────┘
```

## Key Features

| Feature | Implementation |
|---|---|
| **Medallion Architecture** | Bronze → Silver → Gold with Delta Lake |
| **SCD Type 2** | Tracks user subscription tier changes over time |
| **Data Deduplication** | Window-function-based dedup in Silver layer |
| **Cost Calculation** | Token-based pricing joined from model catalog |
| **Data Quality** | Automated validation framework with pass/fail checks |
| **Partitioning** | Request logs partitioned by date and status code |
| **Analytics SQL** | 6 production-ready dashboard queries |

## Data Model

### Source Tables (Generated)
- **users** – 500 users with email, company, country, subscription tier
- **api_keys** – 600 API keys linked to users
- **models** – 8 LLM models with per-token pricing (Llama, Mistral, Qwen, DeepSeek, etc.)
- **subscription_changes** – 150 tier migration events
- **request_logs** – 100K+ API request logs with tokens, latency, status codes

### Silver Layer
- **request_events** – Deduplicated, enriched with cost calculations and time dimensions
- **user_subscription_scd2** – Slowly Changing Dimension Type 2 tracking tier history

### Gold Layer
- **daily_billing** – Per-user, per-model daily cost aggregation
- **monthly_invoice** – Monthly billing statements with overage calculation
- **model_usage_report** – Model popularity, revenue, and performance metrics
- **platform_kpis** – Daily active users, throughput, error rates, revenue

## Project Structure

```
dataengineer_project2/
├── config/
│   └── pipeline_config.yaml      # All configurable parameters
├── src/
│   ├── generators/
│   │   └── data_generator.py     # Synthetic data generation (Faker)
│   ├── bronze/
│   │   └── ingest.py             # Raw CSV → Delta with schema enforcement
│   ├── silver/
│   │   └── transform.py          # Dedup, enrich, SCD Type 2
│   ├── gold/
│   │   └── aggregate.py          # Business metrics aggregation
│   ├── orchestration/
│   │   └── pipeline.py           # End-to-end pipeline orchestrator
│   └── utils/
│       ├── spark_session.py      # Spark + Delta Lake session factory
│       ├── schemas.py            # PySpark schemas for every layer
│       └── data_quality.py       # Automated quality validation
├── sql/analytics/
│   ├── 01_revenue_by_model.sql
│   ├── 02_top_users_by_spend.sql
│   ├── 03_subscription_tier_analysis.sql
│   ├── 04_daily_platform_health.sql
│   ├── 05_hourly_traffic_pattern.sql
│   └── 06_cost_anomaly_detection.sql
├── tests/
│   ├── test_data_generator.py
│   └── test_pipeline_integration.py
├── run_pipeline.py               # Main entry point
├── requirements.txt
└── .gitignore
```

## Quick Start

### Prerequisites
- Python 3.10+
- Java 11 or 17 (required for PySpark)

### Installation

```bash
pip install -r requirements.txt
```

### Run the Pipeline

```bash
# Full pipeline: generate data + Bronze + Silver + Gold
python run_pipeline.py

# Skip data generation (use existing CSVs)
python run_pipeline.py --skip-gen

# Run data quality checks only
python run_pipeline.py --quality
```

### Run Tests

```bash
pytest tests/ -v
```

## Pipeline Output Example

```
============================================================
  AI INFERENCE BILLING DATA WAREHOUSE
  Pipeline started at 2024-12-01T10:00:00
============================================================

[BRONZE] Ingested 500 users
[BRONZE] Ingested 600 API keys
[BRONZE] Ingested 8 models
[BRONZE] Ingested 150 subscription changes
[BRONZE] Ingested 102000 request logs

[SILVER] Dedup: 102000 -> 100000 (removed 2000 duplicates)
[SILVER] Wrote 100000 request events
[SILVER] SCD2: 650 total records, 500 current records

[GOLD] Daily billing: 45230 rows
[GOLD] Monthly invoice: 5124 rows
[GOLD] Model usage report: 2920 rows
[GOLD] Platform KPIs: 366 rows

DATA QUALITY CHECKS:
  [PASS] No null user_ids in daily_billing
  [PASS] No negative costs
  [PASS] Max monthly invoice: $847.23
  [PASS] Models in usage report: 8/8

PIPELINE SUMMARY
  Data Generation           3.21s  ████████
  Bronze Ingestion         12.45s  ████████████████████████████
  Silver Transform         18.67s  ██████████████████████████████████████
  Gold Aggregation          8.34s  ████████████████
  ─────────────────────────────────────
  Total                    42.67s
```

## Technologies

- **PySpark 3.5** – Distributed data processing
- **Delta Lake 3.1** – ACID transactions, schema enforcement, time travel
- **Faker** – Realistic synthetic data generation
- **YAML** – Configuration management
- **pytest** – Unit and integration testing

## Analytics Queries

The `sql/analytics/` folder contains 6 production-ready queries:

1. **Revenue by Model** – Which LLMs generate the most revenue
2. **Top Users by Spend** – Whale identification with overage tracking
3. **Subscription Tier Analysis** – SCD2-powered tier migration patterns
4. **Daily Platform Health** – KPIs with 7-day moving averages
5. **Hourly Traffic Patterns** – Peak hour identification for capacity planning
6. **Cost Anomaly Detection** – Z-score based spend anomaly flagging
