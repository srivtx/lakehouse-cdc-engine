# lakehouse-cdc-engine — Event-Driven Medallion Lakehouse & DAG Pipeline

A production-style **Medallion Architecture (Bronze → Silver → Gold)** Data Engineering pipeline and lightweight **topological DAG orchestrator** ingesting live multi-source atmospheric & air-quality streams across 8 global cities (Tokyo, New York, London, Mumbai, Singapore, Berlin, Sydney, San Francisco).

---

## Architecture

```text
  ┌──────────────────────────┐   ┌────────────────────────────┐
  │ Open-Meteo Weather API   │   │ Open-Meteo Air Quality API │
  └────────────┬─────────────┘   └─────────────┬──────────────┘
               │ (576 hourly rows)             │ (576 hourly rows)
               ▼                               ▼
  ┌───────────────────────────────────────────────────────────┐
  │ BRONZE LAYER — Immutable Hive-Partitioned JSONL + SHA-256 │
  │ data/bronze/source=<src>/ingest_date=YYYY-MM-DD/          │
  └────────────────────────────┬──────────────────────────────┘
                               ▼
  ┌───────────────────────────────────────────────────────────┐
  │ SILVER LAYER — Stream Join, DQ Contracts & DLQ Quarantine │
  │ • Join on (city_id, timestamp_utc) & Deduplicate          │
  │ • Route corrupt/out-of-range rows → data/quarantine/dlq   │
  └────────────────────────────┬──────────────────────────────┘
                               ▼
  ┌───────────────────────────────────────────────────────────┐
  │ GOLD LAYER — Star Schema Warehouse & SQL Window Analytics │
  │ • dim_city_scd2 (Slowly Changing Dimension Type 2)        │
  │ • fact_environmental_hourly (Idempotent MERGE/UPSERT)     │
  │ • pipeline_watermarks (Incremental Watermark Tracking)    │
  │ • gold_city_kpis (RANK() OVER) & gold_rolling_signals     │
  └───────────────────────────────────────────────────────────┘
```

---

## Live Gold Analytics Dashboard

![Lakehouse Gold Analytics Dashboard](results/lakehouse_dashboard.png)

---

## Key Data Engineering Patterns Implemented

- **Topological DAG Orchestrator (`orchestrator.py`)**: Resolves task dependencies via DFS topological sort, detects cyclic graphs, supports configurable exponential-backoff retries, and emits structured JSON run telemetry (`results/run_report.json`).
- **Immutable Partitioned Bronze Layer (`bronze.py`)**: Ingests two live REST APIs (`weather` + `air_quality`), stores date-partitioned JSONL (`source=.../ingest_date=...`), and computes SHA-256 partition checksums for lineage verification.
- **Silver Data Quality Contracts & Dead-Letter Queue (`silver.py`)**: Enforces primary-key, null, type, and physical-range contracts; deduplicates stream records; and quarantines malformed rows into `data/quarantine/dlq.jsonl` with structured error codes.
- **Slowly Changing Dimension Type 2 (`gold.py`)**: Tracks attribute history in `dim_city_scd2` using SHA-256 attribute hashes (`effective_from`, `effective_to`, `is_current`) — automatically closing superseded rows and opening new versions on change.
- **Idempotent MERGE / UPSERT & Watermarking (`gold.py`)**: Loads `fact_environmental_hourly` via `ON CONFLICT(city_id, timestamp_utc) DO UPDATE` and updates `pipeline_watermarks` so pipeline re-runs are 100% idempotent.
- **SQL Window Function Analytics (`gold.py`)**: Computes 6-hour rolling moving averages (`AVG(...) OVER (PARTITION BY city_id ORDER BY timestamp_utc ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)`) and cross-city air-quality rankings (`RANK() OVER`).

---

## Verified Live Run Summary (576 Joined Hourly Observations)

| City | Region | Avg Temp (°C) | Avg PM2.5 (µg/m³) | Peak US AQI | Pollution Rank |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Mumbai | APAC | 27.52 | 82.18 | 239 | 1 |
| Tokyo | APAC | 11.23 | 55.83 | 158 | 2 |
| Berlin | EMEA | 1.65 | 20.80 | 77 | 3 |
| Singapore | APAC | 27.00 | 16.64 | 69 | 4 |
| New York | AMER | 7.45 | 13.34 | 83 | 5 |
| Sydney | APAC | 22.00 | 12.30 | 64 | 6 |
| San Francisco | AMER | 13.76 | 6.79 | 51 | 7 |
| London | EMEA | 11.47 | 3.84 | 41 | 8 |

### Automated Tests (`python3 -m unittest discover -s tests -v`)
All **3 test suites** pass in `0.011s`:
- `test_dag_topological_order_and_cycle_detection`
- `test_silver_dlq_quarantine_and_deduplication`
- `test_gold_scd2_versioning_idempotent_upsert_and_window_sql`

---

## Quick Start

```bash
# Run automated unit & warehouse tests
python3 -m unittest discover -s tests -v

# Execute the full live dual-API Medallion Lakehouse DAG
PYTHONPATH=src python3 -m lakehouse.pipeline
```

---

## Repository Structure

```text
lakehouse-cdc-engine/
├── README.md
├── pyproject.toml
├── src/lakehouse/
│   ├── __init__.py
│   ├── orchestrator.py   # Topological DAG engine with retries & telemetry
│   ├── bronze.py         # Dual-API ingestion, Hive partitioning & SHA-256
│   ├── silver.py         # Stream join, DQ contracts, dedup & DLQ quarantine
│   ├── gold.py           # Star Schema, SCD Type 2, Upsert & SQL Window KPIs
│   └── pipeline.py       # End-to-end DAG runner & dashboard generator
├── tests/
│   └── test_pipeline.py  # Automated tests for DAG, DLQ, SCD2 & idempotency
└── results/
    ├── lakehouse_dashboard.png
    └── run_report.json
```
