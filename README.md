# F1 Racing Data Pipeline

**PySpark + Delta Lake lakehouse on Ergast F1 data, run locally. Started from a Databricks course project; rebuild planned.**

A data engineering pipeline that processes Formula 1 racing data using PySpark and Delta Lake, following the medallion architecture (bronze/silver/gold layers).

Built as a local alternative to a cloud-based Databricks project, after encountering Azure workspace issues during coursework. The core data engineering patterns - schema enforcement, multi-table joins, incremental loads, and Delta Lake operations - are identical to what you'd run on a Databricks cluster.

## Architecture

```
CSV Files (Ergast F1 Dataset)
        │
        ▼
┌─────────────────┐
│   BRONZE LAYER   │  Raw ingestion with schema enforcement
│   (Delta Lake)   │  + ingestion metadata
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   SILVER LAYER   │  Joins, cleaning, enrichment
│   (Delta Lake)   │  Incremental merge (upsert)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│    GOLD LAYER    │  Aggregations, window functions
│   (Delta Lake)   │  Analytical tables
└─────────────────┘
```

## Data Source

Uses the Ergast F1 Dataset - a comprehensive database of Formula 1 results from 1950 to present. The original Ergast API is now deprecated, but the complete CSV dataset is archived and available for download.

**Download:** [Kaggle - Formula 1 race data](https://www.kaggle.com/datasets/jtrotman/formula-1-race-data) or [Zenodo archive](https://zenodo.org/records/16420501). Download the CSV files and place them in `data/raw/`.

## Tech Stack

- **PySpark** - distributed data processing (running locally)
- **Delta Lake** - ACID transactions, time travel, merge/upsert
- **Spark SQL** - SQL-based transformations and analysis
- **Python** - orchestration and configuration

## Setup

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # Linux/Mac
venv\Scripts\activate     # Windows

# Install dependencies
pip install -r requirements.txt

# Place CSV files from Kaggle download in data/raw/
# Required: circuits.csv, constructors.csv, drivers.csv, races.csv,
#           results.csv, qualifying.csv, pit_stops.csv, lap_times.csv,
#           driver_standings.csv, constructor_standings.csv,
#           constructor_results.csv, status.csv, seasons.csv
```

## Usage

```bash
# Run the full pipeline (bronze → silver → gold)
python run_pipeline.py

# Run the incremental load demo (Delta merge, history, time travel)
python run_incremental_demo.py
```

## What It Demonstrates

**Bronze Layer**
- CSV ingestion with explicit schema definitions
- Null value handling for Ergast's `\N` convention
- Metadata columns (ingestion timestamp, source file)

**Silver Layer**
- Multi-table joins across 5 tables (results, drivers, constructors, races, circuits)
- Data enrichment and column selection
- Incremental load using Delta Lake `MERGE` (upsert pattern)

**Gold Layer**
- Aggregations and grouping (driver/team career statistics)
- Window functions (`dense_rank`, ordering)
- Derived metrics (win rate, podium rate, average finish)
- Spark SQL queries (top circuits, nationality analysis)

**Delta Lake**
- Full refresh and incremental load patterns
- MERGE (upsert) operations
- Version history
- Time travel reads

## Project Structure

```
f1-racing-pipeline/
├── data/raw/              # Ergast CSV files (not committed)
├── delta_lake/            # Delta tables (not committed)
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── src/
│   ├── config.py          # Paths, Spark session builder
│   ├── bronze/
│   │   ├── schemas.py     # Schema definitions for all tables
│   │   └── ingest.py      # CSV to Delta ingestion
│   ├── silver/
│   │   ├── transform.py   # Joins and enrichment
│   │   └── incremental.py # Delta merge, history, time travel
│   └── gold/
│       └── analyze.py     # Aggregations and analytics
├── run_pipeline.py        # Full pipeline orchestrator
├── run_incremental_demo.py # Delta Lake feature demo
├── requirements.txt
├── .gitignore
└── README.md
```

## Course Reference

Inspired by the Udemy course *"Real World Project on Formula1 Racing using Databricks"* by Ramesh Retnasamy. The course teaches these patterns on Azure Databricks; this project implements the same data engineering concepts locally using PySpark and Delta Lake, without cloud dependencies. The original Ergast API has since been deprecated; this project uses the archived CSV dataset.
