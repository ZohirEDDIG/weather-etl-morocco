# Weather ETL Morocco

Automated daily weather data pipeline for 12 Moroccan cities:
Open-Meteo API → PySpark → PostgreSQL → Streamlit dashboard.

Work in progress.

## Usage

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m src.extract --start 2025-01-01 --end 2025-01-07
```

## Pipeline stages

| Stage | Command | Output |
|-------|---------|--------|
| Extract | `python -m src.extract --start 2025-01-01 --end 2025-01-07` | `data/raw/*.json` |
| Transform | `python -m src.transform` | `data/processed/hourly`, `data/processed/daily` (Parquet) |

Requires Java 17 for PySpark.