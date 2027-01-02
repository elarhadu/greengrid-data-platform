# GreenGrid Data Platform

**An end-to-end renewable energy data engineering platform for Great Britain.**

GreenGrid brings together renewable project information, electricity generation, wholesale market prices and weather observations in a Databricks lakehouse. It transforms independent public datasets into validated, analysis-ready tables that support renewable generation monitoring, market analysis and data-quality reporting.

This is an independent portfolio project. It is not affiliated with an energy supplier or an asset owner.

**Stack:** Python 3.12 · SQL · PySpark · Databricks · Delta Lake · Unity Catalog · Streamlit · GitHub Actions

## Business problem

Renewable energy analysis depends on information from multiple systems, each with different schemas, publication schedules, time resolutions and data-quality characteristics. Directly joining these datasets can introduce duplicate records, inaccurate settlement-period alignment and misleading performance metrics.

GreenGrid addresses these problems through:

- Repeatable historical and incremental ingestion from public data sources.
- File-level integrity verification and traceable source metadata.
- A Bronze, Silver and Gold lakehouse architecture with explicit data-quality rules.
- Revision-aware deduplication, UTC timestamps and settlement-period validation.
- Analytical models that combine generation, weather and market prices while preserving missing observations.

## Project results

The following figures describe the validated development baseline, not a live operating service.

| Metric | Validated result |
| --- | ---: |
| Production files independently reconciled | 2,971 |
| Reconciled file volume | 106,077,953 bytes |
| REPD source records | 14,968 |
| Unique REPD projects | 14,967 |
| Raw Elexon generation records | 109,512 |
| Resolved generation records in Silver | 102,897 |
| Market price provider records | 69,690 |
| Settlement-period benchmark prices available | 34,925 of 34,944 |
| Raw hourly weather observations | 883,200 |
| Unique hourly weather observations | 866,400 |
| Representative weather locations | 50 |
| Individual weather measurements | 7,797,600 |
| Gold half-hourly technology records | 104,832 |
| Gold daily technology records | 2,184 |
| Automated local tests | 596 passed |

The Gold performance baseline covers **1 January 2025 to 29 December 2026** across solar PV, onshore wind and offshore wind. Source windows differ: the historical weather dataset was extended to 23 December 2026, while generation ingestion includes observations around the analytical boundary. The Gold calendar makes coverage differences visible instead of silently treating missing observations as zero.

## Architecture

```mermaid
flowchart TD
    R["DESNZ REPD<br/>Renewable projects"] --> I["Python ingestion<br/>Historical and incremental"]
    E["Elexon AGWS<br/>Wind and solar generation"] --> I
    P["Elexon MID<br/>Market prices"] --> I
    W["Open-Meteo ERA5<br/>Hourly weather"] --> I
    R --> L["Capacity-weighted location sampling"]
    L --> I
    I --> F["Raw files, metadata and checkpoints"]
    F --> U["Databricks volume upload"]
    U --> Q["Manifest and SHA-256 reconciliation"]
    Q --> B["Bronze · Source records and lineage"]
    B --> S["Silver · Typed, validated and deduplicated"]
    S --> G["Gold · Analytical Delta tables"]
    G --> D["Streamlit dashboard<br/>Generation, market, assets and quality"]
    Q --> M["Monitoring · Reconciliation audit"]
    J["Databricks Jobs"] -.-> S
    J -.-> G
    T["Pytest and GitHub Actions"] -.-> I
    T -.-> Q
```

The extraction and upload components run locally in Python. Databricks provides managed storage, Spark transformations, SQL analytical modelling and workflow orchestration. The Streamlit dashboard reads approved Gold tables using the Databricks SQL connector and OAuth.

## Data sources

| Source | Dataset | Usage |
| --- | --- | --- |
| DESNZ | Renewable Energy Planning Database (REPD) | Project identity, technology, development status, capacity and geography |
| Elexon | AGWS: Actual or Estimated Wind and Solar Power Generation | Half-hourly generation by technology, including publication revisions |
| Elexon | MID: Market Index Data | Settlement-period prices and volumes by provider |
| Open-Meteo | Historical weather API, ERA5 model | Hourly temperature, precipitation, cloud cover, wind and solar radiation |

Source access:
- [REPD October 2026 baseline CSV](https://assets.publishing.service.gov.uk/media/6af42ff0a4004bdbe54e54a5/REPD_Publication_Q3_2026.csv)
- [Elexon Insights API](https://data.elexon.co.uk/)
- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)

The baseline REPD snapshot is dated October 2026. The archived weather data is retrieved using the ERA5 model. Weather data attribution: Open-Meteo.com. Source metadata, licences and request parameters are recorded where applicable; the source providers' terms govern the underlying data.

## Lakehouse design

| Layer | Responsibility |
| --- | --- |
| Raw | Original source payloads, checksums, extraction metadata and transfer manifests |
| Bronze | Preserve source records, source identifiers, row numbers, timestamps and lineage |
| Silver | Standardise types, resolve duplicate versions, validate keys, retain valid nulls and reconcile source counts |
| Gold | Produce half-hourly and daily renewable performance models and project capacity summaries |
| Monitoring | Persist reconciliation run and file-level audit records |

The raw Unity Catalog volume is `/Volumes/greengrid/raw/source_files`. All analytical tables belong to the `greengrid` catalog.

### Gold analytical models

| Table | Grain | Purpose |
| --- | --- | --- |
| `greengrid.gold.renewable_performance_half_hourly` | Settlement interval × technology | Aligned generation, prices, weather and availability flags |
| `greengrid.gold.renewable_performance_daily` | Settlement date × technology | Daily energy, indicative value, capture price and coverage metrics |
| `greengrid.gold.project_capacity_summary` | Technology × country × development status | Project counts and known installed or planned capacity |

## Engineering decisions

### Reliable ingestion and incremental processing

- Config-driven source definitions, request timeouts and retries.
- Historical backfills with bounded extraction windows.
- Watermark-based incremental ingestion for generation, prices and weather.
- Overlap windows to accommodate delayed or revised source records.
- Cached batch reuse and schema validation.
- Checkpoint advancement after successful extraction validation.

### Integrity and idempotency

- SHA-256 checksums and file-size validation at ingestion and after transfer.
- Manifest-based reconciliation of the Databricks volume.
- Bronze source-record identifiers to prevent duplicate insertion on replay.
- Latest-version selection in Silver, while retaining the original Bronze records.

### Data modelling and time alignment

- Generation publication time is kept separate from the actual generation interval.
- Settlement periods account for the Europe/London calendar, including daylight-saving transitions.
- Half-hourly generation in MW is converted to energy in MWh using the interval duration.
- Market benchmarks are volume-weighted; zero-volume provider records do not contribute to the benchmark.
- Capacity-weighted geographic clustering identifies 50 representative weather locations across the renewable technologies. These are representative locations, not direct measurements at every generating asset.

## Data quality

Gold coverage for the baseline is calculated over expected technology-settlement periods.

| Dataset | Available records | Expected records | Coverage |
| --- | ---: | ---: | ---: |
| Generation | 102,672 | 104,832 | 97.94% |
| Market prices | 104,775 | 104,832 | 99.95% |
| Weather | 103,968 | 104,832 | 99.18% |

The market benchmark has 19 unavailable settlement periods; in the Gold model this corresponds to 57 technology-period records.

The platform treats missing data as a measurable quality outcome. It does not replace unavailable generation, weather or price observations with zero.

Additional validations cover:

- File integrity, schema, units and timestamp consistency.
- Business-key uniqueness and revision conflicts.
- Capacity and reference-data reconciliation.
- Weather observation completeness and coordinate consistency.
- Gold daily-to-half-hourly metric reconciliation.
- Replay safety, failed requests and watermark handling.

## Dashboard

GreenGrid provides an interactive, full-screen Streamlit dashboard
connected to Databricks Gold analytical tables.

### Performance overview

![Performance overview](docs/screenshots/overview.png)

### Analytical views

| Renewable generation | Market analytics |
| --- | --- |
| ![Generation](docs/screenshots/generation.png) | ![Market](docs/screenshots/market.png) |

| Renewable assets | Data reliability |
| --- | --- |
| ![Assets](docs/screenshots/assets.png) | ![Data quality](docs/screenshots/data-quality.png) |

### Dashboard functionality

- Interactive date range and technology filters.
- Daily, weekly and monthly aggregation.
- Total generation, generation change and average daily generation.
- Interactive generation-mix visualisation and chart tooltips.
- Wholesale market prices and benchmark capture prices.
- Renewable project capacity and geographical distribution.
- Data completeness and availability monitoring.
- CSV report export.

Market values are indicative estimates, not realised revenue.
Weather measurements represent historical observations, not live
conditions. Missing observations are not replaced with zero.

## Repository structure

```text
greengrid-data-platform/
├── .github/workflows/          # Automated testing
├── .streamlit/                # Dashboard configuration
├── config/                    # Source and pipeline settings
├── dashboard/                 # Streamlit, SQL access, metrics and frontend
├── databricks/
│   ├── jobs/                  # Workflow configuration
│   └── setup/                 # Catalog, volume and table creation SQL
├── docs/                      # Technical documentation
├── notebooks/                 # Exploration, validation and Databricks processing
├── sql/                       # Exploration, Silver, Gold and validation SQL
├── src/greengrid/
│   ├── bronze/                # Verified source batch handling
│   ├── ingestion/             # Source ingestion and incremental processing
│   ├── storage/               # Upload and reconciliation
│   ├── transformation/        # Weather location processing
│   └── utils/                 # Configuration, HTTP and watermark utilities
├── tests/                     # Automated regression tests
├── requirements.txt           # Pipeline dependencies
├── requirements-dashboard.txt # Dashboard dependencies
└── pyproject.toml              # Python project and test configuration
```

Local raw data, generated processing artefacts, state files, virtual environments and credentials are excluded from the repository.

## Technical documentation

- [Architecture](docs/architecture.md): system components, data flow, storage and orchestration.
- [Business requirements](docs/business_requirements.md): objectives, analytical questions, scope and acceptance criteria.
- [Data dictionary](docs/data_dictionary.md): source fields, analytical grains, Gold column definitions and metric semantics.
- [Pipeline design](docs/pipeline_design.md): ingestion, watermarks, reconciliation, transformations, failure recovery and validation.

## Getting started

### Prerequisites

- Python 3.12
- Git
- Databricks workspace with Unity Catalog, SQL warehouse and notebook compute
- Databricks CLI with access to the workspace

### 1. Set up Python

```bash
git clone https://github.com/elarhadu/greengrid-data-platform.git
cd greengrid-data-platform

python3.12 -m venv .venv
source .venv/bin/activate

python -m pip install -r requirements.txt
python -m pip install -r requirements-dashboard.txt
python -m pytest -q
```

On Windows, activate the virtual environment using the corresponding Windows command.

### 2. Configure Databricks

Authenticate the CLI using your own workspace and credentials:

```bash
databricks auth login --profile greengrid
databricks auth profiles
```

Execute the SQL scripts in `databricks/setup/` in numerical order. Use the catalog and schema names defined in the project.

### 3. Ingest source data

Review `config/settings.yaml` before running a new backfill. The following commands demonstrate the historical ingestion interfaces; adjust the dates for the desired baseline.

```bash
PYTHONPATH=src python -m greengrid.ingestion.repd

PYTHONPATH=src python -m greengrid.ingestion.elexon \
    --start 2025-01-01 --end 2025-01-08

PYTHONPATH=src python -m greengrid.ingestion.prices \
    --start 2025-01-01 --end 2025-01-31
```

Generate the weather location catalogue using the weather exploration and sampling scripts (notebooks 06 and 07) before extracting historical weather:

```bash
PYTHONPATH=src python -m greengrid.ingestion.weather \
    --start 2025-01-01 --end 2025-01-31
```

Check the incremental extraction plans before downloading further data. Initialise the configured checkpoints only after the corresponding historical data has been validated.

```bash
PYTHONPATH=src python -m greengrid.ingestion.weather_incremental --dry-run
PYTHONPATH=src python -m greengrid.ingestion.prices_incremental --dry-run
```

### 4. Transfer and reconcile

Inspect the upload inventory first:

```bash
PYTHONPATH=src python -m greengrid.storage.volume_upload --dry-run
```

Upload the validated source directories using the bulk uploader:

```bash
for source in repd elexon weather prices weather_reference; do
    PYTHONPATH=src python -m greengrid.storage.bulk_upload --source "$source"
done
```

Run the volume reconciliation and production audit notebooks (16 and 18) against the resulting manifests before Bronze ingestion. The reconciliation testing notebook (17) provides isolated verification scenarios.

### 5. Build the lakehouse

Execute the Databricks notebooks in order or use the configured workflow for Silver and Gold transformations.

- Notebooks 19–23: Bronze ingestion.
- Notebooks 24–28: Silver transformations.
- Notebook 29: Gold analytical modelling.

Review the workspace-specific notebook paths in `databricks/jobs/greengrid_baseline.json` before creating a workflow in another workspace:

```bash
databricks jobs create \
    --json @databricks/jobs/greengrid_baseline.json \
    --profile greengrid
```

The baseline notebooks and validation SQL use the validated development dataset. For different date windows or newly ingested files, review baseline-specific expected counts and manifest selections before running the checks. The supplied workflow orchestrates Silver and Gold processing; extraction, upload and Bronze preparation are separate steps.

### 6. Run the dashboard

Create or update your local `.env` using the hostname and HTTP path from your Databricks SQL warehouse's connection details:

```dotenv
DATABRICKS_SERVER_HOSTNAME=your-workspace-hostname
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/your-warehouse-id
```

Use the hostname without the URL scheme. The dashboard uses Databricks OAuth and may prompt you to sign in; no access token needs to be stored in the repository. The Gold tables must already exist and your identity must have read access.

```bash
python -m streamlit run dashboard/app.py
```

Open `http://localhost:8501`.

### 7. Run quality checks

```bash
python -m pytest -q
python -m pip check
```

GitHub Actions is configured to run automated tests on repository changes. The test suite covers ingestion, incremental loading, upload, reconciliation, weather location processing, watermark logic and dashboard calculations.

## Limitations and future work

- Source latency and historical data gaps limit the completeness of analytical joins.
- Representative weather clusters approximate geographic conditions; they do not provide asset-level telemetry.
- The REPD snapshot is not a point-in-time capacity history.
- Benchmark-derived market value excludes contract terms, hedging, curtailment and other revenue adjustments.
- The current workflow is batch-oriented. Fully scheduled end-to-end ingestion, alerting and broader deployment automation are future enhancements.

## Author

**Emmanuella Adu**  
Data Analyst | MSc Business Analytics  
[GitHub: elarhadu](https://github.com/elarhadu)
