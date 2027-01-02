# GreenGrid system architecture

[Back to project README](../README.md)

## Overview

GreenGrid is a batch-oriented data platform that separates local source acquisition from cloud storage and distributed analytical processing. The architecture is designed for auditability, reproducibility and energy-market time alignment.

The implementation uses Python for extraction and file transfer, Databricks Unity Catalog volumes for raw storage, Spark and Delta tables for transformation, Databricks Jobs for Silver and Gold orchestration, and Streamlit for consumption.

## Logical architecture

```mermaid
flowchart TB
    subgraph SRC["Public data sources"]
        REP["DESNZ REPD · CSV"]
        AGW["Elexon AGWS · JSON"]
        MID["Elexon MID · JSON"]
        MET["Open-Meteo ERA5 · JSON"]
    end

    subgraph LOCAL["Local Python execution"]
        RP["REPD ingestion"]
        EG["Generation ingestion"]
        MP["Market price ingestion"]
        LC["Capacity-weighted weather<br/>location catalogue"]
        WX["Weather ingestion"]
        CP["Watermark state · overlap windows"]
        RF["Raw payloads + metadata sidecars"]
        RR["Weather reference CSVs"]
        INV["Validated inventory + bulk upload"]
    end

    REP --> RP
    AGW --> EG
    MID --> MP
    MET --> WX
    RP --> LC
    LC --> WX
    LC --> RR
    CP -.-> EG
    CP -.-> MP
    CP -.-> WX
    RP --> RF
    EG --> RF
    MP --> RF
    WX --> RF
    RF --> INV
    RR --> INV

    subgraph DB["Databricks · greengrid catalog"]
        VOL["Raw · source_files volume"]
        MAN["Transfer manifests"]
        REC["Independent size and SHA-256<br/>reconciliation"]
        AUDIT["Monitoring · run and file audit"]
        GATE{"Reconciliation passed?"}
        REJECT["Stop · investigate mismatch"]
        B["Bronze · immutable source lineage<br/>and replay-safe record identities"]
        S["Silver · typed domain tables<br/>and latest-version resolution"]
        HALF["Gold · half-hourly performance"]
        DAILY["Gold · daily performance"]
        CAP["Gold · project capacity summary"]
        JOB["Databricks Jobs"]
        VOL --> REC
        MAN --> REC
        REC --> AUDIT
        REC --> GATE
        GATE -->|No| REJECT
        GATE -->|Yes| B
        B --> S
        S --> HALF
        HALF --> DAILY
        S --> CAP
        JOB -.-> S
        JOB -.-> HALF
        JOB -.-> DAILY
        JOB -.-> CAP
    end

    INV --> VOL
    INV --> MAN

    subgraph CON["Analytical consumption"]
        SQL["Databricks SQL warehouse · OAuth"]
        UI["Streamlit dashboard"]
        SQL --> UI
    end

    DAILY --> SQL
    CAP --> SQL
    TEST["Pytest + GitHub Actions"] -.-> LOCAL
    VAL["Persisted SQL validation"] -.-> S
    VAL -.-> HALF
    VAL -.-> DAILY
    VAL -.-> CAP
```

Solid arrows indicate data movement. Dashed arrows indicate control, validation or orchestration relationships.

## Components and responsibilities

| Component | Repository location | Responsibility |
| --- | --- | --- |
| Source configuration | `config/settings.yaml` | Endpoints, source fields, encoding, units, date windows and quality policy |
| Ingestion | `src/greengrid/ingestion/` | Historical and incremental file acquisition |
| HTTP and state | `src/greengrid/utils/` | Reusable HTTP behaviour, configuration and checkpoint persistence |
| Weather reference | `src/greengrid/transformation/weather_locations.py` | Representative project selection and cluster mapping |
| File transfer | `src/greengrid/storage/` | Production-file inventory, bulk upload, manifests and reconciliation |
| Cloud setup | `databricks/setup/` | Catalog, schemas, raw volume and Bronze table definitions |
| Operational notebooks | `notebooks/16_*` to `notebooks/29_*` | Audit, Bronze, Silver and Gold processing |
| SQL models | `sql/transformations/`, `sql/gold/` | Typed domain transformations and analytical models |
| Validation | `sql/validation/`, `tests/` | Persisted checks and automated regression tests |
| Workflow | `databricks/jobs/greengrid_baseline.json` | Silver and Gold task configuration |
| Consumer | `dashboard/` | SQL access, metrics, presentation and interactive frontend |

## Storage and lineage

### Local source boundary

The local project retains raw source payloads together with their ingestion metadata. Data is not committed to Git. The sidecars record source provenance, request parameters, ingestion timestamps, file sizes, record counts and checksums where applicable.

The volume uploader selects validated production files rather than exploratory samples. The baseline upload includes 2,971 production files: four source datasets and three derived weather-reference files.

### Unity Catalog layout

```text
greengrid
├── raw
│   └── source_files (volume)
│       ├── _manifests/
│       ├── repd/
│       ├── elexon/
│       ├── prices/
│       ├── weather/
│       └── weather_reference/
├── bronze
├── silver
├── gold
└── monitoring
    ├── reconciliation_runs
    └── reconciliation_files
```

A separate `raw.reconciliation_test_files` volume is used for isolated reconciliation testing.

The production volume contains five transfer manifests in addition to the 2,971 production files. The audit reconciled 106,077,953 production bytes. Including the manifest files, the inventory contained 2,976 files and 106,915,027 bytes.

### Data contracts by layer

| Layer | Contract | Failure behaviour |
| --- | --- | --- |
| Raw | Source files agree with their metadata and transfer manifests | Do not admit an unverified file to Bronze |
| Bronze | Preserve source payloads, provenance and stable source-record identity | Investigate invalid batches before downstream processing |
| Silver | Typed records, documented business keys, controlled versions and meaningful nulls | Reject or investigate ambiguous identities; retain known data gaps |
| Gold | Calendar-aligned analytical models with explicit availability flags | Validate expected counts and aggregate reconciliation |
| Consumption | Read only the approved Gold tables | Report connection or schema errors without silently substituting data |

Bronze is a logical source-history layer, not a guarantee of object-store immutability. Source-record identity and checksums support traceability and replay safety.

## Domain integration

The platform deliberately avoids a direct project-level join between Elexon national generation and individual REPD projects. Elexon generation is a technology-level aggregate; REPD describes individual projects. The two datasets therefore have different analytical grains.

```mermaid
flowchart LR
    REPD["Silver REPD projects"] --> MAP["Project-to-cluster mapping"]
    MAP --> LOC["Weather location catalogue"]
    LOC --> WEATHER["Cluster-hour weather observations"]
    WEATHER --> WEIGHT["Technology-level representative weather"]
    GEN["Resolved generation<br/>technology × half-hour"] --> PERF["Gold half-hourly performance"]
    PRICE["Volume-weighted market benchmark<br/>settlement half-hour"] --> PERF
    WEIGHT --> PERF
    CAL["Settlement calendar<br/>three technologies"] --> PERF
    PERF --> DAY["Gold daily performance"]
    REPD --> CAP["Gold project capacity summary"]
```

The project-to-cluster mapping supports a capacity-weighted approximation of representative weather. It does not assign measured generation to individual projects.

The performance model uses a calendar-based grain to preserve expected intervals where generation, market prices or weather are unavailable. Price values can repeat across technology rows because the benchmark applies to the same market interval; they must not be summed across technologies.

## Orchestration boundary

The workflow configuration is a six-task Silver-to-Gold job. The notebooks implement the following dependency requirements:

- REPD and weather reference transformation must be available before dependent weather analytics.
- Generation, market prices and weather must be resolved before constructing the combined analytical model.
- Gold validation reconciles daily measures against the half-hourly model.

The exact task dependency graph and notebook paths are maintained in `databricks/jobs/greengrid_baseline.json`. The baseline tables were separately validated; the job configuration was created and a workflow run initiated. Full scheduling of extraction, upload, reconciliation and Bronze ingestion is not part of the current job.

## Security and operational considerations

- Local credentials and connection configuration are kept outside version control using `.env`.
- Databricks authentication uses the CLI profile for upload and OAuth for the SQL dashboard.
- The dashboard SQL layer reads an allowlist of two approved Gold tables.
- Reconciliation gates separate file transfer from the admission of source records.
- The project uses public data; an organisation deploying it would still need workspace-specific identity, permissions, retention and monitoring policies.
- The dashboard is not a production trading system, and no transactions are executed.

## Architectural trade-offs

| Decision | Benefit | Limitation |
| --- | --- | --- |
| Batch extraction rather than streaming | Matches the historical APIs and simplifies replay | Freshness is bounded by publication and ingestion delays |
| Local ingestion plus Databricks processing | Makes extraction testable independently of cluster access | Requires a transfer and reconciliation step |
| Raw payloads plus sidecars | Supports provenance and independent verification | Adds storage and metadata overhead |
| Capacity-weighted weather location reduction | Reduces requests while representing technology geography | Approximates national rather than asset-specific conditions |
| Calendar-led analytical model | Exposes coverage and preserves missing observations | More rows than a direct inner join |
| Gold tables as a consumption contract | Separates ETL from dashboard code | Requires maintaining and validating the analytical schema |

For the extraction process and operational recovery instructions, see [Pipeline design](pipeline_design.md). For table grains and metric definitions, see [Data dictionary](data_dictionary.md).
