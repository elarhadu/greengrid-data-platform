# GreenGrid pipeline design

[Back to project README](../README.md)

## Overview

GreenGrid combines configuration-driven extraction, independent file verification and medallion transformations. It separates data acquisition from analytical modelling so each component can be tested, retried and audited independently.

```mermaid
flowchart LR
    A["Plan source windows"] --> B["Extract or reuse validated batch"]
    B --> C["Validate source payload"]
    C --> D["Persist raw file and metadata"]
    D --> E["Advance eligible checkpoint"]
    D --> F["Build transfer inventory"]
    F --> G["Upload and write manifest"]
    G --> H{"Remote reconciliation"}
    H -->|Mismatch| R["Stop and investigate"]
    H -->|Verified| I["Bronze"]
    I --> J["Silver"]
    J --> K["Gold"]
    K --> L["Persisted validation"]
    L --> M["Dashboard consumption"]
```

Checkpoints describe successfully validated local extraction coverage, not the completion of Bronze, Silver or Gold processing. A separate reconciliation and transformation process is required for the cloud data.

## 1. Source ingestion contracts

| Source | Acquisition | Extraction window | Identity and quality considerations |
| --- | --- | --- | --- |
| REPD | CSV snapshot | Publication snapshot | CP1252 encoding, required fields, row count, file checksum |
| Elexon AGWS | JSON API | Publication-time ranges in UTC | Publication and generation timestamps differ; document revisions and repeat observations |
| Elexon MID | JSON API | Settlement-date ranges | Provider-specific records, London settlement calendar, zero volume and negative prices |
| Open-Meteo ERA5 | JSON archive API | Inclusive calendar-date windows per representative location | Expected hourly fields, units, timestamps, coordinate displacement, overlapping versions |

The ingestion modules use `config/settings.yaml` and shared utilities. Source-specific validation is performed before data is admitted to subsequent processing.

### Historical backfills

Backfills use bounded windows rather than one unbounded request. Filenames and metadata express the requested range so existing validated batches can be reused.

- REPD: one October 2026 snapshot.
- Generation: publication-time batches, with historical data and later incremental extraction.
- Market prices: 31-day batch configuration used for the 2025–2026 baseline.
- Weather: monthly windows per location, including partial months where the requested end date falls inside a month.

The production source inventory is:

| Source | Payloads | Metadata sidecars | Reference files | Total files |
| --- | ---: | ---: | ---: | ---: |
| REPD | 1 | 1 | 0 | 2 |
| Elexon generation | 109 | 109 | 0 | 218 |
| Elexon market prices | 24 | 24 | 0 | 48 |
| Weather | 1,350 | 1,350 | 0 | 2,700 |
| Weather reference | 0 | 0 | 3 | 3 |
| **Total** | **1,484** | **1,484** | **3** | **2,971** |

Exploration samples and probe responses are excluded from the production transfer inventory.

## 2. Incremental state management

Incremental extractors maintain watermarks in local `data/state/`. This separates new acquisition from previously downloaded ranges.

| Source | Checkpoint concept | Replay policy |
| --- | --- | --- |
| Elexon generation | UTC publication-time checkpoint | Reprocess an overlapping publication range to account for delayed/revised documents |
| Market prices | Last eligible settlement-date checkpoint | Configured one-day availability lag and seven-day overlap |
| Weather | Last eligible UTC observation date | Configured seven-day availability lag and seven-day overlap |

Weather and price overlap windows are computed when there is a new eligible range. If the eligible date is not later than the saved checkpoint, the extractor returns a no-op rather than moving the checkpoint backwards or downloading future data.

```mermaid
flowchart TD
    A["Load configured initial or persisted watermark"] --> B["Calculate eligible source boundary"]
    B --> C{"New eligible range?"}
    C -->|No| D["No-op · preserve checkpoint"]
    C -->|Yes| E["Plan new range and refresh overlap"]
    E --> F{"Dry run?"}
    F -->|Yes| G["Report plan · no download or state change"]
    F -->|No| H["Download or validate cached batches"]
    H --> I{"All extraction checks passed?"}
    I -->|No| J["Report failure · retain prior checkpoint"]
    I -->|Yes| K["Atomically save successful watermark"]
```

The checkpoint utility writes timezone-aware values in UTC and atomically replaces the state file. A configured initial checkpoint is not proof that a backfill was completed. Validate historical coverage before beginning incremental extraction on a fresh machine.

Useful commands from the repository root:

```bash
PYTHONPATH=src python -m greengrid.ingestion.weather_incremental --dry-run
PYTHONPATH=src python -m greengrid.ingestion.prices_incremental --dry-run
```

An explicit `--as-of` date can be used for deterministic replay planning. Do not use a future eligible date to trigger production extraction.

## 3. Weather sampling and acquisition

Downloading a weather request for every project would produce unnecessary request volume and repeated nearby grid observations. GreenGrid uses capacity-weighted geographic clustering to select representative locations.

The pipeline uses qualifying REPD projects, converts British National Grid coordinates (EPSG:27700) to latitude and longitude (EPSG:4326), and constructs the reference files for subsequent ERA5 requests.

The baseline configuration:

| Technology | Representative clusters |
| --- | ---: |
| Solar Photovoltaics | 20 |
| Wind Onshore | 20 |
| Wind Offshore | 10 |
| Total | 50 |

Capacity-weighted K-means uses a fixed random state of 42 and 20 initialisations in the baseline configuration. The reference catalogue records capacity weights and representative distances. Each technology's weights must sum to one. Land/sea cell-selection settings reflect the corresponding technology.

The initial 2025 extraction produced 600 monthly batches. The incremental history added 750 batches, including refresh windows. At the final weather checkpoint of 23 December 2026:

- 1,350 validated production weather batches were available.
- 883,200 hourly raw observations were present.
- 16,800 excess observations were resolved through overlapping-version selection.
- 866,400 unique cluster-hour observations remained.
- All 50 locations were complete for the declared weather window from 1 January 2025 to 23 December 2026.
- Nine measurement variables per unique observation yielded 7,797,600 weather measurements.

Shared returned grid points are valid; cluster-hour is the business key rather than returned coordinates.

## 4. Transfer and reconciliation

### Upload

The storage component validates source-file eligibility, constructs an inventory and stages production files for bulk transfer. The CLI copies source files into the `greengrid.raw.source_files` volume, with transfer manifests retained locally and under `_manifests/` in the volume.

A successful upload is initially reported as `uploaded_unverified`. This status does not establish data integrity.

```bash
PYTHONPATH=src python -m greengrid.storage.volume_upload --dry-run

for source in repd elexon weather prices weather_reference; do
    PYTHONPATH=src python -m greengrid.storage.bulk_upload --source "$source"
done
```

### Independent verification

Notebook `16_volume_reconciliation.py` selects a specific transfer manifest and independently measures the remote file length and SHA-256 hash. It reconciles expected and observed paths and reports failed files.

The production baseline had five manifests, 2,971 verified production files and 106,077,953 verified bytes. The production audit in notebook 18 persists reconciliation runs and file-level outcomes. Notebook 17 exercises isolated reconciliation testing.

The reconciliation gate is deliberately separate from the upload process. Copy success cannot prove that the remote bytes match the source.

## 5. Bronze ingestion

The Bronze notebooks consume files that have passed reconciliation. Original source fields and source-row lineage are preserved. Stable source-record identifiers prevent reinsertion of already ingested records on replay.

| Notebook | Dataset | Baseline source size |
| --- | --- | ---: |
| `19_bronze_repd_ingestion.py` | REPD projects | 14,968 rows |
| `20_bronze_elexon_ingestion.py` | AGWS generation | 109,512 rows |
| `21_bronze_prices_ingestion.py` | MID provider prices | 69,690 rows |
| `22_bronze_weather_ingestion.py` | Hourly weather source versions | 883,200 rows |
| `23_bronze_weather_reference_ingestion.py` | Weather reference files | Three files |

Bronze preserves source-level overlaps and revisions, rather than deciding which observation is analytically authoritative at extraction time.

## 6. Silver transformation

### REPD projects

Standardise identifiers, dates, numeric capacity and development-status fields. Retain meaningful nulls when values are absent or cannot be interpreted. The baseline exact duplicate project row was resolved, resulting in 14,967 unique project records.

### Weather reference

Validate cluster identity, representative locations, project-to-cluster links, capacity weights and referential integrity before using weather clusters in downstream models.

### Elexon generation

Parse generation and publication timestamps and validate settlement periods and generation quantities. Resolve repeated observations using source document revisions and publication order. Detect ambiguous latest versions rather than using arbitrary duplicate removal.

The baseline moved from 109,512 Bronze records to 102,897 resolved generation business keys, resolving 6,615 excess source records. Source coverage gaps were measured over the actual generation time range rather than replaced with zero generation.

### Elexon prices

Retain provider rows, including valid zero-volume records and negative prices. Apply the settlement calendar and resolve provider-level business keys. Compute an interval-level volume-weighted benchmark from positive-volume records. If active pricing is unavailable, the benchmark remains null.

The validated baseline has 69,690 provider records and 34,944 settlement periods, of which 34,925 have an active benchmark price.

### Weather observations

Flatten hourly source arrays, validate units and timestamps, reconcile metadata to the location catalogue and resolve overlapping cluster-hour versions by latest ingestion. The baseline retained 866,400 unique observations after removing 16,800 excess rows.

## 7. Gold modelling

The Gold performance model creates a settlement-period calendar for the three renewable technologies:

- Solar Photovoltaics
- Wind Onshore
- Wind Offshore

Generation, interval market benchmark and representative weather are aligned to this expected grid. The model retains missing source values and separate availability indicators.

| Output | Grain | Main analytical purpose |
| --- | --- | --- |
| `renewable_performance_half_hourly` | Interval × technology | Energy, market valuation, representative weather and availability |
| `renewable_performance_daily` | Date × technology | Daily energy, capture price, indicative value and coverage |
| `project_capacity_summary` | Technology × country × development status | Project counts and reported capacity |

The half-hourly baseline covers 34,944 expected settlement periods with three technologies (104,832 rows). Daily aggregation yields 728 dates × three technologies (2,184 rows).

The date boundary of the Gold model is independent of the weather extraction boundary. Consequently, the weather source can be 100% complete through 23 December 2026 while Gold weather coverage is 99.1758% across the longer performance baseline.

The Gold model calculates energy from power using the half-hour duration. Indicative market value uses only generation matched to a valid price. Capture price uses priced energy as its denominator. See [Data dictionary](data_dictionary.md) for details.

### Calendar and validation evidence

| Validation | Baseline result |
| --- | ---: |
| Gold half-hourly count and unique keys | 104,832 |
| Available generation technology-period rows | 102,672 |
| Available price technology-period rows | 104,775 |
| Available weather technology-period rows | 103,968 |
| Gold daily count and unique keys | 2,184 |
| Generation aggregation mismatches | 0 |
| Priced generation aggregation mismatches | 0 |
| Market value aggregation mismatches | 0 |
| Project count reconciled | 14,967 |
| Capacity aggregation mismatches | 0 |

The checked-on-baseline validation scripts contain expected counts and ranges. Changes to source windows or selected manifests require corresponding updates to baseline-specific validation parameters, followed by fresh reconciliation.

## 8. Workflow orchestration and operational monitoring

The configured Databricks job runs Silver and Gold transformation tasks. The intended operational sequence is:

1. Run the local historical or incremental extractor.
2. Validate the raw batches and reference inventory.
3. Upload new production files and retain the transfer manifests.
4. Reconcile remote files; persist the production audit.
5. Admit verified files to Bronze.
6. Run the Silver and Gold workflow.
7. Execute persisted validations.
8. Refresh the dashboard after the analytical data is ready.

The supplied job does not automatically schedule all eight steps. It orchestrates the transformation stage, while local acquisition, verified transfer and Bronze readiness remain explicit prerequisites.

Inspect the latest run from the CLI:

```bash
databricks jobs list --profile greengrid

# Substitute the actual job run ID.
databricks jobs get-run <RUN_ID> --profile greengrid
```

The reconciliation audit records successful and failed file verification, and ingestion metadata supplies extraction-level diagnostics. A production extension would add unattended scheduling, alerting, stale-data thresholds, retry metrics and run-level service objectives.

## 9. Failure handling and recovery

| Scenario | Expected response |
| --- | --- |
| API timeout or transient HTTP failure | Allow configured retries; inspect logs; rerun failed extraction without unconditional force-refresh |
| Invalid schema, units or timestamps | Stop batch admission; investigate source change and update validation deliberately |
| Existing valid local batch | Reuse it when appropriate rather than downloading unnecessarily |
| Checkpoint not advanced | Retain the previous checkpoint and replay the eligible range after fixing the failure |
| Unverified upload | Run reconciliation before Bronze processing |
| Checksum or byte mismatch | Re-transfer affected verified local files; reconcile again |
| Bronze replay | Confirm stable source-record identity and unchanged persisted counts |
| Ambiguous latest source version | Investigate conflicting records before choosing an authoritative value |
| Missing public source observation | Report coverage gap and retain null; do not silently fill with zero |
| Persisted Gold mismatch | Investigate upstream Silver inputs and reconciliation before presenting updated results |
| Dashboard connection error | Verify SQL warehouse availability, OAuth identity and Gold schema |

Do not reset watermarks, force downloads or overwrite reconciled files merely to make a validation count pass. Use the baseline expected results as a diagnostic reference, not as an instruction to conceal source gaps.

## 10. Testing strategy

The final local regression test suite passed **593 tests** after repository cleanup.

The test modules cover:

- CSV and JSON ingestion contracts.
- Elexon generation and price incremental planning.
- Weather acquisition, validation, caching and location selection.
- Watermark parsing and atomic persistence.
- Transfer inventory, bulk upload and file reconciliation.
- Dashboard metric calculations and presentation payloads.

Databricks SQL and notebook checks independently validate persisted tables, source counts, uniqueness, missingness, reference consistency and analytical aggregates.

```bash
python -m pytest -q
python -m pip check
```

The GitHub Actions workflow provides repository-level automated testing. Local Python tests do not replace cloud-table validation, and passing tests do not imply that an external data source is always available.
