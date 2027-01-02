# GreenGrid data dictionary

[Back to project README](../README.md)

## Conventions

This dictionary describes source contracts, logical analytical grains and the Gold fields confirmed by the dashboard data-access code and persisted validation results. The Databricks table definitions and transformation SQL remain the authority for physical types, nullability and the complete schema. Intermediate sections distinguish logical field concepts from verified physical column names rather than assuming unobserved DDL.

| Convention | Meaning |
| --- | --- |
| Business key | The natural identity of a logical observation, independent of its source file |
| Source-record identity | The identity of a particular source record used to support replay-safe ingestion |
| UTC timestamp | Time-zone-aware interval or publication time |
| Settlement date | Electricity-market calendar date in Europe/London |
| Settlement period | Half-hourly interval number within a settlement date |
| MW | Power or capacity |
| MWh | Energy generated or traded |
| GBP/MWh | Electricity price |
| Null | Unavailable or invalid-as-null value, not necessarily zero |

Great Britain's settlement calendar has 48 half-hourly periods on a normal day, 46 on the spring daylight-saving transition and 50 on the autumn transition. UTC timestamps distinguish repeated local-time intervals.

## Source contracts

### DESNZ Renewable Energy Planning Database (REPD)

Grain: one published project record in a snapshot. The October 2026 baseline contains 14,968 source rows and 53 source fields; one exact duplicate project row was resolved to yield 14,967 unique projects.

Selected source fields are shown below.

| Source field | Meaning | Interpretation |
| --- | --- | --- |
| `Ref ID` | REPD project reference | Preserve as an identifier; not a quantity |
| `Site Name` | Project/site name | May be missing; not a unique key |
| `Technology Type` | Project technology | Standardise for analysis and joining |
| `Installed Capacity (MWelec)` | Reported electrical capacity | MW, nullable when not reported |
| `Development Status` | Detailed project status | Distinguish operational and pipeline projects |
| `Development Status (short)` | Short status category | Used for analytical summaries |
| `Country`, `Region`, `County` | Administrative geography | Optional in the source |
| `X-coordinate`, `Y-coordinate` | British National Grid coordinates | EPSG:27700; convert for geographic weather requests |
| `Operational` | Reported operational date | Nullable and subject to parse validation |
| `Record Last Updated (dd/mm/yyyy)` | Source record update date | Date-format validation required |

The source CSV uses Windows-1252 (cp1252) encoding in the baseline. The REPD catalogue includes technologies and development statuses beyond the three technologies in the performance model.

### Elexon AGWS

Grain: a published generation observation by technology, interval and document version. The source response contains ten fields.

| JSON field | Meaning |
| --- | --- |
| `dataset` | Dataset code, AGWS |
| `documentId` | Source publication document ID |
| `documentRevisionNumber` | Source document revision |
| `publishTime` | UTC publication timestamp |
| `businessType` | Wind or solar generation category |
| `psrType` | Source technology, Solar, Wind Onshore or Wind Offshore |
| `quantity` | Observed or estimated generation power in MW |
| `startTime` | UTC generation interval start |
| `settlementDate` | Market settlement calendar date |
| `settlementPeriod` | Settlement period number |

Publication time is the extraction cursor, not the time when electricity was generated. The resolved performance business key is generation interval plus technology. The document identifier alone is not a sufficient business key.

### Elexon MID

Grain: one market index record for a data provider and settlement interval. The source has seven fields.

| JSON field | Meaning |
| --- | --- |
| `dataset` | Dataset code, MID |
| `startTime` | UTC settlement interval start |
| `dataProvider` | Elexon market data-provider code |
| `settlementDate` | Market calendar date |
| `settlementPeriod` | Settlement-period number |
| `price` | Market index price, GBP/MWh |
| `volume` | Reported market volume, MWh |

Baseline providers: `APXMIDP` and `N2EXMIDP`. The provider-level business key is settlement date, settlement period and provider. Negative prices can be valid. Zero volume is valid but does not contribute to an active weighted benchmark.

### Open-Meteo historical weather

Grain after flattening the source hourly arrays: one representative weather cluster and UTC observation hour. Weather metadata retains the cluster ID, representative project, requested and returned coordinates, model, units, ingestion timestamp and source-file identity.

| Hourly field | Unit |
| --- | --- |
| `time` | ISO-8601 observation timestamp, requested in UTC |
| `temperature_2m` | °C |
| `precipitation` | mm |
| `cloud_cover` | % |
| `wind_speed_10m` | m/s |
| `wind_speed_100m` | m/s |
| `wind_direction_100m` | degrees |
| `shortwave_radiation` | W/m² |
| `direct_radiation` | W/m² |
| `diffuse_radiation` | W/m² |

The selected model is ERA5. Source-level request windows are inclusive calendar dates, with hourly timestamps expected to cover the complete requested window. Model-grid coordinates can differ from requested site coordinates; the displacement is recorded in batch metadata.

## Weather reference data

### `weather_locations.csv`

One row per representative cluster. The baseline has 50 clusters: 20 solar PV, 20 onshore wind and 10 offshore wind.

| Column | Definition |
| --- | --- |
| `cluster_id` | Stable cluster identifier |
| `technology` | Standardised renewable technology |
| `representative_project_id` | REPD reference of selected representative project |
| `representative_site_name` | Representative site name |
| `country`, `region` | Representative project geography |
| `latitude`, `longitude` | Requested geographic coordinates, EPSG:4326 |
| `centre_easting`, `centre_northing` | Cluster centre in British National Grid, metres |
| `project_count` | Number of projects assigned to the cluster |
| `cluster_capacity_mw` | Aggregate capacity of mapped projects |
| `technology_capacity_weight` | Cluster capacity divided by total mapped capacity for its technology |
| `mean_distance_km` | Mean project-to-representative distance |
| `weighted_mean_distance_km` | Capacity-weighted mean distance |
| `max_distance_km` | Maximum project-to-representative distance |

Capacity weights sum to 1 within each technology. Weather grid points are not business keys; two different clusters may map to the same returned weather-model coordinates.

### `project_cluster_mapping.csv`

One row per mapped qualifying project. The baseline contains 2,065 mapped projects.

| Column | Definition |
| --- | --- |
| `project_id`, `site_name` | REPD project identity and name |
| `technology`, `capacity_mw` | Project technology and capacity in MW |
| `country`, `region`, `operational_date` | Geographic and operational reference information |
| `easting`, `northing` | British National Grid coordinates |
| `latitude`, `longitude` | Converted geographic coordinates |
| `cluster_id` | Assigned weather cluster |
| `representative_project_id` | Reference of representative project for that cluster |
| `distance_to_representative_km` | Distance from project to representative location |

The third reference file, `weather_candidates.csv`, supports the location-selection process. The reference files are derived from REPD, not additional independent source feeds.

## Lakehouse table registry

| Layer | Dataset or table | Logical grain |
| --- | --- | --- |
| Bronze | `greengrid.bronze.repd_projects` | Snapshot source row |
| Bronze | `greengrid.bronze.elexon_generation` | Source generation record/version |
| Bronze | `greengrid.bronze.market_prices` | Source provider-price row |
| Bronze | Weather observations | Source cluster-hour record/version |
| Bronze | Weather reference data | Source reference-file row |
| Silver | REPD projects | Resolved REPD project |
| Silver | Weather location catalogue and mapping | Cluster or mapped project |
| Silver | `greengrid.silver.elexon_generation` | Resolved generation interval × technology |
| Silver | Provider market prices | Settlement interval × provider |
| Silver | Market benchmark | Settlement interval |
| Silver | Weather observations | Resolved cluster × UTC hour |
| Gold | `greengrid.gold.renewable_performance_half_hourly` | Settlement interval × technology |
| Gold | `greengrid.gold.renewable_performance_daily` | Settlement date × technology |
| Gold | `greengrid.gold.project_capacity_summary` | Technology × country × development status |
| Monitoring | `greengrid.monitoring.reconciliation_runs` | Manifest reconciliation run within an audit batch |
| Monitoring | `greengrid.monitoring.reconciliation_files` | File reconciliation result within an audit batch |

Source lineage is preserved in Bronze and carried into transformations where appropriate. The Silver REPD projection includes verified fields such as `project_id`, `site_name`, `technology`, `capacity_mw`, `development_status_short`, `country`, `operational_date` and `capacity_quality_status`.

Intermediate table names not explicitly confirmed above are described by their logical domain. Use the schema inspection commands at the end of this document for the authoritative physical inventory.

## Gold analytical models

### `greengrid.gold.renewable_performance_half_hourly`

**Grain:** one expected settlement interval for each of the three renewable technologies.

The baseline contains 104,832 rows, representing 34,944 expected settlement periods × three technologies. The logical record comprises:

| Field group | Meaning |
| --- | --- |
| Calendar identity | Settlement date, period and UTC interval identity |
| Technology | Solar Photovoltaics, Wind Onshore or Wind Offshore |
| Generation | Available generation power and energy derived for the half-hour |
| Market | The benchmark price applicable to the same settlement period |
| Weather | Representative weather associated with the technology and time |
| Valuation | Generation matched to a valid benchmark price |
| Availability | Distinct indicators for generation, price, weather and valuation |

Missing source observations remain represented in the calendar. The exact half-hourly column names and data types are defined in `sql/gold/01_renewable_performance_half_hourly.sql`.

### `greengrid.gold.renewable_performance_daily`

**Business key:** `settlement_date` + `technology`.

Baseline: 2,184 rows (728 settlement dates × three technologies).

The following physical column names are confirmed by the dashboard data reader and presentation code. The type column describes the logical meaning, not an assertion about Spark precision.

| Column | Logical type / unit | Definition |
| --- | --- | --- |
| `settlement_date` | Date | Europe/London market settlement date |
| `technology` | String | Standardised renewable technology |
| `expected_periods` | Count | Expected number of half-hourly technology-period rows |
| `observed_generation_periods` | Count | Periods containing available generation |
| `available_price_periods` | Count | Periods containing an available benchmark price |
| `available_weather_periods` | Count | Periods containing representative weather |
| `valued_generation_periods` | Count | Periods with available generation and price for valuation |
| `observed_generation_mwh` | MWh | Energy from observed generation intervals |
| `priced_generation_mwh` | MWh | Observed energy matched to a valid benchmark price |
| `indicative_market_value_gbp` | GBP | Total indicative market value of priced generation |
| `benchmark_capture_price_gbp_mwh` | GBP/MWh | Indicative value divided by priced energy, where priced energy is positive |
| `average_market_price_gbp_mwh` | GBP/MWh | Daily average of available market benchmark prices |
| `average_temperature_c` | °C | Average representative temperature |
| `average_wind_speed_ms` | m/s | Average representative wind speed |
| `average_radiation_wm2` | W/m² | Average representative solar radiation |
| `average_cloud_cover_pct` | % | Average representative cloud cover |
| `generation_coverage_pct` | % | Observed generation periods divided by expected periods × 100 |
| `price_coverage_pct` | % | Available price periods divided by expected periods × 100 |
| `weather_coverage_pct` | % | Available weather periods divided by expected periods × 100 |
| `valuation_coverage_pct` | % | Valued generation periods divided by expected periods × 100 |

Counts are non-negative and no availability count should exceed the expected-period count. For exact weather aggregation choices and physical precision, inspect `sql/gold/02_renewable_performance_daily.sql` and the underlying half-hourly model.

### `greengrid.gold.project_capacity_summary`

**Business key:** technology + country + development status.

| Column | Logical type / unit | Definition |
| --- | --- | --- |
| `technology` | String | REPD technology category |
| `country` | String | Reported country |
| `development_status` | String | Project development status used for grouping |
| `project_count` | Count | Number of resolved projects in the group |
| `projects_with_valid_capacity` | Count | Projects with valid reported capacity |
| `projects_without_valid_capacity` | Count | Projects without valid capacity |
| `known_capacity_mw` | MW | Sum of valid reported capacity |

The capacity totals reconcile to the Silver project data. Known capacity is not a claim about an operator's owned portfolio, and non-operational projects must not be represented as installed operating capacity.

## Metric calculations

### Observed generation

For a valid half-hourly generation observation:

```text
Energy (MWh) = Generation power (MW) × 0.5 hours
```

Aggregate energy by summation across available observations. Missing observations remain missing; valid zero generation remains zero.

### Market benchmark

For a settlement interval with valid active provider records:

```text
Benchmark price (GBP/MWh) =
    sum(provider price × positive provider volume)
    / sum(positive provider volume)
```

If no active provider volume is available, the benchmark is unavailable. Negative prices retain their sign.

### Indicative market value and capture price

```text
Interval indicative value (GBP) =
    observed generation energy (MWh) × benchmark price (GBP/MWh)

Capture price (GBP/MWh) =
    sum(indicative market value)
    / sum(priced generation energy)
```

Both value and priced energy use observations where generation and benchmark price are available. Capture price is unavailable when the denominator is zero or missing. Do not average daily capture prices without weighting by priced energy.

### Coverage

```text
Coverage (%) = 100 × available periods / expected periods
Missing periods = expected periods - available periods
```

Aggregate coverage using summed numerators and denominators rather than averaging percentages across days with different numbers of settlement periods.

### Generation mix

```text
Technology share (%) =
    100 × observed technology energy / total observed selected energy
```

Generation mix is a share of observed generation, not a share of total UK electricity demand or total UK electricity supply.

## Monitoring and file provenance

The file reconciliation results expose the following verified fields:

| Column | Meaning |
| --- | --- |
| `relative_path` | Production file path relative to the raw volume |
| `source` | Source directory/category |
| `expected_size_bytes`, `actual_size_bytes` | Manifest and independently measured byte counts |
| `expected_sha256`, `actual_sha256` | Manifest and independently computed checksums |
| `transfer_status` | Upload-stage file status |
| `verification_status` | File reconciliation outcome |
| `verified_at_utc` | Verification timestamp |
| `manifest_filename` | Transfer-manifest identity |

These fields describe the reconciliation output. The complete persisted audit schema, including run associations, is defined in `databricks/setup/02_create_reconciliation_audit.sql`.

## Inspect the physical schemas

Execute the following in a Databricks SQL editor to obtain the deployed table inventory:

```sql
SHOW TABLES IN greengrid.bronze;
SHOW TABLES IN greengrid.silver;
SHOW TABLES IN greengrid.gold;
SHOW TABLES IN greengrid.monitoring;
```

Inspect the analytical and monitoring contracts:

```sql
DESCRIBE TABLE greengrid.gold.renewable_performance_half_hourly;
DESCRIBE TABLE greengrid.gold.renewable_performance_daily;
DESCRIBE TABLE greengrid.gold.project_capacity_summary;
DESCRIBE TABLE greengrid.monitoring.reconciliation_files;
DESCRIBE TABLE greengrid.monitoring.reconciliation_runs;
```

Use the DDL and transformation scripts as the source of truth if a physical schema changes. The baseline counts and logical metric rules should be reconciled again after any change to the analytical grain.
