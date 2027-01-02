# GreenGrid business requirements

[Back to project README](../README.md)

## Project context

Renewable energy teams need reliable information about electricity production, operational and planned capacity, wholesale market conditions and weather variability. These datasets are often published separately, with different update schedules, geographical coverage and levels of detail.

GreenGrid is an independent portfolio project modelling this problem using publicly available datasets. The stakeholder roles below are illustrative personas, not actual commissioning clients or representatives of a named energy company.

## Objectives

1. Build a repeatable and auditable renewable energy data platform.
2. Provide consistent market and generation analytics across solar PV, onshore wind and offshore wind.
3. Make data gaps and revision handling visible to users of the analytical layer.
4. Support historical exploration and repeatable incremental acquisition.
5. Demonstrate practical data engineering decisions, testing and operational documentation.

## Intended users

| Persona | Information need |
| --- | --- |
| Renewable energy analyst | Observed generation trends, energy mix and weather context |
| Commercial analyst | Benchmark prices, capture prices and indicative market value |
| Asset planning analyst | Project counts, technology composition and development status |
| Data engineer | Source freshness, reconciliation, coverage, lineage and replay safety |

## Analytical questions

- How does observed renewable electricity generation vary by technology and time period?
- What proportion of observed renewable generation comes from solar PV, onshore wind and offshore wind?
- How do representative weather conditions vary alongside generation?
- How do benchmark electricity prices and technology-level capture prices change over time?
- Which technologies, countries and development statuses have the largest reported project capacities?
- How complete are the underlying generation, market-price, weather and valuation observations?
- Which data limitations should be considered before interpreting the results?

The platform supports descriptive and diagnostic exploration. Observed associations with weather do not establish causation.

## Functional requirements

| ID | Requirement | Baseline acceptance evidence |
| --- | --- | --- |
| FR-01 | Acquire REPD, Elexon generation, Elexon market prices and Open-Meteo weather from real source interfaces | Historical ingestion completed for the four sources |
| FR-02 | Record source provenance, extraction metadata and checksums | Metadata sidecars and production transfer manifests inspected |
| FR-03 | Support restartable historical extraction and incremental ingestion | Batch reuse, dry runs, overlap windows and checkpoint tests |
| FR-04 | Independently verify transferred files against manifests | 2,971 files verified; every production reconciliation passed |
| FR-05 | Preserve source records and avoid duplicate insertion when reprocessing the same verified files | REPD, generation and price Bronze replays inserted zero new records |
| FR-06 | Produce typed, deduplicated Silver domain tables | Persisted transformation and coverage validation passed |
| FR-07 | Align generation, benchmark prices and representative weather to a settlement calendar | 104,832 Gold half-hourly technology records; unique business keys validated |
| FR-08 | Produce daily performance and project capacity summaries | 2,184 daily records and 14,967 reconciled project counts |
| FR-09 | Expose data-availability metrics and preserve missing observations | Coverage reconciliation and availability-flag validation passed |
| FR-10 | Provide interactive generation, market, asset and data-quality analysis | Five-view dashboard implemented with verified Gold SQL connectivity |
| FR-11 | Define an orchestration workflow for Silver and Gold transformations | Databricks job configuration created and run initiated |

## Non-functional requirements

| Area | Requirement |
| --- | --- |
| Correctness | Validate schemas, units, settlement periods, record identities and aggregate reconciliation |
| Data integrity | Use file-size comparison and SHA-256 verification between local and remote storage |
| Reliability | Retry eligible HTTP failures, reuse validated batches and advance checkpoints only after successful validation |
| Idempotency | Replaying the same source inputs must not inflate Bronze counts or analytical business keys |
| Reproducibility | Keep source configuration, transformations, notebook code, job definitions and automated tests in version control |
| Maintainability | Separate source acquisition, storage, transformations, analytical calculations and presentation |
| Security | Keep credentials outside Git; authenticate access to the Databricks workspace |
| Observability | Persist reconciliation audit tables, capture ingestion metadata and expose coverage results |
| Usability | Provide interactive filters and fit the desktop dashboard charts within the viewport, with responsive fallbacks for smaller screens |
| Transparency | Distinguish observed values, unavailable values and indicative estimates |

These are engineering design requirements, not contractual availability or response-time commitments.

## Scope

### Included

- Public renewable project snapshots from REPD.
- Historical and incremental Elexon AGWS generation and MID prices.
- Historical and incremental representative weather observations using Open-Meteo ERA5.
- A capacity-weighted location catalogue for solar PV, onshore wind and offshore wind.
- Local raw storage, file transfer, cloud reconciliation and production audit.
- Bronze, Silver and Gold transformations within the Databricks lakehouse.
- SQL analytical models, automated testing and a Streamlit dashboard.

### Excluded

- Real-time asset telemetry or individual turbine/solar-panel monitoring.
- Asset ownership, contract data or realised revenue accounting.
- Power-demand or consumption measurement and net energy balance calculation.
- Forecasting, automated trading, energy dispatch or operational control.
- A production SLA or continuously scheduled end-to-end ingestion.
- Inferring historical installed capacity directly from a single REPD snapshot.

## Baseline acceptance criteria

| Measure | Expected interpretation | Validated baseline |
| --- | --- | ---: |
| File integrity | Every admitted production file matches its manifest | 2,971 of 2,971 |
| REPD business keys | Duplicate project rows resolved | 14,967 unique projects |
| Silver weather | Complete cluster-hour coverage for its own historical window | 866,400 unique observations |
| Gold performance | One row per expected settlement interval and technology | 104,832 rows |
| Daily Gold output | One row per settlement date and technology | 2,184 rows |
| Gold generation coverage | Missing records quantified, not zero-filled | 97.9396% |
| Gold price coverage | Missing benchmark values quantified | 99.9456% |
| Gold weather coverage | Source-date limitations reflected in the model | 99.1758% |
| Automated test suite | No failing local regression tests at final cleanup | 593 passed |

Completeness is evaluated against each dataset's declared coverage window. A source may pass its integrity and transformation checks while still containing genuine coverage gaps. GreenGrid does not impose an unsupported requirement that public data must be 100% complete.

## Reporting and analytical guardrails

- Generation is measured as observed electricity energy, not installed capacity.
- Market value is an indicative estimate derived from benchmark prices, not realised revenue.
- Negative market prices are retained.
- Zero solar generation may be valid, especially outside daylight hours.
- Zero-volume market provider records are retained for audit but excluded from price weighting.
- Weather observations represent selected geographic clusters and their capacity weights, not measurements from every project.
- Project development statuses distinguish operational assets from planned, abandoned and other project states.
- Gold completeness counts represent technology-settlement-period records. National price availability should be evaluated at the settlement-period grain when reporting the market itself.

See [Data dictionary](data_dictionary.md) for metric definitions and [Architecture](architecture.md) for component relationships.
