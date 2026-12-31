-- GreenGrid Data Platform
-- Unity Catalog infrastructure setup
-- Safe to rerun without recreating existing resources

CREATE CATALOG IF NOT EXISTS greengrid
COMMENT 'GreenGrid renewable energy data platform';


-- Raw storage

CREATE SCHEMA IF NOT EXISTS greengrid.raw
COMMENT 'Original source files and ingestion metadata';


-- Medallion architecture

CREATE SCHEMA IF NOT EXISTS greengrid.bronze
COMMENT 'Raw source-aligned Delta tables';

CREATE SCHEMA IF NOT EXISTS greengrid.silver
COMMENT 'Validated, cleaned and reconciled data';

CREATE SCHEMA IF NOT EXISTS greengrid.gold
COMMENT 'Business metrics and analytical datasets';


-- Operational monitoring

CREATE SCHEMA IF NOT EXISTS greengrid.monitoring
COMMENT 'Pipeline execution and data quality monitoring';


-- Managed storage volume

CREATE VOLUME IF NOT EXISTS greengrid.raw.source_files
COMMENT 'Original source datasets and ingestion metadata for GreenGrid';


-- Infrastructure verification

SHOW CATALOGS;

SHOW SCHEMAS IN greengrid;

SHOW VOLUMES IN greengrid.raw;