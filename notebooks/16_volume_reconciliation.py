# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Raw Volume Reconciliation
# MAGIC
# MAGIC Verify uploaded source files against their expected
# MAGIC file sizes and SHA-256 checksums before Bronze ingestion.

# COMMAND ----------

import sys

from pathlib import Path

# Locate the project source directory.

for directory in [Path.cwd(), *Path.cwd().parents]:

    source_directory = directory / "src"

    if (
        source_directory
        / "greengrid"
        / "storage"
        / "reconciliation.py"
    ).is_file():

        sys.path.insert(
            0,
            str(source_directory),
        )

        break

else:
    raise RuntimeError(
        "GreenGrid source directory not found."
    )

# COMMAND ----------

from greengrid.storage.reconciliation import (
    PRODUCTION_VOLUME,
    reconcile_volume,
    require_verified,
    print_reconciliation_summary,
)

from pyspark.sql import functions as F

# COMMAND ----------

# Configuration.

dbutils.widgets.text(
    "manifest_filename",
    "manifest_20261231T002121962554Z.json",
)

MANIFEST_FILENAME = dbutils.widgets.get(
    "manifest_filename"
).strip()

VOLUME_PATH = PRODUCTION_VOLUME

print(f"Volume: {VOLUME_PATH}")
print(f"Manifest: {MANIFEST_FILENAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Execute reconciliation

# COMMAND ----------

result = reconcile_volume(
    spark=spark,
    dbutils=dbutils,
    volume_path=VOLUME_PATH,
    manifest_filename=MANIFEST_FILENAME,
)

reconciliation_df = result.reconciliation_df

source_summary_df = result.source_summary_df

status_summary_df = result.status_summary_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. File-level verification results

# COMMAND ----------

display(
    reconciliation_df.orderBy(
        "source",
        "relative_path",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Source-level summary

# COMMAND ----------

display(source_summary_df)

# COMMAND ----------

display(status_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Final data quality gate

# COMMAND ----------

print_reconciliation_summary(result)

if not result.passed:

    display(
        reconciliation_df.filter(
            F.col("verification_status") != "verified"
        )
    )

require_verified(result)