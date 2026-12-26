# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Environment Setup — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 00 · Medallion Architecture · Foundation**
# MAGIC
# MAGIC Creates the Unity Catalog resources for the project — the `de_portfolio` catalog, the `bronze` / `silver` / `gold` schemas, and the `raw_data` volume — and validates that the environment is ready for data generation and ingestion. Every statement is idempotent (`IF NOT EXISTS`), so the notebook is safe to re-run.

# COMMAND ----------

# DBTITLE 1,Validate the Environment
# MAGIC %md
# MAGIC ## 1. Validate the Environment
# MAGIC
# MAGIC Confirms the runtime this notebook executes on.

# COMMAND ----------

# DBTITLE 1,Validate Environment
# ==========================================
# Project: Enterprise Databricks Lakehouse
# Notebook: 00_environment_setup
# Purpose: Validate development environment
# ==========================================

import sys
from datetime import datetime

print("Project: Enterprise Databricks Lakehouse")
print("Python Version:", sys.version)
print("Execution Timestamp:", datetime.now())

print("Environment validation completed!")

# COMMAND ----------

# DBTITLE 1,Create Catalog and Schemas
# MAGIC %md
# MAGIC ## 2. Create the Catalog and Schemas
# MAGIC
# MAGIC The `de_portfolio` catalog holds every table in the project. Each medallion layer gets its own schema: `bronze` for raw ingested data, `silver` for cleansed and typed data, and `gold` for business aggregates.

# COMMAND ----------

# DBTITLE 1,Create Catalog
# MAGIC %sql
# MAGIC create catalog if not exists de_portfolio;

# COMMAND ----------

# DBTITLE 1,Create Schemas
# MAGIC %sql
# MAGIC use catalog de_portfolio;
# MAGIC create schema if not exists bronze;
# MAGIC create schema if not exists silver;
# MAGIC create schema if not exists gold;

# COMMAND ----------

# DBTITLE 1,Create the Raw Data Volume
# MAGIC %md
# MAGIC ## 3. Create the Raw Data Volume
# MAGIC
# MAGIC Raw source files (CSV, JSON, Excel) are written to this Unity Catalog volume by the sample-data notebook before Bronze ingestion.

# COMMAND ----------

# DBTITLE 1,Create Volume
# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS de_portfolio.bronze.raw_data;

# COMMAND ----------

# DBTITLE 1,Validate the Setup
# MAGIC %md
# MAGIC ## 4. Validate the Setup
# MAGIC
# MAGIC Confirms the catalog, schemas, and volume exist, and that the session is running against the project catalog.

# COMMAND ----------

# DBTITLE 1,Show Catalogs
# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# DBTITLE 1,Show Schemas
# MAGIC %sql
# MAGIC SHOW SCHEMAS IN de_portfolio;

# COMMAND ----------

# DBTITLE 1,Show Volumes
# MAGIC %sql
# MAGIC SHOW VOLUMES IN de_portfolio.bronze;

# COMMAND ----------

# DBTITLE 1,Current Catalog
# MAGIC %sql
# MAGIC SELECT current_catalog();

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC The environment is ready. `01_generate_sample_data` generates the synthetic financial-services source files into the volume; `02_bronze_ingestion` loads them into the Bronze layer.
