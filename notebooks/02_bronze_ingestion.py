# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Bronze Ingestion — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 02 · Medallion Architecture · Bronze Layer**
# MAGIC
# MAGIC Ingests raw CSV, JSON, and Excel sources from a Unity Catalog volume into Bronze Delta tables. Source records are preserved exactly as received and enriched with audit columns (`_source_system`, `_source_file_name`, `_ingestion_timestamp`, `_batch_id`) for end-to-end traceability. Data-quality rules and cleansing are applied downstream in the Silver layer.

# COMMAND ----------

# DBTITLE 1,Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration
# MAGIC
# MAGIC Catalog, source volume, and the batch identifier shared by every ingestion in this notebook.

# COMMAND ----------

# DBTITLE 1,Initialize the notebook
# =====================================================
# PROJECT: ENTERPRISE DATABRICKS LAKEHOUSE
# NOTEBOOK: 02_bronze_ingestion
# PURPOSE: Raw to Bronze ingestion
# =====================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T
from datetime import datetime
import uuid

# Catalog configuration
CATALOG_NAME = "de_portfolio"

# Source configuration
BASE_PATH = "/Volumes/de_portfolio/bronze/raw_data"

# Target configuration
BRONZE_SCHEMA = "bronze"

# Source system
SOURCE_SYSTEM = "financial_services"

# Batch identifier
BATCH_ID = str(uuid.uuid4())
print("Catalog:", CATALOG_NAME)
print("Bronze Schema:", BRONZE_SCHEMA)
print("Source System:", SOURCE_SYSTEM)
print("Batch ID:", BATCH_ID)

# COMMAND ----------

# DBTITLE 1,Reusable Ingestion Framework
# MAGIC %md
# MAGIC ## 2. Reusable Ingestion Framework
# MAGIC
# MAGIC One function ingests any CSV source end-to-end: read raw, attach audit columns, write to a Bronze Delta table.

# COMMAND ----------

# DBTITLE 1,Reusable Ingestion Function
def ingest_csv_to_bronze(
    source_path,
    target_table,
    source_system,
    batch_id
):
    print(f"Starting ingestion: {target_table}")

    source_df = (
        spark.read
        .format("csv")
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .load(source_path)
    )

    bronze_df = (
        source_df
        .withColumn("_source_system", F.lit(source_system))
        .withColumn(
            "_source_file_name",
            F.element_at(
                F.split(F.col("_metadata.file_path"), "/"),
                -1
            )
        )
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )

    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    record_count = spark.table(target_table).count()

    print(f"Completed ingestion: {target_table}")
    print(f"Records ingested: {record_count}")

    return record_count

# COMMAND ----------

# DBTITLE 1,Ingest CSV Sources
# MAGIC %md
# MAGIC ## 3. Ingest CSV Sources
# MAGIC
# MAGIC All four CSV datasets are ingested with the reusable framework:
# MAGIC
# MAGIC | Dataset | Records | Bronze Table |
# MAGIC | --- | --- | --- |
# MAGIC | Customer | 1,000 | `de_portfolio.bronze.customer` |
# MAGIC | Account | 1,500 | `de_portfolio.bronze.account` |
# MAGIC | Positions | 5,000 | `de_portfolio.bronze.positions` |
# MAGIC | Cashflows | 3,000 | `de_portfolio.bronze.cashflows` |

# COMMAND ----------

# DBTITLE 1,Ingest Customer Dataset
customer_count = ingest_csv_to_bronze(
    f"{BASE_PATH}/customer/customer.csv",
    "de_portfolio.bronze.customer",
    SOURCE_SYSTEM,
    BATCH_ID
)

# COMMAND ----------

# DBTITLE 1,Ingest Account Dataset
account_source = (
    f"{BASE_PATH}/account/account.csv"
)

account_target = (
    "de_portfolio.bronze.account"
)

account_count = ingest_csv_to_bronze(
    source_path=account_source,
    target_table=account_target,
    source_system=SOURCE_SYSTEM,
    batch_id=BATCH_ID
)

# COMMAND ----------

# DBTITLE 1,Ingest Positions Dataset
position_count = ingest_csv_to_bronze(
    f"{BASE_PATH}/positions/positions.csv",
    "de_portfolio.bronze.positions",
    SOURCE_SYSTEM,
    BATCH_ID
)

# COMMAND ----------

# DBTITLE 1,Ingest Cashflows Dataset
cashflow_count = ingest_csv_to_bronze(
    f"{BASE_PATH}/cashflows/cashflows.csv",
    "de_portfolio.bronze.cashflows",
    SOURCE_SYSTEM,
    BATCH_ID
)

# COMMAND ----------

# DBTITLE 1,Validate the Customer Bronze Table
# MAGIC %md
# MAGIC ## 4. Validate the Customer Bronze Table
# MAGIC
# MAGIC Schema, audit metadata, and confirmation that intentionally invalid source rows are preserved unchanged in Bronze.

# COMMAND ----------

# DBTITLE 1,Describe Customer Table
# MAGIC %sql
# MAGIC DESCRIBE TABLE de_portfolio.bronze.customer;

# COMMAND ----------

# DBTITLE 1,Invalid Records Preserved
# MAGIC %md
# MAGIC ### Invalid records preserved (expected: 2)
# MAGIC
# MAGIC Bronze keeps every source row — cleansing and quality rules run in Silver.

# COMMAND ----------

# DBTITLE 1,Check intentionally invalid records
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM de_portfolio.bronze.customer
# MAGIC WHERE email = 'INVALID_EMAIL'
# MAGIC    OR country IS NULL;

# COMMAND ----------

# DBTITLE 1,Audit Metadata
# MAGIC %md
# MAGIC ### Audit metadata

# COMMAND ----------

# DBTITLE 1,Audit Metadata Summary
# MAGIC %sql
# MAGIC SELECT
# MAGIC     _source_system,
# MAGIC     _source_file_name,
# MAGIC     _ingestion_timestamp,
# MAGIC     _batch_id,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM de_portfolio.bronze.customer
# MAGIC GROUP BY
# MAGIC     _source_system,
# MAGIC     _source_file_name,
# MAGIC     _ingestion_timestamp,
# MAGIC     _batch_id;

# COMMAND ----------

# DBTITLE 1,Ingest & Validate JSON — Transactions
# MAGIC %md
# MAGIC ## 5. Ingest & Validate JSON — Transactions
# MAGIC
# MAGIC Transactions (10,000 records) arrive as JSON. Spark reads JSON natively; the Bronze pattern stays the same — enrich with audit columns, write to Delta, validate.

# COMMAND ----------

# DBTITLE 1,Read the Transactions (JSON)
transaction_source = f"{BASE_PATH}/transactions/transactions.json"

transactions_df = (
    spark.read
    .format("json")
    .option("multiLine", False)
    .option("mode", "PERMISSIVE")
    .load(transaction_source)
)

display(transactions_df.limit(10))

print("Source records:", transactions_df.count())

# COMMAND ----------

# DBTITLE 1,Enrich with Bronze Metadata
# MAGIC %md
# MAGIC ### Enrich with Bronze metadata

# COMMAND ----------

# DBTITLE 1,Add Bronze Metadata
transactions_bronze_df = (
    transactions_df
    .withColumn("_source_system", F.lit(SOURCE_SYSTEM))
    .withColumn(
        "_source_file_name",
        F.element_at(
            F.split(F.col("_metadata.file_path"), "/"),
            -1
        )
    )
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_batch_id", F.lit(BATCH_ID))
)

# COMMAND ----------

# DBTITLE 1,Write to Bronze Delta Table
# MAGIC %md
# MAGIC ### Write to Bronze Delta table

# COMMAND ----------

# DBTITLE 1,Write to Bronze Delta
(
    transactions_bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("de_portfolio.bronze.transactions")
)

print("Transactions Bronze ingestion completed.")

# COMMAND ----------

# DBTITLE 1,Validate Record Count
# MAGIC %md
# MAGIC ### Validate record count (expected: 10,000)

# COMMAND ----------

# DBTITLE 1,Transaction Record Count
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM de_portfolio.bronze.transactions;

# COMMAND ----------

# DBTITLE 1,Invalid Records Preserved
# MAGIC %md
# MAGIC ### Invalid records preserved
# MAGIC
# MAGIC Invalid amounts, unknown currencies, and non-existent account IDs stay in Bronze exactly as received. Cleansing and referential-integrity checks are applied in Silver.

# COMMAND ----------

# DBTITLE 1,Check Invalid Transaction Records
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM de_portfolio.bronze.transactions
# MAGIC WHERE transaction_id IN ('T000010', 'T000020', 'T000030');

# COMMAND ----------

# DBTITLE 1,Ingest & Validate Excel — Securities
# MAGIC %md
# MAGIC ## 6. Ingest & Validate Excel — Securities
# MAGIC
# MAGIC Spark cannot read `.xlsx` natively, so the file is read with pandas + openpyxl and converted to a Spark DataFrame (500 records) before the same Bronze pattern is applied.

# COMMAND ----------

# DBTITLE 1,List Securities Files
SECURITY_PATH = f"{BASE_PATH}/securities"
display(dbutils.fs.ls(SECURITY_PATH))

# COMMAND ----------

# DBTITLE 1,Install and Import Libraries
# MAGIC %md
# MAGIC ### Install and import libraries

# COMMAND ----------

# DBTITLE 1,Install openpyxl
# MAGIC %pip install openpyxl

# COMMAND ----------

# DBTITLE 1,Import Libraries
import pandas as pd
import openpyxl
from pyspark.sql import functions as F

print("Pandas version:", pd.__version__)

# COMMAND ----------

# DBTITLE 1,Read the Excel File with pandas
# MAGIC %md
# MAGIC ### Read the Excel file with pandas

# COMMAND ----------

# DBTITLE 1,Read Excel File
security_file = f"{SECURITY_PATH}/securities.xlsx"

securities_pdf = pd.read_excel(
    security_file,
    engine="openpyxl"
)

print("Excel record count:", len(securities_pdf))
display(securities_pdf.head(10))

# COMMAND ----------

# DBTITLE 1,Convert to a Spark DataFrame
# MAGIC %md
# MAGIC ### Convert to a Spark DataFrame
# MAGIC

# COMMAND ----------

# DBTITLE 1,Pandas to Spark DF
securities_df = spark.createDataFrame(securities_pdf)

print("Spark record count:", securities_df.count())
display(securities_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Enrich with Bronze Metadata
# MAGIC %md
# MAGIC ### Enrich with Bronze metadata

# COMMAND ----------

# DBTITLE 1,Add Bronze Metadata
securities_bronze_df = (
    securities_df
    .withColumn("_source_system", F.lit(SOURCE_SYSTEM))
    .withColumn("_source_file_name", F.lit("securities.xlsx"))
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_batch_id", F.lit(BATCH_ID))
)

# COMMAND ----------

# DBTITLE 1,Write to Bronze Delta Table
# MAGIC %md
# MAGIC ### Write to Bronze Delta table

# COMMAND ----------

# DBTITLE 1,Write Securities to Bronze
(
    securities_bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("de_portfolio.bronze.securities")
)

print("Securities Bronze ingestion completed.")

# COMMAND ----------

# DBTITLE 1,Validate Record Count
# MAGIC %md
# MAGIC ### Validate record count

# COMMAND ----------

# DBTITLE 1,Bronze Record Count
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM de_portfolio.bronze.securities;

# COMMAND ----------

# DBTITLE 1,Check Schema
# MAGIC %md
# MAGIC ### Check schema

# COMMAND ----------

# DBTITLE 1,Check Schema
# MAGIC %sql
# MAGIC DESCRIBE TABLE de_portfolio.bronze.securities;

# COMMAND ----------

# DBTITLE 1,Invalid Records Preserved
# MAGIC %md
# MAGIC ### Invalid records preserved
# MAGIC
# MAGIC Invalid security types, dates, and currencies remain in Bronze; quality rules are enforced in Silver.

# COMMAND ----------

# DBTITLE 1,Check invalid securities records
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM de_portfolio.bronze.securities
# MAGIC WHERE security_id IN ('S00010', 'S00020', 'S00030');

# COMMAND ----------

# DBTITLE 1,Summary — All Bronze Tables
# MAGIC %md
# MAGIC ## 7. Summary — All Bronze Tables
# MAGIC
# MAGIC Record counts across every Bronze table ingested in this notebook.

# COMMAND ----------

# DBTITLE 1,Validate All Six Bronze Tables
# MAGIC %sql
# MAGIC SELECT 'customer' AS table_name, COUNT(*) AS total_records
# MAGIC FROM de_portfolio.bronze.customer
# MAGIC UNION ALL
# MAGIC SELECT 'account', COUNT(*) FROM de_portfolio.bronze.account
# MAGIC UNION ALL
# MAGIC SELECT 'transactions', COUNT(*) FROM de_portfolio.bronze.transactions
# MAGIC UNION ALL
# MAGIC SELECT 'securities', COUNT(*) FROM de_portfolio.bronze.securities
# MAGIC UNION ALL
# MAGIC SELECT 'positions', COUNT(*) FROM de_portfolio.bronze.positions
# MAGIC UNION ALL
# MAGIC SELECT 'cashflows', COUNT(*) FROM de_portfolio.bronze.cashflows;

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC All six Bronze tables are loaded, audited, and ready for the Silver layer, where type casting, cleansing, and referential-integrity checks are applied.
