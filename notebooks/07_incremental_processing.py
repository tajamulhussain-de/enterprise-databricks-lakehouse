# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Incremental Processing — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 07 · Medallion Architecture · Incremental Processing**
# MAGIC
# MAGIC Processes new Bronze batches incrementally instead of reloading full tables: a batch control table in Gold tracks which `_batch_id` values have been processed, a left-anti join finds unprocessed batches, and a Delta `MERGE` upserts cleansed records into the Silver target. Every batch is registered, completed, or failed in the control table for full auditability.

# COMMAND ----------

# DBTITLE 1,Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration

# COMMAND ----------

# DBTITLE 1,Imports and Configuration
from pyspark.sql import functions as F
from pyspark.sql import Window
from delta.tables import DeltaTable

from datetime import datetime, timezone
import uuid

# Catalog configuration
CATALOG_NAME = "de_portfolio"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

# Table configuration
SOURCE_TABLE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}.customer"
TARGET_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.customer"

BATCH_CONTROL_TABLE = (
    f"{CATALOG_NAME}.{GOLD_SCHEMA}.pipeline_batch_control"
)

PIPELINE_NAME = "Enterprise Databricks Lakehouse"

BATCH_ID = None

print("Pipeline:", PIPELINE_NAME)
print("Source:", SOURCE_TABLE)
print("Target:", TARGET_TABLE)

# COMMAND ----------

# DBTITLE 1,Create Batch Control Table
# MAGIC %md
# MAGIC ## 2. Create Batch Control Table
# MAGIC This table maintains processing history.

# COMMAND ----------

# DBTITLE 1,Create Batch Control Table
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BATCH_CONTROL_TABLE}
(
    pipeline_name STRING,
    source_table STRING,
    batch_id STRING,
    status STRING,
    records_processed BIGINT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    error_message STRING
)
USING DELTA
""")

print("Batch control table is ready.")

# COMMAND ----------

# DBTITLE 1,Identify an Unprocessed Batch
# MAGIC %md
# MAGIC ## 3. Identify an Unprocessed Batch
# MAGIC We use the Bronze _batch_id to identify ingestion batches.

# COMMAND ----------

# DBTITLE 1,Identify an unprocessed batch
processed_batches = (
    spark.table(BATCH_CONTROL_TABLE)
    .filter(
        (F.col("pipeline_name") == PIPELINE_NAME) &
        (F.col("source_table") == SOURCE_TABLE) &
        (F.col("status") == "COMPLETED")
    )
    .select("batch_id")
    .distinct()
)

available_batches = (
    spark.table(SOURCE_TABLE)
    .filter(F.col("_batch_id").isNotNull())
    .select("_batch_id")
    .distinct()
    .join(
        processed_batches,
        F.col("_batch_id") == F.col("batch_id"),
        "left_anti"
    )
    .orderBy("_batch_id")
)

batch_row = available_batches.first()

if batch_row is None:
    print("No unprocessed batches found.")
else:
    BATCH_ID = batch_row["_batch_id"]
    print("Selected batch:", BATCH_ID)

# COMMAND ----------

# DBTITLE 1,Register Batch Execution
# MAGIC %md
# MAGIC ## 4. Register Batch Execution

# COMMAND ----------

# DBTITLE 1,Register batch execution
if BATCH_ID is not None:

    batch_record = [{
        "pipeline_name": PIPELINE_NAME,
        "source_table": SOURCE_TABLE,
        "batch_id": BATCH_ID,
        "status": "PROCESSING",
        "records_processed": 0,
        "started_at": datetime.now(timezone.utc),
        "completed_at": None,
        "error_message": None
    }]

    batch_df = spark.createDataFrame(
        batch_record,
        schema="""
            pipeline_name STRING,
            source_table STRING,
            batch_id STRING,
            status STRING,
            records_processed BIGINT,
            started_at TIMESTAMP,
            completed_at TIMESTAMP,
            error_message STRING
        """,
    )

    batch_delta = DeltaTable.forName(
        spark,
        BATCH_CONTROL_TABLE
    )

    (
        batch_delta.alias("target")
        .merge(
            batch_df.alias("source"),
            """
            target.pipeline_name = source.pipeline_name
            AND target.source_table = source.source_table
            AND target.batch_id = source.batch_id
            """
        )
        .whenMatchedUpdate(
            condition="target.status != 'COMPLETED'",
            set={
                "status": "'PROCESSING'",
                "started_at": "source.started_at",
                "error_message": "NULL"
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("Batch execution registered.")

# COMMAND ----------

# DBTITLE 1,Read the Selected Bronze Batch
# MAGIC %md
# MAGIC ## 5. Read the Selected Bronze Batch

# COMMAND ----------

# DBTITLE 1,Read the selected Bronze batch
if BATCH_ID is not None:

    bronze_customer_df = (
        spark.table(SOURCE_TABLE)
        .filter(F.col("_batch_id") == BATCH_ID)
    )

    print("Bronze batch loaded.")

# COMMAND ----------

# DBTITLE 1,Transform Customer Records
# MAGIC %md
# MAGIC ## 6. Transform Customer Records
# MAGIC This applies the customer cleansing rules for this incremental example.

# COMMAND ----------

# DBTITLE 1,Transform customer records
if BATCH_ID is not None:

    customer_transformed_df = (
        bronze_customer_df

        # Standardize string columns
        .withColumn(
            "customer_id",
            F.trim(F.col("customer_id"))
        )
        .withColumn(
            "customer_name",
            F.trim(F.col("customer_name"))
        )
        .withColumn(
            "email",
            F.lower(F.trim(F.col("email")))
        )
        .withColumn(
            "country",
            F.upper(F.trim(F.col("country")))
        )

        # Convert date
        .withColumn(
            "created_date",
            F.expr("try_cast(created_date AS DATE)")
        )

        # Retain audit metadata
        .select(
            "country",
            "created_date",
            "customer_id",
            "customer_name",
            "email",
            "_source_system",
            "_source_file_name",
            "_ingestion_timestamp",
            "_batch_id"
        )
    )

# COMMAND ----------

# DBTITLE 1,Apply Customer Record Filtering
# MAGIC %md
# MAGIC ## 7. Apply Customer Record Filtering

# COMMAND ----------

# DBTITLE 1,Filter Valid Customer Records
if BATCH_ID is not None:

    customer_valid_df = customer_transformed_df.filter(
        F.col("customer_id").isNotNull() &
        (F.col("customer_id") != "") &
        F.col("customer_name").isNotNull() &
        (F.col("customer_name") != "") &
        F.col("email").rlike(
            r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
        ) &
        F.col("country").isNotNull() &
        (F.col("country") != "") &
        F.col("created_date").isNotNull()
    )

    print("Customer transformation completed.")

# COMMAND ----------

# DBTITLE 1,Deduplicate Incoming Batch
# MAGIC %md
# MAGIC ## 8. Deduplicate Incoming Batch

# COMMAND ----------

# DBTITLE 1,Deduplicate incoming batch
if BATCH_ID is not None:

    customer_window = (
        Window
        .partitionBy("customer_id")
        .orderBy(
            F.col("_ingestion_timestamp").desc(),
            F.col("_source_file_name").desc()
        )
    )

    customer_deduplicated_df = (
        customer_valid_df
        .withColumn(
            "_row_number",
            F.row_number().over(customer_window)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    print("Incoming customer records deduplicated.")

# COMMAND ----------

# DBTITLE 1,Perform Delta MERGE
# MAGIC %md
# MAGIC ## 9. Perform Delta MERGE

# COMMAND ----------

# DBTITLE 1,Perform Delta MERGE
if BATCH_ID is not None:

    customer_delta = DeltaTable.forName(
        spark,
        TARGET_TABLE
    )

    (
        customer_delta.alias("target")
        .merge(
            customer_deduplicated_df.alias("source"),
            "target.customer_id = source.customer_id"
        )

        # Update existing customers when source data changes
        .whenMatchedUpdate(
            condition="""
                NOT (
                    target.customer_name <=> source.customer_name
                    AND target.email <=> source.email
                    AND target.country <=> source.country
                    AND target.created_date <=> source.created_date
                )
            """,
            set={
                "customer_name": "source.customer_name",
                "email": "source.email",
                "country": "source.country",
                "created_date": "source.created_date",
                "_source_system": "source._source_system",
                "_source_file_name": "source._source_file_name",
                "_ingestion_timestamp": "source._ingestion_timestamp",
                "_batch_id": "source._batch_id"
            }
        )

        # Insert new customers
        .whenNotMatchedInsertAll()

        .execute()
    )

    print("Customer Delta MERGE completed.")

# COMMAND ----------

# DBTITLE 1,Mark Batch as Completed
# MAGIC %md
# MAGIC ## 10. Mark Batch as Completed

# COMMAND ----------

# DBTITLE 1,Mark batch as completed
if BATCH_ID is not None:

    processed_count = customer_deduplicated_df.count()

    completed_df = spark.createDataFrame(
        [{
            "pipeline_name": PIPELINE_NAME,
            "source_table": SOURCE_TABLE,
            "batch_id": BATCH_ID,
            "records_processed": processed_count,
            "completed_at": datetime.now(timezone.utc)
        }]
    )

    batch_delta = DeltaTable.forName(
        spark,
        BATCH_CONTROL_TABLE
    )

    (
        batch_delta.alias("target")
        .merge(
            completed_df.alias("source"),
            """
            target.pipeline_name = source.pipeline_name
            AND target.source_table = source.source_table
            AND target.batch_id = source.batch_id
            """
        )
        .whenMatchedUpdate(
            set={
                "status": "'COMPLETED'",
                "records_processed": "source.records_processed",
                "completed_at": "source.completed_at",
                "error_message": "NULL"
            }
        )
        .execute()
    )

    print("Batch marked as COMPLETED.")

# COMMAND ----------

# DBTITLE 1,Handle Failed Batches
# MAGIC %md
# MAGIC ## 11. Handle Failed Batches

# COMMAND ----------

# DBTITLE 1,Handle failed batches
def mark_batch_failed(batch_id, error_message):

    if batch_id is None:
        return

    failure_df = spark.createDataFrame(
        [{
            "pipeline_name": PIPELINE_NAME,
            "source_table": SOURCE_TABLE,
            "batch_id": batch_id,
            "error_message": str(error_message)
        }]
    )

    batch_delta = DeltaTable.forName(
        spark,
        BATCH_CONTROL_TABLE
    )

    (
        batch_delta.alias("target")
        .merge(
            failure_df.alias("source"),
            """
            target.pipeline_name = source.pipeline_name
            AND target.source_table = source.source_table
            AND target.batch_id = source.batch_id
            """
        )
        .whenMatchedUpdate(
            set={
                "status": "'FAILED'",
                "error_message": "source.error_message"
            }
        )
        .execute()
    )

    print("Batch marked as FAILED.")

# COMMAND ----------

# DBTITLE 1,Error-Handling Pattern
# MAGIC %md
# MAGIC ### Error-Handling Pattern
# MAGIC
# MAGIC For the first implementation, wrap the processing cells in a try/except block so that failures are recorded:

# COMMAND ----------

# DBTITLE 1,Wrap Processing in Error Handling
try:

    # Execute Cells 5 through 10 here

    pass

except Exception as e:

    mark_batch_failed(BATCH_ID, str(e))

    raise

# COMMAND ----------

# DBTITLE 1,Batch History
# MAGIC %md
# MAGIC ## 12. Batch History

# COMMAND ----------

# DBTITLE 1,Batch History
display(
    spark.table(BATCH_CONTROL_TABLE)
    .filter(
        F.col("pipeline_name") == PIPELINE_NAME
    )
    .orderBy(F.col("started_at").desc())
)

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC The incremental pattern is complete: batches are selected, processed, merged, and recorded in the batch control table. `08_error_handling_and_recovery` extends this framework with stale-batch detection and automatic retries.
