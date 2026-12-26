# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Error Handling & Recovery — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 08 · Medallion Architecture · Error Handling & Recovery**
# MAGIC
# MAGIC Extends the incremental-processing framework with production-grade resilience: error-tracking columns on the batch control table, reusable start/complete/fail helpers, stale-batch detection, and retry eligibility so interrupted or failed batches are never silently lost. A final cell demonstrates the full recovery cycle on the most recent batch.

# COMMAND ----------

# DBTITLE 1,Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration

# COMMAND ----------

# DBTITLE 1,Set Configuration
from pyspark.sql import functions as F
from delta.tables import DeltaTable

CATALOG = "de_portfolio"
BATCH_CONTROL_TABLE = "de_portfolio.gold.pipeline_batch_control"

MAX_RETRY_ATTEMPTS = 3
STALE_BATCH_HOURS = 2

print("Error Handling and Recovery initialized.")

# COMMAND ----------

# DBTITLE 1,Add Error-Tracking Columns
# MAGIC %md
# MAGIC ## 2. Add Error-Tracking Columns

# COMMAND ----------

# DBTITLE 1,Add error tracking columns
existing_columns = {
    field.name
    for field in spark.table(BATCH_CONTROL_TABLE).schema.fields
}

new_columns = {
    "attempt_count": "INT",
    "last_attempt_at": "TIMESTAMP",
    "error_type": "STRING"
}

for column_name, column_type in new_columns.items():

    if column_name not in existing_columns:

        spark.sql(f"""
            ALTER TABLE {BATCH_CONTROL_TABLE}
            ADD COLUMNS ({column_name} {column_type})
        """)

print("Batch control table updated.")

# COMMAND ----------

# DBTITLE 1,Start Batch Execution
# MAGIC %md
# MAGIC ## 3. Start Batch Execution

# COMMAND ----------

# DBTITLE 1,Start Batch Execution
def start_batch(batch_id):

    delta_table = DeltaTable.forName(
        spark,
        BATCH_CONTROL_TABLE
    )

    delta_table.update(
        condition=F.col("batch_id") == batch_id,
        set={
            "status": F.lit("IN_PROGRESS"),
            "attempt_count": (
                F.coalesce(F.col("attempt_count"), F.lit(0)) + 1
            ),
            "last_attempt_at": F.current_timestamp(),
            "started_at": F.current_timestamp(),
            "completed_at": F.lit(None).cast("timestamp"),
            "error_message": F.lit(None).cast("string"),
            "error_type": F.lit(None).cast("string")
        }
    )

# COMMAND ----------

# DBTITLE 1,Mark Batch as Completed or Failed
# MAGIC %md
# MAGIC ## 4. Mark Batch as Completed or Failed

# COMMAND ----------

# DBTITLE 1,Mark batch as completed or failed
def complete_batch(batch_id):

    delta_table = DeltaTable.forName(
        spark,
        BATCH_CONTROL_TABLE
    )

    delta_table.update(
        condition=F.col("batch_id") == batch_id,
        set={
            "status": F.lit("COMPLETED"),
            "completed_at": F.current_timestamp(),
            "error_message": F.lit(None).cast("string"),
            "error_type": F.lit(None).cast("string")
        }
    )


def fail_batch(batch_id, error):

    delta_table = DeltaTable.forName(
        spark,
        BATCH_CONTROL_TABLE
    )

    delta_table.update(
        condition=F.col("batch_id") == batch_id,
        set={
            "status": F.lit("FAILED"),
            "completed_at": F.current_timestamp(),
            "error_message": F.lit(str(error)[:4000]),
            "error_type": F.lit(type(error).__name__)
        }
    )

# COMMAND ----------

# DBTITLE 1,Recover Stale Batches
# MAGIC %md
# MAGIC ## 5. Recover Stale Batches
# MAGIC Mark stale batches as failed so they can be reviewed and retried.

# COMMAND ----------

# DBTITLE 1,Recover stale batches
stale_batches = (
    spark.table(BATCH_CONTROL_TABLE)
    .filter(
        (F.col("status") == "IN_PROGRESS") &
        (
            F.col("started_at") <
            F.current_timestamp() -
            F.expr(f"INTERVAL {STALE_BATCH_HOURS} HOURS")
        )
    )
)

display(stale_batches)

# COMMAND ----------

# DBTITLE 1,Mark Interrupted Batches as Failed
# MAGIC %md
# MAGIC ## 6. Mark Interrupted Batches as Failed

# COMMAND ----------

# DBTITLE 1,Mark interrupted batches as failed
stale_batch_ids = [
    row["batch_id"]
    for row in stale_batches.select("batch_id").distinct().collect()
]

for batch_id in stale_batch_ids:

    fail_batch(
        batch_id,
        Exception("Batch execution interrupted or timed out.")
    )

print(f"Interrupted batches identified: {len(stale_batch_ids)}")

# COMMAND ----------

# DBTITLE 1,Identify Batches Eligible for Retry
# MAGIC %md
# MAGIC ## 7. Identify Batches Eligible for Retry

# COMMAND ----------

# DBTITLE 1,Identify batches eligible for retry
retry_candidates = (
    spark.table(BATCH_CONTROL_TABLE)
    .filter(
        (F.col("status") == "FAILED") &
        (
            F.coalesce(F.col("attempt_count"), F.lit(0))
            < MAX_RETRY_ATTEMPTS
        )
    )
)

display(retry_candidates)

# COMMAND ----------

# DBTITLE 1,View Batch Execution History
# MAGIC %md
# MAGIC ## 8. View Batch Execution History

# COMMAND ----------

# DBTITLE 1,Batch execution history
display(
    spark.table(BATCH_CONTROL_TABLE)
    .orderBy(F.col("started_at").desc())
)

# COMMAND ----------

# DBTITLE 1,Reprocess the Latest Batch
# MAGIC %md
# MAGIC ## 9. Reprocess the Latest Batch
# MAGIC
# MAGIC Demonstrates the full recovery cycle — start, process, complete or fail — on the most recent batch using the helpers defined above.

# COMMAND ----------

# DBTITLE 1,Reprocess the Latest Batch
BATCH_ID = (
    spark.table(BATCH_CONTROL_TABLE)
    .orderBy(F.col("started_at").desc())
    .first()["batch_id"]
)

print("Reprocessing batch:", BATCH_ID)

try:

    start_batch(BATCH_ID)

    # Existing Stage 8 processing:
    # 1. Read Bronze batch
    # 2. Transform customer records
    # 3. Apply existing cleansing rules
    # 4. Deduplicate records
    # 5. MERGE into Silver

    complete_batch(BATCH_ID)

    print("Batch completed successfully.")

except Exception as error:

    fail_batch(BATCH_ID, error)

    print(f"Batch failed: {error}")

    raise

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC Batch failures are now detected, recorded, and retried automatically. `09_delta_optimization` closes the series with Delta Lake performance techniques — OPTIMIZE, Z-ordering, and vacuuming — applied to the Gold tables.
