# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Data Quality Framework — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 06 · Medallion Architecture · Data Quality & Validation**
# MAGIC
# MAGIC Validates every layer of the lakehouse: schema inspection, business-key uniqueness, mandatory fields, referential integrity across Silver and Gold, fact-table grain, and financial reconciliation back to Silver. Validation results are persisted to a monitoring table so quality checks are auditable over time.

# COMMAND ----------

# DBTITLE 1,Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration

# COMMAND ----------

# DBTITLE 1,Set Configuration
from pyspark.sql import functions as F
from pyspark.sql import types as T
import uuid

# Project configuration
CATALOG_NAME = "de_portfolio"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

PIPELINE_NAME = "Enterprise Databricks Lakehouse"

VALIDATION_BATCH_ID = str(uuid.uuid4())

print("Project:", PIPELINE_NAME)
print("Catalog:", CATALOG_NAME)
print("Validation Batch:", VALIDATION_BATCH_ID)

# COMMAND ----------

# DBTITLE 1,Show Tables in Bronze
# MAGIC %sql
# MAGIC SHOW TABLES IN de_portfolio.bronze;

# COMMAND ----------

# DBTITLE 1,Show Tables in Silver
# MAGIC %sql
# MAGIC SHOW TABLES IN de_portfolio.silver;

# COMMAND ----------

# DBTITLE 1,Show Tables in Gold
# MAGIC %sql
# MAGIC SHOW TABLES IN de_portfolio.gold;

# COMMAND ----------

# DBTITLE 1,Inspect Bronze & Silver Schemas
# MAGIC %md
# MAGIC ## 2. Inspect Bronze & Silver Schemas

# COMMAND ----------

# DBTITLE 1,Inspect Bronze and Silver schemas
tables_to_inspect = [
    "bronze.customer",
    "bronze.account",
    "bronze.transactions",
    "bronze.securities",
    "bronze.positions",
    "bronze.cashflows",
    "silver.customer",
    "silver.account",
    "silver.transactions",
    "silver.securities",
    "silver.positions",
    "silver.cashflows"
]

for table in tables_to_inspect:
    print(f"\n{'=' * 80}")
    print(f"TABLE: de_portfolio.{table}")
    print("=" * 80)

    spark.sql(f"DESCRIBE TABLE de_portfolio.{table}").show(
        truncate=False
    )

# COMMAND ----------

# DBTITLE 1,Print Bronze & Silver Schemas
tables = [
    "bronze.account",
    "bronze.transactions",
    "bronze.securities",
    "bronze.positions",
    "bronze.cashflows",
    "silver.customer",
    "silver.account",
    "silver.transactions",
    "silver.securities",
    "silver.positions",
    "silver.cashflows"
]

for table in tables:
    full_table_name = f"de_portfolio.{table}"

    print(f"\n{'=' * 70}")
    print(full_table_name)
    print("=" * 70)

    spark.table(full_table_name).printSchema()

# COMMAND ----------

# DBTITLE 1,Inspect Gold Schemas
# MAGIC %md
# MAGIC ## 3. Inspect Gold Schemas

# COMMAND ----------

# DBTITLE 1,Inspect Gold Schemas
gold_tables = [
    "gold.customer_summary",
    "gold.account_monthly_transactions",
    "gold.security_exposure",
    "gold.monthly_cashflows",
    "gold.dim_customer",
    "gold.dim_account",
    "gold.dim_security",
    "gold.dim_date",
    "gold.fact_transactions",
    "gold.fact_positions",
    "gold.fact_cashflows"
]

for table in gold_tables:
    full_table_name = f"de_portfolio.{table}"

    print(f"\n{'=' * 80}")
    print(f"TABLE: {full_table_name}")
    print("=" * 80)

    spark.table(full_table_name).printSchema()

# COMMAND ----------

# DBTITLE 1,Verify Business Keys & Relationships
# MAGIC %md
# MAGIC ## 4. Verify Business Keys & Relationships

# COMMAND ----------

# DBTITLE 1,Verify Business Keys and Relationships
from pyspark.sql import functions as F

tables_to_check = {
    "customer": ("silver.customer", "customer_id"),
    "account": ("silver.account", "account_id"),
    "transactions": ("silver.transactions", "transaction_id"),
    "securities": ("silver.securities", "security_id"),
    "positions": ("silver.positions", "position_id"),
    "cashflows": ("silver.cashflows", "cashflow_id")
}

for name, (table_name, key_column) in tables_to_check.items():

    df = spark.table(f"de_portfolio.{table_name}")

    total_rows = df.count()

    null_keys = df.filter(
        F.col(key_column).isNull()
    ).count()

    duplicate_keys = (
        df.groupBy(key_column)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"\nTable: {table_name}")
    print(f"Total rows: {total_rows}")
    print(f"Null business keys: {null_keys}")
    print(f"Duplicate business keys: {duplicate_keys}")

# COMMAND ----------

# DBTITLE 1,Verify Silver customer and account
for table_name, key_column in [
    ("silver.customer", "customer_id"),
    ("silver.account", "account_id")
]:
    df = spark.table(f"de_portfolio.{table_name}")

    print(f"\nTable: {table_name}")
    print("Total rows:", df.count())
    print(
        "Null keys:",
        df.filter(F.col(key_column).isNull()).count()
    )
    print(
        "Duplicate keys:",
        df.groupBy(key_column)
          .count()
          .filter(F.col("count") > 1)
          .count()
    )

# COMMAND ----------

# DBTITLE 1,Reusable Validation Function
# MAGIC %md
# MAGIC ## 5. Reusable Validation Function

# COMMAND ----------

# DBTITLE 1,Reusable validation function
from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

def validate_business_key(table_name, key_column):

    df = spark.table(table_name)

    total_records = df.count()

    null_key_count = (
        df.filter(
            F.col(key_column).isNull() |
            (F.trim(F.col(key_column)) == "")
        ).count()
    )

    duplicate_key_count = (
        df.groupBy(key_column)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    status = (
        "PASS"
        if null_key_count == 0 and duplicate_key_count == 0
        else "FAIL"
    )

    return {
        "validation_id": str(uuid.uuid4()),
        "table_name": table_name,
        "validation_name": "BUSINESS_KEY_VALIDATION",
        "key_column": key_column,
        "total_records": total_records,
        "null_key_count": null_key_count,
        "duplicate_key_count": duplicate_key_count,
        "status": status,
        "execution_timestamp": datetime.now(timezone.utc)
    }

print("Business key validation function created successfully.")

# COMMAND ----------

# DBTITLE 1,Execute against silver tables
business_key_config = {
    "de_portfolio.silver.customer": "customer_id",
    "de_portfolio.silver.account": "account_id",
    "de_portfolio.silver.transactions": "transaction_id",
    "de_portfolio.silver.securities": "security_id",
    "de_portfolio.silver.positions": "position_id",
    "de_portfolio.silver.cashflows": "cashflow_id"
}

validation_results = []

for table_name, key_column in business_key_config.items():

    result = validate_business_key(
        table_name,
        key_column
    )

    validation_results.append(result)

results_df = spark.createDataFrame(validation_results)

display(results_df)

# COMMAND ----------

# DBTITLE 1,Mandatory Field Validation
# MAGIC %md
# MAGIC ## 6. Mandatory Field Validation

# COMMAND ----------

# DBTITLE 1,Mandatory Field Validation Function
def validate_mandatory_fields(table_name, mandatory_columns):

    df = spark.table(table_name)

    results = []

    for column_name in mandatory_columns:

        failed_count = df.filter(
            F.col(column_name).isNull() |
            (
                F.trim(F.col(column_name)) == ""
                if dict(df.dtypes)[column_name] == "string"
                else F.lit(False)
            )
        ).count()

        results.append({
            "table_name": table_name,
            "column_name": column_name,
            "failed_record_count": failed_count,
            "status": "PASS" if failed_count == 0 else "FAIL"
        })

    return results


print("Mandatory-field validation function created.")

# COMMAND ----------

# DBTITLE 1,Define Mandatory Fields
# MAGIC %md
# MAGIC ## 7. Define Mandatory Fields

# COMMAND ----------

# DBTITLE 1,Define mandatory fields
mandatory_field_config = {
    "de_portfolio.silver.customer": [
        "customer_id",
        "customer_name",
        "email",
        "country"
    ],

    "de_portfolio.silver.account": [
        "account_id",
        "customer_id",
        "account_type",
        "currency"
    ],

    "de_portfolio.silver.transactions": [
        "transaction_id",
        "account_id",
        "amount",
        "currency"
    ],

    "de_portfolio.silver.securities": [
        "security_id",
        "security_name",
        "security_type",
        "currency"
    ],

    "de_portfolio.silver.positions": [
        "position_id",
        "account_id",
        "security_id",
        "as_of_date",
        "quantity",
        "market_value"
    ],

    "de_portfolio.silver.cashflows": [
        "cashflow_id",
        "account_id",
        "cashflow_date",
        "amount",
        "cashflow_type",
        "currency"
    ]
}

print("Mandatory-field configuration created.")

# COMMAND ----------

# DBTITLE 1,Execute Mandatory Field Validations
# MAGIC %md
# MAGIC ## 8. Execute Mandatory Field Validations

# COMMAND ----------

# DBTITLE 1,Execute validations
mandatory_results = []

for table_name, columns in mandatory_field_config.items():

    results = validate_mandatory_fields(
        table_name,
        columns
    )

    mandatory_results.extend(results)

mandatory_results_df = spark.createDataFrame(mandatory_results)

display(mandatory_results_df.orderBy("table_name", "column_name"))

# COMMAND ----------

# DBTITLE 1,Referential Integrity Validation
# MAGIC %md
# MAGIC ## 9. Referential Integrity Validation
# MAGIC Now we need to verify that relationships between Silver tables are valid.
# MAGIC For example:
# MAGIC
# MAGIC * Every account should reference an existing customer.
# MAGIC * Every transaction should reference an existing account.
# MAGIC * Every position should reference an existing account and security.
# MAGIC * Every cashflow should reference an existing account and, where required, a security.

# COMMAND ----------

# DBTITLE 1,Define relationship configuration
referential_integrity_config = [
    {
        "child_table": "de_portfolio.silver.account",
        "child_column": "customer_id",
        "parent_table": "de_portfolio.silver.customer",
        "parent_column": "customer_id"
    },
    {
        "child_table": "de_portfolio.silver.transactions",
        "child_column": "account_id",
        "parent_table": "de_portfolio.silver.account",
        "parent_column": "account_id"
    },
    {
        "child_table": "de_portfolio.silver.positions",
        "child_column": "account_id",
        "parent_table": "de_portfolio.silver.account",
        "parent_column": "account_id"
    },
    {
        "child_table": "de_portfolio.silver.positions",
        "child_column": "security_id",
        "parent_table": "de_portfolio.silver.securities",
        "parent_column": "security_id"
    },
    {
        "child_table": "de_portfolio.silver.cashflows",
        "child_column": "account_id",
        "parent_table": "de_portfolio.silver.account",
        "parent_column": "account_id"
    },
    {
        "child_table": "de_portfolio.silver.cashflows",
        "child_column": "security_id",
        "parent_table": "de_portfolio.silver.securities",
        "parent_column": "security_id"
    }
]

print("Referential integrity configuration created.")

# COMMAND ----------

# DBTITLE 1,Create Reusable Validation Function
# MAGIC %md
# MAGIC ## 10. Create Reusable Validation Function

# COMMAND ----------

# DBTITLE 1,Create reusable validation function
def validate_referential_integrity(
    child_table,
    child_column,
    parent_table,
    parent_column
):

    child_df = spark.table(child_table)
    parent_df = spark.table(parent_table)

    # Identify child records without a matching parent
    orphan_count = (
        child_df.alias("child")
        .join(
            parent_df.select(parent_column).distinct().alias("parent"),
            F.col(f"child.{child_column}") ==
            F.col(f"parent.{parent_column}"),
            "left_anti"
        )
        .filter(F.col(f"child.{child_column}").isNotNull())
        .count()
    )

    # Identify null foreign keys separately
    null_fk_count = child_df.filter(
        F.col(child_column).isNull()
    ).count()

    status = (
        "PASS"
        if orphan_count == 0 and null_fk_count == 0
        else "FAIL"
    )

    return {
        "child_table": child_table,
        "child_column": child_column,
        "parent_table": parent_table,
        "parent_column": parent_column,
        "orphan_count": orphan_count,
        "null_fk_count": null_fk_count,
        "status": status
    }


print("Referential integrity validation function created.")

# COMMAND ----------

# DBTITLE 1,Execute Referential Integrity Validations
# MAGIC %md
# MAGIC ## 11. Execute Referential Integrity Validations

# COMMAND ----------

# DBTITLE 1,Execute Validations
referential_results = []

for relationship in referential_integrity_config:

    result = validate_referential_integrity(
        child_table=relationship["child_table"],
        child_column=relationship["child_column"],
        parent_table=relationship["parent_table"],
        parent_column=relationship["parent_column"]
    )

    referential_results.append(result)

referential_results_df = spark.createDataFrame(
    referential_results
)

display(referential_results_df)

# COMMAND ----------

# DBTITLE 1,Define Gold Relationships
# MAGIC %md
# MAGIC ## 12. Define Gold Relationships

# COMMAND ----------

# DBTITLE 1,Define Gold relationships
gold_referential_config = [
    {
        "child_table": "de_portfolio.gold.fact_transactions",
        "child_column": "account_key",
        "parent_table": "de_portfolio.gold.dim_account",
        "parent_column": "account_key"
    },
    {
        "child_table": "de_portfolio.gold.fact_transactions",
        "child_column": "date_key",
        "parent_table": "de_portfolio.gold.dim_date",
        "parent_column": "date_key"
    },
    {
        "child_table": "de_portfolio.gold.fact_positions",
        "child_column": "account_key",
        "parent_table": "de_portfolio.gold.dim_account",
        "parent_column": "account_key"
    },
    {
        "child_table": "de_portfolio.gold.fact_positions",
        "child_column": "security_key",
        "parent_table": "de_portfolio.gold.dim_security",
        "parent_column": "security_key"
    },
    {
        "child_table": "de_portfolio.gold.fact_positions",
        "child_column": "date_key",
        "parent_table": "de_portfolio.gold.dim_date",
        "parent_column": "date_key"
    },
    {
        "child_table": "de_portfolio.gold.fact_cashflows",
        "child_column": "account_key",
        "parent_table": "de_portfolio.gold.dim_account",
        "parent_column": "account_key"
    },
    {
        "child_table": "de_portfolio.gold.fact_cashflows",
        "child_column": "security_key",
        "parent_table": "de_portfolio.gold.dim_security",
        "parent_column": "security_key"
    },
    {
        "child_table": "de_portfolio.gold.fact_cashflows",
        "child_column": "date_key",
        "parent_table": "de_portfolio.gold.dim_date",
        "parent_column": "date_key"
    }
]

print("Gold relationship configuration created.")

# COMMAND ----------

# DBTITLE 1,Execute Gold Referential-Integrity Checks
# MAGIC %md
# MAGIC ## 13. Execute Gold Referential-Integrity Checks

# COMMAND ----------

# DBTITLE 1,Execute Gold referential-integrity checks
gold_referential_results = []

for relationship in gold_referential_config:

    result = validate_referential_integrity(
        child_table=relationship["child_table"],
        child_column=relationship["child_column"],
        parent_table=relationship["parent_table"],
        parent_column=relationship["parent_column"]
    )

    gold_referential_results.append(result)

gold_referential_results_df = spark.createDataFrame(
    gold_referential_results
)

display(gold_referential_results_df)

# COMMAND ----------

# DBTITLE 1,Gold Fact-Table Grain Validation
# MAGIC %md
# MAGIC ## 14. Gold Fact-Table Grain Validation

# COMMAND ----------

# DBTITLE 1,Fact table validation
fact_grain_config = {
    "de_portfolio.gold.fact_transactions": [
        "transaction_id"
    ],

    "de_portfolio.gold.fact_positions": [
        "account_id",
        "security_id",
        "as_of_date"
    ],

    "de_portfolio.gold.fact_cashflows": [
        "cashflow_id"
    ]
}

print("Gold fact grain configuration created.")

# COMMAND ----------

# DBTITLE 1,Create Reusable Grain Validation
# MAGIC %md
# MAGIC ## 15. Create Reusable Grain Validation

# COMMAND ----------

# DBTITLE 1,Grain Validations
def validate_fact_grain(table_name, grain_columns):

    df = spark.table(table_name)

    total_records = df.count()

    null_grain_condition = None

    for column_name in grain_columns:
        condition = F.col(column_name).isNull()

        null_grain_condition = (
            condition
            if null_grain_condition is None
            else null_grain_condition | condition
        )

    null_grain_count = df.filter(null_grain_condition).count()

    duplicate_grain_count = (
        df.groupBy(*grain_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    status = (
        "PASS"
        if null_grain_count == 0 and duplicate_grain_count == 0
        else "FAIL"
    )

    return {
        "table_name": table_name,
        "grain_columns": ", ".join(grain_columns),
        "total_records": total_records,
        "null_grain_count": null_grain_count,
        "duplicate_grain_count": duplicate_grain_count,
        "status": status
    }


print("Fact grain validation function created.")

# COMMAND ----------

# DBTITLE 1,Execute Grain Validations
# MAGIC %md
# MAGIC ## 16. Execute Grain Validations

# COMMAND ----------

# DBTITLE 1,Execute validations
fact_grain_results = []

for table_name, grain_columns in fact_grain_config.items():

    result = validate_fact_grain(
        table_name,
        grain_columns
    )

    fact_grain_results.append(result)

fact_grain_results_df = spark.createDataFrame(
    fact_grain_results
)

display(fact_grain_results_df)

# COMMAND ----------

# DBTITLE 1,Combined Reconciliation Checks
# MAGIC %md
# MAGIC ## 17. Combined Reconciliation Checks

# COMMAND ----------

# DBTITLE 1,Combined reconciliation checks
from pyspark.sql import functions as F

# --------------------------------------------------
# 1. Bronze-to-Silver record reconciliation
# --------------------------------------------------

table_names = [
    "customer",
    "account",
    "transactions",
    "securities",
    "positions",
    "cashflows"
]

reconciliation_results = []

for table in table_names:

    bronze_count = spark.table(
        f"de_portfolio.bronze.{table}"
    ).count()

    silver_count = spark.table(
        f"de_portfolio.silver.{table}"
    ).count()

    rejected_count = bronze_count - silver_count

    reconciliation_results.append({
        "validation": "BRONZE_TO_SILVER_RECONCILIATION",
        "table_name": table,
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "difference": rejected_count,
        "status": "PASS" if rejected_count >= 0 else "FAIL"
    })


# --------------------------------------------------
# 2. Silver-to-Gold fact record reconciliation
# --------------------------------------------------

fact_mappings = {
    "transactions": "fact_transactions",
    "positions": "fact_positions",
    "cashflows": "fact_cashflows"
}

for silver_table, gold_table in fact_mappings.items():

    silver_count = spark.table(
        f"de_portfolio.silver.{silver_table}"
    ).count()

    gold_count = spark.table(
        f"de_portfolio.gold.{gold_table}"
    ).count()

    reconciliation_results.append({
        "validation": "SILVER_TO_GOLD_FACT_RECONCILIATION",
        "table_name": gold_table,
        "bronze_count": silver_count,
        "silver_count": gold_count,
        "difference": silver_count - gold_count,
        "status": "PASS" if silver_count == gold_count else "FAIL"
    })


reconciliation_df = spark.createDataFrame(
    reconciliation_results
)

display(reconciliation_df)

# COMMAND ----------

# DBTITLE 1,Financial Reconciliation
# MAGIC %md
# MAGIC ## 18. Financial Reconciliation

# COMMAND ----------

# DBTITLE 1,Financial reconciliation
financial_checks = [
    {
        "name": "Account Balance",
        "silver_table": "silver.account",
        "silver_column": "balance",
        "gold_table": "gold.customer_summary",
        "gold_column": "total_balance"
    },
    {
        "name": "Position Market Value",
        "silver_table": "silver.positions",
        "silver_column": "market_value",
        "gold_table": "gold.security_exposure",
        "gold_column": "total_market_value"
    },
    {
        "name": "Transaction Amount",
        "silver_table": "silver.transactions",
        "silver_column": "amount",
        "gold_table": "gold.fact_transactions",
        "gold_column": "amount"
    },
    {
        "name": "Cashflow Amount",
        "silver_table": "silver.cashflows",
        "silver_column": "amount",
        "gold_table": "gold.fact_cashflows",
        "gold_column": "amount"
    }
]

financial_results = []

for check in financial_checks:

    silver_total = spark.table(
        f"de_portfolio.{check['silver_table']}"
    ).agg(
        F.sum(check["silver_column"])
    ).first()[0]

    gold_total = spark.table(
        f"de_portfolio.{check['gold_table']}"
    ).agg(
        F.sum(check["gold_column"])
    ).first()[0]

    difference = abs(
        float(silver_total or 0) - float(gold_total or 0)
    )

    financial_results.append({
        "validation": check["name"],
        "silver_total": float(silver_total or 0),
        "gold_total": float(gold_total or 0),
        "difference": difference,
        "status": "PASS" if difference < 0.01 else "FAIL"
    })

financial_results_df = spark.createDataFrame(financial_results)

display(financial_results_df)

# COMMAND ----------

# DBTITLE 1,Create Persistent Monitoring Table
# MAGIC %md
# MAGIC ## 19. Create Persistent Monitoring Table

# COMMAND ----------

# DBTITLE 1,Create persistent monitoring table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS de_portfolio.gold.data_quality_results
# MAGIC (
# MAGIC     validation_id STRING,
# MAGIC     pipeline_name STRING,
# MAGIC     layer_name STRING,
# MAGIC     table_name STRING,
# MAGIC     validation_name STRING,
# MAGIC     expected_result STRING,
# MAGIC     actual_result STRING,
# MAGIC     failed_record_count BIGINT,
# MAGIC     status STRING,
# MAGIC     batch_id STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Verify Monitoring Table
# MAGIC %md
# MAGIC ## 20. Verify Monitoring Table

# COMMAND ----------

# DBTITLE 1,Verify monitoring table
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM de_portfolio.gold.data_quality_results;

# COMMAND ----------

# DBTITLE 1,Create a Reusable Persistence Function
# MAGIC %md
# MAGIC ## 21. Create a Reusable Persistence Function

# COMMAND ----------

# DBTITLE 1,Create a reusable persistence function
from pyspark.sql import functions as F
from pyspark.sql import types as T
import uuid

PIPELINE_NAME = "Enterprise Databricks Lakehouse"
VALIDATION_BATCH_ID = str(uuid.uuid4())

def save_validation_results(
    results,
    layer_name,
    validation_name,
    table_name,
    expected_result,
    actual_result,
    failed_record_count,
    status
):

    rows = [{
        "validation_id": str(uuid.uuid4()),
        "pipeline_name": PIPELINE_NAME,
        "layer_name": layer_name,
        "table_name": table_name,
        "validation_name": validation_name,
        "expected_result": str(expected_result),
        "actual_result": str(actual_result),
        "failed_record_count": int(failed_record_count),
        "status": status,
        "batch_id": VALIDATION_BATCH_ID
    }]

    df = spark.createDataFrame(rows)

    df = df.withColumn(
        "execution_timestamp",
        F.current_timestamp()
    )

    df.write.format("delta").mode("append").saveAsTable(
        "de_portfolio.gold.data_quality_results"
    )

    print(f"Saved validation: {validation_name}")

# COMMAND ----------

# DBTITLE 1,Persist Business Key Results
# MAGIC %md
# MAGIC ## 22. Persist Business Key Results

# COMMAND ----------

# DBTITLE 1,Persist business key results
for result in validation_results:

    save_validation_results(
        results=result,
        layer_name="SILVER",
        validation_name="BUSINESS_KEY_VALIDATION",
        table_name=result["table_name"],
        expected_result="Zero null or duplicate business keys",
        actual_result=(
            f"Null keys: {result['null_key_count']}, "
            f"Duplicate keys: {result['duplicate_key_count']}"
        ),
        failed_record_count=(
            result["null_key_count"] +
            result["duplicate_key_count"]
        ),
        status=result["status"]
    )

# COMMAND ----------

# DBTITLE 1,Persist Mandatory-Field Results
# MAGIC %md
# MAGIC ## 23. Persist Mandatory-Field Results

# COMMAND ----------

# DBTITLE 1,Persist mandatory-field results
for result in mandatory_results:

    save_validation_results(
        results=result,
        layer_name="SILVER",
        validation_name="MANDATORY_FIELD_VALIDATION",
        table_name=result["table_name"],
        expected_result="Zero missing mandatory values",
        actual_result=(
            f"Column: {result['column_name']}, "
            f"Failures: {result['failed_record_count']}"
        ),
        failed_record_count=result["failed_record_count"],
        status=result["status"]
    )

# COMMAND ----------

# DBTITLE 1,Persist Referential-Integrity Results
# MAGIC %md
# MAGIC ## 24. Persist Referential-Integrity Results

# COMMAND ----------

# DBTITLE 1,Persist referential-integrity results
all_referential_results = (
    referential_results + gold_referential_results
)

for result in all_referential_results:

    failed_count = (
        result["orphan_count"] +
        result["null_fk_count"]
    )

    save_validation_results(
        results=result,
        layer_name=(
            "GOLD"
            if ".gold." in result["child_table"]
            else "SILVER"
        ),
        validation_name="REFERENTIAL_INTEGRITY",
        table_name=result["child_table"],
        expected_result="Zero null foreign keys and orphan records",
        actual_result=(
            f"Orphans: {result['orphan_count']}, "
            f"Null FKs: {result['null_fk_count']}"
        ),
        failed_record_count=failed_count,
        status=result["status"]
    )

# COMMAND ----------

# DBTITLE 1,Verify Persisted Results
# MAGIC %md
# MAGIC ## 25. Verify Persisted Results

# COMMAND ----------

# DBTITLE 1,Verify persisted results
# MAGIC %sql
# MAGIC SELECT
# MAGIC     layer_name,
# MAGIC     validation_name,
# MAGIC     status,
# MAGIC     COUNT(*) AS validation_count,
# MAGIC     SUM(failed_record_count) AS total_failures
# MAGIC FROM de_portfolio.gold.data_quality_results
# MAGIC GROUP BY
# MAGIC     layer_name,
# MAGIC     validation_name,
# MAGIC     status
# MAGIC ORDER BY
# MAGIC     layer_name,
# MAGIC     validation_name;

# COMMAND ----------

# DBTITLE 1,Check the Overall Results
# MAGIC %md
# MAGIC ## 26. Check the Overall Results

# COMMAND ----------

# DBTITLE 1,Check the overall results
# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_validation_runs,
# MAGIC     SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed,
# MAGIC     SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed,
# MAGIC     SUM(failed_record_count) AS total_failed_records
# MAGIC FROM de_portfolio.gold.data_quality_results;

# COMMAND ----------

# DBTITLE 1,Total Checks
# MAGIC %md
# MAGIC ## 27. Total Checks
# MAGIC

# COMMAND ----------

# DBTITLE 1,Total Checks
# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_checks,
# MAGIC     SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed,
# MAGIC     SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed
# MAGIC FROM de_portfolio.gold.data_quality_results;

# COMMAND ----------

# DBTITLE 1,Financial Reconciliation
from pyspark.sql import functions as F

results = []

# 1. Bronze-to-Silver reconciliation
tables = [
    "customer", "account", "transactions",
    "securities", "positions", "cashflows"
]

for table in tables:
    bronze_count = spark.table(
        f"de_portfolio.bronze.{table}"
    ).count()

    silver_count = spark.table(
        f"de_portfolio.silver.{table}"
    ).count()

    results.append((
        "BRONZE_TO_SILVER",
        table,
        bronze_count,
        silver_count,
        bronze_count - silver_count,
        "PASS" if bronze_count >= silver_count else "FAIL"
    ))

# 2. Silver-to-Gold fact reconciliation
fact_mapping = {
    "transactions": "fact_transactions",
    "positions": "fact_positions",
    "cashflows": "fact_cashflows"
}

for silver_table, gold_table in fact_mapping.items():
    silver_count = spark.table(
        f"de_portfolio.silver.{silver_table}"
    ).count()

    gold_count = spark.table(
        f"de_portfolio.gold.{gold_table}"
    ).count()

    results.append((
        "SILVER_TO_GOLD_FACT",
        gold_table,
        silver_count,
        gold_count,
        silver_count - gold_count,
        "PASS" if silver_count == gold_count else "FAIL"
    ))

# 3. Fact grain validation
grain_config = {
    "fact_transactions": ["transaction_id"],
    "fact_positions": ["account_id", "security_id", "as_of_date"],
    "fact_cashflows": ["cashflow_id"]
}

for table, columns in grain_config.items():
    df = spark.table(f"de_portfolio.gold.{table}")

    null_count = df.filter(
        F.expr(" OR ".join(
            [f"{column} IS NULL" for column in columns]
        ))
    ).count()

    duplicate_count = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    results.append((
        "FACT_GRAIN",
        table,
        df.count(),
        df.count(),
        null_count + duplicate_count,
        "PASS" if null_count == 0 and duplicate_count == 0 else "FAIL"
    ))

final_results_df = spark.createDataFrame(
    results,
    [
        "validation_name",
        "table_name",
        "expected_count",
        "actual_count",
        "difference_or_failures",
        "status"
    ]
)

display(final_results_df)

# COMMAND ----------

# DBTITLE 1,Financial Reconciliation
# MAGIC %md
# MAGIC ## 28. Financial Reconciliation

# COMMAND ----------

# DBTITLE 1,Financial reconciliation
from decimal import Decimal

financial_checks = [
    ("Account Balance",
     "silver.account", "balance",
     "gold.customer_summary", "total_balance"),

    ("Position Market Value",
     "silver.positions", "market_value",
     "gold.security_exposure", "total_market_value"),

    ("Transaction Amount",
     "silver.transactions", "amount",
     "gold.fact_transactions", "amount"),

    ("Cashflow Amount",
     "silver.cashflows", "amount",
     "gold.fact_cashflows", "amount")
]

financial_results = []

for name, silver_table, silver_col, gold_table, gold_col in financial_checks:

    silver_total = spark.table(
        f"de_portfolio.{silver_table}"
    ).agg(F.sum(silver_col)).first()[0]

    gold_total = spark.table(
        f"de_portfolio.{gold_table}"
    ).agg(F.sum(gold_col)).first()[0]

    silver_total = silver_total or Decimal("0")
    gold_total = gold_total or Decimal("0")

    difference = abs(silver_total - gold_total)

    financial_results.append({
        "validation_name": name,
        "silver_total": str(silver_total),
        "gold_total": str(gold_total),
        "difference": str(difference),
        "status": "PASS" if difference < Decimal("0.01") else "FAIL"
    })

display(spark.createDataFrame(financial_results))

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC With data quality validated across all layers, `07_incremental_processing` shows how new Bronze batches are processed incrementally, and `08_error_handling_and_recovery` adds batch failure handling and retry.
