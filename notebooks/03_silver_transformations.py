# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Silver Cleansing — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 03 · Medallion Architecture · Silver Layer**
# MAGIC
# MAGIC Cleanses the six Bronze tables into typed, business-ready Silver Delta tables in `de_portfolio.silver`: type casting, format validation, allowed-value checks, and referential integrity against the cleansed dimensions. Rows failing any rule are rejected and displayed for auditability — they remain untouched in Bronze. Dimensions are cleansed first so every fact references only valid dimension rows.

# COMMAND ----------

# DBTITLE 1,Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration
# MAGIC
# MAGIC Connection details and the data-quality rule sets that every cleansing step applies. Allowed values are profiled from the source system in the Bronze layer.

# COMMAND ----------

# DBTITLE 1,Set Configuration
# =====================================================
# PROJECT: ENTERPRISE DATABRICKS LAKEHOUSE
# NOTEBOOK: 03_silver_cleansing
# PURPOSE: Bronze to Silver cleansing
# =====================================================

from pyspark.sql import functions as F

CATALOG_NAME = "de_portfolio"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

# --- Data-quality rule sets (allowed values profiled from the source) ---
VALID_CURRENCIES = ["USD", "GBP", "CAD"]
VALID_ACCOUNT_STATUS = ["ACTIVE", "INACTIVE", "CLOSED"]
VALID_ACCOUNT_TYPE = ["CURRENT", "SAVINGS", "INVESTMENT"]
VALID_TRANSACTION_STATUS = ["SUCCESS", "PENDING", "FAILED"]
VALID_TRANSACTION_TYPE = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PURCHASE", "SELL"]
VALID_CASHFLOW_TYPE = ["COUPON", "DIVIDEND", "INTEREST", "REDEMPTION", "DISTRIBUTION"]
VALID_SECURITY_TYPE = ["BOND", "EQUITY", "ETF", "MUTUAL_FUND"]

EMAIL_PATTERN = "^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$"

print("Catalog:", CATALOG_NAME)
print("Bronze schema:", BRONZE_SCHEMA)
print("Silver schema:", SILVER_SCHEMA)

# COMMAND ----------

# DBTITLE 1,Reusable Cleansing Framework
# MAGIC %md
# MAGIC ## 2. Reusable Cleansing Framework
# MAGIC
# MAGIC Each dataset marks every row with an `is_valid` flag built from its rules. One helper then splits valid from rejected rows, reports both, and writes the clean rows to a Silver Delta table.

# COMMAND ----------

# DBTITLE 1,Reusable Cleansing Function
def cleanse_to_silver(df, target_table):
    """Write rows that pass every quality rule (is_valid = True) to a Silver table.

    Prints clean/rejected counts and displays rejected rows for auditability.
    Returns the number of clean rows written.
    """
    valid_df = df.where(F.col("is_valid")).drop("is_valid")
    rejected_df = df.where(~F.col("is_valid")).drop("is_valid")

    total_count = df.count()
    rejected_count = rejected_df.count()
    valid_count = total_count - rejected_count

    print(f"Cleansing: {target_table}")
    print(f"Source rows: {total_count} | Clean: {valid_count} | Rejected: {rejected_count}")

    if rejected_count > 0:
        display(rejected_df)

    (
        valid_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )
    print(f"Completed: {target_table}")
    return valid_count

# COMMAND ----------

# DBTITLE 1,Cleanse Dimensions
# MAGIC %md
# MAGIC ## 3. Cleanse Dimensions
# MAGIC
# MAGIC Dimensions are cleansed first so the fact tables can enforce referential integrity against clean reference data. Facts referencing a rejected dimension row are rejected too — keeping Silver fully join-consistent.

# COMMAND ----------

# DBTITLE 1,Customer
# MAGIC %md
# MAGIC ### Customer
# MAGIC
# MAGIC Type casting and format rules. Expected: **998 of 1,000** rows pass — one invalid email, one missing country.

# COMMAND ----------

# DBTITLE 1,Cleanse Customer
customer_df = spark.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.customer")

customer_silver = (
    customer_df
    .withColumn("customer_name", F.trim("customer_name"))
    .withColumn("email", F.trim("email"))
    .withColumn("created_date", F.expr("TRY_CAST(created_date AS DATE)"))
    .withColumn(
        "is_valid",
        F.coalesce(
            F.col("customer_id").isNotNull()
            & F.col("country").isNotNull()
            & F.col("email").rlike(EMAIL_PATTERN)
            & F.col("created_date").isNotNull(),
            F.lit(False)
        )
    )
)

customer_clean_count = cleanse_to_silver(
    customer_silver,
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.customer"
)

# COMMAND ----------

# DBTITLE 1,Account
# MAGIC %md
# MAGIC ### Account
# MAGIC
# MAGIC Balance cast to DECIMAL, allowed-value checks, and referential integrity to the cleansed customer table. Expected: **1,491 of 1,500** rows pass — one invalid balance, one missing customer, and seven accounts whose customer failed cleansing.

# COMMAND ----------

# DBTITLE 1,Cleanse Account
account_df = spark.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.account")

# Referential integrity: every account must belong to a cleansed customer
valid_customers = (
    spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.customer")
    .select("customer_id", F.lit(True).alias("customer_exists"))
)

account_silver = (
    account_df
    .join(valid_customers, "customer_id", "left")
    .withColumn("balance", F.expr("TRY_CAST(balance AS DECIMAL(18,2))"))
    .withColumn(
        "is_valid",
        F.coalesce(
            F.col("customer_id").isNotNull()
            & F.col("customer_exists")
            & F.col("balance").isNotNull()
            & F.col("currency").isin(VALID_CURRENCIES)
            & F.col("account_status").isin(VALID_ACCOUNT_STATUS)
            & F.col("account_type").isin(VALID_ACCOUNT_TYPE),
            F.lit(False)
        )
    )
    .drop("customer_exists")
)

account_clean_count = cleanse_to_silver(
    account_silver,
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.account"
)

# COMMAND ----------

# DBTITLE 1,Securities
# MAGIC %md
# MAGIC ### Securities
# MAGIC
# MAGIC Type casting and allowed-value checks. Expected: **497 of 500** rows pass — one invalid security type, one invalid date, one unknown currency.

# COMMAND ----------

# DBTITLE 1,Cleanse Securities
securities_df = spark.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.securities")

securities_silver = (
    securities_df
    .withColumn("security_name", F.trim("security_name"))
    .withColumn("maturity_date", F.expr("TRY_CAST(maturity_date AS DATE)"))
    .withColumn(
        "is_valid",
        F.coalesce(
            F.col("security_id").isNotNull()
            & F.col("security_type").isin(VALID_SECURITY_TYPE)
            & F.col("maturity_date").isNotNull()
            & F.col("currency").isin(VALID_CURRENCIES),
            F.lit(False)
        )
    )
)

securities_clean_count = cleanse_to_silver(
    securities_silver,
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.securities"
)

# COMMAND ----------

# DBTITLE 1,Cleanse Facts
# MAGIC %md
# MAGIC ## 4. Cleanse Facts
# MAGIC
# MAGIC Facts receive typed measures and are validated against the cleansed dimensions. Rows referencing a rejected account or security are rejected too — every Silver fact joins to a valid dimension.

# COMMAND ----------

# DBTITLE 1,Transactions
# MAGIC %md
# MAGIC ### Transactions
# MAGIC
# MAGIC Amount and timestamp casts plus referential integrity to the cleansed account table. Expected: **9,941 of 10,000** rows pass — three invalid source rows plus fifty-six that reference rejected accounts.

# COMMAND ----------

# DBTITLE 1,Cleanse Transactions
transactions_df = spark.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.transactions")

# Referential integrity: every transaction must belong to a cleansed account
valid_accounts = (
    spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.account")
    .select("account_id", F.lit(True).alias("account_exists"))
)

transactions_silver = (
    transactions_df
    .join(valid_accounts, "account_id", "left")
    .withColumn("amount", F.expr("TRY_CAST(amount AS DECIMAL(18,2))"))
    .withColumn("transaction_timestamp", F.expr("TRY_CAST(transaction_timestamp AS TIMESTAMP)"))
    .withColumn(
        "is_valid",
        F.coalesce(
            F.col("transaction_id").isNotNull()
            & F.col("account_exists")
            & F.col("amount").isNotNull()
            & F.col("currency").isin(VALID_CURRENCIES)
            & F.col("transaction_timestamp").isNotNull()
            & F.col("transaction_status").isin(VALID_TRANSACTION_STATUS)
            & F.col("transaction_type").isin(VALID_TRANSACTION_TYPE),
            F.lit(False)
        )
    )
    .drop("account_exists")
)

transactions_clean_count = cleanse_to_silver(
    transactions_silver,
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.transactions"
)

# COMMAND ----------

# DBTITLE 1,Positions
# MAGIC %md
# MAGIC ### Positions
# MAGIC
# MAGIC Quantity, market value, and date casts plus referential integrity to the cleansed account and security tables. Expected: **4,928 of 5,000** rows pass — invalid source rows plus rows that reference rejected accounts or securities.

# COMMAND ----------

# DBTITLE 1,Cleanse Positions
positions_df = spark.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.positions")

# Referential integrity: every position must reference a cleansed security
valid_securities = (
    spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.securities")
    .select("security_id", F.lit(True).alias("security_exists"))
)

positions_silver = (
    positions_df
    .join(valid_accounts, "account_id", "left")
    .join(valid_securities, "security_id", "left")
    .withColumn("quantity", F.expr("TRY_CAST(quantity AS DECIMAL(18,4))"))
    .withColumn("market_value", F.expr("TRY_CAST(market_value AS DECIMAL(18,2))"))
    .withColumn("as_of_date", F.expr("TRY_CAST(as_of_date AS DATE)"))
    .withColumn(
        "is_valid",
        F.coalesce(
            F.col("position_id").isNotNull()
            & F.col("account_exists")
            & F.col("security_exists")
            & F.col("quantity").isNotNull()
            & F.col("market_value").isNotNull()
            & F.col("as_of_date").isNotNull(),
            F.lit(False)
        )
    )
    .drop("account_exists", "security_exists")
)

positions_clean_count = cleanse_to_silver(
    positions_silver,
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.positions"
)

# COMMAND ----------

# DBTITLE 1,Cashflows
# MAGIC %md
# MAGIC ### Cashflows
# MAGIC
# MAGIC Amount and date casts plus referential integrity to the cleansed account and security tables. Expected: **2,963 of 3,000** rows pass — rows referencing rejected accounts or securities.

# COMMAND ----------

# DBTITLE 1,Cleanse Cashflows
cashflows_df = spark.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.cashflows")

cashflows_silver = (
    cashflows_df
    .join(valid_accounts, "account_id", "left")
    .join(valid_securities, "security_id", "left")
    .withColumn("amount", F.expr("TRY_CAST(amount AS DECIMAL(18,2))"))
    .withColumn("cashflow_date", F.expr("TRY_CAST(cashflow_date AS DATE)"))
    .withColumn(
        "is_valid",
        F.coalesce(
            F.col("cashflow_id").isNotNull()
            & F.col("account_exists")
            & F.col("security_exists")
            & F.col("amount").isNotNull()
            & F.col("cashflow_date").isNotNull()
            & F.col("currency").isin(VALID_CURRENCIES)
            & F.col("cashflow_type").isin(VALID_CASHFLOW_TYPE),
            F.lit(False)
        )
    )
    .drop("account_exists", "security_exists")
)

cashflows_clean_count = cleanse_to_silver(
    cashflows_silver,
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.cashflows"
)

# COMMAND ----------

# DBTITLE 1,Validate the Silver Layer
# MAGIC %md
# MAGIC ## 5. Validate the Silver Layer
# MAGIC
# MAGIC Record counts across Bronze and Silver, the typed schema, and a referential-integrity check across every fact table.

# COMMAND ----------

# DBTITLE 1,Record Counts
# MAGIC %md
# MAGIC ### Record counts — Bronze vs Silver
# MAGIC
# MAGIC Every rejected row is accounted for: `rejected_records = bronze_records − silver_records`.

# COMMAND ----------

# DBTITLE 1,Validate Bronze vs Silver Counts
# MAGIC %sql
# MAGIC WITH bronze_counts AS (
# MAGIC     SELECT 'account' AS table_name, COUNT(*) AS record_count FROM de_portfolio.bronze.account
# MAGIC     UNION ALL SELECT 'cashflows', COUNT(*) FROM de_portfolio.bronze.cashflows
# MAGIC     UNION ALL SELECT 'customer', COUNT(*) FROM de_portfolio.bronze.customer
# MAGIC     UNION ALL SELECT 'positions', COUNT(*) FROM de_portfolio.bronze.positions
# MAGIC     UNION ALL SELECT 'securities', COUNT(*) FROM de_portfolio.bronze.securities
# MAGIC     UNION ALL SELECT 'transactions', COUNT(*) FROM de_portfolio.bronze.transactions
# MAGIC ),
# MAGIC silver_counts AS (
# MAGIC     SELECT 'account' AS table_name, COUNT(*) AS record_count FROM de_portfolio.silver.account
# MAGIC     UNION ALL SELECT 'cashflows', COUNT(*) FROM de_portfolio.silver.cashflows
# MAGIC     UNION ALL SELECT 'customer', COUNT(*) FROM de_portfolio.silver.customer
# MAGIC     UNION ALL SELECT 'positions', COUNT(*) FROM de_portfolio.silver.positions
# MAGIC     UNION ALL SELECT 'securities', COUNT(*) FROM de_portfolio.silver.securities
# MAGIC     UNION ALL SELECT 'transactions', COUNT(*) FROM de_portfolio.silver.transactions
# MAGIC )
# MAGIC SELECT
# MAGIC     b.table_name,
# MAGIC     b.record_count AS bronze_records,
# MAGIC     s.record_count AS silver_records,
# MAGIC     b.record_count - s.record_count AS rejected_records
# MAGIC FROM bronze_counts b
# MAGIC JOIN silver_counts s USING (table_name)
# MAGIC ORDER BY b.table_name;

# COMMAND ----------

# DBTITLE 1,Typed Schema
# MAGIC %md
# MAGIC ### Check typed schema
# MAGIC
# MAGIC Silver converts source strings into proper types — decimals, dates, and timestamps.

# COMMAND ----------

# DBTITLE 1,Check Silver Transactions Schema
# MAGIC %sql
# MAGIC DESCRIBE TABLE de_portfolio.silver.transactions;

# COMMAND ----------

# DBTITLE 1,Referential Integrity
# MAGIC %md
# MAGIC ### Referential integrity check
# MAGIC
# MAGIC No Silver fact row may reference a missing account or security — all counts are expected to be 0.

# COMMAND ----------

# DBTITLE 1,Check Referential Integrity
# MAGIC %sql
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM de_portfolio.silver.transactions t
# MAGIC      LEFT JOIN de_portfolio.silver.account a ON t.account_id = a.account_id
# MAGIC      WHERE a.account_id IS NULL) AS orphan_transactions,
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM de_portfolio.silver.positions p
# MAGIC      LEFT JOIN de_portfolio.silver.account a ON p.account_id = a.account_id
# MAGIC      LEFT JOIN de_portfolio.silver.securities s ON p.security_id = s.security_id
# MAGIC      WHERE a.account_id IS NULL OR s.security_id IS NULL) AS orphan_positions,
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM de_portfolio.silver.cashflows cf
# MAGIC      LEFT JOIN de_portfolio.silver.account a ON cf.account_id = a.account_id
# MAGIC      LEFT JOIN de_portfolio.silver.securities s ON cf.security_id = s.security_id
# MAGIC      WHERE a.account_id IS NULL OR s.security_id IS NULL) AS orphan_cashflows;

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC All six Silver tables are typed, quality-checked, and referentially consistent. The Gold layer will build business aggregates — customer balances, portfolio value by account, transaction summaries — on top of these tables.

# COMMAND ----------

# DBTITLE 1,Preview Silver Customer Table
# MAGIC %sql
# MAGIC select * from de_portfolio.silver.customer;
