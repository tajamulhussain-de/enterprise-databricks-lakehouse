# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Gold Aggregations — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 04 · Medallion Architecture · Gold Layer**
# MAGIC
# MAGIC Builds the business-ready Gold layer from the cleansed Silver tables: one row per customer with rolled-up accounts, positions, and cashflows; monthly transaction activity per account; portfolio exposure per security; and monthly cashflow totals. Each aggregate is written to a Delta table in the `gold` schema, then reconciled back against Silver.

# COMMAND ----------

# DBTITLE 1,Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration
# MAGIC
# MAGIC The Gold layer reads only from the cleansed, typed Silver tables and writes aggregated Delta tables to the `gold` schema. The listing below confirms the six Silver sources are available.

# COMMAND ----------

# DBTITLE 1,Set Configuration
from pyspark.sql import functions as F

CATALOG_NAME = "de_portfolio"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

print(f"Source: {CATALOG_NAME}.{SILVER_SCHEMA}")
print(f"Target: {CATALOG_NAME}.{GOLD_SCHEMA}")

display(spark.sql(f"SHOW TABLES IN {CATALOG_NAME}.{SILVER_SCHEMA}"))

# COMMAND ----------

# DBTITLE 1,Reusable Aggregation Framework
# MAGIC %md
# MAGIC ## 2. Reusable Aggregation Framework
# MAGIC
# MAGIC One helper writes every Gold table the same way — count the rows, overwrite the target with schema enforcement, and report the result — so each aggregate below stays focused on business logic.

# COMMAND ----------

# DBTITLE 1,Define the Aggregation Helper
def aggregate_to_gold(df, target_table):
    """Write an aggregated DataFrame to the Gold layer."""

    full_name = f"{CATALOG_NAME}.{GOLD_SCHEMA}.{target_table}"

    row_count = df.count()

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )

    print(f"gold.{target_table}: {row_count:,} rows written")

# COMMAND ----------

# DBTITLE 1,Customer Summary
# MAGIC %md
# MAGIC ## 3. Customer Summary
# MAGIC
# MAGIC One row per customer: account counts and balances, position counts and portfolio value, and cashflow totals — each rolled up from account-level Silver facts. `left` joins keep customers with no accounts or positions, with zero values.

# COMMAND ----------

# DBTITLE 1,Build Customer Summary
customers_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.customer")
accounts_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.account")
positions_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.positions")
cashflows_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.cashflows")

# --- Roll each Silver fact up to the customer level ---

customer_accounts_df = (
    accounts_df
    .groupBy("customer_id")
    .agg(
        F.count("account_id").alias("total_accounts"),
        F.sum(
            F.when(F.col("account_status") == "ACTIVE", 1).otherwise(0)
        ).alias("active_accounts"),
        F.round(F.sum("balance"), 2).alias("total_balance"),
    )
)

customer_positions_df = (
    positions_df
    .join(accounts_df.select("account_id", "customer_id"), "account_id")
    .groupBy("customer_id")
    .agg(
        F.count("position_id").alias("total_positions"),
        F.round(F.sum("market_value"), 2).alias("position_value"),
    )
)

customer_cashflows_df = (
    cashflows_df
    .join(accounts_df.select("account_id", "customer_id"), "account_id")
    .groupBy("customer_id")
    .agg(
        F.count("cashflow_id").alias("total_cashflows"),
        F.round(F.sum("amount"), 2).alias("cashflow_amount"),
    )
)

# --- Combine into one row per customer ---

customer_summary_df = (
    customers_df
    .join(customer_accounts_df, "customer_id", "left")
    .join(customer_positions_df, "customer_id", "left")
    .join(customer_cashflows_df, "customer_id", "left")
    .select(
        "customer_id",
        "customer_name",
        "country",
        F.coalesce(F.col("total_accounts"), F.lit(0)).alias("total_accounts"),
        F.coalesce(F.col("active_accounts"), F.lit(0)).alias("active_accounts"),
        F.round(F.coalesce(F.col("total_balance"), F.lit(0)), 2).alias("total_balance"),
        F.coalesce(F.col("total_positions"), F.lit(0)).alias("total_positions"),
        F.round(F.coalesce(F.col("position_value"), F.lit(0)), 2).alias("position_value"),
        F.coalesce(F.col("total_cashflows"), F.lit(0)).alias("total_cashflows"),
        F.round(F.coalesce(F.col("cashflow_amount"), F.lit(0)), 2).alias("cashflow_amount"),
    )
    .orderBy("customer_id")
)

aggregate_to_gold(customer_summary_df, "customer_summary")

display(customer_summary_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Account Monthly Transactions
# MAGIC %md
# MAGIC ## 4. Account Monthly Transactions
# MAGIC
# MAGIC One row per account per month: transaction and success counts plus total and average amounts. `date_format` derives the month from the typed `transaction_timestamp`.

# COMMAND ----------

# DBTITLE 1,Build Account Monthly Transactions
transactions_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.transactions")

account_monthly_df = (
    transactions_df
    .withColumn(
        "transaction_month",
        F.date_format("transaction_timestamp", "yyyy-MM")
    )
    .groupBy("account_id", "transaction_month")
    .agg(
        F.count("transaction_id").alias("transaction_count"),
        F.sum(
            F.when(F.col("transaction_status") == "SUCCESS", 1).otherwise(0)
        ).alias("successful_count"),
        F.round(F.sum("amount"), 2).alias("total_amount"),
        F.round(F.avg("amount"), 2).alias("average_amount"),
    )
    .orderBy("account_id", "transaction_month")
)

aggregate_to_gold(account_monthly_df, "account_monthly_transactions")

display(account_monthly_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Security Exposure
# MAGIC %md
# MAGIC ## 5. Security Exposure
# MAGIC
# MAGIC One row per security: how many accounts hold it, total quantity, and total market value — aggregated from positions, then left-joined back to the securities dimension so securities with no holdings are kept at zero.

# COMMAND ----------

# DBTITLE 1,Build Security Exposure
securities_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.securities")
positions_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.positions")

# --- Aggregate holdings per security ---

security_holdings_df = (
    positions_df
    .groupBy("security_id")
    .agg(
        F.count("position_id").alias("holding_count"),
        F.countDistinct("account_id").alias("account_count"),
        F.round(F.sum("quantity"), 4).alias("total_quantity"),
        F.round(F.sum("market_value"), 2).alias("total_market_value"),
    )
)

# --- Left join keeps every security, even without holdings ---

security_exposure_df = (
    securities_df
    .join(security_holdings_df, "security_id", "left")
    .select(
        "security_id",
        "security_name",
        "security_type",
        F.coalesce(F.col("holding_count"), F.lit(0)).alias("holding_count"),
        F.coalesce(F.col("account_count"), F.lit(0)).alias("account_count"),
        F.coalesce(F.col("total_quantity"), F.lit(0)).alias("total_quantity"),
        F.coalesce(F.col("total_market_value"), F.lit(0)).alias("total_market_value"),
    )
    .orderBy(F.desc("total_market_value"))
)

aggregate_to_gold(security_exposure_df, "security_exposure")

display(security_exposure_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Monthly Cashflows
# MAGIC %md
# MAGIC ## 6. Monthly Cashflows
# MAGIC
# MAGIC One row per month and cashflow type: payment counts and total amounts across all accounts — a compact view of income events over time.

# COMMAND ----------

# DBTITLE 1,Build Monthly Cashflows
cashflows_df = spark.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.cashflows")

monthly_cashflows_df = (
    cashflows_df
    .withColumn("cashflow_month", F.date_format("cashflow_date", "yyyy-MM"))
    .groupBy("cashflow_month", "cashflow_type")
    .agg(
        F.count("cashflow_id").alias("cashflow_count"),
        F.round(F.sum("amount"), 2).alias("total_amount"),
    )
    .orderBy("cashflow_month", "cashflow_type")
)

aggregate_to_gold(monthly_cashflows_df, "monthly_cashflows")

display(monthly_cashflows_df)

# COMMAND ----------

# DBTITLE 1,Validation
# MAGIC %md
# MAGIC ## 7. Validation
# MAGIC
# MAGIC Two checks: row counts for every Gold table, and a reconciliation of Gold totals against the Silver facts they were built from. Every total must match.

# COMMAND ----------

# DBTITLE 1,Gold Table Row Counts
# MAGIC %sql
# MAGIC SELECT 'customer_summary' AS gold_table, COUNT(*) AS row_count FROM de_portfolio.gold.customer_summary
# MAGIC UNION ALL
# MAGIC SELECT 'account_monthly_transactions', COUNT(*) FROM de_portfolio.gold.account_monthly_transactions
# MAGIC UNION ALL
# MAGIC SELECT 'security_exposure', COUNT(*) FROM de_portfolio.gold.security_exposure
# MAGIC UNION ALL
# MAGIC SELECT 'monthly_cashflows', COUNT(*) FROM de_portfolio.gold.monthly_cashflows
# MAGIC ORDER BY gold_table

# COMMAND ----------

# DBTITLE 1,Reconcile Gold Totals Against Silver
# MAGIC %sql
# MAGIC WITH reconciliation AS (
# MAGIC     SELECT 'Total position market value' AS validation_check,
# MAGIC            (SELECT ROUND(SUM(total_market_value), 2) FROM de_portfolio.gold.security_exposure) AS gold_value,
# MAGIC            (SELECT ROUND(SUM(market_value), 2) FROM de_portfolio.silver.positions) AS silver_value
# MAGIC     UNION ALL
# MAGIC     SELECT 'Total transaction amount',
# MAGIC            (SELECT ROUND(SUM(total_amount), 2) FROM de_portfolio.gold.account_monthly_transactions),
# MAGIC            (SELECT ROUND(SUM(amount), 2) FROM de_portfolio.silver.transactions)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Total cashflow amount',
# MAGIC            (SELECT ROUND(SUM(total_amount), 2) FROM de_portfolio.gold.monthly_cashflows),
# MAGIC            (SELECT ROUND(SUM(amount), 2) FROM de_portfolio.silver.cashflows)
# MAGIC )
# MAGIC SELECT validation_check,
# MAGIC        gold_value,
# MAGIC        silver_value,
# MAGIC        CASE WHEN gold_value = silver_value THEN 'PASS' ELSE 'FAIL' END AS status
# MAGIC FROM reconciliation
# MAGIC ORDER BY validation_check

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC The Gold layer is ready for consumption. Build AI/BI dashboards on top of the Gold tables — customer portfolios, transaction activity, security exposure — or extend the pipeline with a new source system in the Bronze layer.
