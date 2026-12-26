# Databricks notebook source
# DBTITLE 1,Title — Gold Star Schema
# MAGIC %md
# MAGIC # Gold Star Schema — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 05 · Medallion Architecture · Business-Ready Dimensional Model**
# MAGIC
# MAGIC Builds a Kimball-style star schema in the Gold layer from the cleansed Silver tables:
# MAGIC
# MAGIC * **Dimensions** — `dim_customer`, `dim_account`, `dim_security`, `dim_date`
# MAGIC * **Facts** — `fact_transactions` (one row per transaction), `fact_positions` (one row per account, security and as-of date), `fact_cashflows` (one row per cashflow event)
# MAGIC
# MAGIC Design principles:
# MAGIC
# MAGIC * Deterministic surrogate keys, ordered by the natural key
# MAGIC * Facts carry both surrogate keys and natural keys for readability
# MAGIC * Every table is fully overwritten, so the notebook is idempotent
# MAGIC * Final validation covers row counts, referential integrity and amount reconciliation against Silver

# COMMAND ----------

# DBTITLE 1,1. Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration
# MAGIC
# MAGIC Catalog and schema constants, plus a quick check that the six cleansed Silver source tables are available.

# COMMAND ----------

# DBTITLE 1,Setup constants
# Catalog and schema configuration
CATALOG_NAME = "de_portfolio"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

print(f"Source schema : {CATALOG_NAME}.{SILVER_SCHEMA}")
print(f"Target schema : {CATALOG_NAME}.{GOLD_SCHEMA}")

# The cleansed Silver tables this notebook reads from
display(spark.sql(f"SHOW TABLES IN {CATALOG_NAME}.{SILVER_SCHEMA}"))

# COMMAND ----------

# DBTITLE 1,2. Reusable Table Framework
# MAGIC %md
# MAGIC ## 2. Reusable Table Framework
# MAGIC
# MAGIC A single helper writes every Gold table in this notebook: full overwrite with schema refresh, then a row-count report — the same pattern used across the pipeline notebooks.

# COMMAND ----------

# DBTITLE 1,save_to_gold helper
from pyspark.sql import functions as F, Window


def save_to_gold(df, target_table):
    """Overwrite a Gold table with a DataFrame and report the resulting row count."""
    (df.write
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(target_table))

    row_count = spark.table(target_table).count()
    print(f"{target_table}: {row_count:,} rows")
    return row_count

# COMMAND ----------

# DBTITLE 1,3. Build Dimension Tables
# MAGIC %md
# MAGIC ## 3. Build Dimension Tables
# MAGIC
# MAGIC One row per business entity, each with a deterministic surrogate key:
# MAGIC
# MAGIC * `dim_customer` — one row per customer
# MAGIC * `dim_account` — one row per account, linked to its customer by `customer_id`
# MAGIC * `dim_security` — one row per security
# MAGIC * `dim_date` — one row per calendar day, with `date_key` in `yyyymmdd` form

# COMMAND ----------

# DBTITLE 1,dim_customer intro
# MAGIC %md
# MAGIC ### dim_customer
# MAGIC
# MAGIC One row per cleansed customer (998 expected).

# COMMAND ----------

# DBTITLE 1,Build dim_customer
# Customer dimension — one row per customer, surrogate key ordered by customer_id
dim_customer = (
    spark.table("de_portfolio.silver.customer")
    .withColumn(
        "customer_key",
        F.row_number().over(Window.orderBy("customer_id")),
    )
    .select(
        "customer_key",
        "customer_id",
        "customer_name",
        "email",
        "country",
        "created_date",
    )
)

save_to_gold(dim_customer, "de_portfolio.gold.dim_customer")

# COMMAND ----------

# DBTITLE 1,dim_account intro
# MAGIC %md
# MAGIC ### dim_account
# MAGIC
# MAGIC One row per cleansed account (1491 expected). `customer_id` links each account to `dim_customer`.

# COMMAND ----------

# DBTITLE 1,Build dim_account
# Account dimension — one row per account, customer_id links to dim_customer
dim_account = (
    spark.table("de_portfolio.silver.account")
    .withColumn(
        "account_key",
        F.row_number().over(Window.orderBy("account_id")),
    )
    .select(
        "account_key",
        "account_id",
        "customer_id",
        "account_type",
        "account_status",
        "balance",
        "currency",
    )
)

save_to_gold(dim_account, "de_portfolio.gold.dim_account")

# COMMAND ----------

# DBTITLE 1,dim_security intro
# MAGIC %md
# MAGIC ### dim_security
# MAGIC
# MAGIC One row per cleansed security (497 expected).

# COMMAND ----------

# DBTITLE 1,Build dim_security
# Security dimension — one row per security
dim_security = (
    spark.table("de_portfolio.silver.securities")
    .withColumn(
        "security_key",
        F.row_number().over(Window.orderBy("security_id")),
    )
    .select(
        "security_key",
        "security_id",
        "security_name",
        "security_type",
        "isin",
        "currency",
        "maturity_date",
    )
)

save_to_gold(dim_security, "de_portfolio.gold.dim_security")

# COMMAND ----------

# DBTITLE 1,dim_date intro
# MAGIC %md
# MAGIC ### dim_date
# MAGIC
# MAGIC A calendar dimension spanning every date used by the fact tables — transaction dates, cashflow dates and position as-of dates. `date_key` follows the classic `yyyymmdd` integer format.

# COMMAND ----------

# DBTITLE 1,Build dim_date
# Date dimension — one row per day across every date used by the fact tables
date_bounds = spark.sql("""
    SELECT MIN(d) AS min_date, MAX(d) AS max_date
    FROM (
        SELECT TO_DATE(transaction_timestamp) AS d FROM de_portfolio.silver.transactions
        UNION ALL
        SELECT cashflow_date AS d FROM de_portfolio.silver.cashflows
        UNION ALL
        SELECT as_of_date AS d FROM de_portfolio.silver.positions
    )
""").collect()[0]

min_date = date_bounds["min_date"]
max_date = date_bounds["max_date"]
print(f"Calendar range: {min_date} to {max_date}")

dim_date = spark.sql(f"""
    SELECT
        CAST(DATE_FORMAT(d, 'yyyyMMdd') AS INT) AS date_key,
        d                                        AS full_date,
        YEAR(d)                                  AS `year`,
        QUARTER(d)                               AS `quarter`,
        MONTH(d)                                 AS `month`,
        DATE_FORMAT(d, 'MMMM')                   AS month_name,
        DAY(d)                                   AS day_of_month,
        DAYOFWEEK(d)                             AS day_of_week,
        DATE_FORMAT(d, 'EEEE')                   AS day_name,
        CASE WHEN DAYOFWEEK(d) IN (1, 7)
             THEN TRUE ELSE FALSE END            AS is_weekend,
        DATE_FORMAT(d, 'yyyy-MM')                AS year_month
    FROM (
        SELECT EXPLODE(SEQUENCE(TO_DATE('{min_date}'), TO_DATE('{max_date}'), INTERVAL 1 DAY)) AS d
    )
""")

save_to_gold(dim_date, "de_portfolio.gold.dim_date")

# COMMAND ----------

# DBTITLE 1,4. Build Fact Tables
# MAGIC %md
# MAGIC ## 4. Build Fact Tables
# MAGIC
# MAGIC Each fact joins its dimensions on the natural key to pick up the surrogate keys, and keeps the natural keys alongside for readability:
# MAGIC
# MAGIC * `fact_transactions` — one row per transaction (`transaction_id` as degenerate dimension)
# MAGIC * `fact_positions` — one row per account, security and as-of date; quantities and market values are summed to that grain
# MAGIC * `fact_cashflows` — one row per cashflow event (`cashflow_id` as degenerate dimension)

# COMMAND ----------

# DBTITLE 1,fact_transactions intro
# MAGIC %md
# MAGIC ### fact_transactions
# MAGIC
# MAGIC One row per transaction from `silver.transactions`, keyed to `dim_account` and `dim_date`.

# COMMAND ----------

# DBTITLE 1,Build fact_transactions
# Transaction fact — one row per transaction, joined to dim_account and dim_date
fact_transactions = (
    spark.table("de_portfolio.silver.transactions")
    .withColumn("transaction_date", F.to_date("transaction_timestamp"))
    .join(
        spark.table("de_portfolio.gold.dim_account").select("account_key", "account_id"),
        on="account_id",
    )
    .join(
        spark.table("de_portfolio.gold.dim_date").select("date_key", "full_date"),
        on=(F.col("transaction_date") == F.col("full_date")),
    )
    .select(
        "transaction_id",
        "account_key",
        "account_id",
        "date_key",
        "transaction_date",
        "transaction_type",
        "transaction_status",
        "currency",
        "amount",
    )
)

save_to_gold(fact_transactions, "de_portfolio.gold.fact_transactions")

# COMMAND ----------

# DBTITLE 1,fact_positions intro
# MAGIC %md
# MAGIC ### fact_positions
# MAGIC
# MAGIC One row per account, security and as-of date. Silver positions are aggregated (sums of `quantity` and `market_value`) to enforce that grain.

# COMMAND ----------

# DBTITLE 1,Build fact_positions
# Position fact — one row per account, security and as-of date
fact_positions = (
    spark.table("de_portfolio.silver.positions")
    .groupBy("account_id", "security_id", "as_of_date")
    .agg(
        F.sum("quantity").alias("quantity"),
        F.sum("market_value").alias("market_value"),
    )
    .join(
        spark.table("de_portfolio.gold.dim_account").select("account_key", "account_id"),
        on="account_id",
    )
    .join(
        spark.table("de_portfolio.gold.dim_security").select("security_key", "security_id"),
        on="security_id",
    )
    .join(
        spark.table("de_portfolio.gold.dim_date").select("date_key", "full_date"),
        on=(F.col("as_of_date") == F.col("full_date")),
    )
    .select(
        "account_key",
        "account_id",
        "security_key",
        "security_id",
        "date_key",
        "as_of_date",
        "quantity",
        "market_value",
    )
)

save_to_gold(fact_positions, "de_portfolio.gold.fact_positions")

# COMMAND ----------

# DBTITLE 1,fact_cashflows intro
# MAGIC %md
# MAGIC ### fact_cashflows
# MAGIC
# MAGIC One row per cashflow event from `silver.cashflows`, keyed to `dim_account`, `dim_security` and `dim_date`.

# COMMAND ----------

# DBTITLE 1,Build fact_cashflows
# Cashflow fact — one row per cashflow event
fact_cashflows = (
    spark.table("de_portfolio.silver.cashflows")
    .join(
        spark.table("de_portfolio.gold.dim_account").select("account_key", "account_id"),
        on="account_id",
    )
    .join(
        spark.table("de_portfolio.gold.dim_security").select("security_key", "security_id"),
        on="security_id",
    )
    .join(
        spark.table("de_portfolio.gold.dim_date").select("date_key", "full_date"),
        on=(F.col("cashflow_date") == F.col("full_date")),
    )
    .select(
        "cashflow_id",
        "account_key",
        "account_id",
        "security_key",
        "security_id",
        "date_key",
        "cashflow_date",
        "cashflow_type",
        "currency",
        "amount",
    )
)

save_to_gold(fact_cashflows, "de_portfolio.gold.fact_cashflows")

# COMMAND ----------

# DBTITLE 1,5. Validation
# MAGIC %md
# MAGIC ## 5. Validation
# MAGIC
# MAGIC Three checks prove the Gold star schema is complete and consistent with Silver:
# MAGIC
# MAGIC 1. **Row counts** — every Gold table matches its Silver source grain
# MAGIC 2. **Referential integrity** — no fact row references a missing dimension key
# MAGIC 3. **Amount reconciliation** — Gold totals equal Silver totals exactly

# COMMAND ----------

# DBTITLE 1,Validation 1 — Row counts
# Check 1 — Gold row counts against the Silver source grain
display(spark.sql("""
    WITH counts AS (
        SELECT 'dim_customer'       AS gold_table,
               (SELECT COUNT(*) FROM de_portfolio.gold.dim_customer)      AS gold_rows,
               (SELECT COUNT(*) FROM de_portfolio.silver.customer)        AS silver_rows
        UNION ALL
        SELECT 'dim_account',
               (SELECT COUNT(*) FROM de_portfolio.gold.dim_account),
               (SELECT COUNT(*) FROM de_portfolio.silver.account)
        UNION ALL
        SELECT 'dim_security',
               (SELECT COUNT(*) FROM de_portfolio.gold.dim_security),
               (SELECT COUNT(*) FROM de_portfolio.silver.securities)
        UNION ALL
        SELECT 'fact_transactions',
               (SELECT COUNT(*) FROM de_portfolio.gold.fact_transactions),
               (SELECT COUNT(*) FROM de_portfolio.silver.transactions)
        UNION ALL
        SELECT 'fact_positions',
               (SELECT COUNT(*) FROM de_portfolio.gold.fact_positions),
               (SELECT COUNT(DISTINCT account_id, security_id, as_of_date) FROM de_portfolio.silver.positions)
        UNION ALL
        SELECT 'fact_cashflows',
               (SELECT COUNT(*) FROM de_portfolio.gold.fact_cashflows),
               (SELECT COUNT(*) FROM de_portfolio.silver.cashflows)
    )
    SELECT gold_table, gold_rows, silver_rows,
           CASE WHEN gold_rows = silver_rows THEN 'MATCH' ELSE 'MISMATCH' END AS status
    FROM counts
    ORDER BY gold_table
"""))

# COMMAND ----------

# DBTITLE 1,Validation 2 — Referential integrity
# Check 2 — Referential integrity: no fact row may reference a missing dimension key
referential_integrity = spark.sql("""
    SELECT 'fact_transactions -> dim_account' AS relationship, COUNT(*) AS orphan_rows
    FROM de_portfolio.gold.fact_transactions f
    LEFT JOIN de_portfolio.gold.dim_account d ON f.account_key = d.account_key
    WHERE d.account_key IS NULL
    UNION ALL
    SELECT 'fact_transactions -> dim_date', COUNT(*)
    FROM de_portfolio.gold.fact_transactions f
    LEFT JOIN de_portfolio.gold.dim_date d ON f.date_key = d.date_key
    WHERE d.date_key IS NULL
    UNION ALL
    SELECT 'fact_positions -> dim_account', COUNT(*)
    FROM de_portfolio.gold.fact_positions f
    LEFT JOIN de_portfolio.gold.dim_account d ON f.account_key = d.account_key
    WHERE d.account_key IS NULL
    UNION ALL
    SELECT 'fact_positions -> dim_security', COUNT(*)
    FROM de_portfolio.gold.fact_positions f
    LEFT JOIN de_portfolio.gold.dim_security d ON f.security_key = d.security_key
    WHERE d.security_key IS NULL
    UNION ALL
    SELECT 'fact_positions -> dim_date', COUNT(*)
    FROM de_portfolio.gold.fact_positions f
    LEFT JOIN de_portfolio.gold.dim_date d ON f.date_key = d.date_key
    WHERE d.date_key IS NULL
    UNION ALL
    SELECT 'fact_cashflows -> dim_account', COUNT(*)
    FROM de_portfolio.gold.fact_cashflows f
    LEFT JOIN de_portfolio.gold.dim_account d ON f.account_key = d.account_key
    WHERE d.account_key IS NULL
    UNION ALL
    SELECT 'fact_cashflows -> dim_security', COUNT(*)
    FROM de_portfolio.gold.fact_cashflows f
    LEFT JOIN de_portfolio.gold.dim_security d ON f.security_key = d.security_key
    WHERE d.security_key IS NULL
    UNION ALL
    SELECT 'fact_cashflows -> dim_date', COUNT(*)
    FROM de_portfolio.gold.fact_cashflows f
    LEFT JOIN de_portfolio.gold.dim_date d ON f.date_key = d.date_key
    WHERE d.date_key IS NULL
""")
display(referential_integrity)

total_orphans = referential_integrity.agg(F.sum("orphan_rows")).collect()[0][0]
print(f"Total orphan foreign keys: {total_orphans} (expected 0)")

# COMMAND ----------

# DBTITLE 1,Validation 3 — Reconciliation
# Check 3 — Amount reconciliation: Gold totals must equal Silver totals exactly
display(spark.sql("""
    WITH totals AS (
        SELECT 'transactions' AS metric,
               (SELECT SUM(amount) FROM de_portfolio.silver.transactions)    AS silver_total,
               (SELECT SUM(amount) FROM de_portfolio.gold.fact_transactions) AS gold_total
        UNION ALL
        SELECT 'positions',
               (SELECT SUM(market_value) FROM de_portfolio.silver.positions),
               (SELECT SUM(market_value) FROM de_portfolio.gold.fact_positions)
        UNION ALL
        SELECT 'cashflows',
               (SELECT SUM(amount) FROM de_portfolio.silver.cashflows),
               (SELECT SUM(amount) FROM de_portfolio.gold.fact_cashflows)
    )
    SELECT metric, silver_total, gold_total,
           CASE WHEN silver_total = gold_total THEN 'PASS' ELSE 'FAIL' END AS status
    FROM totals
    ORDER BY metric
"""))

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC * The star schema is ready for analytics — facts join dimensions on the `*_key` surrogate keys
# MAGIC * Rebuild the Gold dashboard on the star schema for richer slicing by date, account and security
# MAGIC * Possible next iteration: incremental loading with `MERGE` instead of full overwrites
