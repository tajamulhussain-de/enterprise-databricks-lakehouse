# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Delta Optimization — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 09 · Medallion Architecture · Delta Optimization**
# MAGIC
# MAGIC Maintains the Gold tables with Delta Lake's built-in performance features. Two concepts:
# MAGIC
# MAGIC * OPTIMIZE: Combines small Delta files to improve query performance.
# MAGIC * Z-ORDER: Organizes data to improve filtering on frequently queried columns.

# COMMAND ----------

# DBTITLE 1,Optimize Gold Tables
# MAGIC %md
# MAGIC ## 1. Optimize Gold Tables

# COMMAND ----------

# DBTITLE 1,Optimize Gold Tables
GOLD_TABLES = [
    "customer_summary",
    "account_monthly_transactions",
    "security_exposure",
    "monthly_cashflows",
    "fact_transactions",
    "fact_positions",
    "fact_cashflows"
]

for table in GOLD_TABLES:

    table_name = f"de_portfolio.gold.{table}"

    print(f"Optimizing {table_name}")

    spark.sql(f"OPTIMIZE {table_name}")

print("Gold table optimization completed.")

# COMMAND ----------

# DBTITLE 1,Z-ORDER Fact Tables
# MAGIC %md
# MAGIC ## 2. Z-ORDER Fact Tables

# COMMAND ----------

# DBTITLE 1,Z-ORDER Fact Tables
spark.sql("""
    OPTIMIZE de_portfolio.gold.fact_transactions
    ZORDER BY (account_id)
""")

spark.sql("""
    OPTIMIZE de_portfolio.gold.fact_positions
    ZORDER BY (account_id, security_id)
""")

spark.sql("""
    OPTIMIZE de_portfolio.gold.fact_cashflows
    ZORDER BY (account_id, security_id)
""")

print("Z-ORDER optimization completed.")

# COMMAND ----------

# DBTITLE 1,Understand Delta Table History
# MAGIC %md
# MAGIC ## 3. Understand Delta Table History

# COMMAND ----------

# DBTITLE 1,Understand Delta Table History
display(
    spark.sql("""
        DESCRIBE HISTORY de_portfolio.gold.fact_transactions
    """)
)

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC The notebook series is complete: synthetic data generation, Bronze ingestion, Silver cleansing, Gold aggregates and star schema, data quality, incremental processing, error handling, and Delta optimization. Explore the **Lakehouse Gold Overview** dashboard built on the Gold tables, and consider adding `VACUUM` retention policies or scheduling the pipeline as a Lakeflow Job as next enhancements.
