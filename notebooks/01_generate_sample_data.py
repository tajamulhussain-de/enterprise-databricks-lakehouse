# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Sample Data Generation — Enterprise Databricks Lakehouse
# MAGIC
# MAGIC **Notebook 01 · Medallion Architecture · Source Data**
# MAGIC
# MAGIC Generates six synthetic financial-services datasets — customers, accounts, transactions, securities, positions, and cashflows — into the `raw_data` volume. Random seeds keep every run reproducible, and a few records are deliberately corrupted in each dataset so the Bronze and Silver layers have realistic data-quality issues to detect and cleanse.
# MAGIC
# MAGIC Formats: CSV (customer, account, positions, cashflows), JSON (transactions), Excel (securities).

# COMMAND ----------

# DBTITLE 1,Setup & Configuration
# MAGIC %md
# MAGIC ## 1. Setup & Configuration
# MAGIC
# MAGIC All six datasets are written to the `raw_data` volume created in Notebook 00. Random seeds make every run reproducible.

# COMMAND ----------

# DBTITLE 1,Define the storage locations
# ============================================
# Project: Enterprise Databricks Lakehouse
# Notebook: 01_generate_sample_data
# Purpose: Generate synthetic financial data
# ============================================

from pyspark.sql import functions as F

BASE_PATH = "/Volumes/de_portfolio/bronze/raw_data"

CUSTOMER_PATH = f"{BASE_PATH}/customer"
ACCOUNT_PATH = f"{BASE_PATH}/account"
TRANSACTION_PATH = f"{BASE_PATH}/transactions"
SECURITY_PATH = f"{BASE_PATH}/securities"
POSITION_PATH = f"{BASE_PATH}/positions"
CASHFLOW_PATH = f"{BASE_PATH}/cashflows"

print("Base storage location:", BASE_PATH)

# COMMAND ----------

# DBTITLE 1,Validate Volume access
dbutils.fs.ls(BASE_PATH)

# COMMAND ----------

# DBTITLE 1,Generate Dimensions — Customer & Account
# MAGIC %md
# MAGIC ## 2. Generate Dimensions — Customer & Account
# MAGIC We will generate these two datasets first because they have a parent-child relationship.
# MAGIC
# MAGIC * Customer → Parent
# MAGIC * Account → Child
# MAGIC
# MAGIC One customer can have multiple accounts.
# MAGIC
# MAGIC This will help us implement referential integrity checks later.

# COMMAND ----------

# DBTITLE 1,Generate Customer Dataset
# ============================================
# CUSTOMER DATA GENERATION
# ============================================

import random
from datetime import date, timedelta

random.seed(42)

customer_records = []

for i in range(1, 1001):

    customer_records.append({
        "customer_id": f"C{i:05d}",
        "customer_name": f"Customer_{i}",
        "email": f"customer{i}@example.com",
        "country": random.choice([
            "Canada",
            "USA",
            "UK",
            "India"
        ]),
        "created_date": (
            date(2020, 1, 1) +
            timedelta(days=random.randint(0, 2000))
        ).strftime("%Y-%m-%d")
    })

customer_df = spark.createDataFrame(customer_records)

print("Customer records:", customer_df.count())

display(customer_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Introduce Customer Data-Quality Issues
# MAGIC %md
# MAGIC ### Introduce Customer Data-Quality Issues
# MAGIC
# MAGIC Two records are broken on purpose:
# MAGIC
# MAGIC * C00010 — invalid email.
# MAGIC * C00020 — missing country.

# COMMAND ----------

# DBTITLE 1,Introduce Customer Data Quality Issues
from pyspark.sql import functions as F

customer_df = (
    customer_df
    .withColumn(
        "email",
        F.when(
            F.col("customer_id") == "C00010",
            F.lit("INVALID_EMAIL")
        ).otherwise(F.col("email"))
    )
    .withColumn(
        "country",
        F.when(
            F.col("customer_id") == "C00020",
            F.lit(None)
        ).otherwise(F.col("country"))
    )
)

display(
    customer_df.filter(
        (F.col("email") == "INVALID_EMAIL") |
        (F.col("country").isNull())
    )
)

# COMMAND ----------

# DBTITLE 1,Save Customer Dataset
customer_output = f"{CUSTOMER_PATH}/customer.csv"

(
    customer_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(customer_output)
)

print("Customer dataset saved successfully!")

# COMMAND ----------

# DBTITLE 1,Account
# MAGIC %md
# MAGIC ### Account
# MAGIC
# MAGIC 1,500 account records — savings, current, and investment — each referencing one of the 1,000 generated customers, with a status and a balance in CAD, USD, or GBP.

# COMMAND ----------

# DBTITLE 1,Generate Account Dataset
# ============================================
# ACCOUNT DATA GENERATION
# ============================================

account_records = []

account_types = [
    "SAVINGS",
    "CURRENT",
    "INVESTMENT"
]

account_statuses = [
    "ACTIVE",
    "INACTIVE",
    "CLOSED"
]

currencies = [
    "CAD",
    "USD",
    "GBP"
]

for i in range(1, 1501):

    customer_number = random.randint(1, 1000)

    account_records.append({

        "account_id": f"A{i:05d}",

        "customer_id": f"C{customer_number:05d}",

        "account_type": random.choice(account_types),

        "account_status": random.choice(account_statuses),

        "balance": str(round(random.uniform(100, 100000), 2)),

        "currency": random.choice(currencies)
    })

account_df = spark.createDataFrame(account_records)

print("Account records:", account_df.count())

display(account_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Introduce Account Data-Quality Issues
# MAGIC %md
# MAGIC ### Introduce Account Data-Quality Issues
# MAGIC
# MAGIC We have introduced:
# MAGIC
# MAGIC * One missing customer reference.
# MAGIC * One invalid account balance.

# COMMAND ----------

# DBTITLE 1,Introduce Account Data Quality Issues
account_df = (
    account_df
    .withColumn(
        "customer_id",
        F.when(
            F.col("account_id") == "A00010",
            F.lit(None)
        ).otherwise(F.col("customer_id"))
    )
    .withColumn(
        "balance",
        F.when(
            F.col("account_id") == "A00020",
            F.lit("INVALID_AMOUNT")
        ).otherwise(F.col("balance"))
    )
)

display(
    account_df.filter(
        F.col("customer_id").isNull() |
        (F.col("balance") == "INVALID_AMOUNT")
    )
)

# COMMAND ----------

# DBTITLE 1,Save Account Dataset
account_output = f"{ACCOUNT_PATH}/account.csv"

(
    account_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(account_output)
)

print("Account dataset saved successfully!")

# COMMAND ----------

# DBTITLE 1,Validate Dimensions
# MAGIC %md
# MAGIC ### Validate Dimensions

# COMMAND ----------

# DBTITLE 1,Validate both Datasets
print("Customer count:", customer_df.count())

print("Account count:", account_df.count())

print("Customer null countries:",
      customer_df.filter(F.col("country").isNull()).count())

print("Invalid customer emails:",
      customer_df.filter(
          F.col("email") == "INVALID_EMAIL"
      ).count())

print("Missing account customer IDs:",
      account_df.filter(
          F.col("customer_id").isNull()
      ).count())

print("Invalid account balances:",
      account_df.filter(
          F.col("balance") == "INVALID_AMOUNT"
      ).count())

# COMMAND ----------

# DBTITLE 1,Generate Transactions
# MAGIC %md
# MAGIC ## 3. Generate Transactions
# MAGIC
# MAGIC 10,000 transaction records across the 1,500 accounts, written as JSON to exercise a semi-structured source format. Three records are then broken on purpose — an invalid amount (T000010), an unknown currency (T000020), and a missing account reference (T000030) — and displayed for verification.

# COMMAND ----------

# DBTITLE 1,Generate transaction records
# ============================================
# TRANSACTIONS DATA GENERATION
# ============================================

import random
from datetime import datetime, timedelta

random.seed(100)

transaction_records = []

transaction_types = [
    "DEPOSIT",
    "WITHDRAWAL",
    "TRANSFER",
    "PURCHASE",
    "SELL"
]

transaction_statuses = [
    "SUCCESS",
    "FAILED",
    "PENDING"
]

currencies = ["CAD", "USD", "GBP"]

for i in range(1, 10001):

    account_number = random.randint(1, 1500)

    transaction_date = datetime(2025, 1, 1) + timedelta(
        days=random.randint(0, 350),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59)
    )

    transaction_records.append({
        "transaction_id": f"T{i:06d}",
        "account_id": f"A{account_number:05d}",
        "transaction_type": random.choice(transaction_types),
        "amount": str(round(random.uniform(10, 50000), 2)),
        "currency": random.choice(currencies),
        "transaction_timestamp": transaction_date.strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "transaction_status": random.choice(transaction_statuses)
    })

transactions_df = spark.createDataFrame(transaction_records)

print("Transaction records:", transactions_df.count())

display(transactions_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Introduce data-quality issues
from pyspark.sql import functions as F

transactions_df = (
    transactions_df
    .withColumn(
        "amount",
        F.when(
            F.col("transaction_id") == "T000010",
            F.lit("INVALID_AMOUNT")
        ).otherwise(F.col("amount"))
    )
    .withColumn(
        "currency",
        F.when(
            F.col("transaction_id") == "T000020",
            F.lit("XYZ")
        ).otherwise(F.col("currency"))
    )
    .withColumn(
        "account_id",
        F.when(
            F.col("transaction_id") == "T000030",
            F.lit("A99999")
        ).otherwise(F.col("account_id"))
    )
)

display(
    transactions_df.filter(
        (F.col("amount") == "INVALID_AMOUNT") |
        (F.col("currency") == "XYZ") |
        (F.col("account_id") == "A99999")
    )
)

# COMMAND ----------

# DBTITLE 1,Save transactions as JSON
transaction_output = f"{TRANSACTION_PATH}/transactions.json"

(
    transactions_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .json(transaction_output)
)

print("Transactions dataset saved successfully!")

# COMMAND ----------

# DBTITLE 1,Generate Securities (Excel)
# MAGIC %md
# MAGIC ## 4. Generate Securities (Excel)
# MAGIC
# MAGIC For securities, we will generate an Excel file.
# MAGIC
# MAGIC Important: Spark does not natively write Excel files using its standard DataFrame writer. We will use Python’s pandas and openpyxl for this small synthetic dataset.

# COMMAND ----------

# DBTITLE 1,Install openpyxl
# MAGIC %pip install openpyxl

# COMMAND ----------

# DBTITLE 1,Validate Library Versions
import openpyxl
import pandas as pd

print("Openpyxl:", openpyxl.__version__)
print("Pandas:", pd.__version__)

# COMMAND ----------

# DBTITLE 1,Generate Securities Dataset
# ============================================
# SECURITIES DATA GENERATION
# ============================================

import pandas as pd
import random
from datetime import date, timedelta

random.seed(200)

security_records = []

security_types = [
    "EQUITY",
    "BOND",
    "ETF",
    "MUTUAL_FUND"
]

currencies = ["CAD", "USD", "GBP"]

for i in range(1, 501):

    maturity_date = (
        date(2027, 1, 1) +
        timedelta(days=random.randint(0, 3650))
    )

    security_records.append({
        "security_id": f"S{i:05d}",
        "security_name": f"Security_{i}",
        "security_type": random.choice(security_types),
        "isin": f"CA000000{i:05d}",
        "currency": random.choice(currencies),
        "maturity_date": maturity_date.strftime("%Y-%m-%d")
    })

securities_pdf = pd.DataFrame(security_records)

print("Security records:", len(securities_pdf))

display(securities_pdf.head(10))

# COMMAND ----------

# DBTITLE 1,Introduce Securities Data-Quality Issues
# MAGIC %md
# MAGIC ### Introduce Securities Data-Quality Issues
# MAGIC
# MAGIC We have introduced:
# MAGIC
# MAGIC * Invalid security type.
# MAGIC * Invalid maturity date.
# MAGIC * Invalid currency.

# COMMAND ----------

# DBTITLE 1,Introduce data-quality issues
securities_pdf.loc[
    securities_pdf["security_id"] == "S00010",
    "security_type"
] = "INVALID_TYPE"

securities_pdf.loc[
    securities_pdf["security_id"] == "S00020",
    "maturity_date"
] = "INVALID_DATE"

securities_pdf.loc[
    securities_pdf["security_id"] == "S00030",
    "currency"
] = "XYZ"

# COMMAND ----------

# DBTITLE 1,Save Excel file
# ============================================
# SAVE EXCEL FILE TO UNITY CATALOG VOLUME
# ============================================

import os

security_output = f"{SECURITY_PATH}/securities.xlsx"

local_security_file = "/tmp/securities.xlsx"

# Generate Excel file locally
securities_pdf.to_excel(
    local_security_file,
    index=False,
    engine="openpyxl"
)

# Copy using Python filesystem operations
with open(local_security_file, "rb") as source_file:

    with open(security_output, "wb") as target_file:

        target_file.write(source_file.read())

print("Securities Excel file saved successfully!")
print("File location:", security_output)
print("File size:", os.path.getsize(local_security_file))

# COMMAND ----------

# DBTITLE 1,Validate the Excel file
import pandas as pd

security_check = pd.read_excel(
    security_output,
    engine="openpyxl"
)

print("Total records:", len(security_check))

display(security_check.head(10))

# COMMAND ----------

# DBTITLE 1,Generate Positions
# MAGIC %md
# MAGIC ## 5. Generate Positions
# MAGIC
# MAGIC 5,000 position records linking accounts to securities — quantity, market value, and an as-of date in December 2026.

# COMMAND ----------

# DBTITLE 1,Generate Positions Dataset
# ============================================
# POSITIONS DATA GENERATION
# ============================================

import random
from datetime import date, timedelta

random.seed(300)

position_records = []

for i in range(1, 5001):

    account_number = random.randint(1, 1500)
    security_number = random.randint(1, 500)

    as_of_date = (
        date(2026, 12, 1) +
        timedelta(days=random.randint(0, 19))
    )

    position_records.append({

        "position_id": f"P{i:06d}",

        "account_id": f"A{account_number:05d}",

        "security_id": f"S{security_number:05d}",

        "quantity": str(round(random.uniform(1, 10000), 4)),

        "market_value": str(round(random.uniform(1000, 500000), 2)),

        "as_of_date": as_of_date.strftime("%Y-%m-%d")
    })

positions_df = spark.createDataFrame(position_records)

print("Position records:", positions_df.count())

display(positions_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Introduce Positions Data-Quality Issues
# MAGIC %md
# MAGIC ### Introduce Positions Data-Quality Issues
# MAGIC
# MAGIC We will introduce:
# MAGIC
# MAGIC * Invalid quantity.
# MAGIC * Invalid market value.
# MAGIC * Missing security reference.

# COMMAND ----------

# DBTITLE 1,Introduce data quality issues
from pyspark.sql import functions as F

positions_df = (
    positions_df

    .withColumn(
        "quantity",
        F.when(
            F.col("position_id") == "P000010",
            F.lit("INVALID_QUANTITY")
        ).otherwise(F.col("quantity"))
    )

    .withColumn(
        "market_value",
        F.when(
            F.col("position_id") == "P000020",
            F.lit("INVALID_AMOUNT")
        ).otherwise(F.col("market_value"))
    )

    .withColumn(
        "security_id",
        F.when(
            F.col("position_id") == "P000030",
            F.lit("S99999")
        ).otherwise(F.col("security_id"))
    )
)

display(
    positions_df.filter(
        (F.col("quantity") == "INVALID_QUANTITY") |
        (F.col("market_value") == "INVALID_AMOUNT") |
        (F.col("security_id") == "S99999")
    )
)

# COMMAND ----------

# DBTITLE 1,Save the positions CSV
position_output = f"{POSITION_PATH}/positions.csv"

(
    positions_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(position_output)
)

print("Positions dataset saved successfully!")

# COMMAND ----------

# DBTITLE 1,Generate Cashflows
# MAGIC %md
# MAGIC ## 6. Generate Cashflows
# MAGIC
# MAGIC Cashflows represent financial movements associated with investment accounts and securities.
# MAGIC
# MAGIC Examples include:
# MAGIC
# MAGIC * Dividends.
# MAGIC * Interest payments.
# MAGIC * Coupon payments.
# MAGIC * Redemptions.
# MAGIC * Distributions.

# COMMAND ----------

# DBTITLE 1,Generate Cashflows Dataset
# ============================================
# CASHFLOWS DATA GENERATION
# ============================================

import random
from datetime import date, timedelta

random.seed(400)

cashflow_records = []

cashflow_types = [
    "DIVIDEND",
    "INTEREST",
    "COUPON",
    "REDEMPTION",
    "DISTRIBUTION"
]

currencies = ["CAD", "USD", "GBP"]

for i in range(1, 3001):

    account_number = random.randint(1, 1500)
    security_number = random.randint(1, 500)

    cashflow_date = (
        date(2026, 1, 1) +
        timedelta(days=random.randint(0, 353))
    )

    cashflow_records.append({

        "cashflow_id": f"CF{i:06d}",

        "account_id": f"A{account_number:05d}",

        "security_id": f"S{security_number:05d}",

        "cashflow_type": random.choice(cashflow_types),

        "amount": str(round(random.uniform(10, 100000), 2)),

        "currency": random.choice(currencies),

        "cashflow_date": cashflow_date.strftime("%Y-%m-%d")
    })

cashflows_df = spark.createDataFrame(cashflow_records)

print("Cashflow records:", cashflows_df.count())

display(cashflows_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Introduce Cashflows Data-Quality Issues
# MAGIC %md
# MAGIC ### Introduce Cashflows Data-Quality Issues

# COMMAND ----------

# DBTITLE 1,Introduce data quality issues
cashflows_df = (
    cashflows_df

    .withColumn(
        "amount",
        F.when(
            F.col("cashflow_id") == "CF000010",
            F.lit("INVALID_AMOUNT")
        ).otherwise(F.col("amount"))
    )

    .withColumn(
        "currency",
        F.when(
            F.col("cashflow_id") == "CF000020",
            F.lit("XYZ")
        ).otherwise(F.col("currency"))
    )

    .withColumn(
        "account_id",
        F.when(
            F.col("cashflow_id") == "CF000030",
            F.lit("A99999")
        ).otherwise(F.col("account_id"))
    )
)

display(
    cashflows_df.filter(
        (F.col("amount") == "INVALID_AMOUNT") |
        (F.col("currency") == "XYZ") |
        (F.col("account_id") == "A99999")
    )
)

# COMMAND ----------

# DBTITLE 1,Save CSV
cashflow_output = f"{CASHFLOW_PATH}/cashflows.csv"

(
    cashflows_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(cashflow_output)
)

print("Cashflows dataset saved successfully!")

# COMMAND ----------

# DBTITLE 1,Validate All Datasets
# MAGIC %md
# MAGIC ## 7. Summary — Validate All Datasets
# MAGIC
# MAGIC Final record counts for all six datasets, then a listing of every generated file in the Unity Catalog volume.

# COMMAND ----------

# DBTITLE 1,Final Dataset Validation
print("CUSTOMER:", customer_df.count())
print("ACCOUNT:", account_df.count())
print("TRANSACTIONS:", transactions_df.count())
print("SECURITIES:", len(securities_pdf))
print("POSITIONS:", positions_df.count())
print("CASHFLOWS:", cashflows_df.count())

# COMMAND ----------

# DBTITLE 1,Verify Files in the Volume
# MAGIC %md
# MAGIC ### Verify Files in the Volume

# COMMAND ----------

# DBTITLE 1,Verify files in Unity Catalog
for path in [
    CUSTOMER_PATH,
    ACCOUNT_PATH,
    TRANSACTION_PATH,
    SECURITY_PATH,
    POSITION_PATH,
    CASHFLOW_PATH
]:
    print(f"\nChecking: {path}")
    display(dbutils.fs.ls(path))

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC All six source datasets are ready in the volume. Notebook `02_bronze_ingestion` ingests them into the Bronze layer; the deliberately corrupted records stay untouched in Bronze and are cleansed in Silver.
