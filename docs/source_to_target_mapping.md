Enterprise Databricks Lakehouse – Source-to-Target Mapping

1. Overview

This document describes the source-to-target mappings implemented in the Enterprise Databricks Lakehouse project.

It covers the movement and transformation of financial data across the Bronze, Silver, and Gold layers.

The mapping includes:

* Source dataset inventory.
* Bronze-to-Silver transformations.
* Silver-to-Gold aggregate transformations.
* Dimensional model mappings.
* Fact table mappings.
* Incremental customer processing.

2. Source Dataset Inventory

Source Dataset	Format	Bronze Table	Silver Table
Customer	CSV	bronze.customer	silver.customer
Account	CSV	bronze.account	silver.account
Transactions	JSON	bronze.transactions	silver.transactions
Securities	Excel	bronze.securities	silver.securities
Positions	CSV	bronze.positions	silver.positions
Cashflows	CSV	bronze.cashflows	silver.cashflows

All Bronze tables include the following ingestion metadata:

Bronze Column	Description
_source_system	Source system identifier
_source_file_name	Original source filename
_ingestion_timestamp	Ingestion timestamp
_batch_id	Ingestion batch identifier

3. Bronze-to-Silver Mapping

The Silver layer applies data cleansing, standardization, and type conversion.

Source	Target	Transformation
bronze.customer	silver.customer	Standardize customer attributes, validate mandatory fields and email format
bronze.account	silver.account	Convert data types, standardize account attributes, validate currency, account status and account type
bronze.transactions	silver.transactions	Convert transaction fields, standardize values, validate transaction type and status
bronze.securities	silver.securities	Standardize security attributes and validate security type
bronze.positions	silver.positions	Convert position fields and validate account and security references
bronze.cashflows	silver.cashflows	Convert cashflow fields and validate cashflow type

3.1 Standardization Rules

* Trim leading and trailing spaces from applicable string fields.
* Convert fields to appropriate data types.
* Apply configured allowed-value checks.
* Validate mandatory attributes.
* Apply email format validation where applicable.
* Check referential integrity between related datasets.

3.2 Allowed Values

Attribute	Allowed Values
Currency	USD, GBP, CAD
Account Status	ACTIVE, INACTIVE, CLOSED
Account Type	CURRENT, SAVINGS, INVESTMENT
Transaction Status	SUCCESS, PENDING, FAILED
Transaction Type	DEPOSIT, WITHDRAWAL, TRANSFER, PURCHASE, SELL
Security Type	BOND, EQUITY, ETF, MUTUAL_FUND
Cashflow Type	COUPON, DIVIDEND, INTEREST, REDEMPTION, DISTRIBUTION

4. Silver-to-Gold Aggregate Mapping

The Gold aggregate tables are derived from the cleansed Silver datasets.

Gold Target	Silver Source	Transformation	Business Purpose
gold.customer_summary	silver.customer, silver.account	Join customers with accounts and aggregate account balances	Customer-level summary
gold.account_monthly_transactions	silver.transactions	Aggregate transaction activity by account and month	Monthly account activity
gold.security_exposure	silver.positions, silver.securities	Join position and security information and aggregate exposure	Security-level exposure
gold.monthly_cashflows	silver.cashflows	Aggregate cashflow amounts by month	Monthly cashflow reporting

5. Gold Dimensional Model Mapping

The dimensional model uses four dimensions and three fact tables.

5.1 Dimension Tables

Target Table	Source Table	Business Key	Description
gold.dim_customer	silver.customer	customer_id	Customer dimension
gold.dim_account	silver.account	account_id	Account dimension
gold.dim_security	silver.securities	security_id	Security dimension
gold.dim_date	Dates derived from fact datasets	date	Calendar dimension

Surrogate keys are generated using ROW_NUMBER() ordered by the corresponding natural keys.

5.2 Fact Tables

Target Table	Source Table	Grain	Description
gold.fact_transactions	silver.transactions	One row per transaction ID	Transaction activity
gold.fact_positions	silver.positions	One row per account, security, and as-of date	Investment positions
gold.fact_cashflows	silver.cashflows	One row per cashflow ID	Cashflow activity

5.3 Fact-to-Dimension Relationships

Fact Table	Dimension	Relationship
fact_transactions	dim_customer	Customer key
fact_transactions	dim_account	Account key
fact_transactions	dim_date	Transaction date key
fact_positions	dim_account	Account key
fact_positions	dim_security	Security key
fact_positions	dim_date	As-of date key
fact_cashflows	dim_account	Account key
fact_cashflows	dim_security	Security key
fact_cashflows	dim_date	Cashflow date key

Fact tables retain natural business keys alongside the generated dimension surrogate keys.

6. Incremental Processing Mapping

Notebook 07_incremental_processing demonstrates incremental processing for customer records.

Source	Target	Processing Logic
bronze.customer	silver.customer	Identify unprocessed batches, cleanse records, deduplicate by customer ID, and MERGE into Silver

Processing Metadata

The control table is:

gold.pipeline_batch_control

It tracks batch processing information, including:

* Batch ID.
* Processing status.
* Attempt count.
* Processing timestamps.
* Error information.

Important: Incremental processing is currently implemented only for the customer dataset. The remaining five datasets use the full-load ingestion and cleansing approach.

7. Record Count Mapping

The following table summarizes the implemented Bronze-to-Silver record counts.

Dataset	Bronze Records	Silver Records
Customer	1,000	998
Account	1,500	1,491
Transactions	10,000	9,941
Securities	500	497
Positions	5,000	4,928
Cashflows	3,000	2,963
Total	21,000	20,818

The differences represent records excluded by the implemented cleansing rules.

8. Mapping Assumptions and Notes

1. Source datasets are synthetic and designed for demonstration.
2. Bronze ingestion uses full-load overwrite processing.
3. Silver transformations apply configured cleansing and business rules.
4. Rejected records are not persisted in a dedicated quarantine table.
5. Gold aggregate tables are derived from Silver datasets.
6. Dimension surrogate keys are generated during Gold processing.
7. Surrogate keys are not guaranteed to remain stable when dimension populations change.
8. Customer summary balances are aggregated across currencies without FX conversion.
9. Incremental processing is limited to customer records.
10. Fact and dimension relationships follow the implemented Gold star schema.

⸻

Project: Enterprise Databricks Lakehouse
Source Architecture: Bronze → Silver → Gold
Data Platform: Databricks Free Edition
Storage Format: Delta Lake
Governance: Unity Catalog
