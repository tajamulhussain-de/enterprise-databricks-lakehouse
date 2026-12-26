Enterprise Databricks Lakehouse – Business Requirements

1. Business Overview

The Enterprise Databricks Lakehouse project demonstrates how financial data from multiple source systems can be consolidated, cleansed, transformed, and made available for analytics and reporting.

The solution follows the Medallion Architecture (Bronze, Silver, and Gold) using Databricks, PySpark, Delta Lake, and Unity Catalog.

The primary objective is to create a scalable and maintainable data platform that supports reliable financial reporting and analytical use cases.

2. Business Objectives

The project aims to:

* Consolidate financial data from multiple source formats.
* Establish a centralized data platform using Delta Lake.
* Improve data quality through standardized cleansing rules.
* Maintain source and ingestion metadata for traceability.
* Create business-ready aggregated datasets.
* Implement dimensional modelling for analytical reporting.
* Demonstrate incremental data processing and batch tracking.
* Introduce data-quality monitoring and reconciliation.
* Demonstrate workflow orchestration and CI integration.

3. Project Scope

3.1 In Scope

* Ingestion of six financial datasets.
* CSV, JSON, and Excel source file processing.
* Bronze, Silver, and Gold data layers.
* Data cleansing and standardization.
* Mandatory-field and business-rule checks.
* Referential integrity checks.
* Delta Lake table management.
* Gold aggregate tables.
* Dimensional star schema.
* Customer-level incremental processing pilot.
* Batch control and recovery framework.
* Data-quality results tracking.
* Databricks Workflow orchestration.
* GitHub Actions documentation checks.

3.2 Out of Scope

* Real-time streaming ingestion.
* Production integration with external financial systems.
* Automated incremental processing across all six datasets.
* Fully automated retry execution.
* Production-grade deployment automation.
* Currency conversion using external FX rates.
* Enterprise identity and access management implementation.
* Production SLA and disaster recovery implementation.

4. Source Systems and Data Requirements

The project uses six synthetic financial datasets.

Dataset	Format	Initial Records	Business Description
Customer	CSV	1,000	Customer information
Account	CSV	1,500	Customer account details
Transactions	JSON	10,000	Financial transaction activity
Securities	Excel	500	Security reference information
Positions	CSV	5,000	Investment positions
Cashflows	CSV	3,000	Financial cashflow activity

Total initial records: 21,000

5. Functional Requirements

BR-01: Data Ingestion

The system shall ingest financial data from CSV, JSON, and Excel source files.

BR-02: Bronze Data Storage

The system shall store ingested source data in Bronze Delta tables.

BR-03: Source Traceability

The system shall capture source system, source filename, ingestion timestamp, and batch ID metadata.

BR-04: Data Standardization

The system shall standardize string fields, trim unnecessary spaces, and convert source fields into appropriate data types.

BR-05: Mandatory Field Validation

The system shall identify records with missing mandatory attributes.

BR-06: Data Format Validation

The system shall apply format checks to relevant fields, including email addresses.

BR-07: Business Rule Validation

The system shall enforce configured business rules for fields such as currency, account status, transaction type, transaction status, and security type.

BR-08: Referential Integrity

The system shall check relationships between customers, accounts, transactions, securities, positions, and cashflows.

BR-09: Silver Data Storage

The system shall store cleansed and standardized records in Silver Delta tables.

BR-10: Gold Aggregations

The system shall create business-ready aggregate tables for customer summaries, monthly account transactions, security exposure, and monthly cashflows.

BR-11: Dimensional Modelling

The system shall implement a dimensional star schema with customer, account, security, and date dimensions.

BR-12: Fact Tables

The system shall create transaction, position, and cashflow fact tables with defined business grains.

BR-13: Data Quality Tracking

The system shall execute data-quality checks and persist selected results in a centralized Gold results table.

BR-14: Data Reconciliation

The system shall support record count and financial amount reconciliation between processing layers.

BR-15: Incremental Processing

The system shall demonstrate batch-based incremental processing for customer records using Delta Lake MERGE.

BR-16: Batch Control

The system shall maintain batch processing status and track processing attempts.

BR-17: Error Handling and Recovery

The system shall identify stale processing batches and determine which failed batches are eligible for retry.

BR-18: Workflow Orchestration

The system shall orchestrate the main environment setup, ingestion, cleansing, Gold transformation, and data-quality notebooks through Databricks Workflows.

BR-19: Delta Lake Optimization

The system shall demonstrate Delta Lake OPTIMIZE and ZORDER operations on selected Gold tables.

BR-20: Documentation

The project shall maintain documentation covering architecture, business requirements, and source-to-target mappings.

BR-21: CI Integration

The project shall use GitHub Actions to check the presence and non-empty content of required documentation files.

BR-22: Data Consistency

The system shall maintain consistent business definitions and transformation logic across the Silver and Gold layers.

6. Data Quality Requirements

The following business rules are implemented in the Silver cleansing process.

Data Domain	Business Rule
Customer	Mandatory customer attributes
Customer	Email format validation
Account	Valid account status
Account	Valid account type
Account	Valid currency
Transactions	Valid transaction status
Transactions	Valid transaction type
Securities	Valid security type
Positions	Valid account and security references
Cashflows	Valid cashflow type
All relevant datasets	Mandatory-field and referential integrity checks

Configured Allowed Values

Currency

* USD
* GBP
* CAD

Account Status

* ACTIVE
* INACTIVE
* CLOSED

Account Type

* CURRENT
* SAVINGS
* INVESTMENT

Transaction Status

* SUCCESS
* PENDING
* FAILED

Transaction Type

* DEPOSIT
* WITHDRAWAL
* TRANSFER
* PURCHASE
* SELL

Security Type

* BOND
* EQUITY
* ETF
* MUTUAL_FUND

Cashflow Type

* COUPON
* DIVIDEND
* INTEREST
* REDEMPTION
* DISTRIBUTION

7. Business Data Model Requirements

The Gold layer supports two reporting approaches.

7.1 Aggregate Reporting

Table	Business Purpose
customer_summary	Summarize customer account balances
account_monthly_transactions	Analyze monthly transaction activity
security_exposure	Analyze investment exposure by security
monthly_cashflows	Analyze monthly cashflow activity

7.2 Dimensional Reporting

Table	Type	Business Purpose
dim_customer	Dimension	Customer analysis
dim_account	Dimension	Account analysis
dim_security	Dimension	Security analysis
dim_date	Dimension	Time-based reporting
fact_transactions	Fact	Transaction analysis
fact_positions	Fact	Position and market value analysis
fact_cashflows	Fact	Cashflow analysis

8. Business Relationships

The following relationships are represented in the data model:

* One customer can have multiple accounts.
* One account can have multiple transactions.
* One account can hold multiple securities.
* One security can be associated with multiple positions.
* One account can have multiple cashflow records.
* Fact records connect to shared dimensions through surrogate keys.

9. Business Assumptions and Constraints

1. All source datasets are synthetic and created for demonstration purposes.
2. Bronze ingestion currently uses full-load overwrite processing.
3. Silver processing removes records that fail the implemented cleansing rules.
4. Rejected records are not currently stored in a dedicated quarantine table.
5. Incremental processing is demonstrated only for customer records.
6. The recovery notebook identifies retry candidates but does not execute a complete automated retry process.
7. Customer summary balances are aggregated across currencies without FX conversion.
8. The project runs on Databricks Free Edition and is intended as a portfolio demonstration rather than a production financial platform.
9. GitHub Actions currently performs documentation checks rather than full application testing or deployment.

10. Expected Business Outcomes

The project demonstrates the ability to:

* Consolidate multiple financial datasets into a centralized Lakehouse.
* Improve data consistency through structured cleansing.
* Maintain data lineage through ingestion metadata.
* Build reusable business-ready Gold datasets.
* Support analytical reporting through dimensional modelling.
* Track data-quality results and processing batches.
* Demonstrate incremental processing and recovery concepts.
* Orchestrate data pipelines using Databricks Workflows.
* Maintain project documentation and basic CI integration.

⸻

Project: Enterprise Databricks Lakehouse
Architecture: Medallion Architecture
Platform: Databricks Free Edition
Technology: Python, PySpark, Spark SQL, Delta Lake, Unity Catalog
