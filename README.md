# enterprise-databricks-lakehouse
End-to-end enterprise data engineering platform using Azure Databricks, PySpark, Delta Lake, Unity Catalog and Medallion Architecture.
Enterprise Databricks Lakehouse

End-to-End Financial Data Engineering Platform Using PySpark, Delta Lake, Unity Catalog and Medallion Architecture

Project Overview

This project demonstrates an enterprise-style Lakehouse platform built using Databricks, PySpark, Delta Lake and Unity Catalog.

It implements an end-to-end financial data engineering pipeline that ingests multiple source formats, applies data cleansing and business rules, creates analytical data models, and prepares business-ready datasets.

The solution follows the Medallion Architecture:

Bronze → Silver → Gold

The project uses six synthetic financial datasets containing 21,000 initial records.

Architecture

flowchart TD
    A[Financial Source Data]
    A --> B[CSV / JSON / Excel]
    B --> C[Databricks Ingestion]
    C --> D[BRONZE LAYER]
    D --> D1[Raw Delta Tables]
    D1 --> D2[Ingestion Metadata]
    D2 --> E[SILVER LAYER]
    E --> E1[Data Cleansing]
    E --> E2[Standardization]
    E --> E3[Business Rules]
    E --> E4[Referential Integrity]
    E --> F[GOLD LAYER]
    F --> G[Aggregate Tables]
    F --> H[Dimensional Star Schema]
    G --> I[Analytics and Reporting]
    H --> I
    J[Unity Catalog] -. Governance .-> D
    J -. Governance .-> E
    J -. Governance .-> F
    K[Databricks Workflows] -. Orchestration .-> C
    K -. Orchestration .-> E
    K -. Orchestration .-> F

Technology Stack

Category	Technology
Cloud Data Platform	Databricks Free Edition
Programming	Python
Distributed Processing	PySpark
Query Language	Spark SQL
Storage Format	Delta Lake
Data Governance	Unity Catalog
Architecture	Medallion Architecture
Data Modelling	Kimball Star Schema
Workflow Orchestration	Databricks Workflows
CI Integration	GitHub Actions
Excel Processing	pandas, openpyxl
Version Control	Git, GitHub

Source Datasets

The platform processes six synthetic financial datasets.

Dataset	Format	Initial Records
Customer	CSV	1,000
Account	CSV	1,500
Transactions	JSON	10,000
Securities	Excel	500
Positions	CSV	5,000
Cashflows	CSV	3,000
Total		21,000

Sample datasets include deliberately introduced data-quality issues to demonstrate cleansing and business rule enforcement.

Project Implementation

1. Bronze Layer – Data Ingestion

* Ingests CSV, JSON and Excel datasets.
* Stores raw source data as Delta tables.
* Captures source system, filename, ingestion timestamp and batch ID.
* Uses reusable ingestion logic.

2. Silver Layer – Data Cleansing

* Applies data type conversions and standardization.
* Implements mandatory-field checks.
* Validates email formats and allowed business values.
* Checks referential integrity.
* Filters records that fail implemented cleansing rules.

3. Gold Layer – Business Transformations

Creates four business-ready aggregate tables:

Gold Table	Business Purpose
customer_summary	Customer-level account balance summary
account_monthly_transactions	Monthly transaction activity
security_exposure	Security-level investment exposure
monthly_cashflows	Monthly cashflow reporting

4. Dimensional Modelling

Implements a Kimball-style star schema.

Dimension Tables

* dim_customer
* dim_account
* dim_security
* dim_date

Fact Tables

* fact_transactions
* fact_positions
* fact_cashflows

5. Data Quality Framework

Implements a reusable data-quality framework covering:

* Business key checks.
* Mandatory-field checks.
* Referential integrity.
* Fact table grain checks.
* Record count reconciliation.
* Financial reconciliation.

Selected data-quality results are persisted in:

de_portfolio.gold.data_quality_results

6. Incremental Processing

Demonstrates customer-level incremental processing using:

* Batch identification.
* Batch control tracking.
* Deduplication.
* Delta Lake MERGE.
* Processing status management.

Incremental processing is currently implemented as a customer-level pilot.

7. Error Handling and Recovery

Demonstrates:

* Batch status tracking.
* Processing attempt tracking.
* Error metadata.
* Stale batch identification.
* Retry eligibility identification.

The current implementation demonstrates recovery preparation rather than fully automated retries.

8. Delta Lake Optimization

Demonstrates:

* OPTIMIZE operations.
* ZORDER on selected Gold fact tables.
* Delta table history inspection.

9. Workflow Orchestration

The Databricks Workflow enterprise_lakehouse_pipeline orchestrates the main processing sequence:

1. Environment setup
2. Bronze ingestion
3. Silver cleansing
4. Gold aggregations
5. Gold star schema
6. Data quality framework

Notebook Execution Sequence

Notebook	Description
00_environment_setup	Catalog, schemas and volume setup
01_generate_sample_data	Generate synthetic financial datasets
02_bronze_ingestion	Ingest source data into Bronze
03_silver_transformations	Cleanse and standardize Silver data
04_gold_aggregations	Build Gold aggregate tables
05_gold_star_schema	Create dimensional model
06_data_quality_framework	Implement data-quality framework
07_incremental_processing	Demonstrate incremental processing
08_error_handling_and_recovery	Batch recovery framework
09_delta_optimization	Optimize Gold Delta tables

Execution note: Run Notebook 01 separately to generate the sample datasets before executing the main pipeline workflow.

Documentation

Detailed project documentation:

* Architecture Documentation
* Business Requirements
* Source-to-Target Mapping

Project Results

Bronze-to-Silver Processing

Dataset	Bronze	Silver
Customer	1,000	998
Account	1,500	1,491
Transactions	10,000	9,941
Securities	500	497
Positions	5,000	4,928
Cashflows	3,000	2,963
Total	21,000	20,818

Gold Star Schema

Table	Records
dim_customer	998
dim_account	1,491
dim_security	497
dim_date	719
fact_transactions	9,941
fact_positions	4,928
fact_cashflows	2,963

Repository Structure

enterprise-databricks-lakehouse/
│
├── README.md
├── .gitignore
│
├── notebooks/
│   ├── 00_environment_setup.py
│   ├── 01_generate_sample_data.py
│   ├── 02_bronze_ingestion.py
│   ├── 03_silver_transformations.py
│   ├── 04_gold_aggregations.py
│   ├── 05_gold_star_schema.py
│   ├── 06_data_quality_framework.py
│   ├── 07_incremental_processing.py
│   ├── 08_error_handling_and_recovery.py
│   └── 09_delta_optimization.py
│
├── docs/
│   ├── architecture.md
│   ├── business_requirements.md
│   └── source_to_target_mapping.md
│
└── .github/
    └── workflows/

Setup and Execution

Prerequisites

* Databricks Free Edition workspace.
* GitHub account.
* Basic knowledge of Python, PySpark and Spark SQL.

Execution Steps

1. Clone the repository.
2. Import the notebooks into your Databricks workspace.
3. Execute 00_environment_setup.
4. Execute 01_generate_sample_data.
5. Execute 02_bronze_ingestion.
6. Execute the remaining notebooks in sequence.
7. Configure the Databricks Workflow for the main pipeline.

The project uses the Unity Catalog catalog:

de_portfolio

Schemas:

* bronze
* silver
* gold

Current Limitations

* Uses synthetic financial data.
* Bronze ingestion uses full-load overwrite processing.
* Incremental processing is demonstrated only for customer records.
* Rejected records are not persisted in a dedicated quarantine table.
* Automated retry execution is not fully implemented.
* Multi-currency customer balances are aggregated without FX conversion.
* GitHub Actions currently performs documentation-presence checks rather than notebook testing or deployment.

Future Enhancements

* Implement Auto Loader for scalable incremental ingestion.
* Extend incremental processing to all datasets.
* Introduce persistent quarantine tables.
* Implement automated retry execution.
* Add notebook-level automated testing.
* Enhance CI/CD with deployment automation.
* Introduce FX conversion for multi-currency reporting.

Project Information

Project: Enterprise Databricks Lakehouse
Architecture: Medallion Architecture
Platform: Databricks Free Edition
Language: Python / PySpark
Storage: Delta Lake
Governance: Unity Catalog
Author: Tajamul Hussain

⸻

This is a personal portfolio project developed using synthetic data for demonstrating data engineering architecture and implementation concepts.
