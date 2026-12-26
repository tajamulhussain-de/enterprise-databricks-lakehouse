Enterprise Databricks Lakehouse

An end-to-end financial data engineering portfolio project built using Databricks, PySpark, Spark SQL, Delta Lake and Unity Catalog.

The project demonstrates the Medallion Architecture (Bronze → Silver → Gold), financial data ingestion, data cleansing, dimensional modelling, data quality, incremental processing, error recovery, Delta optimization and workflow orchestration.

Project Objectives

* Build an end-to-end financial data lakehouse.
* Implement Bronze, Silver and Gold data layers.
* Process multiple source formats including CSV, JSON and Excel.
* Apply data cleansing, standardization and data quality rules.
* Build Gold aggregate tables and a Kimball-style star schema.
* Demonstrate incremental processing using Delta MERGE.
* Implement batch tracking and error recovery patterns.
* Orchestrate the pipeline using Databricks Workflows.
* Integrate GitHub Actions for basic CI checks.

Technology Stack

* Databricks Free Edition
* Python
* PySpark
* Spark SQL
* Delta Lake
* Unity Catalog
* Databricks Workflows
* GitHub
* GitHub Actions

Architecture

Source Files
    |
    v
Bronze Layer
Raw Data Ingestion
    |
    v
Silver Layer
Cleansing and Standardization
    |
    v
Gold Layer
Aggregations and Star Schema
    |
    v
Analytics and Reporting

Unity Catalog: de_portfolio

Schemas:

* bronze
* silver
* gold

Raw Data Volume:
/Volumes/de_portfolio/bronze/raw_data

Source Datasets

The project generates six synthetic financial datasets.

Dataset	Format	Records
Customer	CSV	1,000
Account	CSV	1,500
Transactions	JSON	10,000
Securities	Excel	500
Positions	CSV	5,000
Cashflows	CSV	3,000
Total		21,000

The sample datasets include intentional data-quality issues to demonstrate cleansing and rejection handling.

Project Notebooks

Notebook	Description
00_environment_setup	Creates catalog, schemas and raw-data volume
01_generate_sample_data	Generates six synthetic financial datasets
02_bronze_ingestion	Loads source files into Bronze Delta tables
03_silver_cleansing	Cleanses, standardizes and filters invalid records
04_gold_aggregations	Builds four business-oriented Gold aggregate tables
05_gold_star_schema	Creates dimensions and fact tables
06_data_quality_framework	Implements reusable data-quality checks and monitoring
07_incremental_processing	Demonstrates customer-level incremental processing
08_error_handling_and_recovery	Implements batch failure tracking and recovery framework
09_delta_optimization	Demonstrates OPTIMIZE, Z-ORDER and Delta history

Silver Layer Results

Table	Bronze Records	Silver Records
Customer	1,000	998
Account	1,500	1,491
Transactions	10,000	9,941
Securities	500	497
Positions	5,000	4,928
Cashflows	3,000	2,963

Gold Layer

Aggregate Tables

* customer_summary
* account_monthly_transactions
* security_exposure
* monthly_cashflows

Star Schema

Dimensions

* dim_customer
* dim_account
* dim_security
* dim_date

Fact Tables

* fact_transactions
* fact_positions
* fact_cashflowsb

Data Quality

The framework includes:

* Business-key uniqueness checks
* Mandatory-field validation
* Referential-integrity checks
* Fact-table grain validation
* Bronze-to-Silver record reconciliation
* Silver-to-Gold record reconciliation
* Financial amount reconciliation

Validation results are persisted in:

de_portfolio.gold.data_quality_results

Incremental Processing

Notebook 07 demonstrates incremental processing for the customer dataset using:

* Bronze batch identification
* Batch control table
* Left-anti join
* Customer cleansing and deduplication
* Delta MERGE
* Batch completion tracking

This is a customer-level pilot rather than a complete incremental implementation for all six datasets.

Error Handling and Recovery

Notebook 08 demonstrates:

* Batch execution tracking
* Attempt-count management
* Error-message and error-type tracking
* Stale-batch detection
* Failed-batch identification
* Retry eligibility

Automated retry execution is not fully implemented.

Orchestration

The Databricks Workflow enterprise_lakehouse_pipeline orchestrates the core pipeline:

1. Environment setup
2. Bronze ingestion
3. Silver cleansing
4. Gold aggregations
5. Gold star schema
6. Data quality

Sample-data generation is executed separately.

CI/CD

GitHub Actions checks that the core documentation files exist and are non-empty.

This is a basic documentation CI check, not automated notebook testing or deployment.

Running the Project

1. Import the notebooks into Databricks.
2. Run 00_environment_setup.
3. Run 01_generate_sample_data.
4. Run notebooks 02 through 06 sequentially.
5. Run 07 and 08 separately to explore incremental processing and recovery.
6. Run 09 to demonstrate Delta optimization.
7. Use the configured Databricks Workflow for the core pipeline.

Future Enhancements

* Extend incremental processing to all six datasets.
* Implement persistent rejected-record quarantine tables.
* Integrate automated retry execution.
* Introduce persistent surrogate-key management.
* Add multi-currency financial reporting and FX conversion.
* Implement automated notebook testing and deployment.
* Enhance monitoring and operational alerting.

⸻

Project: Enterprise Databricks Lakehouse
Focus: Financial Data Engineering | Medallion Architecture | PySpark | Delta Lake | Unity Catalog
