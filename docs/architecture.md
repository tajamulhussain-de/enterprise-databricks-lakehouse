Enterprise Databricks Lakehouse – Architecture

1. Architecture Overview

This project demonstrates an end-to-end enterprise-style Lakehouse architecture using Azure Databricks concepts and the Medallion Architecture.

The solution follows a Bronze → Silver → Gold data processing pattern to ingest, cleanse, transform, model, and prepare financial data for analytics and reporting.

Technology Stack

* Databricks Free Edition
* Python
* PySpark
* Spark SQL
* Delta Lake
* Unity Catalog
* Databricks Workflows
* GitHub Actions
* pandas and openpyxl for Excel ingestion

2. High-Level Architecture

             Source Financial Datasets
   ┌──────────┬──────────┬──────────┬──────────┐
   │ Customer │ Account  │Transaction│ Security │
   │   CSV    │   CSV    │   JSON    │  Excel   │
   └──────────┴──────────┴──────────┴──────────┘
                       │
                       ▼
              Databricks Ingestion
                       │
                       ▼
              BRONZE LAYER
       Raw data stored as Delta tables
       Source and ingestion metadata
                       │
                       ▼
               SILVER LAYER
       Cleansing and standardization
       Data type conversions
       Business rule enforcement
       Referential integrity checks
                       │
                       ▼
                GOLD LAYER
          ┌────────────┴────────────┐
          ▼                         ▼
   Aggregate Tables            Star Schema
   Customer Summary            Dimensions
   Monthly Transactions        Fact Transactions
   Security Exposure           Fact Positions
   Monthly Cashflows           Fact Cashflows
          │                         │
          └────────────┬────────────┘
                       ▼
              Analytics and Reporting

3. Source Data Layer

The project uses six synthetic financial datasets representing common financial services data domains.

Dataset	Format	Initial Records
Customer	CSV	1,000
Account	CSV	1,500
Transactions	JSON	10,000
Securities	Excel	500
Positions	CSV	5,000
Cashflows	CSV	3,000
Total		21,000

The sample data includes deliberately introduced data-quality issues to demonstrate cleansing and error handling.

4. Bronze Layer – Raw Ingestion

The Bronze layer stores source data in Delta format with minimal transformation.

Implementation

* Ingests CSV, JSON, and Excel datasets.
* Uses reusable ingestion logic for CSV files.
* Uses native Spark JSON processing.
* Uses pandas and openpyxl for Excel ingestion.
* Stores data in Unity Catalog-managed Delta tables.
* Adds ingestion metadata.

Metadata Columns

Column	Description
_source_system	Identifies the source system
_source_file_name	Original source filename
_ingestion_timestamp	Ingestion timestamp
_batch_id	Identifies the ingestion batch

The current Bronze ingestion notebook uses full-load overwrite processing. Auto Loader and incremental ingestion across all six datasets are not implemented in this stage.

5. Silver Layer – Cleansing and Standardization

The Silver layer contains cleansed, standardized, and typed data.

Key Processing Activities

* Data type conversion.
* String standardization and trimming.
* Mandatory-field checks.
* Email format validation.
* Allowed-value checks.
* Referential integrity checks.
* Invalid record filtering.

Records that pass the implemented cleansing rules are written to Silver Delta tables. Rejected records are displayed during processing but are not currently persisted in a dedicated quarantine table.

Silver Record Counts

Dataset	Bronze	Silver
Customer	1,000	998
Account	1,500	1,491
Transactions	10,000	9,941
Securities	500	497
Positions	5,000	4,928
Cashflows	3,000	2,963

6. Gold Layer – Business Transformation

The Gold layer provides business-ready data for analytical reporting.

Two data models are implemented.

6.1 Aggregate Tables

Gold Table	Purpose
customer_summary	Customer-level account balance summary
account_monthly_transactions	Monthly transaction activity by account
security_exposure	Security-level position exposure
monthly_cashflows	Monthly cashflow aggregation

6.2 Dimensional Star Schema

The project implements a Kimball-style dimensional model.

Dimension Tables

Dimension	Description
dim_customer	Customer attributes
dim_account	Account attributes
dim_security	Security attributes
dim_date	Calendar attributes

Fact Tables

Fact	Grain
fact_transactions	One row per transaction
fact_positions	One row per account, security, and as-of date
fact_cashflows	One row per cashflow

Surrogate keys are generated for dimensions, and fact tables retain their natural keys alongside dimension keys.

7. Data Quality Framework

Notebook 06_data_quality_framework implements a reusable data-quality framework.

It covers:

* Schema inspection.
* Business key checks.
* Mandatory-field checks.
* Referential integrity.
* Fact table grain checks.
* Bronze-to-Silver record count reconciliation.
* Silver-to-Gold record count reconciliation.
* Financial reconciliation.

Results from selected checks are stored in:

de_portfolio.gold.data_quality_results

8. Incremental Processing

Notebook 07_incremental_processing demonstrates customer-level incremental processing.

Processing Flow

1. Identify unprocessed Bronze batches.
2. Register the batch in the control table.
3. Apply customer cleansing rules.
4. Deduplicate records using customer ID and ingestion metadata.
5. Merge records into silver.customer.
6. Update batch processing status.

Current scope: Incremental processing is implemented as a customer dataset pilot, not as a complete incremental pipeline for all six datasets.

9. Error Handling and Recovery

Notebook 08_error_handling_and_recovery introduces a batch recovery framework.

Implemented capabilities:

* Batch status tracking.
* Attempt count tracking.
* Error type and timestamp tracking.
* Identification of stale in-progress batches.
* Identification of retry-eligible batches.

Automatic retry execution is not fully implemented. The notebook demonstrates recovery preparation and retry eligibility rather than a complete automated retry mechanism.

10. Delta Lake Optimization

Notebook 09_delta_optimization demonstrates Delta Lake optimization techniques.

Implemented operations:

* OPTIMIZE on Gold aggregate and fact tables.
* ZORDER BY on selected fact table columns.
* Delta table history inspection using DESCRIBE HISTORY.

The sample datasets are relatively small, so the primary objective is to demonstrate optimization techniques rather than deliver measurable performance improvements.

11. Workflow Orchestration

The Databricks Workflow enterprise_lakehouse_pipeline orchestrates the main processing stages.

Sequence	Notebook
1	00_environment_setup
2	02_bronze_ingestion
3	03_silver_cleansing
4	04_gold_aggregations
5	05_gold_star_schema
6	06_data_quality_framework

The workflow uses sequential task dependencies.

Sample data generation is performed separately and is not part of the regular workflow execution.

12. CI Integration

GitHub Actions provides a basic documentation-presence check.

The workflow checks for the existence and non-empty content of:

* README.md
* docs/architecture.md
* docs/business_requirements.md
* docs/source_to_target_mapping.md

This is a documentation check, not a notebook testing or deployment pipeline.

13. Future Enhancements

Potential future improvements include:

* Implement Auto Loader for scalable incremental ingestion.
* Extend incremental processing to all six datasets.
* Persist rejected records in quarantine tables.
* Implement automated retry execution.
* Standardize batch status handling.
* Add automated notebook testing.
* Implement deployment automation through CI/CD.
* Introduce FX conversion for consolidated multi-currency reporting.
* Implement stable surrogate key management.

⸻

Project: Enterprise Databricks Lakehouse
Architecture: Medallion Architecture (Bronze → Silver → Gold)
Platform: Databricks Free Edition
Repository: enterprise-databricks-lakehouse
