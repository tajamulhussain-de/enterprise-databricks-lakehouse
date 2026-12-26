Enterprise Databricks Lakehouse

End-to-End Enterprise Data Engineering Platform

An enterprise-style financial data engineering platform built using Azure Databricks, PySpark, Delta Lake, Unity Catalog, and Medallion Architecture.

<p align="left">
  <img src="https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?style=for-the-badge&logo=databricks&logoColor=white"/>
  <img src="https://img.shields.io/badge/Python-3.x-3776AB?style=for-the-badge&logo=python&logoColor=white"/>
  <img src="https://img.shields.io/badge/PySpark-Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white"/>
  <img src="https://img.shields.io/badge/Delta%20Lake-Storage-003366?style=for-the-badge"/>
  <img src="https://img.shields.io/badge/Unity%20Catalog-Governance-FF3621?style=for-the-badge"/>
  <img src="https://img.shields.io/badge/Architecture-Medallion-blue?style=for-the-badge"/>
</p>

⸻

Table of Contents

1. Project Overview
2. Architecture
3. Technology Stack
4. Source Datasets
5. Project Implementation
6. Data Quality Framework
7. Incremental Processing
8. Error Handling and Recovery
9. Delta Lake Optimization
10. Workflow Orchestration
11. Notebook Execution Sequence
12. Project Results
13. Documentation
14. Repository Structure
15. Setup and Execution
16. Current Limitations
17. Future Enhancements
18. Project Information

⸻

Project Overview

This project demonstrates an enterprise-style Lakehouse platform built using Databricks, PySpark, Delta Lake, and Unity Catalog.

It implements an end-to-end financial data engineering pipeline that ingests multiple source formats, applies data cleansing and business rules, creates analytical data models, and prepares business-ready datasets.

The solution follows the Medallion Architecture:

Bronze → Silver → Gold

## Architecture

The following diagram illustrates the high-level architecture of the Enterprise Databricks Lakehouse, including data ingestion, Medallion layers, governance, orchestration, and analytical consumption.

<p align="center">
  <img src="images/enterprise_databricks_lakehouse_architecture.png"
       alt="Enterprise Databricks Lakehouse Architecture"
       width="100%">
</p>

The platform processes six synthetic financial datasets containing 21,000 initial records.

Key Capabilities

* Multi-format data ingestion (CSV, JSON, Excel).
* Distributed data processing using PySpark.
* Medallion Architecture implementation.
* Delta Lake storage and transformations.
* Unity Catalog-based data governance.
* Reusable data-quality framework.
* Financial data reconciliation.
* Kimball-style dimensional modeling.
* Customer-level incremental processing.
* Batch error tracking and recovery preparation.
* Delta Lake optimization.
* Databricks Workflow orchestration.

⸻

Architecture

The platform uses a layered architecture to separate raw ingestion, data transformation, and business-ready analytical datasets.

flowchart TB

    subgraph SOURCE["1. SOURCE SYSTEMS"]
        direction LR
        A["Financial Data"]
        B["CSV"]
        C["JSON"]
        D["Excel"]

        A --> B
        A --> C
        A --> D
    end

    subgraph PROCESSING["2. DATABRICKS LAKEHOUSE"]
        direction TB

        ING["Data Ingestion Framework"]

        subgraph BRONZE["BRONZE LAYER"]
            direction LR
            B1["Raw Delta Tables"]
            B2["Ingestion Metadata"]
            B1 --> B2
        end

        subgraph SILVER["SILVER LAYER"]
            direction LR
            S1["Data Cleansing"]
            S2["Standardization"]
            S3["Business Rules"]
            S4["Referential Integrity"]
            S1 --> S2 --> S3 --> S4
        end

        subgraph GOLD["GOLD LAYER"]
            direction LR
            G1["Aggregate Tables"]
            G2["Dimensional Model"]
        end

        ING --> BRONZE
        BRONZE --> SILVER
        SILVER --> GOLD
    end

    subgraph CONSUMPTION["3. DATA CONSUMPTION"]
        direction LR
        R["Analytics"]
        P["Reporting"]
        R --- P
    end

    subgraph PLATFORM["4. GOVERNANCE & ORCHESTRATION"]
        direction LR
        UC["Unity Catalog"]
        WF["Databricks Workflows"]
    end

    SOURCE --> ING
    GOLD --> CONSUMPTION

    UC -.-> PROCESSING
    WF -.-> ING
    WF -.-> SILVER
    WF -.-> GOLD

    classDef source fill:#E8F1FC,stroke:#3973AC,color:#17365D
    classDef bronze fill:#FCE8D5,stroke:#D9822B,color:#713F12
    classDef silver fill:#E8E8E8,stroke:#777,color:#333
    classDef gold fill:#FFF2CC,stroke:#C49A22,color:#664D03
    classDef platform fill:#E8E2F5,stroke:#8064A2,color:#44305F

    class A,B,C,D source
    class B1,B2 bronze
    class S1,S2,S3,S4 silver
    class G1,G2 gold
    class UC,WF platform

Architecture Layers

Layer	Responsibility	Storage
Bronze	Raw ingestion and ingestion metadata	Delta Tables
Silver	Cleansing, standardization and business rules	Delta Tables
Gold	Aggregations and dimensional models	Delta Tables

⸻

Technology Stack

Category	Technology
Cloud Data Platform	Databricks Free Edition
Programming	Python
Distributed Processing	PySpark, Apache Spark
Query Language	Spark SQL
Storage Format	Delta Lake
Data Governance	Unity Catalog
Architecture	Medallion Architecture
Data Modeling	Kimball Star Schema
Workflow Orchestration	Databricks Workflows
CI Integration	GitHub Actions
Excel Processing	pandas, openpyxl
Version Control	Git, GitHub

⸻

Source Datasets

The platform processes six synthetic financial datasets in multiple formats.

Dataset	Format	Initial Records
Customers	CSV	1,000
Accounts	CSV	1,500
Transactions	JSON	10,000
Securities	Excel	500
Positions	CSV	5,000
Cashflows	CSV	3,000
Total		21,000

Sample datasets include deliberately introduced data-quality issues to demonstrate cleansing, standardization, and business-rule enforcement.

⸻

Project Implementation

1. Bronze Layer – Data Ingestion

Responsible for ingesting source datasets and preserving raw data.

Implementation includes:

* Ingestion of CSV, JSON, and Excel datasets.
* Raw data storage using Delta tables.
* Source metadata capture.
* Filename and ingestion timestamp tracking.
* Batch ID tracking.
* Reusable ingestion logic.

2. Silver Layer – Data Cleansing

Transforms raw data into standardized and reliable datasets.

Implementation includes:

* Data type conversions and standardization.
* Mandatory-field checks.
* Email format validation.
* Allowed business-value checks.
* Referential integrity checks.
* Filtering records that fail implemented cleansing rules.

3. Gold Layer – Business Transformations

Creates four business-ready aggregate tables.

Gold Table	Business Purpose
customer_summary	Customer-level account balance summary
account_monthly_transactions	Monthly transaction activity
security_exposure	Security-level investment exposure
monthly_cashflows	Monthly cashflow reporting

⸻

Dimensional Modeling

Implements a Kimball-style Star Schema to support analytical reporting and business intelligence.

Dimension Tables

Dimension	Description
dim_customer	Customer attributes
dim_account	Account attributes
dim_security	Security attributes
dim_date	Calendar and date attributes

Fact Tables

Fact	Description
fact_transactions	Transaction-level financial activity
fact_positions	Investment position information
fact_cashflows	Cashflow transactions

⸻

Data Quality Framework

Implements a reusable data-quality framework covering:

* Business key checks.
* Mandatory-field checks.
* Referential integrity.
* Fact table grain checks.
* Record count reconciliation.
* Financial reconciliation.

Selected data-quality results are persisted in:

de_portfolio.gold.data_quality_results

⸻

Incremental Processing

Demonstrates customer-level incremental processing using:

* Batch identification.
* Batch control tracking.
* Deduplication.
* Delta Lake MERGE.
* Processing status management.

Implementation scope: Incremental processing is currently implemented as a customer-level pilot.

⸻

Error Handling and Recovery

Implements batch-level error tracking and recovery preparation.

Capabilities include:

* Batch status tracking.
* Processing attempt tracking.
* Error metadata capture.
* Stale batch identification.
* Retry eligibility identification.

Implementation scope: The current implementation demonstrates recovery preparation rather than fully automated retry execution.

⸻

Delta Lake Optimization

Demonstrates Delta Lake performance optimization techniques:

* OPTIMIZE operations.
* ZORDER on selected Gold fact tables.
* Delta table history inspection.

⸻

Workflow Orchestration

The Databricks Workflow enterprise_lakehouse_pipeline orchestrates the main processing sequence.

Execution Order	Notebook
1	Environment setup
2	Bronze ingestion
3	Silver cleansing
4	Gold aggregations
5	Gold star schema
6	Data quality framework

⸻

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

Execution Note: Run Notebook 01_generate_sample_data separately to generate the sample datasets before executing the main pipeline workflow.

⸻

Project Results

Bronze-to-Silver Processing

The following results demonstrate the transformation of source records into cleansed Silver datasets.

Dataset	Bronze Records	Silver Records
Customers	1,000	998
Accounts	1,500	1,491
Transactions	10,000	9,941
Securities	500	497
Positions	5,000	4,928
Cashflows	3,000	2,963
Total	21,000	20,818

The record differences reflect the removal of records failing the implemented cleansing rules.

Gold Star Schema

Table	Records
dim_customer	998
dim_account	1,491
dim_security	497
dim_date	719
fact_transactions	9,941
fact_positions	4,928
fact_cashflows	2,963

⸻

Documentation

Detailed project documentation:

Document	Description
Architecture Documentation	Platform architecture and processing layers
Business Requirements	Business objectives and requirements
Source-to-Target Mapping	Source datasets and transformation mappings

⸻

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

⸻

Setup and Execution

Prerequisites

* Databricks Free Edition workspace.
* GitHub account.
* Basic knowledge of Python, PySpark, and Spark SQL.

Execution Steps

1. Clone the repository.
2. Import the notebooks into your Databricks workspace.
3. Execute 00_environment_setup.
4. Execute 01_generate_sample_data.
5. Execute 02_bronze_ingestion.
6. Execute the remaining notebooks in sequence.
7. Configure the Databricks Workflow for the main pipeline.

Unity Catalog Configuration

The project uses the following Unity Catalog catalog:

de_portfolio

Schemas:

* bronze
* silver
* gold

⸻

Current Limitations

* Uses synthetic financial data.
* Bronze ingestion uses full-load overwrite processing.
* Incremental processing is demonstrated only for customer records.
* Rejected records are not persisted in a dedicated quarantine table.
* Automated retry execution is not fully implemented.
* Multi-currency customer balances are aggregated without FX conversion.
* GitHub Actions currently performs documentation-presence checks rather than notebook testing or deployment.

⸻

Future Enhancements

* Implement Auto Loader for scalable incremental ingestion.
* Extend incremental processing to all datasets.
* Introduce persistent quarantine tables.
* Implement automated retry execution.
* Add notebook-level automated testing.
* Enhance CI/CD with deployment automation.
* Introduce FX conversion for multi-currency reporting.

⸻

Project Information

Attribute	Details
Project	Enterprise Databricks Lakehouse
Architecture	Medallion Architecture
Platform	Databricks Free Edition
Language	Python / PySpark
Storage	Delta Lake
Governance	Unity Catalog
Data Modeling	Kimball Star Schema
Author	Tajamul Hussain

⸻

<p align="center">
  <b>Designed and developed by Tajamul Hussain</b>
  <br>
  Senior Data Engineer | Toronto, Canada
</p>
<p align="center">
  <i>This is a personal portfolio project developed using synthetic data for demonstrating data engineering architecture and implementation concepts.</i>
</p>
