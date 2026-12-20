Source-to-Target Mapping (STTM)

1. Project Information

Attribute	Specification
Project	Enterprise Databricks Lakehouse
Domain	Financial Services
Architecture	Medallion Architecture
Source Systems	Multiple
Target Platform	Databricks
Target Format	Delta Lake

2. Customer Dataset

Source: customer.csv

Target: silver.customer

Source Column	Source Type	Target Column	Target Type	Transformation
customer_id	STRING	customer_id	STRING	Trim
customer_name	STRING	customer_name	STRING	Trim
email	STRING	email	STRING	Trim and lowercase
country	STRING	country	STRING	Trim and standardize case
created_date	STRING	created_date	DATE	Convert to date

Primary Key: customer_id

3. Account Dataset

Source: account.csv

Target: silver.account

Source Column	Source Type	Target Column	Target Type	Transformation
account_id	STRING	account_id	STRING	Trim
customer_id	STRING	customer_id	STRING	Trim
account_type	STRING	account_type	STRING	Uppercase
account_status	STRING	account_status	STRING	Uppercase
balance	STRING	balance	DECIMAL(18,2)	Convert to decimal
currency	STRING	currency	STRING	Uppercase

Primary Key: account_id

Foreign Key: customer_id

4. Transactions Dataset

Source: transactions.json

Target: silver.transactions

Source Column	Source Type	Target Column	Target Type	Transformation
transaction_id	STRING	transaction_id	STRING	Trim
account_id	STRING	account_id	STRING	Trim
transaction_type	STRING	transaction_type	STRING	Uppercase
amount	STRING	amount	DECIMAL(18,2)	Convert to decimal
currency	STRING	currency	STRING	Uppercase
transaction_timestamp	STRING	transaction_timestamp	TIMESTAMP	Convert to timestamp
transaction_status	STRING	transaction_status	STRING	Uppercase

Primary Key: transaction_id

Foreign Key: account_id

5. Securities Dataset

Source: securities.xlsx

Target: silver.securities

Source Column	Source Type	Target Column	Target Type	Transformation
security_id	STRING	security_id	STRING	Trim
security_name	STRING	security_name	STRING	Trim
security_type	STRING	security_type	STRING	Uppercase
isin	STRING	isin	STRING	Uppercase
currency	STRING	currency	STRING	Uppercase
maturity_date	STRING	maturity_date	DATE	Convert to date

Primary Key: security_id

6. Positions Dataset

Source: positions.csv

Target: silver.positions

Source Column	Source Type	Target Column	Target Type	Transformation
position_id	STRING	position_id	STRING	Trim
account_id	STRING	account_id	STRING	Trim
security_id	STRING	security_id	STRING	Trim
quantity	STRING	quantity	DECIMAL(28,8)	Convert to decimal
market_value	STRING	market_value	DECIMAL(28,8)	Convert to decimal
as_of_date	STRING	as_of_date	DATE	Convert to date

Primary Key: position_id

Foreign Keys:

* account_id
* security_id

7. Cashflows Dataset

Source: cashflows.csv

Target: silver.cashflows

Source Column	Source Type	Target Column	Target Type	Transformation
cashflow_id	STRING	cashflow_id	STRING	Trim
account_id	STRING	account_id	STRING	Trim
security_id	STRING	security_id	STRING	Trim
cashflow_type	STRING	cashflow_type	STRING	Uppercase
amount	STRING	amount	DECIMAL(28,8)	Convert to decimal
currency	STRING	currency	STRING	Uppercase
cashflow_date	STRING	cashflow_date	DATE	Convert to date

Primary Key: cashflow_id

Foreign Keys:

* account_id
* security_id

8. Data Quality Requirements

Rule ID	Validation	Description
DQ001	Not Null	Primary keys cannot be null
DQ002	Uniqueness	Primary keys must be unique
DQ003	Data Type	Financial amounts must be numeric
DQ004	Referential Integrity	Account references must exist
DQ005	Referential Integrity	Security references must exist
DQ006	Valid Date	Business dates must be valid
DQ007	Valid Currency	Currency must follow ISO currency codes
DQ008	Duplicate Detection	Duplicate business records must be identified

9. Metadata Requirements

All applicable Bronze and Silver tables should capture standard technical metadata.

Proposed metadata columns:

Column	Description
source_system	Originating source system
source_file_name	Original source filename
ingestion_timestamp	File ingestion timestamp
record_created_timestamp	Record processing timestamp
record_hash	Hash used for change detection where applicable

10. Architecture Flow

Source Files → Bronze Delta Tables → Silver Delta Tables → Gold Business Tables

Bronze preserves source information and ingestion metadata.

Silver applies standardization, cleansing, validation and deduplication.

Gold provides business-ready fact and dimension datasets.
