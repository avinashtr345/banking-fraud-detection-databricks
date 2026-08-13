# Banking Fraud Detection Platform

Short project description

## Architecture
[Architecture / pipeline image]

<img width="859" height="577" alt="image" src="https://github.com/user-attachments/assets/5c6ab6d3-19ef-4fbe-915e-2963e74a790b" />
<img width="1896" height="904" alt="image" src="https://github.com/user-attachments/assets/631d6e27-007b-4ada-a4e4-d7b3cc5f7e65" />
<img width="1893" height="926" alt="image" src="https://github.com/user-attachments/assets/2c80ea22-bcbe-4269-9e32-06844a2584e5" />



## Pipeline Flow
PostgreSQL → JDBC → Landing → Bronze → Silver → Gold
                                      ↓
                              Data Quality
                                      ↓
                              Logging & Audit

## Tech Stack
Databricks | PySpark | PostgreSQL | JDBC | Delta Lake | Python

## Project Structure
00 → Setup
01 → PostgreSQL
02 → JDBC
03 → Landing
04 → Bronze
05 → Silver
06 → Gold
07 → Data Quality
08 → Workflow
08 → Logging & Audit

## Key Features
- Medallion Architecture
- PostgreSQL JDBC ingestion
- Data Quality validation
- Logging & Audit
- Databricks Workflow
- Task dependencies & monitoring

## Workflow

<img width="1036" height="475" alt="image" src="https://github.com/user-attachments/assets/b28c03e4-f0c7-4149-a58a-8568022b3026" />

## Data Quality & Audit
[Actual screenshot]

## Security
Credentials are removed and placeholders are used.

## How to Run
1. Configure PostgreSQL credentials securely
2. Import notebooks into Databricks
3. Run the workflow

## Author
Avinash Tripathi
