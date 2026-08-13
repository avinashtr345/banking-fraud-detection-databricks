# Databricks notebook source
# ============================================================
# Project   : Banking Fraud Detection Platform
# Notebook  : 03_Landing_Load
# Purpose   : Load PostgreSQL Tables to Landing Layer
# Author    : Avinash Tripathi
# Platform  : Databricks Community Edition
# ============================================================

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

# ============================================================
# Function : Read PostgreSQL Table using JDBC
# ============================================================

def read_postgres_table(table_name):
    """
    Reads a PostgreSQL table using JDBC
    Returns Spark DataFrame
    """

    df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table_name)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .load()
    )

    return df

# COMMAND ----------

# ============================================================
# Read Customers Table
# ============================================================
customers_df = read_postgres_table(CUSTOMERS_TABLE)
print("Customers Loaded Successfully")
print(f"Total Records : {customers_df.count()}")
print(f"Total Columns : {len(customers_df.columns)}")

# COMMAND ----------

# ============================================================
# Verify Customers Data
# ============================================================
customers_df.printSchema()
display(customers_df.limit(10))

# COMMAND ----------

# ============================================================
# Write Customers to Landing Layer(delta table)
# ============================================================

customers_df.write \
    .mode("overwrite") \
    .parquet(f"{LANDING_PATH}/customers")

print("Customers Written Successfully")
print(f"Location : {LANDING_PATH}/customers")

# COMMAND ----------

# ============================================================
# Verify Landing Data
# ============================================================

landing_customers_df = spark.read.parquet(
    f"{LANDING_PATH}/customers"
)
print("Landing Records :", landing_customers_df.count())
display(landing_customers_df.limit(10))

# COMMAND ----------

# ============================================================
# Function : Load PostgreSQL Table to Landing
# ============================================================

def load_table_to_landing(table_name):
    print("=" * 60)
    print(f"Loading : {table_name}")
    print("=" * 60)

    # Read Table
    df = read_postgres_table(table_name)

    # Record Count
    record_count = df.count()

    print(f"Records : {record_count}")

    # Extract table name only
    folder_name = table_name.split(".")[-1]

    # Write to Landing
    df.write \
        .mode("overwrite") \
        .parquet(f"{LANDING_PATH}/{folder_name}")

    print(f"Written Successfully : {folder_name}")

# COMMAND ----------

# ============================================================
# Load All Source Tables
# ============================================================

ALL_TABLES = [
    CUSTOMERS_TABLE,
    ACCOUNTS_TABLE,
    CARDS_TABLE,
    LOANS_TABLE,
    EMPLOYEES_TABLE,
    BRANCHES_TABLE,
    TRANSACTIONS_TABLE,
    ATM_TRANSACTIONS_TABLE,
    ONLINE_TRANSACTIONS_TABLE,
    FRAUD_ALERTS_TABLE
]

for table in ALL_TABLES:
    load_table_to_landing(table)

# COMMAND ----------

