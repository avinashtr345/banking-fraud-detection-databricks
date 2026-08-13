# Databricks notebook source
# ============================================================
# Project  : Banking Fraud Detection Platform
# Notebook : 04_Bronze_Load
# Purpose  : Load Landing Data into Bronze Layer
# Author   : Avinash Tripathi
# Platform : Databricks Community Edition
# ============================================================

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

# ============================================================
# Read Customers from Landing
# ============================================================

customers_df = spark.read.parquet(f"{LANDING_PATH}/customers")

print("Customers Read Successfully")
print(f"Records : {customers_df.count()}")
print(f"Columns : {len(customers_df.columns)}")

# COMMAND ----------

customers_df.printSchema()
display(customers_df.limit(10))

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

# COMMAND ----------

# ============================================================
# Add Audit Columns
# ============================================================

customers_df = (
    customers_df
    .withColumn("load_timestamp", current_timestamp())
    .withColumn("source_system", lit("PostgreSQL"))
)

print("Audit Columns Added Successfully")

# COMMAND ----------

customers_df.printSchema()
display(customers_df.limit(10))

# COMMAND ----------

# ============================================================
# Write Customers to Bronze Layer
# ============================================================

customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{BRONZE_PATH}/customers")

print("Customers Written Successfully")
print(f"Location : {BRONZE_PATH}/customers")

# COMMAND ----------

# ============================================================
# Verify Bronze Customers
# ============================================================

bronze_customers_df = spark.read.format("delta").load(
    f"{BRONZE_PATH}/customers"
)
print("Bronze Records :", bronze_customers_df.count())
bronze_customers_df.printSchema()
display(bronze_customers_df.limit(10))

# COMMAND ----------

# ============================================================
# Function : Load Landing Table to Bronze
# ============================================================

from pyspark.sql.functions import current_timestamp, lit

def load_table_to_bronze(table_name):

    print("=" * 60)
    print(f"Loading : {table_name}")
    print("=" * 60)

    # Extract folder name
    folder_name = table_name.split(".")[-1]

    # Read Landing
    df = spark.read.parquet(f"{LANDING_PATH}/{folder_name}")

    # Record Count
    print(f"Records : {df.count()}")

    # Add Audit Columns
    df = (
        df
        .withColumn("load_timestamp", current_timestamp())
        .withColumn("source_system", lit("PostgreSQL"))
    )
    # Write Bronze
    df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(f"{BRONZE_PATH}/{folder_name}")

    print(f"Written Successfully : {folder_name}")

# COMMAND ----------

# ============================================================
# Load All Tables to Bronze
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
    load_table_to_bronze(table)

# COMMAND ----------

# ============================================================
# Verify Bronze Files
# ============================================================

display(dbutils.fs.ls(BRONZE_PATH))

# COMMAND ----------

bronze_df = spark.read.format("delta").load(
    f"{BRONZE_PATH}/transactions"
)

print("Records :", bronze_df.count())

display(bronze_df.limit(10))

# COMMAND ----------

