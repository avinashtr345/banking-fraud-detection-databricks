# Databricks notebook source
# Databricks notebook source
# ======================================================
# Project  : Banking Fraud Detection Platform
# Notebook : 01_PostgreSQL_Setup
# Purpose  : PostgreSQL Source Database Configuration
# ======================================================

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

print("PostgreSQL Database :", POSTGRES_DATABASE)
print("Host :", POSTGRES_HOST)
print("Port :", POSTGRES_PORT)
print("JDBC URL :", JDBC_URL)

# COMMAND ----------

customers_df = (
    spark.read
    .format("jdbc")
    .option("url", JDBC_URL)
    .option("dbtable", CUSTOMERS_TABLE)
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASSWORD)
    .option("driver", JDBC_DRIVER)
    .load()
)

# COMMAND ----------

print("Connection Successful")

# COMMAND ----------

print("Customers Count :", customers_df.count())

# COMMAND ----------

customers_df.printSchema()

# COMMAND ----------

display(customers_df.limit(10))

# COMMAND ----------

