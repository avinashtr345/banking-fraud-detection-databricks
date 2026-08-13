# Databricks notebook source
# ============================================================
# Banking Fraud Detection
# Notebook : 02_JDBC_Connection
# Purpose  : Read PostgreSQL Tables using JDBC
# ============================================================

# COMMAND ----------

# MAGIC %run ./config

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

display(customers_df.limit(10))

# COMMAND ----------

customers_df.printSchema()

# COMMAND ----------

