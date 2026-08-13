# Databricks notebook source
# ============================================================
# Project   : Banking Fraud Detection Platform
# Notebook  : 07_Data_Quality_Framework
# Purpose   : Data Quality Validation for Silver & Gold Layers
# Author    : Avinash Tripathi
# Platform  : Databricks Community Edition
# ============================================================

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    sum,
    when,
    lit,
    current_timestamp,
    max,
    min,
    countDistinct
)

from pyspark.sql.types import *

# COMMAND ----------

# ============================================================
# Step 1 : Data Quality Paths
# ============================================================

BASE_PATH = "/Volumes/workspace/default/banking_fraud_datalake"

SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH = f"{BASE_PATH}/gold"
DQ_PATH = f"{BASE_PATH}/logs/data_quality"

print("Silver Path :", SILVER_PATH)
print("Gold Path   :", GOLD_PATH)
print("DQ Path     :", DQ_PATH)

# COMMAND ----------

# ============================================================
# Step 2 : Load Gold Datasets
# ============================================================

gold_customer_risk = spark.read.format("delta").load(
    f"{GOLD_PATH}/customer_risk_score"
)

gold_fraud_dashboard = spark.read.format("delta").load(
    f"{GOLD_PATH}/fraud_dashboard"
)

gold_branch_kpi = spark.read.format("delta").load(
    f"{GOLD_PATH}/branch_kpi"
)

gold_daily_kpi = spark.read.format("delta").load(
    f"{GOLD_PATH}/daily_kpi"
)

gold_monthly_kpi = spark.read.format("delta").load(
    f"{GOLD_PATH}/monthly_kpi"
)

print("Gold datasets loaded successfully")

# COMMAND ----------

# ============================================================
# Step 3 : Gold Dataset Record Counts
# ============================================================

print("Customer Risk Score :", gold_customer_risk.count())
print("Fraud Dashboard    :", gold_fraud_dashboard.count())
print("Branch KPI          :", gold_branch_kpi.count())
print("Daily KPI           :", gold_daily_kpi.count())
print("Monthly KPI         :", gold_monthly_kpi.count())

# COMMAND ----------

# ============================================================
# Step 4 : NULL Check - Customer Risk Score
# ============================================================

gold_customer_risk.select( [count( when(col(c).isNull(), 1)).alias(c)for c in gold_customer_risk.columns]).display()

# COMMAND ----------

# ============================================================
# Step 5 : NULL Check - Gold Transaction Datasets
# ============================================================

gold_branch_kpi.select([count(when(col(c).isNull(), 1)  ).alias(c)  for c in gold_branch_kpi.columns ]).display()

# COMMAND ----------

# ============================================================
# Step 6 : NULL Check - Daily KPI
# ============================================================

gold_daily_kpi.select(
    [
        count(
            when(col(c).isNull(), 1)
        ).alias(c)
        for c in gold_daily_kpi.columns
    ]
).display()

# COMMAND ----------

# ============================================================
# Step 7 : NULL Check - Monthly KPI
# ============================================================

gold_monthly_kpi.select(
    [
        count(
            when(col(c).isNull(), 1)
        ).alias(c)
        for c in gold_monthly_kpi.columns
    ]
).display()

# COMMAND ----------

# ============================================================
# Step 8 : Duplicate Record Check
# ============================================================

print("Customer Risk Duplicates :",
      gold_customer_risk.count() -
      gold_customer_risk.dropDuplicates(["customer_id"]).count())

print("Branch KPI Duplicates :",
      gold_branch_kpi.count() -
      gold_branch_kpi.dropDuplicates(["city"]).count())

print("Daily KPI Duplicates :",
      gold_daily_kpi.count() -
      gold_daily_kpi.dropDuplicates(["transaction_date"]).count())

print("Monthly KPI Duplicates :",
      gold_monthly_kpi.count() -
      gold_monthly_kpi.dropDuplicates(["transaction_month"]).count())

# COMMAND ----------

# ============================================================
# Step 9 : Identify Duplicate Customer IDs
# ============================================================

duplicate_customer_ids = (
    gold_customer_risk
    .groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
    .orderBy(col("count").desc())
)

display(duplicate_customer_ids)

# COMMAND ----------

# ============================================================
# Step 10 : Customer Risk Duplicate Validation
# ============================================================

customer_risk_duplicates = (
    gold_customer_risk
    .groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
)

print(
    "Customer Risk Duplicate IDs :",
    customer_risk_duplicates.count()
)

display(customer_risk_duplicates)

# COMMAND ----------

# ============================================================
# Step 11 : Inspect Duplicate Customer Risk Records
# ============================================================

display(
    gold_customer_risk
    .filter(col("customer_id") == 2)
    .orderBy("customer_id")
)

# COMMAND ----------

# ============================================================
# Step 12 : Correct Customer Risk Duplicate Check
# Business Key = customer_id + city
# ============================================================

customer_risk_duplicates = (
    gold_customer_risk
    .groupBy(
        "customer_id",
        "city"
    )
    .count()
    .filter(col("count") > 1)
)

print(
    "Customer Risk Duplicate Business Keys :",
    customer_risk_duplicates.count()
)

display(customer_risk_duplicates)

# COMMAND ----------

# ============================================================
# Step 13 : Customer Referential Integrity
# ============================================================

silver_customer_ids = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/customers")
    .select("customer_id")
    .distinct()
)

invalid_customer_ids = (
    gold_customer_risk
    .select("customer_id")
    .distinct()
    .join(
        silver_customer_ids,
        "customer_id",
        "left_anti"
    )
)

print(
    "Invalid Customer IDs :",
    invalid_customer_ids.count()
)

display(invalid_customer_ids)

# COMMAND ----------

# ============================================================
# Step 14 : Transaction Amount Validation
# ============================================================

silver_transactions = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/transactions")
)

invalid_amounts = (
    silver_transactions
    .filter(
        col("transaction_amount").isNull() |
        (col("transaction_amount") < 0)
    )
)

print(
    "Invalid Transaction Amount Records :",
    invalid_amounts.count()
)

display(
    invalid_amounts.select(
        "transaction_id",
        "account_id",
        "transaction_amount",
        "transaction_status"
    ).limit(20)
)

# COMMAND ----------

# ============================================================
# Step 15 : Transaction Status Validation
# ============================================================

transaction_status_check = (
    silver_transactions
    .groupBy("transaction_status")
    .count()
    .orderBy(col("count").desc())
)

display(transaction_status_check)

# COMMAND ----------

# ============================================================
# Step 16 : Invalid Transaction Status Check
# ============================================================

valid_statuses = [
    "SUCCESS",
    "REVERSED",
    "FAILED",
    "PENDING"
]

invalid_status_records = (
    silver_transactions
    .filter(
        col("transaction_status").isNull() |
        (~col("transaction_status").isin(valid_statuses))
    )
)

print(
    "Invalid Transaction Status Records :",
    invalid_status_records.count()
)

display(
    invalid_status_records
    .select(
        "transaction_id",
        "transaction_status",
        "transaction_amount"
    )
    .limit(20)
)

# COMMAND ----------

# ============================================================
# Step 17 : Transaction Timestamp Validation
# ============================================================

invalid_timestamp_records = (
    silver_transactions
    .filter(
        col("transaction_timestamp").isNull() |
        (col("transaction_timestamp") > current_timestamp())
    )
)

print(
    "Invalid Transaction Timestamp Records :",
    invalid_timestamp_records.count()
)

display(
    invalid_timestamp_records
    .select(
        "transaction_id",
        "transaction_timestamp",
        "transaction_status",
        "transaction_amount"
    )
    .limit(20)
)

# COMMAND ----------

# ============================================================
# Step 18 : Transaction ID Uniqueness Check
# ============================================================

duplicate_transaction_ids = (
    silver_transactions
    .groupBy("transaction_id")
    .count()
    .filter(col("count") > 1)
)

print(
    "Duplicate Transaction IDs :",
    duplicate_transaction_ids.count()
)

display(duplicate_transaction_ids)

# COMMAND ----------

# ============================================================
# Step 19 : Account ID Referential Integrity Check
# ============================================================

silver_accounts = spark.read.format("delta").load(
    f"{SILVER_PATH}/accounts"
)

invalid_account_ids = (
    silver_transactions
    .select("account_id")
    .dropDuplicates()
    .join(
        silver_accounts.select("account_id").dropDuplicates(),
        on="account_id",
        how="left_anti"
    )
)

print(
    "Invalid Account IDs :",
    invalid_account_ids.count()
)

display(invalid_account_ids)

# COMMAND ----------

# ============================================================
# Step 20 : Transaction Amount Validation
# ============================================================

invalid_transaction_amounts = (
    silver_transactions
    .filter(
        col("transaction_amount").isNull()
        | (col("transaction_amount") <= 0)
    )
)

print(
    "Invalid Transaction Amounts :",
    invalid_transaction_amounts.count()
)

display(
    invalid_transaction_amounts.select(
        "transaction_id",
        "account_id",
        "transaction_amount",
        "transaction_status"
    ).limit(20)
)

# COMMAND ----------

# ============================================================
# Step 21 : Fraud Flag Validation
# ============================================================

fraud_flag_check = (
    silver_transactions
    .groupBy("fraud_flag")
    .count()
    .orderBy(col("count").desc())
)

display(fraud_flag_check)

# COMMAND ----------

# ============================================================
# Step 22 : Fraud Flag Validation
# ============================================================

invalid_fraud_flags = (
    silver_transactions
    .filter(
        col("fraud_flag").isNull() |
        (~col("fraud_flag").isin([True, False]))
    )
)

print(
    "Invalid Fraud Flag Records :",
    invalid_fraud_flags.count()
)

display(
    invalid_fraud_flags
    .select(
        "transaction_id",
        "account_id",
        "fraud_flag",
        "transaction_amount"
    )
    .limit(20)
)

# COMMAND ----------

# ============================================================
# Step 23 : Silver to Gold Reconciliation
# ============================================================

silver_transaction_count = silver_transactions.count()

gold_transaction_count = (
    gold_daily_kpi
    .agg(
        sum("transaction_count").alias("total_transactions")
    )
    .collect()[0]["total_transactions"]
)

print("Silver Transaction Count :", silver_transaction_count)
print("Gold Transaction Count   :", gold_transaction_count)

if silver_transaction_count == gold_transaction_count:
    print("Reconciliation Status : PASS")
else:
    print("Reconciliation Status : FAIL")

# COMMAND ----------

# ============================================================
# Step 24 : Silver to Gold Amount Reconciliation
# ============================================================

silver_total_amount = (
    silver_transactions
    .agg(
        sum("transaction_amount").alias("total_amount")
    )
    .collect()[0]["total_amount"]
)

gold_total_amount = (
    gold_daily_kpi
    .agg(
        sum("total_transaction_amount").alias("total_amount")
    )
    .collect()[0]["total_amount"]
)

print("Silver Total Amount :", silver_total_amount)
print("Gold Total Amount   :", gold_total_amount)

if silver_total_amount == gold_total_amount:
    print("Amount Reconciliation Status : PASS")
else:
    print("Amount Reconciliation Status : FAIL")

# COMMAND ----------

# ============================================================
# Step 25 : Generic Data Quality Function
# ============================================================

def run_dq_check(
    df,
    table_name,
    required_columns=None,
    primary_key=None
):
    
    results = []

    # Record Count
    record_count = df.count()

    results.append({
        "table_name": table_name,
        "check_name": "Record Count",
        "check_value": record_count,
        "status": "PASS" if record_count > 0 else "FAIL"
    })

    # Required / NULL Columns
    if required_columns:
        for column_name in required_columns:

            null_count = (
                df.filter(col(column_name).isNull())
                .count()
            )

            results.append({
                "table_name": table_name,
                "check_name": f"NULL Check - {column_name}",
                "check_value": null_count,
                "status": "PASS" if null_count == 0 else "FAIL"
            })

    # Primary Key Duplicate Check
    if primary_key:

        duplicate_count = (
            df.groupBy(primary_key)
            .count()
            .filter(col("count") > 1)
            .count()
        )

        results.append({
            "table_name": table_name,
            "check_name": f"Duplicate Check - {primary_key}",
            "check_value": duplicate_count,
            "status": "PASS" if duplicate_count == 0 else "FAIL"
        })

    return spark.createDataFrame(results)

# COMMAND ----------

# ============================================================
# Step 26 : Test Generic DQ Function - Customer Risk
# ============================================================

customer_risk_dq = run_dq_check(
    df=gold_customer_risk,
    table_name="customer_risk",
    required_columns=[
        "customer_id",
        "customer_number",
        "first_name",
        "last_name",
        "city",
        "state"
    ],
    primary_key="customer_id"
)

display(customer_risk_dq)

# COMMAND ----------

# ============================================================
# Step 27 : Test Generic DQ Function - Transactions
# ============================================================

transactions_dq = run_dq_check(
    df=silver_transactions,
    table_name="transactions",
    required_columns=[
        "transaction_id",
        "transaction_number",
        "account_id",
        "transaction_amount",
        "transaction_status",
        "transaction_timestamp"
    ],
    primary_key="transaction_id"
)

display(transactions_dq)

# COMMAND ----------

# ============================================================
# Step 28 : Final DQ Summary
# ============================================================

final_dq_summary = (
    customer_risk_dq
    .unionByName(transactions_dq)
)

display(
    final_dq_summary
    .orderBy("table_name", "check_name")
)

# COMMAND ----------

# ============================================================
# Step 29 : Save DQ Results
# ============================================================

DQ_RESULT_PATH = f"{DQ_PATH}/dq_results"

(
    final_dq_summary
    .withColumn("dq_timestamp", current_timestamp())
    .write
    .format("delta")
    .mode("append")
    .save(DQ_RESULT_PATH)
)

print("DQ Results Written Successfully")
print("DQ Result Path :", DQ_RESULT_PATH)

# COMMAND ----------

# ============================================================
# Step 30 : Final DQ Results Validation
# ============================================================

dq_results_df = (
    spark.read
    .format("delta")
    .load(DQ_RESULT_PATH)
)

print("DQ Result Records :", dq_results_df.count())
print("DQ Result Columns :", len(dq_results_df.columns))

display(
    dq_results_df
    .orderBy("dq_timestamp", "table_name", "check_name")
)

# COMMAND ----------

