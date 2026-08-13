# Databricks notebook source
# ============================================================
# Project   : Banking Fraud Detection Platform
# Notebook  : 06_Gold_Load
# Purpose   : Create Gold Layer Analytics Tables
# Author    : Avinash Tripathi
# Platform  : Databricks Community Edition
# ============================================================

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    when,
    count,
    sum,
    avg,
    max,
    round
)
silver_customers_df = spark.read.format("delta").load(
    f"{SILVER_PATH}/customers"
)
silver_transactions_df = spark.read.format("delta").load(
    f"{SILVER_PATH}/transactions"
)
print("Customers :", silver_customers_df.count())
print("Transactions :", silver_transactions_df.count())

# COMMAND ----------

from pyspark.sql.functions import (
    count,
    sum,
    avg,
    max,
    when,
    col,
    round
)

customer_transaction_metrics = (
    silver_transactions_df
    .groupBy("account_id")
    .agg(
        count("transaction_id").alias("transaction_count"),
        round(sum("transaction_amount"), 2).alias("total_transaction_amount"),
        round(avg("transaction_amount"), 2).alias("avg_transaction_amount"),
        round(max("transaction_amount"), 2).alias("max_transaction_amount"),
        sum(
            when(col("fraud_flag") == True, 1).otherwise(0)
        ).alias("fraud_transaction_count")
    )
)

display(customer_transaction_metrics.limit(20))

# COMMAND ----------

customer_risk_df = (
    silver_customers_df
    .join(
        customer_transaction_metrics,
        silver_customers_df.customer_id == customer_transaction_metrics.account_id,
        "left"
    )
    .select(
        silver_customers_df.customer_id,
        silver_customers_df.customer_number,
        silver_customers_df.first_name,
        silver_customers_df.last_name,
        silver_customers_df.city,
        silver_customers_df.state,
        silver_customers_df.risk_category,
        customer_transaction_metrics.transaction_count,
        customer_transaction_metrics.total_transaction_amount,
        customer_transaction_metrics.avg_transaction_amount,
        customer_transaction_metrics.max_transaction_amount,
        customer_transaction_metrics.fraud_transaction_count
    )
    .fillna({
        "transaction_count": 0,
        "total_transaction_amount": 0,
        "avg_transaction_amount": 0,
        "max_transaction_amount": 0,
        "fraud_transaction_count": 0
    })
)

display(customer_risk_df.limit(20))

# COMMAND ----------

customer_risk_scored_df = (
    customer_risk_df
    .withColumn(
        "risk_score",
        (
            when(col("fraud_transaction_count") >= 3, 40).otherwise(0)
            +
            when(col("max_transaction_amount") >= 100000, 30).otherwise(0)
            +
            when(col("transaction_count") >= 10, 20).otherwise(0)
            +
            when(col("total_transaction_amount") >= 1000000, 10).otherwise(0)
        )
    )
)

# COMMAND ----------

customer_risk_scored_df = (
    customer_risk_scored_df
    .withColumn(
        "calculated_risk_category",
        when(col("risk_score") >= 70, "CRITICAL")
        .when(col("risk_score") >= 50, "HIGH")
        .when(col("risk_score") >= 25, "MEDIUM")
        .otherwise("LOW")
    )
)

display(
    customer_risk_scored_df.select(
        "customer_id",
        "customer_number",
        "transaction_count",
        "total_transaction_amount",
        "max_transaction_amount",
        "fraud_transaction_count",
        "risk_score",
        "calculated_risk_category"
    ).limit(20)
)

# COMMAND ----------

gold_customer_risk_df = (
    customer_risk_scored_df
    .select(
        "customer_id",
        "customer_number",
        "first_name",
        "last_name",
        "city",
        "state",
        "transaction_count",
        "total_transaction_amount",
        "avg_transaction_amount",
        "max_transaction_amount",
        "fraud_transaction_count",
        "risk_score",
        "calculated_risk_category"
    )
)

print("Gold Customer Risk Records :", gold_customer_risk_df.count())
print("Gold Customer Risk Columns :", len(gold_customer_risk_df.columns))

display(gold_customer_risk_df.limit(20))

# COMMAND ----------

# ============================================================
# Step 9 : Write Customer Risk Score to Gold Layer
# ============================================================

GOLD_CUSTOMER_RISK_PATH = f"{GOLD_PATH}/customer_risk"

(
    gold_customer_risk_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(GOLD_CUSTOMER_RISK_PATH)
)

print("Gold Customer Risk Written Successfully")
print("Path :", GOLD_CUSTOMER_RISK_PATH)

# COMMAND ----------

# ============================================================
# Step 10 : Validate Gold Customer Risk
# ============================================================

gold_customer_risk_check = (
    spark.read
    .format("delta")
    .load(GOLD_CUSTOMER_RISK_PATH)
)

print("Gold Customer Risk Records :", gold_customer_risk_check.count())
print("Gold Customer Risk Columns :", len(gold_customer_risk_check.columns))

display(
    gold_customer_risk_check
    .orderBy(col("risk_score").desc())
    .limit(20)
)

# COMMAND ----------

# ============================================================
# Step 11 : Risk Category Distribution
# ============================================================

display(
    gold_customer_risk_check
    .groupBy("calculated_risk_category")
    .count()
    .orderBy(col("count").desc())
)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    sum,
    avg,
    when,
    upper,
    round
)

# COMMAND ----------

# ============================================================
# Step 12 : Fraud Dashboard
# ============================================================

silver_transactions_df = (
    spark.read
    .format("delta")
    .load(f"{SILVER_PATH}/transactions")
)

fraud_dashboard_df = (
    silver_transactions_df
    .agg(
        count("*").alias("total_transactions"),

        sum("transaction_amount").alias(
            "total_transaction_amount"
        ),

        sum(
            when(
                col("fraud_flag") == True,
                1
            ).otherwise(0)
        ).alias("fraud_transactions"),

        sum(
            when(
                col("fraud_flag") == True,
                col("transaction_amount")
            ).otherwise(0)
        ).alias("fraud_amount"),

        avg("transaction_amount").alias(
            "average_transaction_amount"
        ),

        sum(
            when(
                col("high_value_flag") == True,
                1
            ).otherwise(0)
        ).alias("high_value_transactions"),

        sum(
            when(
                upper(col("transaction_status")) == "FAILED",
                1
            ).otherwise(0)
        ).alias("failed_transactions")
    )
    .withColumn(
        "fraud_percentage",
        round(
            col("fraud_transactions")
            / col("total_transactions") * 100,
            2
        )
    )
)

display(fraud_dashboard_df)

# COMMAND ----------

# ============================================================
# Step 13 : Fraud Dashboard Summary
# ============================================================

display(
    fraud_dashboard_df.select(
        "total_transactions",
        "total_transaction_amount",
        "fraud_transactions",
        "fraud_amount",
        "average_transaction_amount",
        "high_value_transactions",
        "failed_transactions",
        "fraud_percentage"
    )
)

# COMMAND ----------

# ============================================================
# Step 14 : Write Fraud Dashboard to Gold Layer
# ============================================================

GOLD_FRAUD_DASHBOARD_PATH = f"{GOLD_PATH}/fraud_dashboard"

(
    fraud_dashboard_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(GOLD_FRAUD_DASHBOARD_PATH)
)

print("Fraud Dashboard Written Successfully")
print("Path :", GOLD_FRAUD_DASHBOARD_PATH)

# COMMAND ----------

# ============================================================
# Step 15 : Verify Gold Fraud Dashboard
# ============================================================

fraud_dashboard_check = (
    spark.read
    .format("delta")
    .load(GOLD_FRAUD_DASHBOARD_PATH)
)

print(
    "Fraud Dashboard Records :",
    fraud_dashboard_check.count()
)

display(fraud_dashboard_check)

# COMMAND ----------

# ============================================================
# Step 16 : Branch-wise Transaction KPI
# ============================================================

branch_kpi_df = (
    silver_transactions_df
    .groupBy("city")
    .agg(
        count("*").alias("transaction_count"),
        sum("transaction_amount").alias("total_transaction_amount"),
        avg("transaction_amount").alias("average_transaction_amount"),
        sum(
            when(col("fraud_flag") == True, 1).otherwise(0)
        ).alias("fraud_transactions"),
        sum(
            when(col("high_value_flag") == True, 1).otherwise(0)
        ).alias("high_value_transactions")
    )
    .withColumn(
        "fraud_percentage",
        round(
            col("fraud_transactions") /
            col("transaction_count") * 100,
            2
        )
    )
    .orderBy(col("total_transaction_amount").desc())
)

display(branch_kpi_df)

# COMMAND ----------

# ============================================================
# Step 18 : Write Branch KPI to Gold Layer
# ============================================================

branch_kpi_path = f"{GOLD_PATH}/branch_kpi"

(
    branch_kpi_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(branch_kpi_path)
)

print("Branch KPI Written Successfully")

# COMMAND ----------

# ============================================================
# Step 19 : Verify Branch KPI Gold Table
# ============================================================

gold_branch_kpi_df = (
    spark.read
    .format("delta")
    .load(branch_kpi_path)
)

print("Gold Branch KPI Records :", gold_branch_kpi_df.count())
print("Gold Branch KPI Columns :", len(gold_branch_kpi_df.columns))

display(
    gold_branch_kpi_df
    .orderBy(col("total_transaction_amount").desc())
)

# COMMAND ----------

# ============================================================
# Step 20 : Daily Transaction KPI
# ============================================================

from pyspark.sql.functions import (
    col,
    count,
    sum,
    avg,
    when,
    round,
    upper,
    to_date
)
daily_kpi_df = (
    silver_transactions_df
    .withColumn(
        "transaction_date",
        to_date("transaction_timestamp")
    )
    .groupBy("transaction_date")
    .agg(
        count("*").alias("transaction_count"),

        sum("transaction_amount").alias(
            "total_transaction_amount"
        ),

        avg("transaction_amount").alias(
            "average_transaction_amount"
        ),

        sum(
            when(col("fraud_flag") == True, 1)
            .otherwise(0)
        ).alias("fraud_transactions"),

        sum(
            when(col("high_value_flag") == True, 1)
            .otherwise(0)
        ).alias("high_value_transactions"),

        sum(
            when(
                upper(col("transaction_status")) == "FAILED",
                1
            ).otherwise(0)
        ).alias("failed_transactions")
    )
    .withColumn(
        "fraud_percentage",
        round(
            col("fraud_transactions")
            / col("transaction_count") * 100,
            2
        )
    )
    .orderBy(col("transaction_date"))
)

display(daily_kpi_df)

# COMMAND ----------

# ============================================================
# Step 21 : Write Daily KPI to Gold Layer
# ============================================================

daily_kpi_path = f"{GOLD_PATH}/daily_kpi"

(
    daily_kpi_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(daily_kpi_path)
)

print("Daily KPI Written Successfully")
print(f"Location : {daily_kpi_path}")

# COMMAND ----------

# ============================================================
# Step 22 : Verify Daily KPI
# ============================================================

gold_daily_kpi_df = (
    spark.read
    .format("delta")
    .load(daily_kpi_path)
)

print(
    "Gold Daily KPI Records :",
    gold_daily_kpi_df.count()
)

print(
    "Gold Daily KPI Columns :",
    len(gold_daily_kpi_df.columns)
)

display(
    gold_daily_kpi_df
    .orderBy(col("transaction_date").desc())
)

# COMMAND ----------

# ============================================================
# Step 23 : Monthly Transaction KPI
# ============================================================
from pyspark.sql.functions import (
    col,
    count,
    sum,
    avg,
    when,
    round,
    upper,
    to_date
)
from pyspark.sql.functions import col, date_format
monthly_kpi_df = (
    silver_transactions_df
    .withColumn(
        "transaction_month",
        date_format(
            col("transaction_timestamp"),
            "yyyy-MM"
        )
    )
    .groupBy("transaction_month")
    .agg(
        count("*").alias("transaction_count"),

        sum("transaction_amount").alias(
            "total_transaction_amount"
        ),

        avg("transaction_amount").alias(
            "average_transaction_amount"
        ),

        sum(
            when(col("fraud_flag") == True, 1)
            .otherwise(0)
        ).alias("fraud_transactions"),

        sum(
            when(col("high_value_flag") == True, 1)
            .otherwise(0)
        ).alias("high_value_transactions"),

        sum(
            when(
                upper(col("transaction_status")) == "FAILED",
                1
            ).otherwise(0)
        ).alias("failed_transactions")
    )
    .withColumn(
        "fraud_percentage",
        round(
            col("fraud_transactions")
            / col("transaction_count") * 100,
            2
        )
    )
    .orderBy(col("transaction_month"))
)

display(monthly_kpi_df)

# COMMAND ----------

# ============================================================
# Step 24 : Write Monthly KPI to Gold Layer
# ============================================================

monthly_kpi_path = f"{GOLD_PATH}/monthly_kpi"

(
    monthly_kpi_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(monthly_kpi_path)
)

print("Monthly KPI Written Successfully")
print(f"Location : {monthly_kpi_path}")

# COMMAND ----------

# ============================================================
# Step 25 : Verify Monthly KPI
# ============================================================

gold_monthly_kpi_df = (
    spark.read
    .format("delta")
    .load(monthly_kpi_path)
)

print(
    "Gold Monthly KPI Records :",
    gold_monthly_kpi_df.count()
)

print(
    "Gold Monthly KPI Columns :",
    len(gold_monthly_kpi_df.columns)
)

display(
    gold_monthly_kpi_df
    .orderBy(col("transaction_month").desc())
)

# COMMAND ----------

# ============================================================
# Step 27 : Save Customer Risk Score to Gold
# ============================================================

gold_customer_risk_path = f"{GOLD_PATH}/customer_risk_score"

(
    gold_customer_risk_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_customer_risk_path)
)

print("Customer Risk Score Written Successfully")

# COMMAND ----------

# ============================================================
# Step 26 : Gold Layer Final Validation
# ============================================================

gold_datasets = [
    "customer_risk_score",
    "fraud_dashboard",
    "branch_kpi",
    "daily_kpi",
    "monthly_kpi"
]

for dataset in gold_datasets:
    path = f"{GOLD_PATH}/{dataset}"

    try:
        df = spark.read.format("delta").load(path)

        print(
            f"{dataset:25} : "
            f"{df.count():>8} records | "
            f"{len(df.columns):>3} columns | "
            f"PASS"
        )

    except Exception as e:
        print(
            f"{dataset:25} : FAIL | {str(e)[:100]}"
        )

# COMMAND ----------

