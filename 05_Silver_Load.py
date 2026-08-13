# Databricks notebook source
# ============================================================
# Project  : Banking Fraud Detection Platform
# Notebook : 05_Silver_Load
# Purpose  : Transform Bronze Data into Silver Layer
# Author   : Avinash Tripathi
# Platform : Databricks Community Edition
# ============================================================

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# ============================================================
# Read Customers from Bronze
# ============================================================

customers_df = spark.read.format("delta").load(
    f"{BRONZE_PATH}/customers"
)

print("Customers Loaded Successfully")
print("Records :", customers_df.count())
print("Columns :", len(customers_df.columns))

# COMMAND ----------

customers_df.printSchema()
display(customers_df.limit(10))

# COMMAND ----------

# ============================================================
# Step 1 : Remove Duplicate Records
# ============================================================

customers_df = customers_df.dropDuplicates()
print("Duplicates Removed Successfully")
print("Records :", customers_df.count())

# COMMAND ----------

from pyspark.sql.functions import trim,col
customers_df=customers_df.select(*[trim(col(c)).alias(c) if t=='string' else col(c) for c,t in customers_df.dtypes])
print("Trim Completed Successfully")


# COMMAND ----------

from pyspark.sql.functions import count,when
customers_df.select([count(when(col(c).isNull(), c)).alias(c)for c in customers_df.columns]).display()

# COMMAND ----------

# ============================================================
# Step 4 : Standardization
# ============================================================

from pyspark.sql.functions import upper, initcap, lower

customers_df = (
    customers_df
    .withColumn("first_name", initcap("first_name"))
    .withColumn("last_name", initcap("last_name"))
    .withColumn("gender", initcap("gender"))
    .withColumn("city", initcap("city"))
    .withColumn("state", initcap("state"))
    .withColumn("country", upper("country"))
    .withColumn("email", lower("email"))
)

print("Standardization Completed Successfully")

# COMMAND ----------

customers_df.select(
    "first_name",
    "last_name",
    "gender",
    "city",
    "state",
    "country",
    "email"
).display()

# COMMAND ----------

# ============================================================
# Step 5 : Add Business Columns
# ============================================================

from pyspark.sql.functions import current_timestamp, lit

customers_df = (
    customers_df
    .withColumn("load_timestamp", current_timestamp())
    .withColumn("source_system", lit("PostgreSQL"))
    .withColumn("record_status", lit("Active"))
)

print("Business Columns Added Successfully")

# COMMAND ----------

customers_df.select(
    "customer_id",
    "first_name",
    "load_timestamp",
    "source_system",
    "record_status"
).display()

# COMMAND ----------

# ============================================================
# Step 6 : Remove Duplicate Records
# ============================================================

before_count = customers_df.count()
customers_df = customers_df.dropDuplicates()
after_count = customers_df.count()

print("Before :", before_count)
print("After  :", after_count)
print("Duplicate Removed :", before_count - after_count)

# COMMAND ----------

# ============================================================
# Step 7 : Window Function
# ============================================================

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec = Window.partitionBy("customer_number") \
                    .orderBy(customers_df["load_timestamp"].desc())

customers_df = customers_df.withColumn(
    "row_num",
    row_number().over(window_spec)
)

print("Window Function Applied Successfully")

# COMMAND ----------

customers_df.select(
    "customer_number",
    "load_timestamp",
    "row_num"
).display()

# COMMAND ----------

# ============================================================
# Step 8 : CDC Simulation
# ============================================================

cdc_df = customers_df

print("CDC DataFrame Created Successfully")
print("Records :", cdc_df.count())

# COMMAND ----------

from pyspark.sql.functions import when

cdc_df = (
    cdc_df
    .withColumn(
        "city",
        when(cdc_df.customer_id == 2, "Pune")
        .otherwise(cdc_df.city)
    )
)

print("Customer ID 2 Updated")

# COMMAND ----------

customers_df.filter("customer_id = 2").select(
    "customer_id",
    "city"
).display()

cdc_df.filter("customer_id = 2").select(
    "customer_id",
    "city"
).display()

# COMMAND ----------

# ============================================================
# Step 9 : CDC UPDATE Detection
# ============================================================

old_df = customers_df.alias("old")
new_df = cdc_df.alias("new")

updates_df = (
    old_df
    .join(
        new_df,
        on="customer_id",
        how="inner"
    )
    .filter(
        old_df.city != new_df.city
    )
    .select(
        "customer_id",
        old_df.city.alias("old_city"),
        new_df.city.alias("new_city")
    )
)

print("Updates Detected :", updates_df.count())

# COMMAND ----------

updates_df.display()

# COMMAND ----------

# ============================================================
# Step 10 : CDC INSERT Simulation
# ============================================================

new_customer = customers_df.limit(1)

new_customer = (
    new_customer
    .withColumn("customer_id", lit(10001))
    .withColumn("customer_number", lit("CUST010001"))
    .withColumn("first_name", lit("New_Customer"))
    .withColumn("city", lit("Delhi"))
)

cdc_df = cdc_df.unionByName(new_customer)

print("New Customer Added to CDC Data")
print("CDC Records :", cdc_df.count())

# COMMAND ----------

# ============================================================
# Detect New Records
# ============================================================

inserts_df = (
    cdc_df.alias("new")
    .join(
        customers_df.alias("old"),
        on="customer_id",
        how="left_anti"
    )
)

print("Inserts Detected :", inserts_df.count())

# COMMAND ----------

inserts_df.select(
    "customer_id",
    "customer_number",
    "first_name",
    "city"
).display()

# COMMAND ----------

# ============================================================
# Step 11 : CDC DELETE Simulation
# ============================================================

cdc_df = cdc_df.filter("customer_id != 3")

print("Customer ID 3 Removed from CDC Data")
print("CDC Records :", cdc_df.count())

# COMMAND ----------

# ============================================================
# Detect Deleted Records
# ============================================================

deletes_df = (
    customers_df.alias("old")
    .join(
        cdc_df.alias("new"),
        on="customer_id",
        how="left_anti"
    )
)

print("Deletes Detected :", deletes_df.count())

# COMMAND ----------

deletes_df.select(
    "customer_id",
    "customer_number",
    "first_name",
    "city"
).display()

# COMMAND ----------

# ============================================================
# Step 12 : SCD Type 2 Setup
# ============================================================

from pyspark.sql.functions import current_timestamp, lit

scd_df = (
    customers_df
    .withColumn("effective_from", current_timestamp())
    .withColumn("effective_to", lit(None).cast("timestamp"))
    .withColumn("is_current", lit(True))
)

print("SCD Type 2 Columns Added Successfully")

# COMMAND ----------

scd_df.select(
    "customer_id",
    "customer_number",
    "city",
    "effective_from",
    "effective_to",
    "is_current"
).display()

# COMMAND ----------

# ============================================================
# SCD Type 2 : Create Historical Version
# Customer 2 : Lucknow -> Pune
# ============================================================

from pyspark.sql.functions import current_timestamp, lit

old_record = (
    scd_df
    .filter("customer_id = 2")
    .withColumn("effective_to", current_timestamp())
    .withColumn("is_current", lit(False))
)

new_record = (
    scd_df
    .filter("customer_id = 2")
    .withColumn("city", lit("Pune"))
    .withColumn("effective_from", current_timestamp())
    .withColumn("effective_to", lit(None).cast("timestamp"))
    .withColumn("is_current", lit(True))
)

print("Old Version:")
old_record.select(
    "customer_id",
    "city",
    "effective_from",
    "effective_to",
    "is_current"
).display()

print("New Version:")
new_record.select(
    "customer_id",
    "city",
    "effective_from",
    "effective_to",
    "is_current"
).display()

# COMMAND ----------

# ============================================================
# Build SCD Type 2 History
# ============================================================

scd_history_df = (
    scd_df
    .filter("customer_id != 2")
    .unionByName(old_record)
    .unionByName(new_record)
)

print("Total Records :", scd_history_df.count())

print("Customer 2 History:")
scd_history_df \
    .filter("customer_id = 2") \
    .select(
        "customer_id",
        "city",
        "effective_from",
        "effective_to",
        "is_current"
    ) \
    .orderBy("effective_from") \
    .display()

# COMMAND ----------

# ============================================================
# Write Customer SCD Type 2 Data to Silver
# ============================================================

silver_customers_path = f"{SILVER_PATH}/customers"

scd_history_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(silver_customers_path)

print("Silver Customers Written Successfully")
print(f"Location : {silver_customers_path}")

# COMMAND ----------

# ============================================================
# Verify Silver Customer Table
# ============================================================

silver_customers_df = (
    spark.read
    .format("delta")
    .load(silver_customers_path)
)

print("Silver Records :", silver_customers_df.count())

silver_customers_df \
    .filter("customer_id = 2") \
    .select(
        "customer_id",
        "city",
        "effective_from",
        "effective_to",
        "is_current"
    ) \
    .orderBy("effective_from") \
    .display()

# COMMAND ----------

# ============================================================
# Simulate New Customer Change
# Customer 2 : Pune -> Mumbai
# ============================================================

from pyspark.sql.functions import col, lit, current_timestamp

change_time = current_timestamp()

customer_update_df = (
    silver_customers_df
    .filter(
        (col("customer_id") == 2) &
        (col("is_current") == True)
    )
    .withColumn("city", lit("Mumbai"))
    .withColumn("change_time", change_time)
)

print("New Change:")
customer_update_df.select(
    "customer_id",
    "city",
    "is_current"
).display()

# COMMAND ----------

# ============================================================
# Prepare Source for SCD Type 2 MERGE
# ============================================================

from pyspark.sql.functions import expr

staged_updates = (
    customer_update_df
    .selectExpr(
        "customer_id as merge_key",
        "*"
    )
    .unionByName(
        customer_update_df.selectExpr(
            "cast(null as long) as merge_key",
            "*"
        )
    )
)

print("Staged Records :", staged_updates.count())

staged_updates.select(
    "merge_key",
    "customer_id",
    "city",
    "change_time"
).display()

# COMMAND ----------

# ============================================================
# SCD Type 2 MERGE INTO Silver
# ============================================================

from delta.tables import DeltaTable

silver_table = DeltaTable.forPath(
    spark,
    silver_customers_path
)

(
    silver_table.alias("target")
    .merge(
        staged_updates.alias("source"),
        """
        target.customer_id = source.merge_key
        AND target.is_current = true
        """
    )
    .whenMatchedUpdate(
        set={
            "effective_to": "source.change_time",
            "is_current": "false"
        }
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("SCD Type 2 MERGE Completed Successfully")

# COMMAND ----------

# ============================================================
# Verify SCD Type 2 MERGE
# ============================================================

silver_customers_df = (
    spark.read
    .format("delta")
    .load(silver_customers_path)
)

print("Total Silver Records :", silver_customers_df.count())

silver_customers_df \
    .filter("customer_id = 2") \
    .select(
        "customer_id",
        "city",
        "effective_from",
        "effective_to",
        "is_current"
    ) \
    .orderBy("effective_from") \
    .display()

# COMMAND ----------

# ============================================================
# Load Transactions from Bronze
# ============================================================

transactions_df = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/transactions")
)

print("Transactions Records :", transactions_df.count())
print("Transactions Columns :", len(transactions_df.columns))

transactions_df.printSchema()

# COMMAND ----------

# ============================================================
# Inspect Transactions
# ============================================================

display(
    transactions_df.limit(10)
)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    upper,
    lower,
    initcap,
    when,
    lit,
    row_number,
    current_timestamp,
    sum,
    count
)

from pyspark.sql.window import Window

# COMMAND ----------

# ============================================================
# Generic Silver Transformation Function
# ============================================================

def silver_common_transform(
    df,
    required_columns,
    string_columns,
    dedup_column,
    order_column="load_timestamp"
):

    # --------------------------------------------------------
    # 1. Remove records missing required business keys
    # --------------------------------------------------------

    df = df.dropna(subset=required_columns)

    # --------------------------------------------------------
    # 2. Standardize string columns
    # --------------------------------------------------------

    for c in string_columns:
        if c in df.columns:
            df = df.withColumn(
                c,
                trim(upper(col(c)))
            )

    # --------------------------------------------------------
    # 3. Deduplication
    # --------------------------------------------------------

    if dedup_column in df.columns:

        window_spec = (
            Window
            .partitionBy(dedup_column)
            .orderBy(col(order_column).desc())
        )

        df = (
            df
            .withColumn("_rn", row_number().over(window_spec))
            .filter(col("_rn") == 1)
            .drop("_rn")
        )

    return df

# COMMAND ----------

# ============================================================
# Transaction Silver Function
# ============================================================

def transform_transactions(df):

    df = silver_common_transform(
        df=df,
        required_columns=[
            "transaction_id",
            "account_id",
            "transaction_amount",
            "transaction_timestamp"
        ],
        string_columns=[
            "transaction_type",
            "transaction_channel",
            "transaction_status",
            "merchant_category",
            "city"
        ],
        dedup_column="transaction_id"
    )

    # --------------------------------------------------------
    # Business Columns
    # --------------------------------------------------------

    df = (
        df
        .withColumn(
            "high_value_flag",
            when(
                col("transaction_amount") >= 100000,
                True
            ).otherwise(False)
        )
        .withColumn(
            "failed_transaction_flag",
            when(
                col("transaction_status") == "FAILED",
                True
            ).otherwise(False)
        )
    )

    # --------------------------------------------------------
    # Fraud Rule
    # --------------------------------------------------------

    df = df.withColumn(
        "fraud_rule",
        when(
            col("transaction_amount") >= 100000,
            "HIGH_VALUE_TRANSACTION"
        )
        .when(
            col("transaction_status") == "FAILED",
            "FAILED_TRANSACTION"
        )
        .otherwise("NORMAL")
    )

    return df

# COMMAND ----------

silver_transactions_df = transform_transactions(
    transactions_df
)

print(
    "Silver Transactions Records :",
    silver_transactions_df.count()
)

print(
    "Silver Transactions Columns :",
    len(silver_transactions_df.columns)
)

# COMMAND ----------

display(
    silver_transactions_df.select(
        "transaction_id",
        "account_id",
        "transaction_amount",
        "transaction_type",
        "transaction_status",
        "city",
        "high_value_flag",
        "failed_transaction_flag",
        "fraud_rule"
    ).limit(20)
)

# COMMAND ----------

# ============================================================
# Transaction Window Features
# ============================================================

def add_transaction_window_features(df):

    account_window = (
        Window
        .partitionBy("account_id")
    )

    df = (
        df
        .withColumn(
            "account_transaction_count",
            count("*").over(account_window)
        )
        .withColumn(
            "account_total_transaction_amount",
            sum("transaction_amount").over(account_window)
        )
    )

    return df

# COMMAND ----------

silver_transactions_df = add_transaction_window_features(
    silver_transactions_df
)

print(
    "Window Features Added Successfully"
)

# COMMAND ----------

display(
    silver_transactions_df.select(
        "transaction_id",
        "account_id",
        "transaction_amount",
        "account_transaction_count",
        "account_total_transaction_amount"
    ).limit(20)
)

# COMMAND ----------

# ============================================================
# Fraud Detection Rules
# ============================================================

def apply_fraud_rules(df):

    df = df.withColumn(
        "fraud_flag",
        when(
            (col("high_value_flag") == True) |
            (col("failed_transaction_flag") == True) |
            (col("account_transaction_count") >= 7),
            True
        ).otherwise(False)
    )

    df = df.withColumn(
        "fraud_reason",
        when(
            col("high_value_flag") == True,
            "HIGH_VALUE_TRANSACTION"
        )
        .when(
            col("failed_transaction_flag") == True,
            "FAILED_TRANSACTION"
        )
        .when(
            col("account_transaction_count") >= 7,
            "HIGH_TRANSACTION_FREQUENCY"
        )
        .otherwise("NORMAL")
    )

    return df

# COMMAND ----------

silver_transactions_df = apply_fraud_rules(
    silver_transactions_df
)

print("Fraud Detection Rules Applied Successfully")

# COMMAND ----------

display(
    silver_transactions_df.select(
        "transaction_id",
        "account_id",
        "transaction_amount",
        "account_transaction_count",
        "high_value_flag",
        "failed_transaction_flag",
        "fraud_flag",
        "fraud_reason"
    ).limit(30)
)

# COMMAND ----------

# ============================================================
# Write Transactions to Silver Layer
# ============================================================

silver_transactions_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{SILVER_PATH}/transactions")

print("Transactions Written Successfully")
print(f"Location : {SILVER_PATH}/transactions")

# COMMAND ----------

silver_transactions_check = spark.read \
    .format("delta") \
    .load(f"{SILVER_PATH}/transactions")

print(
    "Silver Transaction Records :",
    silver_transactions_check.count()
)

print(
    "Silver Transaction Columns :",
    len(silver_transactions_check.columns)
)

display(
    silver_transactions_check.select(
        "transaction_id",
        "account_id",
        "transaction_amount",
        "fraud_flag",
        "fraud_reason"
    ).limit(20)
)

# COMMAND ----------

# ============================================================
# Generic Silver Transformation Function
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def transform_to_silver(
    df,
    primary_key,
    order_column="load_timestamp"
):
    """
    Generic Bronze -> Silver transformation

    Includes:
    1. Column name standardization
    2. String trimming
    3. Deduplication
    4. Load metadata
    """

    # --------------------------------------------------------
    # 1. Standardize column names
    # --------------------------------------------------------

    result_df = df

    for old_col in result_df.columns:

        new_col = old_col.strip().lower()

        if old_col != new_col:
            result_df = result_df.withColumnRenamed(
                old_col,
                new_col
            )

    # --------------------------------------------------------
    # 2. Trim string columns
    # --------------------------------------------------------

    for field in result_df.schema.fields:

        if field.dataType.simpleString() == "string":

            result_df = result_df.withColumn(
                field.name,
                F.trim(F.col(field.name))
            )

    # --------------------------------------------------------
    # 3. Deduplication
    # --------------------------------------------------------

    window_spec = Window.partitionBy(
        primary_key
    ).orderBy(
        F.col(order_column).desc()
    )

    result_df = (
        result_df
        .withColumn(
            "_rn",
            F.row_number().over(window_spec)
        )
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # --------------------------------------------------------
    # 4. Add / refresh metadata
    # --------------------------------------------------------

    result_df = (
        result_df
        .withColumn(
            "silver_load_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "silver_layer",
            F.lit("silver")
        )
    )

    return result_df

# COMMAND ----------

# ============================================================
# Test Generic Silver Function - Accounts
# ============================================================

accounts_df = spark.read.format("delta").load(
    f"{BRONZE_PATH}/accounts"
)

silver_accounts_df = transform_to_silver(
    accounts_df,
    primary_key="account_id"
)

print(
    "Silver Accounts Records :",
    silver_accounts_df.count()
)

display(
    silver_accounts_df.limit(10)
)

# COMMAND ----------

# ============================================================
# Generic Function : Bronze -> Silver
# ============================================================

def load_table_to_silver(table_name, primary_key):

    print("=" * 60)
    print(f"Silver Loading : {table_name}")
    print("=" * 60)

    # Read Bronze
    bronze_df = spark.read.format("delta").load(
        f"{BRONZE_PATH}/{table_name}"
    )

    print("Bronze Records :", bronze_df.count())

    # Apply Silver transformations
    silver_df = transform_to_silver(
        bronze_df,
        primary_key=primary_key
    )

    # Write Silver
    silver_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(f"{SILVER_PATH}/{table_name}")

    print("Silver Records :", silver_df.count())
    print(f"Written Successfully : {table_name}")

    return silver_df

# COMMAND ----------

SILVER_TABLES = {
    "cards": "card_id",
    "loans": "loan_id",
    "employees": "employee_id",
    "branches": "branch_code",
    "atm_transactions": "atm_transaction_id",
    "online_transactions": "online_transaction_id",
    "fraud_alerts": "alert_id"
}

# COMMAND ----------

# ============================================================
# Load Remaining Tables to Silver
# ============================================================

silver_tables = {}

for table_name, primary_key in SILVER_TABLES.items():

    silver_tables[table_name] = load_table_to_silver(
        table_name,
        primary_key
    )

# COMMAND ----------

# ============================================================
# Save Accounts to Silver
# ============================================================

silver_accounts_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{SILVER_PATH}/accounts")

print("Accounts Written Successfully")
print(f"Location : {SILVER_PATH}/accounts")

# COMMAND ----------

display(
    dbutils.fs.ls(f"{SILVER_PATH}/accounts")
)

# COMMAND ----------

for table_name in [
    "customers",
    "accounts",
    "cards",
    "loans",
    "employees",
    "branches",
    "transactions",
    "atm_transactions",
    "online_transactions",
    "fraud_alerts"
]:

    df = spark.read.format("delta").load(
        f"{SILVER_PATH}/{table_name}"
    )

    print(
        f"{table_name:25} : {df.count():>8} records | "
        f"{len(df.columns):>3} columns"
    )

# COMMAND ----------

