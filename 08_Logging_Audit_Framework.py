# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

# ============================================================
# Cell 2 : Audit Configuration
# ============================================================

LOG_PATH = f"{BASE_PATH}/logs"
AUDIT_PATH = f"{LOG_PATH}/audit"

print("Base Path  :", BASE_PATH)
print("Audit Path :", AUDIT_PATH)

# COMMAND ----------

# ============================================================
# Cell 3 : Audit Log Schema
# ============================================================

audit_schema = """
run_id STRING,
pipeline_name STRING,
notebook_name STRING,
layer STRING,
table_name STRING,
start_time TIMESTAMP,
end_time TIMESTAMP,
status STRING,
records_processed LONG,
error_message STRING
"""

print("Audit Schema Created Successfully")

# COMMAND ----------

# ============================================================
# Cell 4 : Audit Log Function
# ============================================================

from datetime import datetime
import uuid

def create_audit_log(
    pipeline_name,
    notebook_name,
    layer,
    table_name,
    start_time,
    end_time,
    status,
    records_processed,
    error_message=None
):
    
    run_id = str(uuid.uuid4())

    audit_data = [(
        run_id,
        pipeline_name,
        notebook_name,
        layer,
        table_name,
        start_time,
        end_time,
        status,
        records_processed,
        error_message
    )]

    audit_df = spark.createDataFrame(
        audit_data,
        schema=audit_schema
    )

    return audit_df

# COMMAND ----------

# ============================================================
# Cell 5 : Test Audit Log
# ============================================================

start_time = datetime.now()

audit_test_df = create_audit_log(
    pipeline_name="Banking Fraud Pipeline",
    notebook_name="08_Logging_Audit_Framework",
    layer="Silver",
    table_name="customers",
    start_time=start_time,
    end_time=datetime.now(),
    status="SUCCESS",
    records_processed=10002
)

display(audit_test_df)

# COMMAND ----------

# ============================================================
# Cell 6 : Create Audit Delta Table
# ============================================================

AUDIT_TABLE_PATH = f"{AUDIT_PATH}/pipeline_audit"

(
    audit_test_df
    .write
    .format("delta")
    .mode("append")
    .save(AUDIT_TABLE_PATH)
)

print("Audit Log Written Successfully")
print("Audit Table Path :", AUDIT_TABLE_PATH)

# COMMAND ----------

# ============================================================
# Cell 7 : Verify Audit Log
# ============================================================

audit_log_df = (
    spark.read
    .format("delta")
    .load(AUDIT_TABLE_PATH)
)

print("Audit Log Records :", audit_log_df.count())
print("Audit Log Columns :", len(audit_log_df.columns))

display(audit_log_df)

# COMMAND ----------

# ============================================================
# Cell 8 : Audit Summary
# =====================================================
from pyspark.sql.functions import col
display(
    audit_log_df
    .groupBy("status")
    .count()
    .orderBy(col("count").desc())
)

# COMMAND ----------

# ============================================================
# Cell 9 : Layer-wise Audit Summary
# ============================================================
from pyspark.sql.functions import count, sum
display(
    audit_log_df
    .groupBy("layer")
    .agg(
        count("*").alias("total_runs"),
        sum("records_processed").alias("total_records_processed")
    )
    .orderBy(col("total_records_processed").desc())
)

# COMMAND ----------

# ============================================================
# Cell 10 : Failed Audit Test
# ============================================================

failed_audit_df = create_audit_log(
    pipeline_name="Banking Fraud Pipeline",
    notebook_name="08_Logging_Audit_Framework",
    layer="Silver",
    table_name="test_failure",
    start_time=datetime.now(),
    end_time=datetime.now(),
    status="FAILED",
    records_processed=0,
    error_message="Test failure for audit validation"
)

display(failed_audit_df)

# COMMAND ----------

# ============================================================
# Cell 11 : Write Failed Audit Record
# ============================================================

(
    failed_audit_df
    .write
    .format("delta")
    .mode("append")
    .save(AUDIT_TABLE_PATH)
)

print("Failed Audit Record Written Successfully")

# COMMAND ----------

# ============================================================
# Cell 12 : Verify Audit Records
# ============================================================

audit_log_df = (
    spark.read
    .format("delta")
    .load(AUDIT_TABLE_PATH)
)

print("Total Audit Records :", audit_log_df.count())

display(
    audit_log_df.select(
        "run_id",
        "pipeline_name",
        "layer",
        "table_name",
        "status",
        "records_processed",
        "error_message"
    )
)

# COMMAND ----------

# ============================================================
# Cell 13 : Failure Audit Summary
# ============================================================

failed_runs_df = (
    audit_log_df
    .filter(col("status") == "FAILED")
    .select(
        "run_id",
        "pipeline_name",
        "notebook_name",
        "layer",
        "table_name",
        "records_processed",
        "error_message",
        "start_time",
        "end_time"
    )
)

print("Failed Runs :", failed_runs_df.count())

display(failed_runs_df)

# COMMAND ----------

# ============================================================
# Cell 14 : Overall Audit Status Summary
# ============================================================

audit_status_summary = (
    audit_log_df
    .groupBy("status")
    .agg(
        count("*").alias("run_count"),
        sum("records_processed").alias("records_processed")
    )
    .orderBy("status")
)

display(audit_status_summary)

# COMMAND ----------

# ============================================================
# Cell 15 : Execution Duration
# ============================================================

from pyspark.sql.functions import unix_timestamp

audit_duration_df = (
    audit_log_df
    .withColumn(
        "duration_seconds",
        unix_timestamp("end_time") - unix_timestamp("start_time")
    )
    .select(
        "run_id",
        "pipeline_name",
        "notebook_name",
        "layer",
        "table_name",
        "status",
        "records_processed",
        "duration_seconds"
    )
)

display(audit_duration_df)

# COMMAND ----------

# ============================================================
# Cell 16 : Latest Audit Runs
# ============================================================

display(
    audit_log_df
    .orderBy(col("start_time").desc())
    .select(
        "run_id",
        "pipeline_name",
        "notebook_name",
        "layer",
        "table_name",
        "status",
        "records_processed",
        "start_time",
        "end_time",
        "error_message"
    )
)

# COMMAND ----------

# ============================================================
# Cell 17 : Final Audit Framework Validation
# ============================================================

total_runs = audit_log_df.count()

successful_runs = (
    audit_log_df
    .filter(col("status") == "SUCCESS")
    .count()
)

failed_runs = (
    audit_log_df
    .filter(col("status") == "FAILED")
    .count()
)

total_records = (
    audit_log_df
    .agg(
        sum("records_processed").alias("total_records")
    )
    .collect()[0]["total_records"]
)

print("==============================================")
print("   LOGGING & AUDIT FRAMEWORK VALIDATION")
print("==============================================")
print("Total Audit Runs       :", total_runs)
print("Successful Runs        :", successful_runs)
print("Failed Runs            :", failed_runs)
print("Total Records Processed:", total_records)
print("Audit Table            :", AUDIT_TABLE_PATH)
print("==============================================")

if total_runs > 0:
    print("Audit Framework Status : PASS")
else:
    print("Audit Framework Status : FAIL")

# COMMAND ----------

# ============================================================
# Cell 18 : Cleanup Test Audit Record
# ============================================================

audit_log_df = (
    spark.read
    .format("delta")
    .load(AUDIT_TABLE_PATH)
)

production_audit_df = (
    audit_log_df
    .filter(col("table_name") != "test_failure")
)

(
    production_audit_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(AUDIT_TABLE_PATH)
)

print("Test Audit Record Removed Successfully")

# COMMAND ----------

# ============================================================
# Cell 19 : Final Audit Verification
# ============================================================

final_audit_df = (
    spark.read
    .format("delta")
    .load(AUDIT_TABLE_PATH)
)

print("Final Audit Records :", final_audit_df.count())

display(
    final_audit_df.select(
        "run_id",
        "pipeline_name",
        "notebook_name",
        "layer",
        "table_name",
        "status",
        "records_processed",
        "error_message"
    )
)

# COMMAND ----------

# ============================================================
# Cell 20 : Logging & Audit Framework - Final Status
# ============================================================

print("==============================================")
print("   LOGGING & AUDIT FRAMEWORK")
print("==============================================")
print("Status      : COMPLETE")
print("Audit Path  :", AUDIT_TABLE_PATH)
print("Records     :", final_audit_df.count())
print("==============================================")

# COMMAND ----------

