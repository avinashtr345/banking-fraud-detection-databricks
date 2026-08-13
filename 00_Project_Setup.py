# Databricks notebook source
# Databricks notebook source
# ================================================================
# Project      : Banking Fraud Detection Platform
# Notebook     : 00_Project_Setup
# Layer        : Project Initialization
# Author       : Avinash Tripathi
# Platform     : Databricks Community Edition
# Language     : PySpark
# ================================================================

# COMMAND ----------

# COMMAND ----------

# ----------------------------
# Project Configuration
# ----------------------------

CATALOG = "workspace"
SCHEMA = "default"
VOLUME = "banking_fraud_datalake"

BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

print(BASE_PATH)

# COMMAND ----------

# COMMAND ----------

# -------------------------------------
# Project Paths
# -------------------------------------

SOURCE_PATH = f"{BASE_PATH}/source"
LANDING_PATH = f"{BASE_PATH}/landing"
BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH = f"{BASE_PATH}/gold"
ARCHIVE_PATH = f"{BASE_PATH}/archive"
BAD_RECORD_PATH = f"{BASE_PATH}/bad_records"
LOG_PATH = f"{BASE_PATH}/logs"
CHECKPOINT_PATH = f"{BASE_PATH}/checkpoints"
CONFIG_PATH = f"{BASE_PATH}/config"

# COMMAND ----------

# COMMAND ----------

print("Base Path       :", BASE_PATH)
print("Source Path     :", SOURCE_PATH)
print("Landing Path    :", LANDING_PATH)
print("Bronze Path     :", BRONZE_PATH)
print("Silver Path     :", SILVER_PATH)
print("Gold Path       :", GOLD_PATH)
print("Archive Path    :", ARCHIVE_PATH)
print("Bad Record Path :", BAD_RECORD_PATH)
print("Log Path        :", LOG_PATH)
print("Checkpoint Path :", CHECKPOINT_PATH)
print("Config Path     :", CONFIG_PATH)

# COMMAND ----------

# COMMAND ----------

# -------------------------------------
# Create Project Folder Structure
# -------------------------------------

def create_project_folders():

    folders = [
        SOURCE_PATH,
        LANDING_PATH,
        BRONZE_PATH,
        SILVER_PATH,
        GOLD_PATH,
        ARCHIVE_PATH,
        BAD_RECORD_PATH,
        LOG_PATH,
        CHECKPOINT_PATH,
        CONFIG_PATH
    ]

    for folder in folders:
        dbutils.fs.mkdirs(folder)
        print(f"Created : {folder}")

    print("\nProject folder structure created successfully.")

# COMMAND ----------

# COMMAND ----------

create_project_folders()

# COMMAND ----------

# COMMAND ----------

display(dbutils.fs.ls(BASE_PATH))

# COMMAND ----------

