# Databricks notebook source
# ================================================================
# Project      : Banking Fraud Detection Platform
# Notebook     : config
# Purpose      : Central Configuration
# Author       : Avinash Tripathi
# Platform     : Databricks Community Edition
# ================================================================

# COMMAND ----------

# ============================================================
# Unity Catalog Configuration
# ============================================================

CATALOG = "workspace"
SCHEMA = "default"
VOLUME = "banking_fraud_datalake"

BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# COMMAND ----------

# ============================================================
# Data Lake Paths
# ============================================================

SOURCE_PATH = f"{BASE_PATH}/source"
LANDING_PATH = f"{BASE_PATH}/landing"
BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH = f"{BASE_PATH}/gold"
ARCHIVE_PATH = f"{BASE_PATH}/archive"
BAD_RECORD_PATH = f"{BASE_PATH}/bad_records"
CHECKPOINT_PATH = f"{BASE_PATH}/checkpoints"
LOG_PATH = f"{BASE_PATH}/logs"
CONFIG_PATH = f"{BASE_PATH}/config"

# COMMAND ----------

# ============================================================
# PostgreSQL (Neon) Configuration
# ============================================================
POSTGRES_HOST = "<YOUR_NEON_HOST>"
POSTGRES_PORT = "5432"
POSTGRES_DATABASE = "neondb"
POSTGRES_SCHEMA = "fraud_detection"

POSTGRES_USER = "<YOUR_POSTGRES_USER>"
POSTGRES_PASSWORD = "<YOUR_POSTGRES_PASSWORD>"
# COMMAND ----------

# ============================================================
# JDBC Configuration
# ============================================================

JDBC_URL = (
    f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DATABASE}"
)

JDBC_DRIVER = "org.postgresql.Driver"

# COMMAND ----------

# ============================================================
# Source Tables
# ============================================================
CUSTOMERS_TABLE = "fraud_detection.customers"
ACCOUNTS_TABLE = "fraud_detection.accounts"
CARDS_TABLE = "fraud_detection.cards"
LOANS_TABLE = "fraud_detection.loans"
EMPLOYEES_TABLE = "fraud_detection.employees"
BRANCHES_TABLE = "fraud_detection.branches"
TRANSACTIONS_TABLE = "fraud_detection.transactions"
ATM_TRANSACTIONS_TABLE = "fraud_detection.atm_transactions"
ONLINE_TRANSACTIONS_TABLE = "fraud_detection.online_transactions"
FRAUD_ALERTS_TABLE = "fraud_detection.fraud_alerts"

# COMMAND ----------

# ============================================================
# Fraud Detection Parameters
# ============================================================

HIGH_RISK_AMOUNT = 50000
VERY_HIGH_RISK_AMOUNT = 100000
MAX_DAILY_TRANSACTIONS = 10
MAX_LOGIN_ATTEMPTS = 5

# COMMAND ----------

print("=" * 60)
print("Configuration Loaded Successfully")
print("=" * 60)

print("Host       :", POSTGRES_HOST)
print("Port       :", POSTGRES_PORT)
print("Database   :", POSTGRES_DATABASE)
print("Schema     :", POSTGRES_SCHEMA)

print("JDBC URL   :", JDBC_URL)

print()

print("Landing    :", LANDING_PATH)
print("Bronze     :", BRONZE_PATH)
print("Silver     :", SILVER_PATH)
print("Gold       :", GOLD_PATH)

# COMMAND ----------

