# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
print("serverless compute check")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS control;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS control.ingestion_watermark (
# MAGIC   ticker STRING NOT NULL,
# MAGIC   last_successful_trade_date DATE,
# MAGIC   last_run_timestamp TIMESTAMP
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO control.ingestion_watermark VALUES
# MAGIC   ('AAPL', DATE('2026-08-01'), TIMESTAMP('2026-08-01 06:00:00')),
# MAGIC   ('MSFT', DATE('2026-08-01'), TIMESTAMP('2026-08-01 06:00:00')),
# MAGIC   ('GOOGL', NULL, NULL);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM control.ingestion_watermark;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY control.ingestion_watermark;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL control.ingestion_watermark;

# COMMAND ----------

# MAGIC    %sql
# MAGIC    UPDATE control.ingestion_watermark
# MAGIC    SET last_successful_trade_date = NULL, last_run_timestamp = NULL
# MAGIC    WHERE ticker IN ('AAPL', 'MSFT');

# COMMAND ----------

# MAGIC    %sql
# MAGIC    SELECT * FROM control.ingestion_watermark ORDER BY ticker;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS control.pipeline_run_log (
# MAGIC   run_id STRING,
# MAGIC   stage STRING,
# MAGIC   rows_in LONG,
# MAGIC   rows_out LONG,
# MAGIC   rows_rejected LONG,
# MAGIC   started_at TIMESTAMP,
# MAGIC   ended_at TIMESTAMP,
# MAGIC   status STRING
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE control.ingestion_watermark
# MAGIC SELECT ticker,
# MAGIC        MAX(last_successful_trade_date),
# MAGIC        MAX(last_run_timestamp)
# MAGIC FROM control.ingestion_watermark
# MAGIC GROUP BY ticker;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY control.ingestion_watermark;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS row_count, COUNT(DISTINCT ticker) AS tickers
# MAGIC FROM control.ingestion_watermark;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW control.pipeline_run_log_latest AS
# MAGIC SELECT run_id, stage, rows_in, rows_out, rows_rejected, started_at, ended_at, status
# MAGIC FROM (
# MAGIC   SELECT *,
# MAGIC          ROW_NUMBER() OVER (PARTITION BY run_id, stage ORDER BY ended_at DESC) AS rn
# MAGIC   FROM control.pipeline_run_log
# MAGIC )
# MAGIC WHERE rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM control.pipeline_run_log_latest

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM control.pipeline_run_log

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM control.pipeline_run_log;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT MAX(trade_date) FROM silver.stock_prices_clean;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ticker, last_successful_trade_date FROM control.ingestion_watermark ORDER BY ticker;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE control.ingestion_watermark_dedup AS
# MAGIC SELECT ticker,
# MAGIC        MAX(last_successful_trade_date) AS last_successful_trade_date,
# MAGIC        MAX(last_run_timestamp) AS last_run_timestamp
# MAGIC FROM control.ingestion_watermark
# MAGIC GROUP BY ticker;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS tickers,
# MAGIC        MIN(last_successful_trade_date) AS oldest,
# MAGIC        MAX(last_successful_trade_date) AS newest
# MAGIC FROM control.ingestion_watermark;

# COMMAND ----------


DELETE FROM control.ingestion_watermark;



# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO control.ingestion_watermark
# MAGIC SELECT ticker, last_successful_trade_date, last_run_timestamp
# MAGIC FROM control.ingestion_watermark_dedup;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE control.ingestion_watermark_dedup;