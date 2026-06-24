# Databricks notebook source

display(
    spark.sql("""
        SELECT *
        FROM workspace.crypto.bronze_crypto_prices
        ORDER BY kafka_timestamp DESC
        LIMIT 20
    """)
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.crypto.silver_crypto_prices AS
SELECT
    parsed.symbol AS symbol,
    CAST(parsed.price AS DOUBLE) AS price,
    CAST(parsed.volume AS DOUBLE) AS volume,
    CAST(parsed.event_time AS TIMESTAMP) AS event_time,
    parsed.source AS source,
    kafka_timestamp,
    ingestion_time,
    topic,
    partition,
    offset
FROM (
    SELECT
        from_json(
            raw_json,
            'symbol STRING, price DOUBLE, volume DOUBLE, event_time STRING, source STRING'
        ) AS parsed,
        kafka_timestamp,
        ingestion_time,
        topic,
        partition,
        offset
    FROM workspace.crypto.bronze_crypto_prices
)
WHERE parsed.symbol IS NOT NULL
  AND parsed.price IS NOT NULL
  AND parsed.volume IS NOT NULL
  AND parsed.event_time IS NOT NULL
""")

# COMMAND ----------

display(
    spark.sql("""
        SELECT *
        FROM workspace.crypto.silver_crypto_prices
        ORDER BY event_time DESC
        LIMIT 20
    """)
)