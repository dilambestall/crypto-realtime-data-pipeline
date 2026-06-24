# Databricks notebook source

display(
    spark.sql("""
        SELECT *
        FROM workspace.crypto.silver_crypto_prices
        ORDER BY event_time DESC
        LIMIT 20
    """)
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.crypto.gold_crypto_price_latest AS
SELECT
    symbol,
    price AS latest_price,
    volume AS latest_volume,
    event_time AS latest_event_time,
    source,
    current_timestamp() AS updated_at
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY symbol
            ORDER BY event_time DESC, kafka_timestamp DESC, offset DESC
        ) AS rn
    FROM workspace.crypto.silver_crypto_prices
)
WHERE rn = 1
""")

# COMMAND ----------

display(
    spark.sql("""
        SELECT *
        FROM workspace.crypto.gold_crypto_price_latest
        ORDER BY symbol
    """)
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.crypto.gold_crypto_price_1m AS
SELECT
    symbol,
    date_trunc('minute', event_time) AS minute_time,
    COUNT(*) AS trade_count,
    AVG(price) AS avg_price,
    MIN(price) AS min_price,
    MAX(price) AS max_price,
    SUM(volume) AS total_volume,
    MAX(event_time) AS latest_event_time,
    current_timestamp() AS updated_at
FROM workspace.crypto.silver_crypto_prices
GROUP BY
    symbol,
    date_trunc('minute', event_time)
""")

# COMMAND ----------

display(
    spark.sql("""
        SELECT *
        FROM workspace.crypto.gold_crypto_price_1m
        ORDER BY minute_time DESC, symbol
        LIMIT 50
    """)
)