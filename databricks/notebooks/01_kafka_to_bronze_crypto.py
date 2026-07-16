# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
kafka_bootstrap_servers = dbutils.secrets.get(
    scope="crypto-secrets",
    key="CONFLUENT_BOOTSTRAP_SERVERS"
)

kafka_topic = dbutils.secrets.get(
    scope="crypto-secrets",
    key="CONFLUENT_TOPIC"
)

kafka_api_key = dbutils.secrets.get(
    scope="crypto-secrets",
    key="CONFLUENT_API_KEY"
)

kafka_api_secret = dbutils.secrets.get(
    scope="crypto-secrets",
    key="CONFLUENT_API_SECRET"
)

kafka_jaas_config = (
    'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{kafka_api_key}" '
    f'password="{kafka_api_secret}";'
)

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp

for s in spark.streams.active:
    s.stop()

kafka_raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .option("subscribe", kafka_topic)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", kafka_jaas_config)
    .load()
)

bronze_df = (
    kafka_raw_df
    .select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("message_key"),
        col("value").cast("string").alias("raw_json"),
        current_timestamp().alias("ingestion_time")
    )
)

query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        "/Volumes/workspace/crypto/checkpoints/bronze_crypto_prices_kafka_v2"
    )
    .trigger(availableNow=True)
    .toTable("workspace.crypto.bronze_crypto_prices")
)

# COMMAND ----------

display(
    spark.sql("""
        SELECT *
        FROM workspace.crypto.bronze_crypto_prices
        ORDER BY kafka_timestamp DESC
        LIMIT 20
    """)
)
