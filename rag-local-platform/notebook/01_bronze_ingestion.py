"""
Bronze Layer: Raw ingestion from Kafka to Delta Lake
Equivalent to: spark.readStream.table("rag_platform.bronze.documents") on Databricks
"""
import os
import json
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType    
from pyspark.sql.functions import from_json, col, current_timestamp, to_timestamp
import time

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("RAG-Bronze-Local") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "1") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/rag_bronze_checkpoint") \
    .config("spark.sql.streaming.schemaInference", "true") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.LocalLogStore") \
    .config("spark.delta.storage.local.dir", "/tmp/delta_storage") \
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false") \
    .getOrCreate()

# Schema Definition for incoming Kafka messages
schema = StructType([
    StructField("document_id", StringType(), True),
    StructField("content", StringType(), True),
    StructField("metadata", MapType(StringType(), StringType()), Truee),
    StructField("source_type", StringType(), True),
])

print("Spark Session initialized with Delta Lake support.")
print(f"Spark Version: {spark.version}")


# read from kafka
kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "documents") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# Parse the Kafka value as JSON and apply the schema
parsed_stream = kaf 