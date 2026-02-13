"""
Basic Spark Streaming Job
Consumes events from Kafka and displays them
This is a starter job to verify Spark-Kafka integration
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StringType
import sys

# Import local config
sys.path.insert(0, '/opt/spark-apps')
from config import (
    SPARK_APP_NAME, 
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPICS,
    STREAMING_BATCH_INTERVAL
)
from schemas import generic_event_schema


def create_spark_session():
    """Create Spark session with Kafka support"""
    spark = SparkSession.builder \
        .appName(f"{SPARK_APP_NAME}-basic") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    # Set log level
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def consume_events(spark):
    """
    Consume events from Kafka and display them
    
    Args:
        spark: SparkSession
    """
    print(f"Starting Spark Streaming from Kafka...")
    print(f"Topic: {KAFKA_TOPICS['RAW_EVENTS']}")
    print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    print("=" * 70)
    
    # Read from Kafka
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPICS['RAW_EVENTS']) \
        .option("startingOffsets", "earliest") \
        .load()
    
    # Kafka messages come as binary, convert to string
    events = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
    
    # Parse JSON
    parsed_events = events.select(
        col("key"),
        from_json(col("value"), generic_event_schema).alias("data")
    ).select("key", "data.*")
    
    # Convert timestamp string to timestamp type
    parsed_events = parsed_events.withColumn(
        "event_timestamp",
        to_timestamp(col("timestamp"))
    )
    
    # Write to console for monitoring
    query = parsed_events \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", False) \
        .start()
    
    print("Streaming started. Waiting for events...")
    print("Press Ctrl+C to stop")
    print("=" * 70)
    
    query.awaitTermination()


def main():
    """Main function"""
    try:
        spark = create_spark_session()
        consume_events(spark)
    except KeyboardInterrupt:
        print("\n\nStreaming stopped by user")
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        print("\nStopping Spark session...")
        spark.stop()


if __name__ == "__main__":
    main()
