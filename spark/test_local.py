#!/usr/bin/env python3
"""
Local Spark Streaming Test
Run Spark streaming jobs locally for testing without Docker
"""

import sys
import os
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# Add current directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def create_local_spark():
    """Create local Spark session"""
    spark = SparkSession.builder \
        .appName("ecommerce-local-test") \
        .master("local[*]") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def test_basic_streaming():
    """Test basic Kafka consumption"""
    print("=" * 70)
    print("Testing Basic Kafka Streaming")
    print("=" * 70)
    
    spark = create_local_spark()
    
    # Simple schema
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("total", DoubleType(), True)
    ])
    
    try:
        # Read from Kafka
        df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "ecommerce.events.raw") \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parse JSON
        events = df.selectExpr("CAST(value AS STRING)") \
            .select(from_json(col("value"), schema).alias("data")) \
            .select("data.*")
        
        # Display
        query = events \
            .writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", False) \
            .start()
        
        print("\n✓ Streaming started successfully!")
        print("Waiting for events from Kafka...")
        print("Make sure producer is running: cd kafka && python producer.py")
        print("\nPress Ctrl+C to stop\n")
        
        query.awaitTermination()
        
    except Exception as e:
        print(f"\n✗ Error: {e}")
        print("\nMake sure:")
        print("  1. Kafka is running: docker-compose up -d")
        print("  2. Topic exists: cd kafka && python topic_manager.py list")
        print("  3. Producer is sending: cd kafka && python producer.py")
        return False
    finally:
        spark.stop()
    
    return True


def test_aggregation():
    """Test simple aggregations"""
    print("=" * 70)
    print("Testing Aggregations")
    print("=" * 70)
    
    spark = create_local_spark()
    
    schema = StructType([
        StructField("event_type", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("product_name", StringType(), True)
    ])
    
    try:
        df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "ecommerce.events.raw") \
            .option("startingOffsets", "latest") \
            .load()
        
        events = df.selectExpr("CAST(value AS STRING)") \
            .select(from_json(col("value"), schema).alias("data")) \
            .select("data.*") \
            .withColumn("event_timestamp", to_timestamp(col("timestamp")))
        
        # Count events per minute by type
        aggregated = events \
            .withWatermark("event_timestamp", "1 minute") \
            .groupBy(
                window(col("event_timestamp"), "1 minute"),
                col("event_type")
            ) \
            .agg(count("*").alias("event_count")) \
            .select(
                col("window.start"),
                col("window.end"),
                col("event_type"),
                col("event_count")
            )
        
        query = aggregated \
            .writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", False) \
            .start()
        
        print("\n✓ Aggregation streaming started!")
        print("Showing event counts per minute...")
        print("\nPress Ctrl+C to stop\n")
        
        query.awaitTermination()
        
    except Exception as e:
        print(f"\n✗ Error: {e}")
        return False
    finally:
        spark.stop()
    
    return True


def main():
    """Main function"""
    parser = argparse.ArgumentParser(description='Test Spark streaming locally')
    parser.add_argument('--test', choices=['basic', 'aggregate'], default='basic',
                      help='Test to run')
    
    args = parser.parse_args()
    
    print("\n🔥 Local Spark Streaming Test\n")
    
    if args.test == 'basic':
        success = test_basic_streaming()
    else:
        success = test_aggregation()
    
    if success:
        print("\n✓ Test completed successfully!\n")
    else:
        print("\n✗ Test failed. Check errors above.\n")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nTest stopped by user\n")
