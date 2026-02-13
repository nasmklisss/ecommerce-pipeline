"""
Real-Time Analytics Streaming Job
Processes events from Kafka and calculates real-time metrics:
- Events per minute by type
- Revenue per minute
- Top products by views
- Active users
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, sum as _sum,
    avg, max as _max, min as _min, current_timestamp, expr
)
import sys

sys.path.insert(0, '/opt/spark-apps')
from config import SPARK_APP_NAME, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPICS
from schemas import generic_event_schema


def create_spark_session():
    """Create Spark session with Kafka support"""
    import os
    
    # Windows workaround - suppress HADOOP_HOME warnings
    if os.name == 'nt':  # If running on Windows
        # Create dummy Hadoop directory
        hadoop_home = "C:/hadoop"
        os.makedirs(os.path.join(hadoop_home, "bin"), exist_ok=True)
        os.environ["HADOOP_HOME"] = hadoop_home
        print("✓ Windows detected - HADOOP_HOME set to:", hadoop_home)
    
    spark = SparkSession \
    .builder \
    .appName(f"{SPARK_APP_NAME}-analytics") \
    .config("spark.some.config.option", "some-value") \
    .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


# def process_events(spark):
#     """
#     Process events and calculate real-time analytics
    
#     Args:
#         spark: SparkSession
#     """
#     print("=" * 70)
#     print("Real-Time Analytics Dashboard")
#     print("=" * 70)
    
#     # Read from Kafka
#     df = spark \
#         .readStream \
#         .format("kafka") \
#         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
#         .option("subscribe", KAFKA_TOPICS['RAW_EVENTS']) \
#         .option("startingOffsets", "latest") \
#         .option("failOnDataLoss", "false") \
#         .load()
    
#     # Parse events
#     events = df.selectExpr("CAST(value AS STRING)") \
#         .select(from_json(col("value"), generic_event_schema).alias("data")) \
#         .select("data.*") \
#         .withColumn("event_timestamp", to_timestamp(col("timestamp")))
    
#     # 1. Events per minute by type
#     events_per_minute = events \
#         .withWatermark("event_timestamp", "1 minute") \
#         .groupBy(
#             window(col("event_timestamp"), "1 minute"),
#             col("event_type")
#         ) \
#         .agg(count("*").alias("event_count")) \
#         .select(
#             col("window.start").alias("window_start"),
#             col("window.end").alias("window_end"),
#             col("event_type"),
#             col("event_count")
#         )
    
#     # 2. Revenue per minute (from purchases)
#     purchases = events.filter(col("event_type") == "purchase")
    
#     revenue_per_minute = purchases \
#         .withWatermark("event_timestamp", "1 minute") \
#         .groupBy(window(col("event_timestamp"), "1 minute")) \
#         .agg(
#             _sum("total").alias("total_revenue"),
#             count("*").alias("purchase_count"),
#             avg("total").alias("avg_order_value")
#         ) \
#         .select(
#             col("window.start").alias("window_start"),
#             col("window.end").alias("window_end"),
#             col("total_revenue"),
#             col("purchase_count"),
#             col("avg_order_value")
#         )
    
#     # 3. Top products by page views (last 5 minutes)
#     page_views = events.filter(col("event_type") == "page_view")
    
#     top_products = page_views \
#         .withWatermark("event_timestamp", "1 minute") \
#         .groupBy(
#             window(col("event_timestamp"), "5 minutes", "1 minute"),
#             col("product_name"),
#             col("category")
#         ) \
#         .agg(count("*").alias("view_count")) \
#         .select(
#             col("window.start").alias("window_start"),
#             col("window.end").alias("window_end"),
#             col("product_name"),
#             col("category"),
#             col("view_count")
#         )
    
#     # 4. Active users per minute
#     active_users = events \
#         .withWatermark("event_timestamp", "1 minute") \
#         .groupBy(window(col("event_timestamp"), "1 minute")) \
#         .agg(
#             expr("count(DISTINCT user_id)").alias("active_users"),
#             expr("count(DISTINCT session_id)").alias("active_sessions")
#         ) \
#         .select(
#             col("window.start").alias("window_start"),
#             col("window.end").alias("window_end"),
#             col("active_users"),
#             col("active_sessions")
#         )
    
#     # Start streaming queries
#     print("Starting streaming queries...")
    
#     # Query 1: Events per minute
#     query1 = events_per_minute \
#         .writeStream \
#         .outputMode("append") \
#         .format("console") \
#         .option("truncate", False) \
#         .queryName("events_per_minute") \
#         .start()
    
#     # Query 2: Revenue metrics
#     query2 = revenue_per_minute \
#         .writeStream \
#         .outputMode("append") \
#         .format("console") \
#         .option("truncate", False) \
#         .queryName("revenue_per_minute") \
#         .start()
    
#     # Query 3: Top products
#     query3 = top_products \
#         .writeStream \
#         .outputMode("append") \
#         .format("console") \
#         .option("truncate", False) \
#         .queryName("top_products") \
#         .start()
    
#     # Query 4: Active users
#     query4 = active_users \
#         .writeStream \
#         .outputMode("append") \
#         .format("console") \
#         .option("truncate", False) \
#         .queryName("active_users") \
#         .start()
    
#     print("All queries started. Monitoring metrics...")
#     print("Press Ctrl+C to stop")
    
#     # Wait for all queries
#     spark.streams.awaitAnyTermination()


def main():
    """Main function"""
    try:
        spark = create_spark_session()
        # process_events(spark)
    except KeyboardInterrupt:
        print("\n\nStreaming stopped by user")
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        print("\nStopping Spark session...")
        if 'spark' in locals():
            spark.stop()


if __name__ == "__main__":
    main()
