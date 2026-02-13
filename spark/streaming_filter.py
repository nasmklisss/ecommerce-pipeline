"""
Event Filter and Router
Reads events from raw topic and routes them to specific topics based on type
- Page views → ecommerce.events.page_view
- Purchases → ecommerce.events.purchase
- All processed → ecommerce.events.processed
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json, struct
import sys

sys.path.insert(0, '/opt/spark-apps')
from config import SPARK_APP_NAME, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPICS
from schemas import generic_event_schema


def create_spark_session():
    """Create Spark session with Kafka support"""
    spark = SparkSession.builder \
        .appName(f"{SPARK_APP_NAME}-filter") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def route_events(spark):
    """
    Filter and route events to specific topics
    
    Args:
        spark: SparkSession
    """
    print("=" * 70)
    print("Event Router - Filtering events by type")
    print("=" * 70)
    
    # Read from Kafka
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPICS['RAW_EVENTS']) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse events
    events = df.selectExpr(
        "CAST(key AS STRING) as key",
        "CAST(value AS STRING) as value"
    ).select(
        col("key"),
        from_json(col("value"), generic_event_schema).alias("data")
    ).select(
        col("key"),
        col("data.*")
    )
    
    # Filter page views
    page_views = events.filter(col("event_type") == "page_view") \
        .select(
            col("user_id").alias("key"),
            to_json(struct("*")).alias("value")
        )
    
    # Filter purchases
    purchases = events.filter(col("event_type") == "purchase") \
        .select(
            col("user_id").alias("key"),
            to_json(struct("*")).alias("value")
        )
    
    # All processed events
    processed = events.select(
        col("user_id").alias("key"),
        to_json(struct("*")).alias("value")
    )
    
    print("Starting event routing...")
    
    # Write page views to page_view topic
    query1 = page_views \
        .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", KAFKA_TOPICS['PAGE_VIEWS']) \
        .option("checkpointLocation", "/tmp/spark-checkpoint/page_views") \
        .start()
    
    # Write purchases to purchase topic
    query2 = purchases \
        .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", KAFKA_TOPICS['PURCHASES']) \
        .option("checkpointLocation", "/tmp/spark-checkpoint/purchases") \
        .start()
    
    # Write all processed events
    query3 = processed \
        .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", KAFKA_TOPICS['PROCESSED_EVENTS']) \
        .option("checkpointLocation", "/tmp/spark-checkpoint/processed") \
        .start()
    
    print(f"✓ Routing page views to: {KAFKA_TOPICS['PAGE_VIEWS']}")
    print(f"✓ Routing purchases to: {KAFKA_TOPICS['PURCHASES']}")
    print(f"✓ Routing all events to: {KAFKA_TOPICS['PROCESSED_EVENTS']}")
    print("\nPress Ctrl+C to stop")
    print("=" * 70)
    
    # Wait for termination
    spark.streams.awaitAnyTermination()


def main():
    """Main function"""
    try:
        spark = create_spark_session()
        route_events(spark)
    except KeyboardInterrupt:
        print("\n\nEvent routing stopped by user")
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
