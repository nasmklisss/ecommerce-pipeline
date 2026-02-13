"""
Redis Writer - Spark Streaming Job
Caches real-time metrics from Kafka to Redis
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, sum as _sum, 
    avg, expr, collect_list
)
import sys
import os

# Add parent directories to path
sys.path.insert(0, '/opt/spark-apps')
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from spark.config import SPARK_APP_NAME, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPICS
from spark.schemas import generic_event_schema


def create_spark_session():
    """Create Spark session"""
    # Windows workaround
    if os.name == 'nt':
        hadoop_home = "C:/tmp/hadoop"
        os.makedirs(os.path.join(hadoop_home, "bin"), exist_ok=True)
        os.environ["HADOOP_HOME"] = hadoop_home
    
    spark = SparkSession.builder \
        .appName(f"{SPARK_APP_NAME}-redis-writer") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_to_redis(spark):
    """
    Read events from Kafka, aggregate, and cache in Redis
    """
    print("=" * 70)
    print("Redis Writer - Caching Real-Time Metrics")
    print("=" * 70)
    print(f"Source: {KAFKA_TOPICS['RAW_EVENTS']}")
    print(f"Target: Redis cache")
    print("=" * 70)
    
    # Read from Kafka
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPICS['RAW_EVENTS']) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Parse events
    events = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), generic_event_schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_timestamp", to_timestamp(col("timestamp")))
    
    # 1. Event counts by type (1-minute window)
    event_counts = events \
        .withWatermark("event_timestamp", "30 seconds") \
        .groupBy(
            window(col("event_timestamp"), "1 minute"),
            col("event_type")
        ) \
        .agg(count("*").alias("count")) \
        .select(
            col("event_type"),
            col("count")
        )
    
    # 2. Revenue metrics (1-minute window)
    purchases = events.filter(col("event_type") == "purchase")
    
    revenue = purchases \
        .withWatermark("event_timestamp", "30 seconds") \
        .groupBy(window(col("event_timestamp"), "1 minute")) \
        .agg(
            _sum("total").alias("total_revenue"),
            count("*").alias("purchase_count")
        ) \
        .select(
            col("total_revenue"),
            col("purchase_count")
        )
    
    # 3. Active users (1-minute window)
    active_users = events \
        .withWatermark("event_timestamp", "30 seconds") \
        .groupBy(window(col("event_timestamp"), "1 minute")) \
        .agg(
            expr("count(DISTINCT user_id)").alias("active_users"),
            expr("count(DISTINCT session_id)").alias("active_sessions")
        ) \
        .select(
            col("active_users"),
            col("active_sessions")
        )
    
    # 4. Top products (5-minute window)
    page_views = events.filter(col("event_type") == "page_view")
    
    top_products = page_views \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(
            window(col("event_timestamp"), "5 minutes", "1 minute"),
            col("product_name")
        ) \
        .agg(count("*").alias("views")) \
        .select(
            col("product_name"),
            col("views")
        )
    
    # Write to Redis using foreachBatch
    def cache_event_counts(batch_df, batch_id):
        """Cache event counts to Redis"""
        if batch_df.isEmpty():
            return
        
        try:
            from databases.redis_utils import RedisConnection
            redis_conn = RedisConnection()
            if redis_conn.connect():
                for row in batch_df.collect():
                    redis_conn.cache_event_count(
                        row['event_type'],
                        row['count'],
                        ttl=60  # 1 minute TTL
                    )
                redis_conn.close()
                print(f"[Batch {batch_id}] ✓ Cached {batch_df.count()} event counts to Redis")
        except Exception as e:
            print(f"[Batch {batch_id}] ✗ Error caching event counts: {e}")
    
    def cache_revenue(batch_df, batch_id):
        """Cache revenue metrics to Redis"""
        if batch_df.isEmpty():
            return
        
        try:
            from databases.redis_utils import RedisConnection
            redis_conn = RedisConnection()
            if redis_conn.connect():
                for row in batch_df.collect():
                    redis_conn.cache_revenue(
                        float(row['total_revenue']) if row['total_revenue'] else 0.0,
                        ttl=60
                    )
                redis_conn.close()
                print(f"[Batch {batch_id}] ✓ Cached revenue to Redis")
        except Exception as e:
            print(f"[Batch {batch_id}] ✗ Error caching revenue: {e}")
    
    def cache_active_users_metric(batch_df, batch_id):
        """Cache active users to Redis"""
        if batch_df.isEmpty():
            return
        
        try:
            from databases.redis_utils import RedisConnection
            redis_conn = RedisConnection()
            if redis_conn.connect():
                for row in batch_df.collect():
                    redis_conn.cache_active_users(
                        int(row['active_users']) if row['active_users'] else 0,
                        int(row['active_sessions']) if row['active_sessions'] else 0,
                        ttl=60
                    )
                redis_conn.close()
                print(f"[Batch {batch_id}] ✓ Cached active users to Redis")
        except Exception as e:
            print(f"[Batch {batch_id}] ✗ Error caching active users: {e}")
    
    def cache_top_products_metric(batch_df, batch_id):
        """Cache top products to Redis"""
        if batch_df.isEmpty():
            return
        
        try:
            from databases.redis_utils import RedisConnection
            redis_conn = RedisConnection()
            if redis_conn.connect():
                # Convert to list of dicts
                products = [
                    {"product": row['product_name'], "views": int(row['views'])}
                    for row in batch_df.collect()
                ]
                # Sort and take top 10
                products_sorted = sorted(products, key=lambda x: x['views'], reverse=True)[:10]
                redis_conn.cache_top_products(products_sorted, ttl=60)
                redis_conn.close()
                print(f"[Batch {batch_id}] ✓ Cached {len(products_sorted)} top products to Redis")
        except Exception as e:
            print(f"[Batch {batch_id}] ✗ Error caching top products: {e}")
    
    # Start streaming queries
    print("Starting Redis cache writers...")
    
    query1 = event_counts \
        .writeStream \
        .foreachBatch(cache_event_counts) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/redis-event-counts") \
        .start()
    
    query2 = revenue \
        .writeStream \
        .foreachBatch(cache_revenue) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/redis-revenue") \
        .start()
    
    query3 = active_users \
        .writeStream \
        .foreachBatch(cache_active_users_metric) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/redis-users") \
        .start()
    
    query4 = top_products \
        .writeStream \
        .foreachBatch(cache_top_products_metric) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/redis-products") \
        .start()
    
    print("✓ All Redis cache writers started")
    print("Caching real-time metrics to Redis...")
    print("Press Ctrl+C to stop")
    print("=" * 70)
    
    # Wait for termination
    spark.streams.awaitAnyTermination()


def main():
    """Main function"""
    try:
        spark = create_spark_session()
        write_to_redis(spark)
    except KeyboardInterrupt:
        print("\n\nRedis writer stopped by user")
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
