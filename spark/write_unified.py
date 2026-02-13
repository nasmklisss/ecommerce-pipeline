"""
Unified Database Writer
Writes events and analytics to MongoDB, MySQL, and Redis simultaneously
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, sum as _sum, 
    avg, expr
)
import sys
import os

# Add parent directories to path
sys.path.insert(0, '/opt/spark-apps')
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from spark.config import SPARK_APP_NAME, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPICS
from spark.schemas import generic_event_schema
from databases.config import MONGODB_URI, MONGODB_COLLECTIONS, MYSQL_CONFIG


def create_spark_session():
    """Create Spark session with all database connectors"""
    # Windows workaround
    if os.name == 'nt':
        hadoop_home = "C:/hadoop"
        os.makedirs(os.path.join(hadoop_home, "bin"), exist_ok=True)
        os.environ["HADOOP_HOME"] = hadoop_home
    
    spark = SparkSession.builder \
        .appName(f"{SPARK_APP_NAME}-unified-writer") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0,"
                "mysql:mysql-connector-java:8.0.33") \
        .config("spark.mongodb.write.connection.uri", MONGODB_URI) \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_unified(spark):
    """
    Read events from Kafka and write to all databases
    """
    print("=" * 70)
    print("UNIFIED DATABASE WRITER")
    print("=" * 70)
    print(f"Source: Kafka - {KAFKA_TOPICS['RAW_EVENTS']}")
    print(f"Targets:")
    print(f"  1. MongoDB - Raw events")
    print(f"  2. MySQL - Analytics tables")
    print(f"  3. Redis - Real-time cache")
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
    
    # ========== MONGODB: Raw Events ==========
    def write_to_mongodb_batch(batch_df, batch_id):
        """Write raw events to MongoDB"""
        if batch_df.isEmpty():
            return
        
        try:
            batch_df.write \
                .format("mongodb") \
                .mode("append") \
                .option("database", "ecommerce") \
                .option("collection", MONGODB_COLLECTIONS['RAW_EVENTS']) \
                .save()
            print(f"[MongoDB] Batch {batch_id}: ✓ Wrote {batch_df.count()} events")
        except Exception as e:
            print(f"[MongoDB] Batch {batch_id}: ✗ Error - {e}")
    
    # ========== MYSQL: Analytics ==========
    jdbc_url = f"jdbc:mysql://{MYSQL_CONFIG['host']}:{MYSQL_CONFIG['port']}/{MYSQL_CONFIG['database']}"
    jdbc_props = {
        "user": MYSQL_CONFIG['user'],
        "password": MYSQL_CONFIG['password'],
        "driver": "com.mysql.cj.jdbc.Driver"
    }
    
    # Event summary aggregation
    event_summary = events \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(
            window(col("event_timestamp"), "1 minute"),
            col("event_type")
        ) \
        .agg(count("*").alias("event_count")) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("event_type"),
            col("event_count")
        )
    
    def write_to_mysql_batch(batch_df, batch_id):
        """Write analytics to MySQL"""
        if batch_df.isEmpty():
            return
        
        try:
            batch_df.write \
                .jdbc(jdbc_url, "event_summary", mode="append", properties=jdbc_props)
            print(f"[MySQL] Batch {batch_id}: ✓ Wrote {batch_df.count()} analytics records")
        except Exception as e:
            print(f"[MySQL] Batch {batch_id}: ✗ Error - {e}")
    
    # ========== REDIS: Real-time Cache ==========
    event_counts = events \
        .withWatermark("event_timestamp", "30 seconds") \
        .groupBy(
            window(col("event_timestamp"), "1 minute"),
            col("event_type")
        ) \
        .agg(count("*").alias("count")) \
        .select(col("event_type"), col("count"))
    
    def write_to_redis_batch(batch_df, batch_id):
        """Cache metrics in Redis"""
        if batch_df.isEmpty():
            return
        
        try:
            from databases.redis_utils import RedisConnection
            redis_conn = RedisConnection()
            if redis_conn.connect():
                for row in batch_df.collect():
                    redis_conn.cache_event_count(row['event_type'], row['count'], ttl=60)
                redis_conn.close()
                print(f"[Redis] Batch {batch_id}: ✓ Cached {batch_df.count()} metrics")
        except Exception as e:
            print(f"[Redis] Batch {batch_id}: ✗ Error - {e}")
    
    # Start all streaming queries
    print("\nStarting unified database writers...")
    print()
    
    # MongoDB writer
    query_mongo = events \
        .writeStream \
        .foreachBatch(write_to_mongodb_batch) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/unified-mongodb") \
        .start()
    print("✓ MongoDB writer started")
    
    # MySQL writer
    query_mysql = event_summary \
        .writeStream \
        .foreachBatch(write_to_mysql_batch) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/unified-mysql") \
        .start()
    print("✓ MySQL writer started")
    
    # Redis writer
    query_redis = event_counts \
        .writeStream \
        .foreachBatch(write_to_redis_batch) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/unified-redis") \
        .start()
    print("✓ Redis writer started")
    
    print()
    print("=" * 70)
    print("All writers active - data flowing to all databases!")
    print("Press Ctrl+C to stop")
    print("=" * 70)
    print()
    
    # Wait for termination
    spark.streams.awaitAnyTermination()


def main():
    """Main function"""
    try:
        spark = create_spark_session()
        write_unified(spark)
    except KeyboardInterrupt:
        print("\n\n" + "=" * 70)
        print("Unified writer stopped by user")
        print("=" * 70)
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
