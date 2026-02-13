"""
MySQL Writer - Spark Streaming Job
Writes aggregated analytics from Kafka to MySQL tables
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
from databases.config import MYSQL_CONFIG


def create_spark_session():
    """Create Spark session with MySQL support"""
    # Windows workaround
    if os.name == 'nt':
        hadoop_home = "C:/tmp/hadoop"
        os.makedirs(os.path.join(hadoop_home, "bin"), exist_ok=True)
        os.environ["HADOOP_HOME"] = hadoop_home
    
    spark = SparkSession.builder \
        .appName(f"{SPARK_APP_NAME}-mysql-writer") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "mysql:mysql-connector-java:8.0.33") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_jdbc_url():
    """Get MySQL JDBC URL"""
    return f"jdbc:mysql://{MYSQL_CONFIG['host']}:{MYSQL_CONFIG['port']}/{MYSQL_CONFIG['database']}"


def write_to_mysql(spark):
    """
    Read events from Kafka, aggregate, and write to MySQL
    """
    print("=" * 70)
    print("MySQL Writer - Streaming Analytics to MySQL")
    print("=" * 70)
    print(f"Source: {KAFKA_TOPICS['RAW_EVENTS']}")
    print(f"Target: MySQL - {MYSQL_CONFIG['database']}")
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
    
    # 1. Event Summary - Events per minute by type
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
    
    # 2. Revenue Metrics - Purchase aggregations
    purchases = events.filter(col("event_type") == "purchase")
    
    revenue_metrics = purchases \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(window(col("event_timestamp"), "1 minute")) \
        .agg(
            _sum("total").alias("total_revenue"),
            count("*").alias("purchase_count"),
            avg("total").alias("avg_order_value")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("total_revenue"),
            col("purchase_count"),
            col("avg_order_value")
        )
    
    # 3. Top Products - Most viewed products
    page_views = events.filter(col("event_type") == "page_view")
    
    top_products = page_views \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(
            window(col("event_timestamp"), "5 minutes", "1 minute"),
            col("product_name"),
            col("category")
        ) \
        .agg(count("*").alias("view_count")) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("product_name"),
            col("category"),
            col("view_count")
        )
    
    # 4. Active Users - Unique users per minute
    active_users = events \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(window(col("event_timestamp"), "1 minute")) \
        .agg(
            expr("count(DISTINCT user_id)").alias("active_users"),
            expr("count(DISTINCT session_id)").alias("active_sessions")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("active_users"),
            col("active_sessions")
        )
    
    # JDBC properties
    jdbc_properties = {
        "user": MYSQL_CONFIG['user'],
        "password": MYSQL_CONFIG['password'],
        "driver": "com.mysql.cj.jdbc.Driver"
    }
    
    jdbc_url = get_jdbc_url()
    
    # Write functions
    def write_event_summary(batch_df, batch_id):
        """Write event summary to MySQL"""
        if not batch_df.isEmpty():
            batch_df.write \
                .jdbc(jdbc_url, "event_summary", mode="append", properties=jdbc_properties)
            print(f"[Batch {batch_id}] ✓ Wrote {batch_df.count()} event summary records")
    
    def write_revenue_metrics(batch_df, batch_id):
        """Write revenue metrics to MySQL"""
        if not batch_df.isEmpty():
            batch_df.write \
                .jdbc(jdbc_url, "revenue_metrics", mode="append", properties=jdbc_properties)
            print(f"[Batch {batch_id}] ✓ Wrote {batch_df.count()} revenue metric records")
    
    def write_top_products(batch_df, batch_id):
        """Write top products to MySQL"""
        if not batch_df.isEmpty():
            batch_df.write \
                .jdbc(jdbc_url, "top_products", mode="append", properties=jdbc_properties)
            print(f"[Batch {batch_id}] ✓ Wrote {batch_df.count()} top product records")
    
    def write_active_users(batch_df, batch_id):
        """Write active users to MySQL"""
        if not batch_df.isEmpty():
            batch_df.write \
                .jdbc(jdbc_url, "active_users", mode="append", properties=jdbc_properties)
            print(f"[Batch {batch_id}] ✓ Wrote {batch_df.count()} active user records")
    
    # Start streaming queries
    print("Starting MySQL writers...")
    
    query1 = event_summary \
        .writeStream \
        .foreachBatch(write_event_summary) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/mysql-event-summary") \
        .start()
    
    query2 = revenue_metrics \
        .writeStream \
        .foreachBatch(write_revenue_metrics) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/mysql-revenue") \
        .start()
    
    query3 = top_products \
        .writeStream \
        .foreachBatch(write_top_products) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/mysql-products") \
        .start()
    
    query4 = active_users \
        .writeStream \
        .foreachBatch(write_active_users) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/mysql-users") \
        .start()
    
    print("✓ All MySQL writers started")
    print("Writing analytics to MySQL tables...")
    print("Press Ctrl+C to stop")
    print("=" * 70)
    
    # Wait for termination
    spark.streams.awaitAnyTermination()


def main():
    """Main function"""
    try:
        spark = create_spark_session()
        write_to_mysql(spark)
    except KeyboardInterrupt:
        print("\n\nMySQL writer stopped by user")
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
