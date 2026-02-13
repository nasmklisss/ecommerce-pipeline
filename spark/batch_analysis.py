"""
Batch Processing Job
Analyzes historical data from saved events
Useful for:
- Daily/weekly reports
- Historical trend analysis
- Data quality checks
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as _sum, avg, max as _max, 
    date_format, to_date, hour, dayofweek
)
import sys
import json


def create_spark_session():
    """Create Spark session for batch processing"""
    spark = SparkSession.builder \
        .appName("ecommerce-batch-analysis") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def analyze_events(spark, file_path="../data_generator/sample_events.jsonl"):
    """
    Analyze historical events from file
    
    Args:
        spark: SparkSession
        file_path: Path to JSONL file with events
    """
    print("=" * 70)
    print("Batch Analysis - Historical Events")
    print("=" * 70)
    print(f"Reading from: {file_path}\n")
    
    # Read JSONL file
    df = spark.read.json(file_path)
    
    print(f"Total events: {df.count()}\n")
    
    # Convert timestamp
    df = df.withColumn("event_date", to_date(col("timestamp"))) \
           .withColumn("event_hour", hour(col("timestamp")))
    
    # 1. Events by type
    print("📊 Events by Type:")
    print("-" * 70)
    df.groupBy("event_type") \
        .agg(count("*").alias("count")) \
        .orderBy(col("count").desc()) \
        .show(truncate=False)
    
    # 2. Revenue analysis (purchases only)
    purchases = df.filter(col("event_type") == "purchase")
    
    if purchases.count() > 0:
        print("\n💰 Revenue Analysis:")
        print("-" * 70)
        purchases.agg(
            count("*").alias("total_orders"),
            _sum("total").alias("total_revenue"),
            avg("total").alias("avg_order_value"),
            _max("total").alias("max_order"),
            _sum("subtotal").alias("subtotal"),
            _sum("tax").alias("tax"),
            _sum("shipping").alias("shipping")
        ).show(truncate=False)
        
        # Revenue by payment method
        print("\n💳 Revenue by Payment Method:")
        print("-" * 70)
        purchases.groupBy("payment_method") \
            .agg(
                count("*").alias("orders"),
                _sum("total").alias("revenue")
            ) \
            .orderBy(col("revenue").desc()) \
            .show(truncate=False)
    
    # 3. Top products (page views)
    page_views = df.filter(col("event_type") == "page_view")
    
    if page_views.count() > 0:
        print("\n🔥 Top 10 Products by Views:")
        print("-" * 70)
        page_views.groupBy("product_name", "category", "price") \
            .agg(count("*").alias("views")) \
            .orderBy(col("views").desc()) \
            .limit(10) \
            .show(truncate=False)
    
    # 4. User activity
    print("\n👥 User Activity:")
    print("-" * 70)
    df.groupBy("user_id") \
        .agg(
            count("*").alias("total_events"),
            count(col("session_id")).alias("sessions")
        ) \
        .agg(
            count("*").alias("total_users"),
            avg("total_events").alias("avg_events_per_user"),
            _max("total_events").alias("max_events_per_user")
        ) \
        .show(truncate=False)
    
    # 5. Hourly distribution
    print("\n⏰ Events by Hour:")
    print("-" * 70)
    df.groupBy("event_hour") \
        .agg(count("*").alias("events")) \
        .orderBy("event_hour") \
        .show(24, truncate=False)
    
    # 6. Category analysis
    page_views_with_category = page_views.filter(col("category").isNotNull())
    
    if page_views_with_category.count() > 0:
        print("\n📦 Category Performance:")
        print("-" * 70)
        page_views_with_category.groupBy("category") \
            .agg(
                count("*").alias("views"),
                avg("price").alias("avg_price")
            ) \
            .orderBy(col("views").desc()) \
            .show(truncate=False)
    
    # 7. Conversion funnel
    print("\n🎯 Conversion Funnel:")
    print("-" * 70)
    funnel_data = df.groupBy("event_type").count().collect()
    
    funnel = {row['event_type']: row['count'] for row in funnel_data}
    
    page_views_count = funnel.get('page_view', 0)
    add_to_cart_count = funnel.get('add_to_cart', 0)
    purchases_count = funnel.get('purchase', 0)
    
    print(f"Page Views:     {page_views_count:6d} (100.0%)")
    if page_views_count > 0:
        print(f"Add to Cart:    {add_to_cart_count:6d} ({add_to_cart_count/page_views_count*100:5.1f}%)")
        print(f"Purchases:      {purchases_count:6d} ({purchases_count/page_views_count*100:5.1f}%)")
    
    print("\n" + "=" * 70)


def main():
    """Main function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Batch analysis of events')
    parser.add_argument('--file', default='../data_generator/sample_events.jsonl',
                      help='Path to JSONL events file')
    
    args = parser.parse_args()
    
    spark = create_spark_session()
    
    try:
        analyze_events(spark, args.file)
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
