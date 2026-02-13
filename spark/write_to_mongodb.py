"""
MongoDB Writer - Spark Streaming Job
Writes raw events from Kafka to MongoDB collections
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, struct, to_json
import sys
import os

# Add parent directories to path
sys.path.insert(0, '/opt/spark-apps')
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from spark.config import SPARK_APP_NAME, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPICS
from spark.schemas import generic_event_schema
from databases.config import MONGODB_URI, MONGODB_COLLECTIONS


def create_spark_session():
    """Create Spark session with MongoDB support"""
    # Windows workaround
    if os.name == 'nt':
        hadoop_home = "C:/tmp/hadoop"
        os.makedirs(os.path.join(hadoop_home, "bin"), exist_ok=True)
        os.environ["HADOOP_HOME"] = hadoop_home
    
    spark = SparkSession.builder \
        .appName(f"{SPARK_APP_NAME}-mongodb-writer") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0") \
        .config("spark.mongodb.write.connection.uri", MONGODB_URI) \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_to_mongodb(spark):
    """
    Read events from Kafka and write to MongoDB
    """
    print("=" * 70)
    print("MongoDB Writer - Streaming from Kafka to MongoDB")
    print("=" * 70)
    print(f"Source: {KAFKA_TOPICS['RAW_EVENTS']}")
    print(f"Target: MongoDB - {MONGODB_COLLECTIONS['RAW_EVENTS']}")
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
    
    # Parse JSON events
    events = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), generic_event_schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_timestamp", to_timestamp(col("timestamp")))
    
    # Define write function for MongoDB
    def write_batch_to_mongodb(batch_df, batch_id):
        """Write a batch to MongoDB"""
        if batch_df.isEmpty():
            return
        
        try:
            # Write to MongoDB
            batch_df.write \
                .format("mongodb") \
                .mode("append") \
                .option("database", "ecommerce") \
                .option("collection", MONGODB_COLLECTIONS['RAW_EVENTS']) \
                .save()
            
            count = batch_df.count()
            print(f"[Batch {batch_id}] ✓ Wrote {count} events to MongoDB")
            
        except Exception as e:
            print(f"[Batch {batch_id}] ✗ Error writing to MongoDB: {e}")
    
    # Start streaming query with foreachBatch
    query = events \
        .writeStream \
        .foreachBatch(write_batch_to_mongodb) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/spark-checkpoint/mongodb-writer") \
        .start()
    
    print("✓ MongoDB writer started")
    print("Waiting for events...")
    print("Press Ctrl+C to stop")
    print("=" * 70)
    
    query.awaitTermination()


def main():
    """Main function"""
    try:
        spark = create_spark_session()
        write_to_mongodb(spark)
    except KeyboardInterrupt:
        print("\n\nMongoDB writer stopped by user")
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
