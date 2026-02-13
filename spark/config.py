"""
Spark Configuration
Centralized config for Spark streaming jobs
"""

# Spark Configuration
SPARK_APP_NAME = "ecommerce-streaming"
SPARK_MASTER = "local[*]"  # Use local[*] for local mode, spark://spark-master:7077 for cluster

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"  # Use "kafka:29092" when running in Docker
KAFKA_TOPICS = {
    'RAW_EVENTS': 'ecommerce.events.raw',
    'PROCESSED_EVENTS': 'ecommerce.events.processed',
    'PAGE_VIEWS': 'ecommerce.events.page_view',
    'PURCHASES': 'ecommerce.events.purchase'
}

# Streaming Configuration
STREAMING_BATCH_INTERVAL = 5  # Process every 5 seconds
CHECKPOINT_DIR = "/tmp/spark-checkpoint"

# Window Configuration (for aggregations)
WINDOW_DURATION = "5 minutes"
SLIDE_DURATION = "1 minute"

# Output Configuration
OUTPUT_MODE = "append"  # append, complete, update

# Schema Enforcement
ENFORCE_SCHEMA = True
