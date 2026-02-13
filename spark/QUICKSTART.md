# Spark Streaming - Quick Start

## 🚀 Get Running in 5 Minutes

### Prerequisites
```bash
# 1. Kafka must be running
docker-compose up -d kafka zookeeper

# 2. Install PySpark
pip install pyspark==3.5.0 --break-system-packages
```

### Quick Test

**Option 1: Basic Streaming (Simplest)**
```bash
# Terminal 1: Start producer
cd kafka
python producer.py

# Terminal 2: Stream to console
cd ../spark
python test_local.py --test basic
```

**Option 2: Real-Time Analytics**
```bash
# Terminal 1: Start producer
cd kafka
python producer.py

# Terminal 2: Run analytics
cd ../spark
python streaming_analytics.py
```

**Option 3: Batch Analysis**
```bash
# Generate sample data
cd data_generator
python save_events.py

# Analyze
cd ../spark
python batch_analysis.py
```

## 📊 What Each Job Does

### test_local.py
- **Purpose**: Test Kafka connection
- **Output**: Events printed to console
- **Use when**: First time setup, debugging

### streaming_analytics.py
- **Purpose**: Real-time business metrics
- **Output**: 
  - Events per minute by type
  - Revenue per minute
  - Top products (5-min window)
  - Active users per minute
- **Use when**: Monitoring live traffic

### streaming_filter.py
- **Purpose**: Route events to topic-specific streams
- **Output**: Sends events to filtered topics
- **Use when**: Need separation of concerns

### batch_analysis.py
- **Purpose**: Historical analysis from files
- **Output**: Comprehensive report with metrics
- **Use when**: Daily/weekly reporting

## 🎯 Common Workflows

### Workflow 1: Live Monitoring
```bash
# Terminal 1
cd kafka && python producer.py

# Terminal 2
cd spark && python streaming_analytics.py

# Terminal 3
# Open http://localhost:8080 (Kafka UI)
```

### Workflow 2: Event Routing
```bash
# Terminal 1
cd kafka && python producer.py

# Terminal 2
cd spark && python streaming_filter.py

# Terminal 3
cd kafka && python consumer.py --topic ecommerce.events.purchase
```

### Workflow 3: Historical Analysis
```bash
# Generate 1000 events
cd data_generator && python save_events.py

# Analyze
cd spark && python batch_analysis.py
```

## 🔧 Configuration

### Change Event Rate
Edit `kafka/producer.py`:
```python
generator.stream_events(
    events_per_second=20,  # Increase load
    duration_seconds=300
)
```

### Change Window Size
Edit streaming job:
```python
# In streaming_analytics.py
window(col("timestamp"), "10 minutes")  # Change from 5 to 10
```

### Use Different Kafka Server
Edit `spark/config.py`:
```python
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"  # For Docker
```

## 🐛 Troubleshooting

### Problem: No data showing
```bash
# Check producer is running
ps aux | grep producer

# Verify events in Kafka
cd kafka && python consumer.py --max 5
```

### Problem: Connection refused
```bash
# Start Kafka
docker-compose up -d kafka zookeeper

# Wait for startup
sleep 15
```

### Problem: Package not found
```bash
# Reinstall PySpark
pip uninstall pyspark
pip install pyspark==3.5.0 --break-system-packages
```

### Problem: Out of memory
```python
# In streaming job, add:
spark = SparkSession.builder \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()
```

## 📈 Expected Output

### streaming_analytics.py
```
+-------------------+-------------------+------------+-------------+
|window_start       |window_end         |event_type  |event_count  |
+-------------------+-------------------+------------+-------------+
|2024-02-07 10:00:00|2024-02-07 10:01:00|page_view   |45           |
|2024-02-07 10:00:00|2024-02-07 10:01:00|add_to_cart |12           |
|2024-02-07 10:00:00|2024-02-07 10:01:00|purchase    |3            |
+-------------------+-------------------+------------+-------------+
```

### batch_analysis.py
```
📊 Events by Type:
+----------------+-----+
|event_type      |count|
+----------------+-----+
|page_view       |574  |
|add_to_cart     |205  |
|search          |166  |
+----------------+-----+

💰 Revenue Analysis:
+------------+-------------+-----------------+
|total_orders|total_revenue|avg_order_value  |
+------------+-------------+-----------------+
|36          |4265.31      |118.48           |
+------------+-------------+-----------------+
```

## 🎓 Learning Path

1. **Start with**: `test_local.py --test basic`
   - Learn: Basic streaming, Kafka connection

2. **Move to**: `streaming_analytics.py`
   - Learn: Window operations, aggregations

3. **Then try**: `streaming_filter.py`
   - Learn: Writing to Kafka, routing

4. **Finally**: `batch_analysis.py`
   - Learn: Batch processing, reporting

## 📚 Next Steps

After mastering Spark:
1. Add database writes (MongoDB, MySQL)
2. Implement state management
3. Add alerting on anomalies
4. Create ML predictions
5. Build custom aggregations

## 🔗 Quick Links

- Full docs: `spark/README.md`
- Spark Web UI: http://localhost:8081 (cluster mode)
- Kafka UI: http://localhost:8080
- [Spark Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
