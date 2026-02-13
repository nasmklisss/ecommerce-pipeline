# Kafka Component - Quick Reference

## 🚀 Quick Start (5 minutes)

```bash
# 1. Start Kafka
docker-compose up -d && sleep 10

# 2. Create topics
cd kafka && python topic_manager.py create

# 3. Test setup
python test_kafka.py

# 4. Start producer (Terminal 1)
python producer.py

# 5. Start consumer (Terminal 2)
python consumer.py --simple
```

## 📋 Common Commands

### Docker Management
```bash
# Start services
docker-compose up -d

# Stop services (keep data)
docker-compose stop

# Stop and remove data
docker-compose down -v

# View logs
docker-compose logs -f kafka

# Check status
docker-compose ps
```

### Topic Management
```bash
cd kafka

# List all topics
python topic_manager.py list

# Create topics
python topic_manager.py create

# Describe topic
python topic_manager.py describe --topic ecommerce.events.raw

# Delete topic (careful!)
python topic_manager.py delete --topic test-topic
```

### Producer
```bash
cd kafka

# Run producer (60 seconds, 5 events/sec)
python producer.py

# Custom usage in Python
from producer import EventProducer
p = EventProducer()
p.connect()
p.stream_events(events_per_second=10, duration_seconds=300)
p.close()
```

### Consumer
```bash
cd kafka

# Consume with full details
python consumer.py

# Simple output
python consumer.py --simple

# Limit number of messages
python consumer.py --max 100

# Different consumer group
python consumer.py --group my-group

# Different topic
python consumer.py --topic ecommerce.events.purchase
```

## 🔍 Monitoring

### Kafka UI
- URL: http://localhost:8080
- View topics, messages, consumer groups
- Monitor broker health

### Command Line
```bash
# List topics
docker exec -it kafka kafka-topics --list \
  --bootstrap-server localhost:9092

# Describe topic
docker exec -it kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic ecommerce.events.raw

# Consumer group status
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group ecommerce-consumer
```

## 🧪 Testing

```bash
cd kafka

# Run all tests
python test_kafka.py

# Manual test
# Terminal 1:
python consumer.py --max 10

# Terminal 2:
python producer.py
```

## ⚙️ Configuration

### Change Event Rate
Edit `producer.py`:
```python
# Line ~200
generator.stream_events(
    events_per_second=20,  # Change this
    duration_seconds=300   # Change this
)
```

### Topics Configuration
Edit `kafka/config.py`:
```python
TOPICS = {
    'RAW_EVENTS': 'ecommerce.events.raw',
    # Add more topics...
}
```

### Kafka Settings
Edit `docker-compose.yml`:
```yaml
environment:
  KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'  # Change settings
```

## 🐛 Troubleshooting

### Kafka won't start
```bash
# Check ports
netstat -an | grep 9092

# Remove old containers
docker-compose down -v
docker-compose up -d
```

### Connection refused
```bash
# Wait for Kafka to be ready
sleep 15

# Check if running
docker ps | grep kafka
```

### Producer fails
```bash
# Check topic exists
python topic_manager.py list

# Check Kafka logs
docker-compose logs kafka
```

### No messages in consumer
```bash
# Reset consumer offset
python consumer.py --group new-group

# Check Kafka UI
# http://localhost:8080
```

## 📊 Performance Tips

### High Throughput
- Increase `batch_size` in producer
- Enable compression
- Use multiple partitions

### Low Latency
- Set `batch_size=0`
- Set `linger_ms=0`
- Disable compression

## 🔗 URLs

- **Kafka UI**: http://localhost:8080
- **Kafka Broker**: localhost:9092
- **Zookeeper**: localhost:2181

## 📁 Files

- `docker-compose.yml` - Kafka services
- `kafka/config.py` - Configuration
- `kafka/producer.py` - Send events
- `kafka/consumer.py` - Read events
- `kafka/topic_manager.py` - Manage topics
- `kafka/test_kafka.py` - Test suite
- `kafka/README.md` - Full documentation

## 🎯 Next Steps

After Kafka is working:
1. Set up Spark Streaming (Component 3)
2. Process events in real-time
3. Write to databases
