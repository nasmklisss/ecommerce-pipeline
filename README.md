# Real-Time E-Commerce Analytics Pipeline

A complete data engineering project demonstrating real-time event streaming, processing, and analytics for an e-commerce platform.

## 🎯 Project Goals

- Build end-to-end data pipeline (ingestion → processing → storage → analytics)
- Work with both batch and streaming data
- Practice with multiple database types (SQL, NoSQL, Cache)
- Implement distributed processing with Apache Spark & Kafka
- Follow data engineering best practices

## 🏗️ Architecture

```
[Event Generator] → [Kafka] → [Spark Streaming] → [MongoDB (Raw Events)]
                                                 → [MySQL (Analytics)]
                                                 → [Redis (Cache)]
                         ↓
                    [Airflow] → [Spark Batch Jobs]
```

## 📊 Components

### 1. Data Generator ✅ (Current)
Simulates realistic e-commerce events:
- **Events**: page_view, search, add_to_cart, remove_from_cart, purchase
- **Features**: Session tracking, user behavior simulation, realistic data distributions
- **Output**: JSON events ready for Kafka

### 2. Apache Kafka (Next)
- Event streaming platform
- Topics: raw-events, processed-events
- Handles 5-10 events/second

### 3. Apache Spark Streaming
- Real-time event processing
- Aggregations: sales by hour, top products, inventory alerts
- Writes to MongoDB and MySQL

### 4. Storage Layer
- **MongoDB**: Raw event logs (document store)
- **MySQL**: Aggregated analytics tables
- **Redis**: Active session cache, real-time metrics

### 5. Apache Airflow
- Orchestrates daily batch jobs
- Generates historical reports
- Data quality checks

## 🚀 Getting Started

### Prerequisites
- Python 3.8+
- Docker & Docker Compose
- Git

### Installation

1. Clone the repository:
```bash
git clone <your-repo-url>
cd ecommerce-pipeline
```

2. Install Python dependencies:
```bash
pip install -r requirements.txt
```

3. Run the event generator:
```bash
cd data_generator
python event_generator.py
```

## 📁 Project Structure

```
ecommerce-pipeline/
├── data_generator/       # Event simulation scripts
├── kafka/               # Kafka configuration & producers
├── spark/               # Spark streaming & batch jobs
├── databases/           # Database schemas & init scripts
├── airflow/             # DAGs and workflows
├── docs/                # Documentation
└── requirements.txt     # Python dependencies
```

## 🔄 Current Status

- [x] Event Generator
- [ ] Kafka Setup
- [ ] Spark Streaming Jobs
- [ ] Database Setup (MongoDB, MySQL, Redis)
- [ ] Batch Processing
- [ ] Airflow DAGs
- [ ] Dashboard (Optional)

## 📈 Sample Event

```json
{
  "event_id": "123e4567-e89b-12d3-a456-426614174000",
  "event_type": "purchase",
  "timestamp": "2024-02-07T10:30:45.123Z",
  "user_id": "user_0042",
  "session_id": "sess_abc123",
  "order_id": "ORD-A1B2C3D4",
  "items": [
    {
      "product_id": "PROD-001",
      "quantity": 2,
      "price": 29.99
    }
  ],
  "total": 64.97
}
```

## 🛠️ Technologies Used

- **Languages**: Python, SQL
- **Streaming**: Apache Kafka
- **Processing**: Apache Spark
- **Databases**: MongoDB, MySQL, Redis
- **Orchestration**: Apache Airflow
- **Containerization**: Docker
- **Version Control**: Git

## 📚 Learning Resources

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Airflow Tutorials](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)

## 🤝 Contributing

This is a learning project! Feel free to:
- Add new event types
- Improve data quality checks
- Add new analytics metrics
- Create visualization dashboards

## 📝 Next Steps

1. Set up Kafka locally with Docker
2. Create Kafka producer to send events
3. Build Spark streaming job for real-time processing
4. Design database schemas

---

**Author**: Your Name  
**Date**: February 2024
