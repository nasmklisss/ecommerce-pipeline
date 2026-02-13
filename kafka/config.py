"""
Kafka Configuration
Centralized config for Kafka connections and topics
"""

# Kafka Broker Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']

# Topic Configuration
TOPICS = {
    'RAW_EVENTS': 'ecommerce.events.raw',           # Raw events from generator
    'PROCESSED_EVENTS': 'ecommerce.events.processed', # Processed by Spark
    'PAGE_VIEWS': 'ecommerce.events.page_view',     # Page view events only
    'PURCHASES': 'ecommerce.events.purchase',       # Purchase events only
    'ANALYTICS': 'ecommerce.analytics'              # Analytics results
}

# Producer Configuration
PRODUCER_CONFIG = {
    'bootstrap_servers': KAFKA_BOOTSTRAP_SERVERS,
    'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
    'key_serializer': lambda k: k.encode('utf-8') if k else None,
    'acks': 'all',  # Wait for all replicas
    'retries': 3,
    'max_in_flight_requests_per_connection': 1
}

# Consumer Configuration
CONSUMER_CONFIG = {
    'bootstrap_servers': KAFKA_BOOTSTRAP_SERVERS,
    'value_deserializer': lambda v: json.loads(v.decode('utf-8')),
    'key_deserializer': lambda k: k.decode('utf-8') if k else None,
    'auto_offset_reset': 'earliest',  # Start from beginning if no offset
    'enable_auto_commit': True,
    'group_id': 'ecommerce-consumer-group'
}

# Topic Creation Configuration
TOPIC_CONFIG = {
    'num_partitions': 3,
    'replication_factor': 1
}

import json
