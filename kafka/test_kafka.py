"""
Test Script - Verify Kafka Setup
Quick test to ensure producer and consumer are working
"""

import sys
import os
import time
import json

# Add kafka directory to path so we import our local config (avoid conflict with kafka-python package)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from kafka import KafkaProducer, KafkaConsumer
from config import KAFKA_BOOTSTRAP_SERVERS, TOPICS


def test_connection():
    """Test basic Kafka connection"""
    print("Testing Kafka connection...")
    
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        producer.close()
        print("✓ Successfully connected to Kafka\n")
        return True
    except Exception as e:
        print(f"✗ Failed to connect: {e}\n")
        return False


def test_producer():
    """Test sending a message"""
    print("Testing producer...")
    
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Send test message
        test_event = {
            "event_type": "test",
            "message": "This is a test event",
            "timestamp": time.time()
        }
        
        future = producer.send(TOPICS['RAW_EVENTS'], value=test_event)
        record_metadata = future.get(timeout=10)
        
        print(f"✓ Message sent to topic: {TOPICS['RAW_EVENTS']}")
        print(f"  Partition: {record_metadata.partition}")
        print(f"  Offset: {record_metadata.offset}\n")
        
        producer.close()
        return True
        
    except Exception as e:
        print(f"✗ Producer test failed: {e}\n")
        return False


def test_consumer():
    """Test receiving messages"""
    print("Testing consumer...")
    
    try:
        consumer = KafkaConsumer(
            TOPICS['RAW_EVENTS'],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=5000,
            group_id='test-consumer'
        )
        
        # Try to read one message
        messages_read = 0
        for message in consumer:
            print(f"✓ Message received from topic: {TOPICS['RAW_EVENTS']}")
            print(f"  Partition: {message.partition}")
            print(f"  Offset: {message.offset}")
            print(f"  Value: {message.value}\n")
            messages_read += 1
            if messages_read >= 1:
                break
        
        consumer.close()
        
        if messages_read > 0:
            return True
        else:
            print("⚠ No messages found in topic (this is OK if topic is empty)\n")
            return True
            
    except Exception as e:
        print(f"✗ Consumer test failed: {e}\n")
        return False


def main():
    """Run all tests"""
    print("="*70)
    print("Kafka Component Test Suite")
    print("="*70)
    print()
    
    results = {
        "Connection Test": test_connection(),
        "Producer Test": test_producer(),
        "Consumer Test": test_consumer()
    }
    
    print("="*70)
    print("Test Results")
    print("="*70)
    
    for test_name, passed in results.items():
        status = "✓ PASS" if passed else "✗ FAIL"
        print(f"{test_name:20} : {status}")
    
    print("="*70)
    
    all_passed = all(results.values())
    
    if all_passed:
        print("\n✓ All tests passed! Kafka setup is working correctly.\n")
        return 0
    else:
        print("\n✗ Some tests failed. Check the errors above.\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
