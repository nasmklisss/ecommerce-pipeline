"""
Kafka Producer - Send events to Kafka topics
Integrates with the event generator to stream events to Kafka
"""

import sys
import os
import json
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Add parent directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from data_generator.event_generator import EcommerceEventGenerator
from config import KAFKA_BOOTSTRAP_SERVERS, TOPICS, TOPIC_CONFIG


class EventProducer:
    """Produces events to Kafka topics"""
    
    def __init__(self, bootstrap_servers=None):
        """
        Initialize Kafka producer
        
        Args:
            bootstrap_servers: List of Kafka broker addresses
        """
        self.bootstrap_servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
        self.producer = None
        self.stats = {
            'sent': 0,
            'failed': 0,
            'by_type': {}
        }
        
    def connect(self):
        """Connect to Kafka broker"""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',  # Wait for all replicas to acknowledge
                retries=3,
                max_in_flight_requests_per_connection=1,
                compression_type='gzip'  # Compress messages
            )
            print(f"✓ Connected to Kafka: {self.bootstrap_servers}")
            return True
        except Exception as e:
            print(f"✗ Failed to connect to Kafka: {e}")
            return False
    
    def send_event(self, event, topic=None):
        """
        Send single event to Kafka
        
        Args:
            event: Event dictionary
            topic: Kafka topic (default: RAW_EVENTS)
        """
        if not self.producer:
            raise Exception("Producer not connected. Call connect() first.")
        
        topic = topic or TOPICS['RAW_EVENTS']
        
        try:
            # Use user_id as partition key for even distribution
            key = event.get('user_id')
            
            # Send to Kafka
            future = self.producer.send(
                topic,
                key=key,
                value=event
            )
            
            # Wait for send to complete (with timeout)
            record_metadata = future.get(timeout=10)
            
            # Update stats
            self.stats['sent'] += 1
            event_type = event.get('event_type', 'unknown')
            self.stats['by_type'][event_type] = self.stats['by_type'].get(event_type, 0) + 1
            
            return True
            
        except KafkaError as e:
            print(f"✗ Kafka error: {e}")
            self.stats['failed'] += 1
            return False
        except Exception as e:
            print(f"✗ Error sending event: {e}")
            self.stats['failed'] += 1
            return False
    
    def stream_events(self, events_per_second=5, duration_seconds=60):
        """
        Stream events from generator to Kafka
        
        Args:
            events_per_second: Event generation rate
            duration_seconds: How long to stream (None for infinite)
        """
        generator = EcommerceEventGenerator()
        
        print(f"\n{'='*70}")
        print(f"Starting Event Stream to Kafka")
        print(f"{'='*70}")
        print(f"Topic: {TOPICS['RAW_EVENTS']}")
        print(f"Rate: {events_per_second} events/second")
        print(f"Duration: {duration_seconds}s" if duration_seconds else "Duration: infinite")
        print(f"{'='*70}\n")
        
        start_time = time.time()
        
        try:
            while True:
                batch_start = time.time()
                
                # Generate and send events for this second
                for _ in range(events_per_second):
                    event = generator.generate_event()
                    success = self.send_event(event)
                    
                    if success and self.stats['sent'] % 10 == 0:
                        print(f"[{self.stats['sent']:4d}] {event['event_type']:15} | "
                              f"User: {event['user_id']:10} | "
                              f"{event.get('product_name', event.get('search_query', 'N/A'))}")
                
                # Flush producer to ensure all messages are sent
                self.producer.flush()
                
                # Sleep to maintain rate
                elapsed = time.time() - batch_start
                if elapsed < 1.0:
                    time.sleep(1.0 - elapsed)
                
                # Check duration
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break
                    
        except KeyboardInterrupt:
            print("\n\nStream interrupted by user")
        finally:
            self.print_stats()
    
    def print_stats(self):
        """Print producer statistics"""
        print(f"\n{'='*70}")
        print(f"Producer Statistics")
        print(f"{'='*70}")
        print(f"Total Sent: {self.stats['sent']}")
        print(f"Total Failed: {self.stats['failed']}")
        
        if self.stats['by_type']:
            print(f"\nEvents by Type:")
            for event_type, count in sorted(self.stats['by_type'].items()):
                percentage = (count / self.stats['sent']) * 100 if self.stats['sent'] > 0 else 0
                print(f"  {event_type:20} : {count:4} ({percentage:5.1f}%)")
        print(f"{'='*70}\n")
    
    def close(self):
        """Close Kafka producer"""
        if self.producer:
            self.producer.flush()
            self.producer.close()
            print("✓ Producer closed")


def main():
    """Main function"""
    producer = EventProducer()
    
    if not producer.connect():
        print("\n❌ Could not connect to Kafka!")
        print("Make sure Kafka is running:")
        print("  docker-compose up -d")
        sys.exit(1)
    
    try:
        # Stream events for 60 seconds at 5 events/second
        #producer.stream_events(events_per_second=5, duration_seconds=60)
        
        # For infinite streaming:
        producer.stream_events(events_per_second=5, duration_seconds=None)
        
    finally:
        producer.close()


if __name__ == "__main__":
    main()
