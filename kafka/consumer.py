"""
Kafka Consumer - Read events from Kafka topics
Verifies that events are being correctly published
"""

import sys
import json
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from collections import Counter
import signal

sys.path.insert(0, '..')
from config import KAFKA_BOOTSTRAP_SERVERS, TOPICS, TOPIC_CONFIG


class EventConsumer:
    """Consumes events from Kafka topics"""
    
    def __init__(self, topic=None, group_id='ecommerce-consumer', bootstrap_servers=None):
        """
        Initialize Kafka consumer
        
        Args:
            topic: Topic to consume from
            group_id: Consumer group ID
            bootstrap_servers: List of Kafka broker addresses
        """
        self.topic = topic or TOPICS['RAW_EVENTS']
        self.group_id = group_id
        self.bootstrap_servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
        self.consumer = None
        self.stats = {
            'consumed': 0,
            'by_type': Counter()
        }
        self.running = True
        
        # Handle graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, sig, frame):
        """Handle shutdown signals"""
        print("\n\nShutting down consumer...")
        self.running = False
    
    def connect(self):
        """Connect to Kafka broker"""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                auto_offset_reset='earliest',  # Start from beginning
                enable_auto_commit=True,
                group_id=self.group_id,
                consumer_timeout_ms=1000  # Timeout after 1 second of no messages
            )
            print(f"✓ Connected to Kafka: {self.bootstrap_servers}")
            print(f"✓ Subscribed to topic: {self.topic}")
            print(f"✓ Consumer group: {self.group_id}\n")
            return True
        except Exception as e:
            print(f"✗ Failed to connect to Kafka: {e}")
            return False
    
    def consume_events(self, max_messages=None, show_detail=True):
        """
        Consume events from Kafka
        
        Args:
            max_messages: Maximum number of messages to consume (None for infinite)
            show_detail: Show detailed event information
        """
        if not self.consumer:
            raise Exception("Consumer not connected. Call connect() first.")
        
        print(f"{'='*70}")
        print(f"Consuming Events from Kafka")
        print(f"{'='*70}")
        print(f"Max messages: {max_messages if max_messages else 'infinite'}")
        print(f"Press Ctrl+C to stop\n")
        
        try:
            for message in self.consumer:
                if not self.running:
                    break
                
                event = message.value
                self.stats['consumed'] += 1
                
                # Track event types
                event_type = event.get('event_type', 'unknown')
                self.stats['by_type'][event_type] += 1
                
                # Display event
                if show_detail:
                    self._display_event(message, event)
                elif self.stats['consumed'] % 10 == 0:
                    print(f"[{self.stats['consumed']:4d}] {event_type:15} | "
                          f"User: {event.get('user_id', 'N/A'):10}")
                
                # Check if we've reached max messages
                if max_messages and self.stats['consumed'] >= max_messages:
                    break
                    
        except KeyboardInterrupt:
            print("\n\nConsumer interrupted by user")
        finally:
            self.print_stats()
    
    def _display_event(self, message, event):
        """Display event details"""
        event_type = event.get('event_type', 'unknown')
        
        # Header
        print(f"\n{'─'*70}")
        print(f"[{self.stats['consumed']}] Event: {event_type.upper()}")
        print(f"{'─'*70}")
        
        # Metadata
        print(f"Partition: {message.partition} | Offset: {message.offset}")
        print(f"Key: {message.key}")
        print(f"Timestamp: {event.get('timestamp', 'N/A')}")
        print(f"User: {event.get('user_id', 'N/A')} | Session: {event.get('session_id', 'N/A')[:8]}...")
        
        # Event-specific details
        if event_type == 'page_view':
            print(f"Product: {event.get('product_name')} (${event.get('price')})")
            print(f"Category: {event.get('category')}")
        elif event_type == 'search':
            print(f"Query: {event.get('search_query')}")
            print(f"Results: {event.get('results_count')}")
        elif event_type == 'add_to_cart':
            print(f"Product: {event.get('product_name')} x{event.get('quantity')}")
            print(f"Cart Items: {event.get('cart_total_items')}")
        elif event_type == 'purchase':
            print(f"Order ID: {event.get('order_id')}")
            print(f"Items: {len(event.get('items', []))}")
            print(f"Total: ${event.get('total', 0):.2f}")
            print(f"Payment: {event.get('payment_method')}")
    
    def print_stats(self):
        """Print consumer statistics"""
        print(f"\n{'='*70}")
        print(f"Consumer Statistics")
        print(f"{'='*70}")
        print(f"Total Consumed: {self.stats['consumed']}")
        
        if self.stats['by_type']:
            print(f"\nEvents by Type:")
            for event_type, count in self.stats['by_type'].most_common():
                percentage = (count / self.stats['consumed']) * 100 if self.stats['consumed'] > 0 else 0
                bar = '█' * int(percentage / 2)
                print(f"  {event_type:20} : {count:4} ({percentage:5.1f}%) {bar}")
        print(f"{'='*70}\n")
    
    def close(self):
        """Close Kafka consumer"""
        if self.consumer:
            self.consumer.close()
            print("✓ Consumer closed")


def main():
    """Main function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Consume events from Kafka')
    parser.add_argument('--topic', default=TOPICS['RAW_EVENTS'], help='Topic to consume from')
    parser.add_argument('--group', default='ecommerce-consumer', help='Consumer group ID')
    parser.add_argument('--max', type=int, default=None, help='Max messages to consume')
    parser.add_argument('--simple', action='store_true', help='Simple output (less detail)')
    
    args = parser.parse_args()
    
    consumer = EventConsumer(
        topic=args.topic,
        group_id=args.group
    )
    
    if not consumer.connect():
        print("\n❌ Could not connect to Kafka!")
        print("Make sure Kafka is running:")
        print("  docker-compose up -d")
        sys.exit(1)
    
    try:
        consumer.consume_events(
            max_messages=args.max,
            show_detail=not args.simple
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
