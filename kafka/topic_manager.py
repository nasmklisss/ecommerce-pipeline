"""
Kafka Topic Management
Create, list, and manage Kafka topics
"""

import sys
import os 
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, KafkaError

# Add kafka directory to path so we import our local config (avoid conflict with kafka-python package)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config import KAFKA_BOOTSTRAP_SERVERS, TOPICS, TOPIC_CONFIG


class TopicManager:
    """Manages Kafka topics"""
    
    def __init__(self, bootstrap_servers=None):
        """Initialize topic manager"""
        self.bootstrap_servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
        self.admin_client = None
    
    def connect(self):
        """Connect to Kafka admin client"""
        try:
            self.admin_client = KafkaAdminClient(
                bootstrap_servers=self.bootstrap_servers,
                client_id='topic-manager'
            )
            print(f"✓ Connected to Kafka admin: {self.bootstrap_servers}")
            return True
        except Exception as e:
            print(f"✗ Failed to connect: {e}")
            return False
    
    def create_topics(self):
        """Create all configured topics"""
        if not self.admin_client:
            raise Exception("Not connected. Call connect() first.")
        
        print(f"\n{'='*70}")
        print(f"Creating Kafka Topics")
        print(f"{'='*70}\n")
        
        topics_to_create = []
        
        for topic_key, topic_name in TOPICS.items():
            new_topic = NewTopic(
                name=topic_name,
                num_partitions=TOPIC_CONFIG['num_partitions'],
                replication_factor=TOPIC_CONFIG['replication_factor']
            )
            topics_to_create.append(new_topic)
        
        try:
            result = self.admin_client.create_topics(
                new_topics=topics_to_create,
                validate_only=False
            )
            
            for topic_key, topic_name in TOPICS.items():
                print(f"✓ Created topic: {topic_name}")
                print(f"  Partitions: {TOPIC_CONFIG['num_partitions']}")
                print(f"  Replication: {TOPIC_CONFIG['replication_factor']}\n")
            
            print(f"{'='*70}")
            print(f"✓ All topics created successfully")
            print(f"{'='*70}\n")
            
        except TopicAlreadyExistsError:
            print("⚠ Some topics already exist (this is OK)")
        except KafkaError as e:
            print(f"✗ Error creating topics: {e}")
            return False
        
        return True
    
    def list_topics(self):
        """List all topics"""
        if not self.admin_client:
            raise Exception("Not connected. Call connect() first.")
        
        try:
            topics = self.admin_client.list_topics()
            
            print(f"\n{'='*70}")
            print(f"Kafka Topics")
            print(f"{'='*70}\n")
            
            # Filter out internal topics
            user_topics = [t for t in topics if not t.startswith('_')]
            
            if not user_topics:
                print("No topics found\n")
            else:
                for topic in sorted(user_topics):
                    # Check if it's one of our configured topics
                    is_configured = topic in TOPICS.values()
                    marker = "✓" if is_configured else " "
                    print(f"{marker} {topic}")
                
                print(f"\n{'='*70}")
                print(f"Total topics: {len(user_topics)}")
                print(f"{'='*70}\n")
            
        except Exception as e:
            print(f"✗ Error listing topics: {e}")
    
    def delete_topic(self, topic_name):
        """Delete a topic"""
        if not self.admin_client:
            raise Exception("Not connected. Call connect() first.")
        
        try:
            self.admin_client.delete_topics([topic_name])
            print(f"✓ Deleted topic: {topic_name}")
        except Exception as e:
            print(f"✗ Error deleting topic: {e}")
    
    def describe_topic(self, topic_name):
        """Get topic details"""
        if not self.admin_client:
            raise Exception("Not connected. Call connect() first.")
        
        try:
            topics = self.admin_client.describe_topics([topic_name])
            
            print(f"\n{'='*70}")
            print(f"Topic Details: {topic_name}")
            print(f"{'='*70}\n")
            
            for topic in topics:
                print(f"Name: {topic['topic']}")
                print(f"Partitions: {len(topic['partitions'])}")
                print(f"\nPartition Details:")
                for partition in topic['partitions']:
                    print(f"  Partition {partition['partition']}:")
                    print(f"    Leader: {partition['leader']}")
                    print(f"    Replicas: {partition['replicas']}")
                    print(f"    ISR: {partition['isr']}")
            
            print(f"\n{'='*70}\n")
            
        except Exception as e:
            print(f"✗ Error describing topic: {e}")
    
    def close(self):
        """Close admin client"""
        if self.admin_client:
            self.admin_client.close()
            print("✓ Admin client closed")


def main():
    """Main function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Manage Kafka topics')
    parser.add_argument('action', choices=['create', 'list', 'delete', 'describe'],
                      help='Action to perform')
    parser.add_argument('--topic', help='Topic name (for delete/describe)')
    
    args = parser.parse_args()
    
    manager = TopicManager()
    
    if not manager.connect():
        print("\n❌ Could not connect to Kafka!")
        print("Make sure Kafka is running:")
        print("  docker-compose up -d")
        sys.exit(1)
    
    try:
        if args.action == 'create':
            manager.create_topics()
        elif args.action == 'list':
            manager.list_topics()
        elif args.action == 'delete':
            if not args.topic:
                print("❌ --topic required for delete")
                sys.exit(1)
            manager.delete_topic(args.topic)
        elif args.action == 'describe':
            if not args.topic:
                print("❌ --topic required for describe")
                sys.exit(1)
            manager.describe_topic(args.topic)
    finally:
        manager.close()


if __name__ == "__main__":
    main()
