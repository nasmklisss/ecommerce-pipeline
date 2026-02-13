"""
MongoDB Connection Utility
Provides helper functions for MongoDB operations
"""

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, OperationFailure
import sys
import os

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from databases.config import MONGODB_URI, MONGODB_COLLECTIONS


class MongoDBConnection:
    """MongoDB connection manager"""
    
    def __init__(self, uri=None):
        """
        Initialize MongoDB connection
        
        Args:
            uri: MongoDB connection URI
        """
        self.uri = uri or MONGODB_URI
        self.client = None
        self.db = None
    
    def connect(self):
        """Connect to MongoDB"""
        try:
            self.client = MongoClient(self.uri, serverSelectionTimeoutMS=5000)
            # Test connection
            self.client.admin.command('ping')
            self.db = self.client.ecommerce
            print(f"✓ Connected to MongoDB")
            return True
        except ConnectionFailure as e:
            print(f"✗ Failed to connect to MongoDB: {e}")
            return False
    
    def get_collection(self, collection_name):
        """
        Get a collection
        
        Args:
            collection_name: Name of the collection
        
        Returns:
            Collection object
        """
        if not self.db:
            raise Exception("Not connected to MongoDB. Call connect() first.")
        return self.db[collection_name]
    
    def insert_event(self, collection_name, event):
        """
        Insert a single event
        
        Args:
            collection_name: Collection to insert into
            event: Event document (dict)
        
        Returns:
            Inserted ID
        """
        collection = self.get_collection(collection_name)
        result = collection.insert_one(event)
        return result.inserted_id
    
    def insert_events_bulk(self, collection_name, events):
        """
        Insert multiple events
        
        Args:
            collection_name: Collection to insert into
            events: List of event documents
        
        Returns:
            Number of inserted documents
        """
        if not events:
            return 0
        
        collection = self.get_collection(collection_name)
        result = collection.insert_many(events, ordered=False)
        return len(result.inserted_ids)
    
    def find_events(self, collection_name, query={}, limit=10):
        """
        Find events matching query
        
        Args:
            collection_name: Collection to query
            query: MongoDB query filter
            limit: Maximum number of results
        
        Returns:
            List of documents
        """
        collection = self.get_collection(collection_name)
        return list(collection.find(query).limit(limit))
    
    def count_events(self, collection_name, query={}):
        """
        Count events matching query
        
        Args:
            collection_name: Collection to query
            query: MongoDB query filter
        
        Returns:
            Count of documents
        """
        collection = self.get_collection(collection_name)
        return collection.count_documents(query)
    
    def close(self):
        """Close MongoDB connection"""
        if self.client:
            self.client.close()
            print("✓ MongoDB connection closed")


def test_connection():
    """Test MongoDB connection"""
    print("=" * 70)
    print("Testing MongoDB Connection")
    print("=" * 70)
    print()
    
    mongo = MongoDBConnection()
    
    if not mongo.connect():
        print("\n❌ MongoDB connection failed!")
        print("Make sure MongoDB is running:")
        print("  docker-compose up -d mongodb")
        return False
    
    # Test insert
    test_event = {
        "event_id": "test-123",
        "event_type": "test",
        "timestamp": "2024-02-08T10:00:00",
        "user_id": "test_user",
        "test": True
    }
    
    try:
        # Insert test event
        event_id = mongo.insert_event(MONGODB_COLLECTIONS['RAW_EVENTS'], test_event)
        print(f"✓ Inserted test event: {event_id}")
        
        # Count events
        count = mongo.count_events(MONGODB_COLLECTIONS['RAW_EVENTS'])
        print(f"✓ Total events in raw_events: {count}")
        
        # Find events
        events = mongo.find_events(MONGODB_COLLECTIONS['RAW_EVENTS'], {"test": True}, limit=1)
        print(f"✓ Found {len(events)} test event(s)")
        
        # Cleanup test event
        mongo.get_collection(MONGODB_COLLECTIONS['RAW_EVENTS']).delete_one({"event_id": "test-123"})
        print(f"✓ Cleaned up test event")
        
        print("\n" + "=" * 70)
        print("✅ MongoDB connection test passed!")
        print("=" * 70)
        
        return True
        
    except Exception as e:
        print(f"\n✗ Error during test: {e}")
        return False
    
    finally:
        mongo.close()


if __name__ == "__main__":
    test_connection()
