"""
Redis Connection Utility
Provides helper functions for Redis caching operations
"""

import redis
import json
import sys
import os
from datetime import datetime, timedelta

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from databases.config import REDIS_CONFIG, REDIS_KEYS, REDIS_TTL


class RedisConnection:
    """Redis connection manager"""
    
    def __init__(self, config=None):
        """
        Initialize Redis connection
        
        Args:
            config: Redis configuration dict
        """
        self.config = config or REDIS_CONFIG
        self.client = None
    
    def connect(self):
        """Connect to Redis"""
        try:
            self.client = redis.Redis(**self.config)
            # Test connection
            self.client.ping()
            print(f"✓ Connected to Redis")
            return True
        except redis.ConnectionError as e:
            print(f"✗ Failed to connect to Redis: {e}")
            return False
    
    def set_value(self, key, value, ttl=None):
        """
        Set a value with optional TTL
        
        Args:
            key: Redis key
            value: Value to store (will be JSON serialized if dict/list)
            ttl: Time to live in seconds (optional)
        
        Returns:
            Boolean success
        """
        if not self.client:
            raise Exception("Not connected to Redis. Call connect() first.")
        
        # Serialize complex objects
        if isinstance(value, (dict, list)):
            value = json.dumps(value)
        
        if ttl:
            return self.client.setex(key, ttl, value)
        else:
            return self.client.set(key, value)
    
    def get_value(self, key, as_json=False):
        """
        Get a value
        
        Args:
            key: Redis key
            as_json: Parse value as JSON if True
        
        Returns:
            Value or None
        """
        if not self.client:
            raise Exception("Not connected to Redis. Call connect() first.")
        
        value = self.client.get(key)
        
        if value and as_json:
            try:
                return json.loads(value)
            except json.JSONDecodeError:
                return value
        
        return value
    
    def increment(self, key, amount=1):
        """
        Increment a counter
        
        Args:
            key: Redis key
            amount: Amount to increment by
        
        Returns:
            New value
        """
        if not self.client:
            raise Exception("Not connected to Redis. Call connect() first.")
        
        return self.client.incrby(key, amount)
    
    def cache_event_count(self, event_type, count, ttl=None):
        """
        Cache event count
        
        Args:
            event_type: Type of event
            count: Event count
            ttl: Time to live (default: REAL_TIME)
        """
        key = f"{REDIS_KEYS['EVENT_COUNT']}{event_type}"
        ttl = ttl or REDIS_TTL['REAL_TIME']
        return self.set_value(key, count, ttl)
    
    def get_event_count(self, event_type):
        """Get cached event count"""
        key = f"{REDIS_KEYS['EVENT_COUNT']}{event_type}"
        value = self.get_value(key)
        return int(value) if value else 0
    
    def cache_revenue(self, revenue, ttl=None):
        """
        Cache current revenue
        
        Args:
            revenue: Revenue amount
            ttl: Time to live (default: REAL_TIME)
        """
        key = f"{REDIS_KEYS['REVENUE']}total"
        ttl = ttl or REDIS_TTL['REAL_TIME']
        return self.set_value(key, str(revenue), ttl)
    
    def get_revenue(self):
        """Get cached revenue"""
        key = f"{REDIS_KEYS['REVENUE']}total"
        value = self.get_value(key)
        return float(value) if value else 0.0
    
    def cache_top_products(self, products, ttl=None):
        """
        Cache top products list
        
        Args:
            products: List of product dicts
            ttl: Time to live (default: REAL_TIME)
        """
        key = f"{REDIS_KEYS['TOP_PRODUCTS']}current"
        ttl = ttl or REDIS_TTL['REAL_TIME']
        return self.set_value(key, products, ttl)
    
    def get_top_products(self):
        """Get cached top products"""
        key = f"{REDIS_KEYS['TOP_PRODUCTS']}current"
        return self.get_value(key, as_json=True)
    
    def cache_active_users(self, user_count, session_count, ttl=None):
        """
        Cache active user metrics
        
        Args:
            user_count: Number of active users
            session_count: Number of active sessions
            ttl: Time to live (default: REAL_TIME)
        """
        key = f"{REDIS_KEYS['ACTIVE_USERS']}current"
        ttl = ttl or REDIS_TTL['REAL_TIME']
        data = {
            "users": user_count,
            "sessions": session_count,
            "timestamp": datetime.now().isoformat()
        }
        return self.set_value(key, data, ttl)
    
    def get_active_users(self):
        """Get cached active users"""
        key = f"{REDIS_KEYS['ACTIVE_USERS']}current"
        return self.get_value(key, as_json=True)
    
    def add_to_set(self, key, *values):
        """
        Add values to a set
        
        Args:
            key: Redis key
            values: Values to add
        
        Returns:
            Number of values added
        """
        if not self.client:
            raise Exception("Not connected to Redis. Call connect() first.")
        
        return self.client.sadd(key, *values)
    
    def get_set_members(self, key):
        """Get all members of a set"""
        if not self.client:
            raise Exception("Not connected to Redis. Call connect() first.")
        
        return self.client.smembers(key)
    
    def get_set_size(self, key):
        """Get size of a set"""
        if not self.client:
            raise Exception("Not connected to Redis. Call connect() first.")
        
        return self.client.scard(key)
    
    def delete_key(self, key):
        """Delete a key"""
        if not self.client:
            raise Exception("Not connected to Redis. Call connect() first.")
        
        return self.client.delete(key)
    
    def close(self):
        """Close Redis connection"""
        if self.client:
            self.client.close()
            print("✓ Redis connection closed")


def test_connection():
    """Test Redis connection"""
    print("=" * 70)
    print("Testing Redis Connection")
    print("=" * 70)
    print()
    
    redis_conn = RedisConnection()
    
    if not redis_conn.connect():
        print("\n❌ Redis connection failed!")
        print("Make sure Redis is running:")
        print("  docker-compose up -d redis")
        return False
    
    try:
        # Test set/get
        redis_conn.set_value("test_key", "test_value", ttl=60)
        value = redis_conn.get_value("test_key")
        print(f"✓ Set and retrieved test value: {value}")
        
        # Test increment
        redis_conn.increment("test_counter", 5)
        counter = redis_conn.get_value("test_counter")
        print(f"✓ Incremented counter to: {counter}")
        
        # Test JSON storage
        test_data = {"product": "Laptop", "price": 999.99}
        redis_conn.set_value("test_json", test_data, ttl=60)
        retrieved = redis_conn.get_value("test_json", as_json=True)
        print(f"✓ Stored and retrieved JSON: {retrieved}")
        
        # Test cache functions
        redis_conn.cache_event_count("page_view", 100)
        count = redis_conn.get_event_count("page_view")
        print(f"✓ Cached event count: {count}")
        
        redis_conn.cache_revenue(12345.67)
        revenue = redis_conn.get_revenue()
        print(f"✓ Cached revenue: ${revenue:.2f}")
        
        redis_conn.cache_active_users(42, 58)
        users = redis_conn.get_active_users()
        print(f"✓ Cached active users: {users}")
        
        # Cleanup
        redis_conn.delete_key("test_key")
        redis_conn.delete_key("test_counter")
        redis_conn.delete_key("test_json")
        
        print("\n" + "=" * 70)
        print("✅ Redis connection test passed!")
        print("=" * 70)
        
        return True
        
    except Exception as e:
        print(f"\n✗ Error during test: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    finally:
        redis_conn.close()


if __name__ == "__main__":
    test_connection()
