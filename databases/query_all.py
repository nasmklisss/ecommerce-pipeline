"""
Database Query Utility
Query and display data from MongoDB, MySQL, and Redis
"""

import sys
import os
from datetime import datetime, timedelta

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from databases.mongodb_utils import MongoDBConnection, MONGODB_COLLECTIONS
from databases.mysql_utils import MySQLConnection
from databases.redis_utils import RedisConnection


def query_mongodb():
    """Query MongoDB for recent events"""
    print("\n" + "=" * 70)
    print("MONGODB - Recent Events")
    print("=" * 70)
    
    mongo = MongoDBConnection()
    if not mongo.connect():
        print("✗ Could not connect to MongoDB")
        return
    
    try:
        # Total events
        total = mongo.count_events(MONGODB_COLLECTIONS['RAW_EVENTS'])
        print(f"\nTotal events stored: {total:,}")
        
        # Events by type
        print("\nEvents by type:")
        collection = mongo.get_collection(MONGODB_COLLECTIONS['RAW_EVENTS'])
        
        pipeline = [
            {"$group": {"_id": "$event_type", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}}
        ]
        
        for result in collection.aggregate(pipeline):
            print(f"  {result['_id']:20} : {result['count']:,}")
        
        # Recent events
        print("\nMost recent 5 events:")
        recent = mongo.find_events(
            MONGODB_COLLECTIONS['RAW_EVENTS'],
            query={},
            limit=5
        )
        
        for i, event in enumerate(recent, 1):
            print(f"\n  [{i}] {event.get('event_type', 'N/A').upper()}")
            print(f"      Time: {event.get('timestamp', 'N/A')}")
            print(f"      User: {event.get('user_id', 'N/A')}")
            if 'product_name' in event:
                print(f"      Product: {event.get('product_name')}")
            if 'total' in event:
                print(f"      Total: ${event.get('total', 0):.2f}")
        
    except Exception as e:
        print(f"✗ Error querying MongoDB: {e}")
    finally:
        mongo.close()


def query_mysql():
    """Query MySQL for analytics"""
    print("\n" + "=" * 70)
    print("MYSQL - Analytics Summary")
    print("=" * 70)
    
    mysql = MySQLConnection()
    if not mysql.connect():
        print("✗ Could not connect to MySQL")
        return
    
    try:
        # Event summary
        print("\nRecent Event Summary (last 10 windows):")
        events = mysql.execute_query("""
            SELECT window_start, event_type, event_count
            FROM event_summary
            ORDER BY window_start DESC
            LIMIT 10
        """)
        
        if events:
            for event in events:
                print(f"  {event['window_start']} | {event['event_type']:15} | {event['event_count']:4} events")
        else:
            print("  No data yet")
        
        # Revenue metrics
        print("\nRevenue Metrics (last 5 windows):")
        revenue = mysql.get_recent_revenue(limit=5)
        
        if revenue:
            for r in revenue:
                print(f"  {r['window_start']} | "
                      f"Revenue: ${r['total_revenue']:,.2f} | "
                      f"Orders: {r['purchase_count']} | "
                      f"AOV: ${r['avg_order_value']:.2f}")
        else:
            print("  No revenue data yet")
        
        # Top products
        print("\nTop 10 Products (all time):")
        products = mysql.get_top_products(limit=10)
        
        if products:
            for i, p in enumerate(products, 1):
                print(f"  {i:2}. {p['product_name']:25} | "
                      f"{p['category']:15} | "
                      f"{p['total_views']:,} views")
        else:
            print("  No product data yet")
        
        # Active users
        print("\nActive Users (last 5 windows):")
        users = mysql.execute_query("""
            SELECT window_start, active_users, active_sessions
            FROM active_users
            ORDER BY window_start DESC
            LIMIT 5
        """)
        
        if users:
            for u in users:
                print(f"  {u['window_start']} | "
                      f"Users: {u['active_users']:3} | "
                      f"Sessions: {u['active_sessions']:3}")
        else:
            print("  No user data yet")
        
    except Exception as e:
        print(f"✗ Error querying MySQL: {e}")
        import traceback
        traceback.print_exc()
    finally:
        mysql.close()


def query_redis():
    """Query Redis for cached metrics"""
    print("\n" + "=" * 70)
    print("REDIS - Real-Time Cache")
    print("=" * 70)
    
    redis_conn = RedisConnection()
    if not redis_conn.connect():
        print("✗ Could not connect to Redis")
        return
    
    try:
        # Event counts
        print("\nCached Event Counts:")
        event_types = ['page_view', 'add_to_cart', 'purchase', 'search', 'remove_from_cart']
        
        for event_type in event_types:
            count = redis_conn.get_event_count(event_type)
            if count > 0:
                print(f"  {event_type:20} : {count:,}")
        
        # Revenue
        print("\nCached Revenue:")
        revenue = redis_conn.get_revenue()
        if revenue > 0:
            print(f"  Total Revenue: ${revenue:,.2f}")
        else:
            print("  No revenue cached")
        
        # Active users
        print("\nCached Active Users:")
        users = redis_conn.get_active_users()
        if users:
            print(f"  Active Users: {users.get('users', 0)}")
            print(f"  Active Sessions: {users.get('sessions', 0)}")
            print(f"  Last Updated: {users.get('timestamp', 'N/A')}")
        else:
            print("  No user data cached")
        
        # Top products
        print("\nCached Top Products:")
        products = redis_conn.get_top_products()
        if products:
            for i, p in enumerate(products[:5], 1):
                print(f"  {i}. {p.get('product', 'N/A'):25} | {p.get('views', 0):,} views")
        else:
            print("  No products cached")
        
    except Exception as e:
        print(f"✗ Error querying Redis: {e}")
    finally:
        redis_conn.close()


def main():
    """Main function - query all databases"""
    print("\n" + "=" * 70)
    print("DATABASE QUERY DASHBOARD")
    print("=" * 70)
    print("Querying MongoDB, MySQL, and Redis...")
    print()
    
    # Query each database
    query_mongodb()
    query_mysql()
    query_redis()
    
    print("\n" + "=" * 70)
    print("Query Complete")
    print("=" * 70)
    print()


if __name__ == "__main__":
    main()
