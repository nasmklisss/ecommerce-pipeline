"""
Test All Database Connections
Verifies MongoDB, MySQL, and Redis are working
"""

import sys
import os

# Add current directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mongodb_utils import MongoDBConnection, MONGODB_COLLECTIONS
from mysql_utils import MySQLConnection, MYSQL_TABLES
from redis_utils import RedisConnection

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError


def test_all_databases():
    """Test all database connections"""
    print("\n" + "=" * 70)
    print("DATABASE CONNECTION TEST SUITE")
    print("=" * 70)
    print()
    
    results = {}
    
    # Test MongoDB
    print("1. Testing MongoDB...")
    print("-" * 70)

    mongo = MongoDBConnection()

    if mongo.connect():
        try:
            client = MongoClient(
                "mongodb://localhost:27017",
                serverSelectionTimeoutMS=3000  # 3 seconds timeout
            )

            # This does not require any collection — just checks server response
            client.admin.command("ping")

            print("✅ MongoDB is UP and reachable")
            results['MongoDB'] = True

        except (ConnectionFailure, ServerSelectionTimeoutError) as e:
            print("❌ MongoDB is NOT reachable")
            print(f"Error: {e}")
            results['MongoDB'] = False
    else:
        results['MongoDB'] = False
    
    print()
    
    # Test MySQL
    print("2. Testing MySQL...")
    print("-" * 70)
    mysql = MySQLConnection()
    if mysql.connect():
        try:
            query = "SELECT COUNT(*) as count FROM event_summary"
            result = mysql.execute_query(query)
            count = result[0]['count'] if result else 0
            print(f"   ✓ MySQL working - {count} records in event_summary")
            results['MySQL'] = True
        except Exception as e:
            print(f"   ✗ MySQL error: {e}")
            results['MySQL'] = False
        finally:
            mysql.close()
    else:
        results['MySQL'] = False
    
    print()
    
    # Test Redis
    print("3. Testing Redis...")
    print("-" * 70)
    redis_conn = RedisConnection()
    if redis_conn.connect():
        try:
            redis_conn.set_value("test_connection", "OK", ttl=10)
            value = redis_conn.get_value("test_connection")
            if value == "OK":
                print(f"   ✓ Redis working - set/get successful")
                results['Redis'] = True
            else:
                print(f"   ✗ Redis error: unexpected value")
                results['Redis'] = False
        except Exception as e:
            print(f"   ✗ Redis error: {e}")
            results['Redis'] = False
        finally:
            redis_conn.close()
    else:
        results['Redis'] = False
    
    # Print summary
    print()
    print("=" * 70)
    print("TEST SUMMARY")
    print("=" * 70)
    
    all_passed = all(results.values())
    
    for db_name, passed in results.items():
        status = "✅ PASS" if passed else "❌ FAIL"
        print(f"{db_name:15} : {status}")
    
    print("=" * 70)
    
    if all_passed:
        print("\n🎉 All databases are working!")
        print("\nYou can now:")
        print("  1. View MongoDB: http://localhost:8083")
        print("  2. View MySQL: http://localhost:8082")
        print("  3. Connect to Redis: localhost:6379")
        print()
        return 0
    else:
        print("\n⚠️  Some databases failed!")
        print("\nTo fix:")
        print("  docker-compose up -d mongodb mysql redis")
        print("  sleep 10  # Wait for databases to start")
        print("  python test_all_databases.py")
        print()
        return 1


if __name__ == "__main__":
    sys.exit(test_all_databases())
