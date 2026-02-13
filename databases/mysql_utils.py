"""
MySQL Connection Utility
Provides helper functions for MySQL operations
"""

import mysql.connector
from mysql.connector import Error
import sys
import os
from datetime import datetime

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from databases.config import MYSQL_CONFIG, MYSQL_TABLES


class MySQLConnection:
    """MySQL connection manager"""
    
    def __init__(self, config=None):
        """
        Initialize MySQL connection
        
        Args:
            config: MySQL configuration dict
        """
        self.config = config or MYSQL_CONFIG
        self.connection = None
        self.cursor = None
    
    def connect(self):
        """Connect to MySQL"""
        try:
            self.connection = mysql.connector.connect(**self.config)
            if self.connection.is_connected():
                self.cursor = self.connection.cursor(dictionary=True)
                print(f"✓ Connected to MySQL")
                return True
        except Error as e:
            print(f"✗ Failed to connect to MySQL: {e}")
            return False
        return False
    
    def execute_query(self, query, params=None):
        """
        Execute a query
        
        Args:
            query: SQL query string
            params: Query parameters (optional)
        
        Returns:
            Query results
        """
        if not self.cursor:
            raise Exception("Not connected to MySQL. Call connect() first.")
        
        self.cursor.execute(query, params or ())
        return self.cursor.fetchall()
    
    def execute_insert(self, query, params=None):
        """
        Execute an insert query
        
        Args:
            query: SQL insert statement
            params: Insert parameters
        
        Returns:
            Last inserted ID
        """
        if not self.cursor:
            raise Exception("Not connected to MySQL. Call connect() first.")
        
        self.cursor.execute(query, params or ())
        self.connection.commit()
        return self.cursor.lastrowid
    
    def insert_event_summary(self, window_start, window_end, event_type, event_count):
        """Insert event summary record"""
        query = f"""
            INSERT INTO {MYSQL_TABLES['EVENT_SUMMARY']} 
            (window_start, window_end, event_type, event_count)
            VALUES (%s, %s, %s, %s)
        """
        return self.execute_insert(query, (window_start, window_end, event_type, event_count))
    
    def insert_revenue_metrics(self, window_start, window_end, total_revenue, purchase_count, avg_order_value):
        """Insert revenue metrics record"""
        query = f"""
            INSERT INTO {MYSQL_TABLES['REVENUE_METRICS']} 
            (window_start, window_end, total_revenue, purchase_count, avg_order_value)
            VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                total_revenue = VALUES(total_revenue),
                purchase_count = VALUES(purchase_count),
                avg_order_value = VALUES(avg_order_value)
        """
        return self.execute_insert(query, (window_start, window_end, total_revenue, purchase_count, avg_order_value))
    
    def insert_top_product(self, window_start, window_end, product_name, category, view_count):
        """Insert top product record"""
        query = f"""
            INSERT INTO {MYSQL_TABLES['TOP_PRODUCTS']} 
            (window_start, window_end, product_name, category, view_count)
            VALUES (%s, %s, %s, %s, %s)
        """
        return self.execute_insert(query, (window_start, window_end, product_name, category, view_count))
    
    def insert_active_users(self, window_start, window_end, active_users, active_sessions):
        """Insert active users record"""
        query = f"""
            INSERT INTO {MYSQL_TABLES['ACTIVE_USERS']} 
            (window_start, window_end, active_users, active_sessions)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                active_users = VALUES(active_users),
                active_sessions = VALUES(active_sessions)
        """
        return self.execute_insert(query, (window_start, window_end, active_users, active_sessions))
    
    def get_recent_revenue(self, limit=10):
        """Get recent revenue metrics"""
        query = f"""
            SELECT * FROM {MYSQL_TABLES['REVENUE_METRICS']}
            ORDER BY window_start DESC
            LIMIT %s
        """
        return self.execute_query(query, (limit,))
    
    def get_top_products(self, limit=10):
        """Get top products by views"""
        query = f"""
            SELECT product_name, category, SUM(view_count) as total_views
            FROM {MYSQL_TABLES['TOP_PRODUCTS']}
            GROUP BY product_name, category
            ORDER BY total_views DESC
            LIMIT %s
        """
        return self.execute_query(query, (limit,))
    
    def close(self):
        """Close MySQL connection"""
        if self.cursor:
            self.cursor.close()
        if self.connection and self.connection.is_connected():
            self.connection.close()
            print("✓ MySQL connection closed")


def test_connection():
    """Test MySQL connection"""
    print("=" * 70)
    print("Testing MySQL Connection")
    print("=" * 70)
    print()
    
    mysql = MySQLConnection()
    
    if not mysql.connect():
        print("\n❌ MySQL connection failed!")
        print("Make sure MySQL is running:")
        print("  docker-compose up -d mysql")
        return False
    
    try:
        # Test insert event summary
        now = datetime.now()
        event_id = mysql.insert_event_summary(
            window_start=now,
            window_end=now,
            event_type="test",
            event_count=100
        )
        print(f"✓ Inserted test event summary: {event_id}")
        
        # Test query
        results = mysql.execute_query("SELECT COUNT(*) as count FROM event_summary")
        print(f"✓ Total records in event_summary: {results[0]['count']}")
        
        # Test revenue insert
        revenue_id = mysql.insert_revenue_metrics(
            window_start=now,
            window_end=now,
            total_revenue=1000.50,
            purchase_count=10,
            avg_order_value=100.05
        )
        print(f"✓ Inserted test revenue metrics: {revenue_id}")
        
        # Get recent revenue
        revenue = mysql.get_recent_revenue(limit=5)
        print(f"✓ Retrieved {len(revenue)} revenue records")
        
        print("\n" + "=" * 70)
        print("✅ MySQL connection test passed!")
        print("=" * 70)
        
        return True
        
    except Exception as e:
        print(f"\n✗ Error during test: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    finally:
        mysql.close()


if __name__ == "__main__":
    test_connection()
