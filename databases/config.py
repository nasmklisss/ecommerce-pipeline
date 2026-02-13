"""
Database Configuration
Connection settings for MongoDB, MySQL, and Redis
"""

# MongoDB Configuration
MONGODB_CONFIG = {
    'host': 'localhost',
    'port': 27017,
    'username': 'admin',
    'password': 'admin123',
    'database': 'ecommerce',
    'auth_source': 'admin'
}

MONGODB_URI = f"mongodb://{MONGODB_CONFIG['username']}:{MONGODB_CONFIG['password']}@{MONGODB_CONFIG['host']}:{MONGODB_CONFIG['port']}/{MONGODB_CONFIG['database']}?authSource={MONGODB_CONFIG['auth_source']}"

# MongoDB Collections
MONGODB_COLLECTIONS = {
    'RAW_EVENTS': 'raw_events',
    'PAGE_VIEWS': 'page_views',
    'PURCHASES': 'purchases',
    'SESSIONS': 'sessions'
}

# MySQL Configuration
MYSQL_CONFIG = {
    'host': 'localhost',
    'port': 3306,
    'user': 'ecommerce_user',
    'password': 'ecommerce_pass',
    'database': 'ecommerce_analytics'
}

# MySQL Tables
MYSQL_TABLES = {
    'EVENT_SUMMARY': 'event_summary',
    'REVENUE_METRICS': 'revenue_metrics',
    'TOP_PRODUCTS': 'top_products',
    'ACTIVE_USERS': 'active_users',
    'PRODUCT_ANALYTICS': 'product_analytics',
    'USER_ANALYTICS': 'user_analytics',
    'HOURLY_STATS': 'hourly_stats'
}

# Redis Configuration
REDIS_CONFIG = {
    'host': 'localhost',
    'port': 6379,
    'password': 'redis123',
    'db': 0,
    'decode_responses': True
}

# Redis Key Prefixes
REDIS_KEYS = {
    'ACTIVE_USERS': 'active_users:',
    'EVENT_COUNT': 'event_count:',
    'REVENUE': 'revenue:',
    'TOP_PRODUCTS': 'top_products:',
    'SESSION': 'session:',
    'USER_ACTIVITY': 'user_activity:'
}

# Cache TTL (Time To Live) in seconds
REDIS_TTL = {
    'DEFAULT': 3600,  # 1 hour
    'REAL_TIME': 60,  # 1 minute
    'SESSION': 1800,  # 30 minutes
    'DAILY': 86400    # 24 hours
}
