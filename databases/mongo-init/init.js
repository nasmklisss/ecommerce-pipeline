// MongoDB Initialization Script
// Creates database, collections, and indexes for e-commerce events

// Switch to ecommerce database
db = db.getSiblingDB('ecommerce');

// Create collections
db.createCollection('raw_events');
db.createCollection('page_views');
db.createCollection('purchases');
db.createCollection('sessions');

// Create indexes for raw_events collection
db.raw_events.createIndex({ "event_id": 1 }, { unique: true });
db.raw_events.createIndex({ "timestamp": -1 });
db.raw_events.createIndex({ "event_type": 1 });
db.raw_events.createIndex({ "user_id": 1 });
db.raw_events.createIndex({ "session_id": 1 });
db.raw_events.createIndex({ "event_type": 1, "timestamp": -1 });

// Create indexes for page_views
db.page_views.createIndex({ "event_id": 1 }, { unique: true });
db.page_views.createIndex({ "timestamp": -1 });
db.page_views.createIndex({ "product_id": 1 });
db.page_views.createIndex({ "user_id": 1, "timestamp": -1 });

// Create indexes for purchases
db.purchases.createIndex({ "event_id": 1 }, { unique: true });
db.purchases.createIndex({ "order_id": 1 }, { unique: true });
db.purchases.createIndex({ "timestamp": -1 });
db.purchases.createIndex({ "user_id": 1, "timestamp": -1 });

// Create indexes for sessions
db.sessions.createIndex({ "session_id": 1 }, { unique: true });
db.sessions.createIndex({ "user_id": 1 });
db.sessions.createIndex({ "start_time": -1 });

// Create a user for the application
db.createUser({
  user: "ecommerce_app",
  pwd: "ecommerce_pass",
  roles: [
    { role: "readWrite", db: "ecommerce" }
  ]
});

print("✓ MongoDB initialized successfully");
print("✓ Created collections: raw_events, page_views, purchases, sessions");
print("✓ Created indexes for performance");
print("✓ Created application user: ecommerce_app");
