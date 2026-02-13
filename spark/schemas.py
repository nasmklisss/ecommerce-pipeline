"""
Event Schemas for Spark Structured Streaming
Defines the structure of events for type safety and validation
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    IntegerType, ArrayType, TimestampType, MapType
)


# Common fields for all events
base_event_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False)
])

# Metadata schema (nested in some events)
metadata_schema = StructType([
    StructField("referrer", StringType(), True),
    StructField("device", StringType(), True),
    StructField("browser", StringType(), True)
])

# Page view event schema
page_view_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("price", DoubleType(), False),
    StructField("metadata", metadata_schema, True)
])

# Search event schema
search_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("search_query", StringType(), False),
    StructField("results_count", IntegerType(), False),
    StructField("metadata", StructType([
        StructField("device", StringType(), True)
    ]), True)
])

# Cart item schema (for add_to_cart and purchase events)
cart_item_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("price", DoubleType(), False)
])

# Add to cart event schema
add_to_cart_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("price", DoubleType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("cart_total_items", IntegerType(), False)
])

# Remove from cart event schema
remove_from_cart_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("cart_total_items", IntegerType(), False)
])

# Purchase event schema
purchase_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("order_id", StringType(), False),
    StructField("items", ArrayType(cart_item_schema), False),
    StructField("subtotal", DoubleType(), False),
    StructField("tax", DoubleType(), False),
    StructField("shipping", DoubleType(), False),
    StructField("total", DoubleType(), False),
    StructField("payment_method", StringType(), False),
    StructField("metadata", StructType([
        StructField("shipping_address", StructType([
            StructField("country", StringType(), True),
            StructField("state", StringType(), True)
        ]), True)
    ]), True)
])

# Generic event schema (can handle all event types)
generic_event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("cart_total_items", IntegerType(), True),
    StructField("order_id", StringType(), True),
    StructField("items", StringType(), True),  # JSON string
    StructField("subtotal", DoubleType(), True),
    StructField("tax", DoubleType(), True),
    StructField("shipping", DoubleType(), True),
    StructField("total", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("search_query", StringType(), True),
    StructField("results_count", IntegerType(), True),
    StructField("metadata", StringType(), True)  # JSON string
])


def get_schema_for_event_type(event_type):
    """
    Get the appropriate schema for an event type
    
    Args:
        event_type: Type of event (page_view, search, etc.)
    
    Returns:
        StructType schema
    """
    schemas = {
        'page_view': page_view_schema,
        'search': search_schema,
        'add_to_cart': add_to_cart_schema,
        'remove_from_cart': remove_from_cart_schema,
        'purchase': purchase_schema
    }
    
    return schemas.get(event_type, generic_event_schema)
