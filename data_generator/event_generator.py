"""
E-Commerce Event Generator
Simulates realistic user events for an online store
Events: page_view, add_to_cart, remove_from_cart, purchase, search
"""

import json
import random
import time
from datetime import datetime, timedelta
from typing import Dict, List
import uuid


class EcommerceEventGenerator:
    """Generates realistic e-commerce events"""
    
    def __init__(self):
        # Product catalog
        self.products = [
            {"id": "PROD-001", "name": "Wireless Mouse", "category": "Electronics", "price": 29.99},
            {"id": "PROD-002", "name": "USB-C Cable", "category": "Electronics", "price": 12.99},
            {"id": "PROD-003", "name": "Laptop Stand", "category": "Electronics", "price": 45.99},
            {"id": "PROD-004", "name": "Mechanical Keyboard", "category": "Electronics", "price": 89.99},
            {"id": "PROD-005", "name": "Webcam HD", "category": "Electronics", "price": 59.99},
            {"id": "PROD-006", "name": "Coffee Mug", "category": "Home", "price": 14.99},
            {"id": "PROD-007", "name": "Desk Lamp", "category": "Home", "price": 34.99},
            {"id": "PROD-008", "name": "Notebook Set", "category": "Office", "price": 19.99},
            {"id": "PROD-009", "name": "Water Bottle", "category": "Home", "price": 24.99},
            {"id": "PROD-010", "name": "Phone Stand", "category": "Electronics", "price": 15.99},
        ]
        
        # User simulation data
        self.active_sessions = {}  # Track active user sessions
        self.user_pool = [f"user_{i:04d}" for i in range(1, 101)]  # 100 simulated users
        
        # Event type weights (realistic distribution)
        self.event_weights = {
            "page_view": 50,
            "search": 15,
            "add_to_cart": 20,
            "remove_from_cart": 5,
            "purchase": 10
        }
        
    def generate_session_id(self) -> str:
        """Generate unique session ID"""
        return str(uuid.uuid4())
    
    def get_or_create_session(self, user_id: str) -> Dict:
        """Get existing session or create new one"""
        if user_id not in self.active_sessions:
            self.active_sessions[user_id] = {
                "session_id": self.generate_session_id(),
                "cart": [],
                "viewed_products": [],
                "start_time": datetime.utcnow()
            }
        return self.active_sessions[user_id]
    
    def end_session(self, user_id: str):
        """End user session (simulate logout/timeout)"""
        if user_id in self.active_sessions:
            del self.active_sessions[user_id]
    
    def generate_page_view_event(self, user_id: str, session: Dict) -> Dict:
        """Generate page view event"""
        product = random.choice(self.products)
        session["viewed_products"].append(product["id"])
        
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": "page_view",
            "timestamp": datetime.utcnow().isoformat(),
            "user_id": user_id,
            "session_id": session["session_id"],
            "product_id": product["id"],
            "product_name": product["name"],
            "category": product["category"],
            "price": product["price"],
            "metadata": {
                "referrer": random.choice(["google", "direct", "facebook", "email", "instagram"]),
                "device": random.choice(["mobile", "desktop", "tablet"]),
                "browser": random.choice(["chrome", "safari", "firefox", "edge"])
            }
        }
    
    def generate_search_event(self, user_id: str, session: Dict) -> Dict:
        """Generate search event"""
        search_terms = [
            "wireless mouse", "keyboard", "laptop accessories", 
            "office supplies", "home decor", "electronics",
            "usb cable", "desk setup", "work from home"
        ]
        
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": "search",
            "timestamp": datetime.utcnow().isoformat(),
            "user_id": user_id,
            "session_id": session["session_id"],
            "search_query": random.choice(search_terms),
            "results_count": random.randint(5, 50),
            "metadata": {
                "device": random.choice(["mobile", "desktop", "tablet"])
            }
        }
    
    def generate_add_to_cart_event(self, user_id: str, session: Dict) -> Dict:
        """Generate add to cart event"""
        # Prefer recently viewed products
        if session["viewed_products"]:
            product_id = random.choice(session["viewed_products"][-5:])
            product = next(p for p in self.products if p["id"] == product_id)
        else:
            product = random.choice(self.products)
        
        quantity = random.randint(1, 3)
        
        # Add to cart
        cart_item = {
            "product_id": product["id"],
            "quantity": quantity,
            "price": product["price"]
        }
        session["cart"].append(cart_item)
        
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": "add_to_cart",
            "timestamp": datetime.utcnow().isoformat(),
            "user_id": user_id,
            "session_id": session["session_id"],
            "product_id": product["id"],
            "product_name": product["name"],
            "category": product["category"],
            "price": product["price"],
            "quantity": quantity,
            "cart_total_items": len(session["cart"])
        }
    
    def generate_remove_from_cart_event(self, user_id: str, session: Dict) -> Dict:
        """Generate remove from cart event"""
        if not session["cart"]:
            return None  # Can't remove if cart is empty
        
        # Remove random item from cart
        cart_item = random.choice(session["cart"])
        session["cart"].remove(cart_item)
        
        product = next(p for p in self.products if p["id"] == cart_item["product_id"])
        
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": "remove_from_cart",
            "timestamp": datetime.utcnow().isoformat(),
            "user_id": user_id,
            "session_id": session["session_id"],
            "product_id": product["id"],
            "product_name": product["name"],
            "cart_total_items": len(session["cart"])
        }
    
    def generate_purchase_event(self, user_id: str, session: Dict) -> Dict:
        """Generate purchase event"""
        if not session["cart"]:
            return None  # Can't purchase if cart is empty
        
        # Calculate totals
        subtotal = sum(item["price"] * item["quantity"] for item in session["cart"])
        tax = round(subtotal * 0.08, 2)  # 8% tax
        shipping = 5.99 if subtotal < 50 else 0  # Free shipping over $50
        total = round(subtotal + tax + shipping, 2)
        
        purchase_event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "purchase",
            "timestamp": datetime.utcnow().isoformat(),
            "user_id": user_id,
            "session_id": session["session_id"],
            "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
            "items": session["cart"].copy(),
            "subtotal": subtotal,
            "tax": tax,
            "shipping": shipping,
            "total": total,
            "payment_method": random.choice(["credit_card", "debit_card", "paypal", "apple_pay"]),
            "metadata": {
                "shipping_address": {
                    "country": random.choice(["US", "UK", "CA", "AU"]),
                    "state": random.choice(["CA", "NY", "TX", "FL", "WA"])
                }
            }
        }
        
        # Clear cart after purchase
        session["cart"] = []
        
        return purchase_event
    
    def generate_event(self) -> Dict:
        """Generate a random event based on realistic weights"""
        # Select random user
        user_id = random.choice(self.user_pool)
        
        # Get or create session
        session = self.get_or_create_session(user_id)
        
        # Randomly end some sessions (10% chance)
        if random.random() < 0.10:
            self.end_session(user_id)
            session = self.get_or_create_session(user_id)
        
        # Choose event type based on weights
        event_types = list(self.event_weights.keys())
        weights = list(self.event_weights.values())
        event_type = random.choices(event_types, weights=weights)[0]
        
        # Generate event
        event_generators = {
            "page_view": self.generate_page_view_event,
            "search": self.generate_search_event,
            "add_to_cart": self.generate_add_to_cart_event,
            "remove_from_cart": self.generate_remove_from_cart_event,
            "purchase": self.generate_purchase_event
        }
        
        event = event_generators[event_type](user_id, session)
        
        # Some events might return None (e.g., can't remove from empty cart)
        if event is None:
            # Generate page view instead
            event = self.generate_page_view_event(user_id, session)
        
        return event
    
    def stream_events(self, events_per_second: int = 5, duration_seconds: int = 60):
        """
        Stream events continuously
        
        Args:
            events_per_second: Number of events to generate per second
            duration_seconds: How long to run (None for infinite)
        """
        print(f"Starting event stream: {events_per_second} events/sec")
        print(f"Duration: {duration_seconds}s" if duration_seconds else "Duration: infinite")
        print("-" * 60)
        
        start_time = time.time()
        event_count = 0
        
        try:
            while True:
                # Generate events for this second
                for _ in range(events_per_second):
                    event = self.generate_event()
                    event_count += 1
                    
                    # Print event (in production, this would go to Kafka)
                    print(f"[{event_count}] {event['event_type']:15} | User: {event['user_id']:10} | {event.get('product_name', event.get('search_query', 'N/A'))}")
                    
                    # Optionally save to file for later use
                    # with open('events.jsonl', 'a') as f:
                    #     f.write(json.dumps(event) + '\n')
                
                # Sleep to maintain rate
                time.sleep(1)
                
                # Check duration
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break
                    
        except KeyboardInterrupt:
            print("\n" + "-" * 60)
            print(f"Stream stopped. Generated {event_count} events")
            print(f"Active sessions: {len(self.active_sessions)}")


def main():
    """Main function to run the event generator"""
    generator = EcommerceEventGenerator()
    
    # Run for 60 seconds, generating 5 events per second
    generator.stream_events(events_per_second=5, duration_seconds=60)
    
    # To run indefinitely:
    # generator.stream_events(events_per_second=5, duration_seconds=None)


if __name__ == "__main__":
    main()
