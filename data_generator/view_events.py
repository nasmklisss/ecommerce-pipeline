"""
Event Viewer - Inspect generated events
"""

import json
import sys
from collections import Counter


def view_events(filename: str = "sample_events.jsonl", limit: int = 5):
    """
    View sample events from file
    
    Args:
        filename: JSONL file containing events
        limit: Number of events to display
    """
    print(f"Reading events from: {filename}")
    print("=" * 80)
    
    try:
        with open(filename, 'r') as f:
            events = [json.loads(line) for line in f]
        
        print(f"\n📊 SUMMARY")
        print("-" * 80)
        print(f"Total Events: {len(events)}")
        
        # Event type distribution
        event_types = Counter(e['event_type'] for e in events)
        print(f"\nEvent Types:")
        for event_type, count in event_types.most_common():
            percentage = (count / len(events)) * 100
            bar = "█" * int(percentage / 2)
            print(f"  {event_type:20} : {count:4} ({percentage:5.1f}%) {bar}")
        
        # Unique users
        unique_users = len(set(e['user_id'] for e in events))
        print(f"\nUnique Users: {unique_users}")
        
        # Unique sessions
        unique_sessions = len(set(e['session_id'] for e in events))
        print(f"Unique Sessions: {unique_sessions}")
        
        # Sample events
        print(f"\n📝 SAMPLE EVENTS (first {limit})")
        print("=" * 80)
        
        for i, event in enumerate(events[:limit], 1):
            print(f"\n[Event {i}] {event['event_type'].upper()}")
            print("-" * 80)
            
            # Pretty print event
            for key, value in event.items():
                if isinstance(value, (dict, list)):
                    print(f"{key:20} : {json.dumps(value, indent=2)}")
                else:
                    print(f"{key:20} : {value}")
        
        # Purchase events summary
        purchases = [e for e in events if e['event_type'] == 'purchase']
        if purchases:
            print(f"\n💰 PURCHASE SUMMARY")
            print("-" * 80)
            print(f"Total Purchases: {len(purchases)}")
            
            total_revenue = sum(p['total'] for p in purchases)
            avg_order_value = total_revenue / len(purchases)
            
            print(f"Total Revenue: ${total_revenue:,.2f}")
            print(f"Average Order Value: ${avg_order_value:.2f}")
            
            # Show one sample purchase
            if purchases:
                print(f"\nSample Purchase:")
                sample_purchase = purchases[0]
                print(f"  Order ID: {sample_purchase['order_id']}")
                print(f"  Items: {len(sample_purchase['items'])}")
                print(f"  Total: ${sample_purchase['total']:.2f}")
                print(f"  Payment: {sample_purchase['payment_method']}")
        
    except FileNotFoundError:
        print(f"❌ File not found: {filename}")
        print(f"Run 'python save_events.py' first to generate sample events.")
        sys.exit(1)
    except json.JSONDecodeError as e:
        print(f"❌ Error parsing JSON: {e}")
        sys.exit(1)


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='View generated e-commerce events')
    parser.add_argument('--file', default='sample_events.jsonl', help='JSONL file to read')
    parser.add_argument('--limit', type=int, default=3, help='Number of events to display')
    
    args = parser.parse_args()
    
    view_events(args.file, args.limit)
