"""
Save generated events to JSONL file
Useful for testing downstream components without running the generator
"""

import json
import sys
import os

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from event_generator import EcommerceEventGenerator


def save_events_to_file(
    filename: str = "sample_events.jsonl",
    num_events: int = 1000,
    events_per_second: int = 10
):
    """
    Generate events and save to JSONL file
    
    Args:
        filename: Output file name
        num_events: Total number of events to generate
        events_per_second: Rate of event generation
    """
    generator = EcommerceEventGenerator()
    
    print(f"Generating {num_events} events...")
    print(f"Output file: {filename}")
    print("-" * 60)
    
    with open(filename, 'w') as f:
        event_count = 0
        
        while event_count < num_events:
            event = generator.generate_event()
            
            # Write to file
            f.write(json.dumps(event) + '\n')
            
            event_count += 1
            
            if event_count % 100 == 0:
                print(f"Generated {event_count} events...")
    
    print("-" * 60)
    print(f"✓ Successfully generated {event_count} events")
    print(f"✓ File saved: {filename}")
    
    # Print sample statistics
    print("\nEvent Type Distribution:")
    with open(filename, 'r') as f:
        events = [json.loads(line) for line in f]
    
    event_types = {}
    for event in events:
        event_type = event['event_type']
        event_types[event_type] = event_types.get(event_type, 0) + 1
    
    for event_type, count in sorted(event_types.items()):
        percentage = (count / len(events)) * 100
        print(f"  {event_type:20} : {count:4} ({percentage:5.1f}%)")


if __name__ == "__main__":
    # Generate 1000 sample events
    save_events_to_file(
        filename="sample_events.jsonl",
        num_events=1000
    )
