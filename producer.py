#!/usr/bin/env python3
import json
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

def create_producer():
    """Create Kafka producer with JSON serializer"""
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )

def split_into_pages(text, lines_per_page=50):
    """Split text into pages with specified number of lines"""
    lines = text.split('\n')
    pages = []
    
    for i in range(0, len(lines), lines_per_page):
        page_lines = lines[i:i + lines_per_page]
        page_content = '\n'.join(page_lines).strip()
        if page_content:  # Only add non-empty pages
            pages.append({
                'page_number': len(pages) + 1,
                'content': page_content,
                'timestamp': time.time()
            })
    
    return pages

def main():
    # Read Moby Dick
    try:
        with open('moby-dick.txt', 'r', encoding='utf-8') as f:
            text = f.read()
    except FileNotFoundError:
        print("Error: moby-dick.txt not found. Please download it first.")
        return
    
    # Create producer
    producer = create_producer()
    
    # Split into pages
    pages = split_into_pages(text)
    print(f"Split Moby Dick into {len(pages)} pages")
    
    # Send pages to Kafka topic
    topic = 'moby-dick-pages'
    
    try:
        for i, page in enumerate(pages):
            # Send message
            future = producer.send(
                topic,
                key=f"page_{page['page_number']}",
                value=page
            )
            
            # Wait for message to be sent
            record_metadata = future.get(timeout=10)
            
            if (i + 1) % 10 == 0:
                print(f"Sent page {i + 1}/{len(pages)} to topic '{topic}'")
            
            # Small delay to avoid overwhelming the system
            time.sleep(0.1)
        
        print(f"Successfully sent all {len(pages)} pages to Kafka topic '{topic}'")
        
    except KafkaError as e:
        print(f"Error sending to Kafka: {e}")
    
    finally:
        producer.close()

if __name__ == '__main__':
    main()