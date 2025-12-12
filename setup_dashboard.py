#!/usr/bin/env python3
"""
Script to set up Elasticsearch index template and Kibana dashboard
"""

import requests
import json
import time

def wait_for_elasticsearch(es_url="http://localhost:9200", max_retries=30):
    """Wait for Elasticsearch to be ready"""
    for i in range(max_retries):
        try:
            response = requests.get(es_url)
            if response.status_code == 200:
                print("Elasticsearch is ready!")
                return True
        except requests.exceptions.ConnectionError:
            pass
        
        print(f"Waiting for Elasticsearch... ({i+1}/{max_retries})")
        time.sleep(2)
    
    return False

def create_index_template(es_url="http://localhost:9200"):
    """Create index template for word count data"""
    template = {
        "index_patterns": ["moby-dick-wordcount*"],
        "template": {
            "mappings": {
                "properties": {
                    "word": {
                        "type": "keyword"
                    },
                    "count": {
                        "type": "long"
                    },
                    "timestamp": {
                        "type": "date",
                        "format": "epoch_millis"
                    },
                    "@timestamp": {
                        "type": "date"
                    }
                }
            },
            "settings": {
                "number_of_shards": 1,
                "number_of_replicas": 0
            }
        }
    }
    
    url = f"{es_url}/_index_template/moby-dick-wordcount-template"
    response = requests.put(url, json=template)
    
    if response.status_code in [200, 201]:
        print("Index template created successfully!")
    else:
        print(f"Failed to create index template: {response.text}")

def create_sample_data(es_url="http://localhost:9200"):
    """Create some sample data for testing the dashboard"""
    sample_words = [
        {"word": "whale", "count": 100, "@timestamp": "2023-12-12T10:00:00"},
        {"word": "ship", "count": 85, "@timestamp": "2023-12-12T10:01:00"},
        {"word": "sea", "count": 75, "@timestamp": "2023-12-12T10:02:00"},
        {"word": "captain", "count": 65, "@timestamp": "2023-12-12T10:03:00"},
        {"word": "ahab", "count": 45, "@timestamp": "2023-12-12T10:04:00"}
    ]
    
    for word_data in sample_words:
        url = f"{es_url}/moby-dick-wordcount/_doc"
        response = requests.post(url, json=word_data)
        if response.status_code in [200, 201]:
            print(f"Added sample word: {word_data['word']}")
        else:
            print(f"Failed to add sample word {word_data['word']}: {response.text}")

def wait_for_kibana(kibana_url="http://localhost:5601", max_retries=30):
    """Wait for Kibana to be ready"""
    for i in range(max_retries):
        try:
            response = requests.get(f"{kibana_url}/api/status")
            if response.status_code == 200:
                print("Kibana is ready!")
                return True
        except requests.exceptions.ConnectionError:
            pass
        
        print(f"Waiting for Kibana... ({i+1}/{max_retries})")
        time.sleep(2)
    
    return False

def create_index_pattern(kibana_url="http://localhost:5601"):
    """Create Kibana index pattern"""
    headers = {
        "Content-Type": "application/json",
        "kbn-xsrf": "true"
    }
    
    index_pattern = {
        "attributes": {
            "title": "moby-dick-wordcount*",
            "timeFieldName": "@timestamp"
        }
    }
    
    url = f"{kibana_url}/api/saved_objects/index-pattern/moby-dick-wordcount"
    response = requests.post(url, json=index_pattern, headers=headers)
    
    if response.status_code in [200, 201]:
        print("Index pattern created successfully!")
        return True
    else:
        print(f"Failed to create index pattern: {response.text}")
        return False

def main():
    print("Setting up Elasticsearch and Kibana for Moby Dick word count dashboard...")
    
    # Wait for services
    if not wait_for_elasticsearch():
        print("Elasticsearch is not ready. Please check if it's running.")
        return
    
    # Create index template
    create_index_template()
    
    # Create sample data
    create_sample_data()
    
    # Wait for Kibana
    if not wait_for_kibana():
        print("Kibana is not ready. Please check if it's running.")
        return
    
    # Create index pattern
    if create_index_pattern():
        print("\n" + "="*60)
        print("SETUP COMPLETE!")
        print("="*60)
        print("Kibana Dashboard: http://localhost:5601")
        print("Elasticsearch: http://localhost:9200")
        print("\nTo create visualizations in Kibana:")
        print("1. Go to Analytics -> Dashboard")
        print("2. Create new dashboard")
        print("3. Add visualization -> Aggregation based")
        print("4. Choose 'Data table' or 'Bar chart'")
        print("5. Use 'moby-dick-wordcount*' index pattern")
        print("6. Aggregate by 'Terms' on 'word.keyword' field")
        print("7. Metric: 'Max' of 'count' field")
        print("="*60)

if __name__ == '__main__':
    main()