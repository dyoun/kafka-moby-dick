#!/usr/bin/env python3
import json
import re
from pyflink.common import Configuration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.connectors.elasticsearch import Elasticsearch7SinkBuilder
from pyflink.datastream.formats.json import JsonRowDeserializationSchema, JsonRowSerializationSchema
from pyflink.common.typeinfo import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.table import StreamTableEnvironment

def main():
    # Configuration
    config = Configuration()
    config.set_string("python.client.executable", "python3")
    
    # Create execution environment
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    
    # Add Kafka and Elasticsearch connectors JAR files (these would need to be provided)
    env.add_jars("file:///opt/flink/lib/flink-sql-connector-kafka-1.18.0.jar")
    env.add_jars("file:///opt/flink/lib/flink-sql-connector-elasticsearch7-1.18.0.jar")
    
    # Define common words to filter out
    COMMON_WORDS = {
        'the', 'a', 'an', 'and', 'or', 'but', 'in', 'on', 'at', 'to', 'for', 'of', 'with', 'by',
        'from', 'up', 'about', 'into', 'through', 'during', 'before', 'after', 'above', 'below',
        'between', 'among', 'this', 'that', 'these', 'those', 'i', 'me', 'my', 'myself', 'we',
        'our', 'ours', 'ourselves', 'you', 'your', 'yours', 'yourself', 'yourselves', 'he', 'him',
        'his', 'himself', 'she', 'her', 'hers', 'herself', 'it', 'its', 'itself', 'they', 'them',
        'their', 'theirs', 'themselves', 'what', 'which', 'who', 'whom', 'whose', 'when', 'where',
        'why', 'how', 'all', 'any', 'both', 'each', 'few', 'more', 'most', 'other', 'some', 'such',
        'no', 'nor', 'not', 'only', 'own', 'same', 'so', 'than', 'too', 'very', 'can', 'will',
        'just', 'should', 'now', 'is', 'was', 'are', 'were', 'be', 'been', 'being', 'have', 'has',
        'had', 'do', 'does', 'did', 'would', 'could', 'should'
    }
    
    # Create Kafka source
    kafka_source = KafkaSource.builder() \
        .set_bootstrap_servers("kafka:29092") \
        .set_topics("moby-dick-pages") \
        .set_group_id("flink-wordcount-group") \
        .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()
    
    # Read from Kafka
    kafka_stream = env.from_source(kafka_source, "Kafka Source")
    
    def parse_page(json_str):
        """Parse JSON page and extract content"""
        try:
            data = json.loads(json_str)
            return data.get('content', '')
        except:
            return ''
    
    def extract_words(content):
        """Extract words from content, filter common words"""
        # Convert to lowercase and extract words
        words = re.findall(r'\b[a-zA-Z]+\b', content.lower())
        # Filter out common words and short words
        return [word for word in words if word not in COMMON_WORDS and len(word) > 2]
    
    def create_word_count_record(word, count, timestamp):
        """Create word count record for Elasticsearch"""
        return {
            'word': word,
            'count': count,
            'timestamp': timestamp,
            '@timestamp': timestamp
        }
    
    # Process pages and count words
    pages = kafka_stream.map(parse_page, output_type=Types.STRING())
    
    # Extract words from each page
    words = pages.flat_map(lambda content: extract_words(content), output_type=Types.STRING())
    
    # Count words using keyed stream
    word_counts = words \
        .map(lambda word: (word, 1), output_type=Types.TUPLE([Types.STRING(), Types.INT()])) \
        .key_by(lambda x: x[0]) \
        .reduce(lambda a, b: (a[0], a[1] + b[1]))
    
    # Convert to format suitable for Elasticsearch
    import time
    current_time = int(time.time() * 1000)  # Elasticsearch expects milliseconds
    
    es_records = word_counts.map(
        lambda word_count: json.dumps(create_word_count_record(word_count[0], word_count[1], current_time)),
        output_type=Types.STRING()
    )
    
    # Print results (for debugging)
    word_counts.print()
    
    # Create Elasticsearch sink
    es_sink = Elasticsearch7SinkBuilder() \
        .set_hosts(["http://elasticsearch:9200"]) \
        .set_emitter(lambda element, context, indexer: indexer.add(
            {"index": "moby-dick-wordcount", "type": "_doc"}, element)) \
        .build()
    
    # Send to Elasticsearch
    es_records.sink_to(es_sink)
    
    # Execute the job
    env.execute("Moby Dick Word Count")

if __name__ == '__main__':
    main()