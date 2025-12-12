#!/usr/bin/env python3
"""
Alternative Flink SQL implementation for word counting
This version uses Flink SQL which is often easier to manage
"""

from pyflink.table import EnvironmentSettings, TableEnvironment

def main():
    # Create table environment
    env_settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    table_env = TableEnvironment.create(env_settings)
    
    # Add Kafka and Elasticsearch connectors
    table_env.get_config().set("pipeline.jars", 
        "file:///opt/flink/lib/flink-sql-connector-kafka-1.18.0.jar;"
        "file:///opt/flink/lib/flink-sql-connector-elasticsearch7-1.18.0.jar")
    
    # Create Kafka source table
    kafka_ddl = """
        CREATE TABLE moby_dick_pages (
            page_number BIGINT,
            content STRING,
            ts TIMESTAMP(3),
            WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'moby-dick-pages',
            'properties.bootstrap.servers' = 'kafka:29092',
            'properties.group.id' = 'flink-sql-group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'ISO-8601'
        )
    """
    
    # Create Elasticsearch sink table
    es_ddl = """
        CREATE TABLE word_counts (
            word STRING,
            count_value BIGINT,
            last_updated TIMESTAMP(3),
            PRIMARY KEY (word) NOT ENFORCED
        ) WITH (
            'connector' = 'elasticsearch-7',
            'hosts' = 'http://elasticsearch:9200',
            'index' = 'moby-dick-wordcount'
        )
    """
    
    # Execute DDL statements
    table_env.execute_sql(kafka_ddl)
    table_env.execute_sql(es_ddl)
    
    # Register UDF for word extraction and filtering
    table_env.execute_sql("""
        CREATE TEMPORARY FUNCTION extract_words AS 'WordExtractorFunction'
    """)
    
    # Word count query with filtering
    word_count_query = """
        INSERT INTO word_counts
        SELECT 
            word,
            COUNT(*) as count_value,
            MAX(ts) as last_updated
        FROM (
            SELECT 
                REGEXP_EXTRACT(
                    LOWER(REGEXP_REPLACE(content, '[^a-zA-Z\\s]', ' ')), 
                    '\\b([a-z]{3,})\\b'
                ) as word,
                ts
            FROM moby_dick_pages,
            UNNEST(SPLIT(REGEXP_REPLACE(LOWER(content), '[^a-zA-Z\\s]', ' '), ' ')) AS t(word)
            WHERE 
                LENGTH(TRIM(word)) > 2
                AND word NOT IN (
                    'the', 'and', 'for', 'are', 'but', 'not', 'you', 'all', 
                    'can', 'her', 'was', 'one', 'our', 'had', 'day', 'get', 
                    'has', 'him', 'his', 'how', 'its', 'may', 'new', 'now', 
                    'old', 'see', 'two', 'who', 'boy', 'did', 'way', 'she',
                    'that', 'have', 'this', 'will', 'your', 'from', 'they',
                    'know', 'want', 'been', 'good', 'much', 'some', 'time',
                    'very', 'when', 'come', 'here', 'just', 'like', 'long',
                    'make', 'many', 'over', 'such', 'take', 'than', 'them',
                    'well', 'were', 'with'
                )
        )
        WHERE word IS NOT NULL AND word != ''
        GROUP BY word
    """
    
    # Execute the streaming query
    table_env.execute_sql(word_count_query)

if __name__ == '__main__':
    main()