# Kafka Moby Dick Word Count Pipeline

A real-time streaming pipeline that processes Moby Dick text through Kafka, analyzes word frequency with Apache Flink, and displays results in an Elasticsearch/Kibana dashboard.

## Architecture

```
Moby Dick Text → Kafka Producer → Kafka Topic → Flink Job → Elasticsearch → Kibana Dashboard
```

## Prerequisites

- Docker and Docker Compose
- Python 3.8+
- pip

## Quick Start

### Option 1: Automated Setup
```bash
./run_pipeline.sh
```

### Option 2: Manual Setup

1. **Create and activate virtual environment:**
```bash
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

2. **Start the infrastructure:**
```bash
docker-compose up -d
```

3. **Install Python dependencies:**
```bash
pip install -r requirements.txt
```

4. **Set up Elasticsearch and Kibana:**
```bash
python setup_dashboard.py
```

5. **Send Moby Dick pages to Kafka:**
```bash
python producer.py
```

6. **Run the Flink word count job:**
```bash
# Option 1: Python DataStream API
python flink_wordcount.py

# Option 2: SQL API (simpler)
python flink_wordcount_sql.py
```

7. **View the dashboard:**
   - Open http://localhost:5601 (Kibana)
   - Go to Analytics → Dashboard
   - Create visualizations using the `moby-dick-wordcount*` index pattern

## Services

- **Kafka**: localhost:9092
- **Zookeeper**: localhost:2181
- **Elasticsearch**: localhost:9200
- **Kibana**: localhost:5601
- **Flink JobManager**: localhost:8081

## Pipeline Details

### Data Flow
1. **Producer** (`producer.py`): Splits Moby Dick into pages (50 lines each) and sends to Kafka topic `moby-dick-pages`
2. **Flink Job**: Consumes pages, extracts words, filters common words (the, a, an, etc.), counts occurrences
3. **Elasticsearch**: Stores word counts with timestamps
4. **Kibana**: Visualizes top words in real-time dashboard

### Word Filtering
The pipeline filters out common words including:
- Articles: the, a, an
- Prepositions: in, on, at, to, for, of, with, by
- Pronouns: I, you, he, she, it, they, we
- Common verbs: is, was, are, were, be, have, has, do
- And many more...

### Data Schema
Elasticsearch documents contain:
```json
{
  "word": "whale",
  "count": 156,
  "@timestamp": "2023-12-12T10:00:00.000Z"
}
```

## Troubleshooting

### Services not starting
```bash
# Check service status
docker-compose ps

# View logs
docker-compose logs [service-name]

# Restart services
docker-compose restart
```

### Kafka connection issues
```bash
# Create topic manually
docker exec kafka kafka-topics --create --topic moby-dick-pages --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# List topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Consume messages (for debugging)
docker exec kafka kafka-console-consumer --topic moby-dick-pages --bootstrap-server localhost:9092 --from-beginning
```

### Elasticsearch issues
```bash
# Check Elasticsearch health
curl http://localhost:9200/_health

# View indices
curl http://localhost:9200/_cat/indices

# Query word counts
curl http://localhost:9200/moby-dick-wordcount/_search
```

### Flink issues
- Check Flink UI at http://localhost:8081
- PyFlink has compatibility issues with Python 3.13
- Use Flink SQL or Java for production deployments
- For Python 3.8-3.11, you can install: `pip install pyflink==1.18.0`

## Customization

### Adjust page size
Modify `lines_per_page` in `producer.py`:
```python
pages = split_into_pages(text, lines_per_page=100)
```

### Add more stop words
Edit the `COMMON_WORDS` set in `flink_wordcount.py`:
```python
COMMON_WORDS.update(['word1', 'word2', 'word3'])
```

### Change update frequency
Modify the sleep interval in `producer.py`:
```python
time.sleep(0.5)  # Slower processing
```

## Advanced Usage

### Running in Production
- Increase Kafka partitions for parallel processing
- Scale Flink TaskManager replicas
- Configure Elasticsearch cluster
- Set up proper monitoring and alerting

### Alternative Data Sources
The pipeline can be adapted for other texts by:
1. Replacing `moby-dick.txt` with your text file
2. Adjusting the producer logic if needed
3. Modifying word filtering rules for your domain

## Clean Up

```bash
# Stop all services
docker-compose down

# Remove volumes (WARNING: deletes all data)
docker-compose down -v
```