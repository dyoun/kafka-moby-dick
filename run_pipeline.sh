#!/bin/bash

echo "Starting Kafka Moby Dick Word Count Pipeline"
echo "=============================================="

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker first."
    exit 1
fi

# Start infrastructure
echo "🚀 Starting infrastructure with Docker Compose..."
docker-compose up -d

echo "⏳ Waiting for services to start..."
sleep 30

# Activate virtual environment
echo "🐍 Activating Python virtual environment..."
source venv/bin/activate

# Check if Python dependencies are installed
if ! python -c "import kafka" 2>/dev/null; then
    echo "📦 Installing Python dependencies..."
    pip install -r requirements.txt
fi

# Check if Moby Dick file exists
if [ ! -f "moby-dick.txt" ]; then
    echo "📚 Downloading Moby Dick from Project Gutenberg..."
    curl -o moby-dick.txt https://www.gutenberg.org/files/2701/2701-0.txt
fi

# Set up Elasticsearch and Kibana
echo "🔧 Setting up Elasticsearch and Kibana..."
python setup_dashboard.py

# Create Kafka topic
echo "📡 Creating Kafka topic..."
docker exec kafka kafka-topics --create --topic moby-dick-pages --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 --if-not-exists

# Send pages to Kafka
echo "📖 Sending Moby Dick pages to Kafka..."
python producer.py

echo ""
echo "✅ Pipeline setup complete!"
echo ""
echo "Services:"
echo "- Kafka: http://localhost:9092"
echo "- Elasticsearch: http://localhost:9200"
echo "- Kibana: http://localhost:5601"
echo "- Flink JobManager: http://localhost:8081"
echo ""
echo "Next steps:"
echo "1. Run the Flink job: python flink_wordcount.py"
echo "2. Open Kibana dashboard: http://localhost:5601"
echo "3. Create visualizations using 'moby-dick-wordcount*' index pattern"
echo ""
echo "To stop the pipeline: docker-compose down"