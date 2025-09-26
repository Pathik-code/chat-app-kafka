#!/bin/bash

echo "🚀 Starting PostgreSQL-Powered Kafka Chat Application"

# Check if Docker is running
if ! docker --version > /dev/null 2>&1; then
    echo "❌ Docker is not installed or not running"
    exit 1
fi

# Check if Kafka and PostgreSQL are running
echo "📋 Checking services..."

if ! docker ps | grep -q chat-kafka; then
    echo "❌ Kafka is not running. Starting Kafka infrastructure..."
    cd ../kafka-docker
    docker-compose up -d
    echo "⏳ Waiting for services to be ready..."
    sleep 15
    cd ../chat-app
else
    echo "✅ Kafka is running"
fi

if ! docker ps | grep -q chat-postgres; then
    echo "❌ PostgreSQL is not running. Please start the infrastructure:"
    echo "   cd kafka-docker && docker-compose up -d"
    exit 1
else
    echo "✅ PostgreSQL is running"
fi

# Create Kafka topics if they don't exist
echo "📋 Creating Kafka topics..."

docker exec chat-kafka kafka-topics --create \
    --topic group-messages \
    --bootstrap-server localhost:9092 \
    --partitions 6 \
    --replication-factor 1 \
    --if-not-exists

docker exec chat-kafka kafka-topics --create \
    --topic notifications \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo "✅ Topics created successfully"

# Setup virtual environment and install dependencies
if [ ! -d "venv" ]; then
    echo "📦 Creating virtual environment..."
    python3 -m venv venv
fi

echo "📦 Activating virtual environment and installing dependencies..."
source venv/bin/activate

# Upgrade pip first
pip install --upgrade pip

# Install requirements
pip install -r requirements.txt

# Check database connection
echo "🔍 Testing database connection..."
python3 -c "
import sys
sys.path.append('.')
try:
    from src.database import PostgresChatDatabase
    db = PostgresChatDatabase()
    with db.get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute('SELECT COUNT(*) FROM users')
            count = cursor.fetchone()[0]
    print(f'✅ Database connected successfully. Found {count} users.')
    db.close()
except Exception as e:
    print(f'❌ Database connection failed: {e}')
    print('Please ensure PostgreSQL is running and initialized.')
    exit(1)
"

if [ $? -ne 0 ]; then
    echo "❌ Database connection test failed"
    exit 1
fi

# Test Kafka connection
echo "🔍 Testing Kafka connection..."
python3 -c "
from confluent_kafka import Producer, Consumer
from config.settings import config
import os

config_name = os.getenv('FLASK_ENV', 'development')
conf = config[config_name]

try:
    # Test producer
    producer = Producer(conf.KAFKA_PRODUCER_CONFIG)
    print('✅ Kafka producer initialized successfully')
    
    # Test consumer
    consumer = Consumer(conf.KAFKA_CONSUMER_CONFIG)
    print('✅ Kafka consumer initialized successfully')
    
    consumer.close()
    print('✅ Kafka connection test passed')
except Exception as e:
    print(f'❌ Kafka connection failed: {e}')
    exit(1)
"

if [ $? -ne 0 ]; then
    echo "❌ Kafka connection test failed"
    exit 1
fi

# Set environment variables
export FLASK_ENV=development
export FLASK_DEBUG=True

# Start the web application
echo ""
echo "🌐 Starting Flask application with PostgreSQL and Kafka..."
echo ""
echo "   📱 Web Interface: http://localhost:5000"
echo "   🔍 Kafka UI: http://localhost:8080"
echo "   🗄️  pgAdmin: http://localhost:8081"
echo ""
echo "   Demo accounts:"
echo "   - alice / alice123"
echo "   - bob / bob123"
echo "   - charlie / charlie123"
echo ""
echo "   Press Ctrl+C to stop the server"
echo ""

cd web
python app.py
