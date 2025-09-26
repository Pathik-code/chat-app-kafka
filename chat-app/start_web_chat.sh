#!/bin/bash

echo "🚀 Starting Kafka Group Chat Web Application"

# Check if Kafka is running
if ! docker ps | grep -q kafka; then
    echo "❌ Kafka is not running. Please start Kafka first:"
    echo "   cd kafka-docker && docker-compose up -d"
    exit 1
fi

# Create necessary topics if they don't exist
echo "📋 Creating Kafka topics..."

docker exec kafka kafka-topics --create \
    --topic group-messages \
    --bootstrap-server localhost:9092 \
    --partitions 6 \
    --replication-factor 1 \
    --if-not-exists

echo "✅ Topics created successfully"

# Install dependencies if needed
if [ ! -d "venv" ]; then
    echo "📦 Creating virtual environment..."
    python3 -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
else
    source venv/bin/activate
fi

# Start the web application
echo "🌐 Starting Flask application..."
echo "   Open your browser and go to: http://localhost:5000"
echo "   Press Ctrl+C to stop the server"
echo ""

cd web
python app.py
