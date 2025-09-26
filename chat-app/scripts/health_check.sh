#!/bin/bash

echo "🔍 Checking Kafka setup..."

KAFKA_CONTAINER="kafka"
ZOOKEEPER_CONTAINER="zookeeper"

# Check if containers are running
echo "📦 Checking containers status:"
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" --filter "name=$KAFKA_CONTAINER"
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" --filter "name=$ZOOKEEPER_CONTAINER"

echo ""

# Check Kafka connectivity
echo "🔗 Testing Kafka connectivity:"
if docker exec $KAFKA_CONTAINER kafka-broker-api-versions --bootstrap-server localhost:9092 >/dev/null 2>&1; then
    echo "✅ Kafka is responding"
else
    echo "❌ Kafka is not responding"
    exit 1
fi

# List topics
echo ""
echo "📋 Available topics:"
docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server localhost:9092

# Show topic details
echo ""
echo "📊 Topic details:"
docker exec $KAFKA_CONTAINER kafka-topics --describe --bootstrap-server localhost:9092

echo ""
echo "🎉 Kafka health check completed!"
