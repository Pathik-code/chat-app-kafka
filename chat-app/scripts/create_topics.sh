#!/bin/bash

echo "Creating Kafka topics for chat application..."

KAFKA_CONTAINER="chat-kafka"
BOOTSTRAP_SERVER="localhost:9092"

# Function to create topic
create_topic() {
    local topic_name=$1
    local partitions=$2
    local replication_factor=$3
    
    echo "Creating topic: $topic_name with $partitions partitions"
    
    docker exec $KAFKA_CONTAINER kafka-topics --create \
        --topic $topic_name \
        --bootstrap-server $BOOTSTRAP_SERVER \
        --partitions $partitions \
        --replication-factor $replication_factor \
        --if-not-exists
    
    if [ $? -eq 0 ]; then
        echo "✅ Topic '$topic_name' created successfully"
    else
        echo "❌ Failed to create topic '$topic_name'"
    fi
}

# Create topics
create_topic "chat-messages" 3 1
create_topic "user-events" 3 1
create_topic "notifications" 2 1
create_topic "analytics" 6 1

echo ""
echo "📋 Listing all topics:"
docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server $BOOTSTRAP_SERVER

echo ""
echo "🎉 Topic creation completed!"
