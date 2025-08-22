#!/bin/bash

# Script to create Kafka topics for the e-commerce system

echo "Creating Kafka topics for e-commerce event flow..."

# Topics to create
TOPICS=("orders" "inventory" "payments" "shipping" "notifications")

# Function to create a topic
create_topic() {
    local topic_name=$1
    echo "Creating topic: $topic_name"
    
    docker exec kafka kafka-topics \
        --bootstrap-server localhost:9092 \
        --create \
        --topic $topic_name \
        --partitions 3 \
        --replication-factor 1 \
        --if-not-exists
    
    if [ $? -eq 0 ]; then
        echo "✅ Topic '$topic_name' created successfully"
    else
        echo "❌ Failed to create topic '$topic_name'"
    fi
}

# Check if Kafka is running
echo "Checking if Kafka is running..."
if ! docker ps | grep -q "kafka"; then
    echo "❌ Kafka container is not running. Please start it with: docker-compose up -d"
    exit 1
fi

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 5

# Create all topics
for topic in "${TOPICS[@]}"; do
    create_topic "$topic"
done

echo ""
echo "📋 Listing all topics:"
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

echo ""
echo "✅ Topic creation complete!"
echo "💡 You can view topics in Kafka UI: http://localhost:8080"