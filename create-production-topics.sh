#!/bin/bash

# Script to create production-ready topics with proper partitioning and replication

echo "Creating production-ready Kafka topics with advanced configurations..."

# Configuration variables
BOOTSTRAP_SERVERS="localhost:9092,localhost:9093,localhost:9094"
REPLICATION_FACTOR=3
MIN_INSYNC_REPLICAS=2

# Function to create a topic
create_topic() {
    local topic_name=$1
    local partitions=$2
    local retention_hours=$3
    local cleanup_policy=${4:-"delete"}
    local compression_type=${5:-"snappy"}
    
    echo "Creating topic: $topic_name (partitions: $partitions, retention: ${retention_hours}h)"
    
    docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server $BOOTSTRAP_SERVERS \
        --create \
        --topic $topic_name \
        --partitions $partitions \
        --replication-factor $REPLICATION_FACTOR \
        --config min.insync.replicas=$MIN_INSYNC_REPLICAS \
        --config retention.ms=$((retention_hours * 3600000)) \
        --config cleanup.policy=$cleanup_policy \
        --config compression.type=$compression_type \
        --config segment.ms=604800000 \
        --config max.message.bytes=1048576 \
        --if-not-exists
    
    if [ $? -eq 0 ]; then
        echo "✅ Topic '$topic_name' created successfully"
    else
        echo "❌ Failed to create topic '$topic_name'"
    fi
}

# Check if cluster is running
echo "Checking if Kafka cluster is running..."
if ! docker ps | grep -q "kafka-broker-1"; then
    echo "❌ Kafka cluster is not running. Please start it with: docker-compose -f docker-compose-cluster.yml up -d"
    exit 1
fi

# Wait for Kafka to be ready
echo "Waiting for Kafka cluster to be ready..."
sleep 15

echo ""
echo "🚀 Creating production topics with optimized configurations..."
echo ""

# Core e-commerce topics with different requirements

# Orders - Critical data, high partition count for scaling
create_topic "orders" 12 168 "delete" "snappy"  # 7 days retention, 12 partitions for high throughput

# Payments - Critical data, moderate partitions, longer retention for compliance
create_topic "payments" 6 2160 "delete" "lz4"  # 90 days retention, 6 partitions

# Inventory - High frequency updates, shorter retention
create_topic "inventory" 8 72 "delete" "snappy"  # 3 days retention, 8 partitions

# Shipping - Moderate frequency, standard retention
create_topic "shipping" 6 336 "delete" "snappy"  # 14 days retention, 6 partitions

# Notifications - High volume, shorter retention
create_topic "notifications" 10 24 "delete" "gzip"  # 1 day retention, 10 partitions

# Analytics topics
create_topic "analytics-events" 16 720 "delete" "snappy"  # 30 days retention, 16 partitions for analytics

# Customer behavior tracking
create_topic "customer-events" 8 168 "compact,delete" "snappy"  # 7 days, compacted for latest state

# Dead Letter Queue for failed messages
create_topic "dlq-orders" 3 2160 "delete" "gzip"  # 90 days retention for investigation
create_topic "dlq-payments" 3 2160 "delete" "gzip"
create_topic "dlq-inventory" 3 720 "delete" "gzip"  # 30 days
create_topic "dlq-shipping" 3 720 "delete" "gzip"
create_topic "dlq-notifications" 3 168 "delete" "gzip"  # 7 days

# Advanced topics for different use cases

# Audit logs - Long retention for compliance
create_topic "audit-logs" 4 8760 "delete" "gzip"  # 1 year retention

# Real-time metrics
create_topic "metrics" 8 72 "delete" "snappy"  # 3 days retention

# User sessions (compacted for latest state)
create_topic "user-sessions" 6 24 "compact" "snappy"  # 1 day retention, compacted

# Product catalog changes (compacted for latest state)
create_topic "product-catalog" 4 2160 "compact" "lz4"  # 90 days, compacted

# High-frequency price updates
create_topic "price-updates" 12 168 "compact,delete" "snappy"  # 7 days, compacted

# Regional topics for geographic distribution
create_topic "orders-us-east" 8 168 "delete" "snappy"
create_topic "orders-eu-west" 8 168 "delete" "snappy"
create_topic "orders-asia-pacific" 8 168 "delete" "snappy"

# Event sourcing topics for order lifecycle
create_topic "order-lifecycle-events" 10 8760 "delete" "snappy"  # 1 year for event sourcing

# Advanced patterns
create_topic "saga-coordination" 4 168 "delete" "lz4"  # For distributed transactions
create_topic "cdc-database-changes" 6 720 "delete" "snappy"  # Change Data Capture

echo ""
echo "📊 Listing all created topics:"
docker exec kafka-broker-1 kafka-topics --bootstrap-server $BOOTSTRAP_SERVERS --list

echo ""
echo "🔍 Detailed topic descriptions:"
for topic in orders payments inventory shipping notifications analytics-events; do
    echo ""
    echo "=== Topic: $topic ==="
    docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server $BOOTSTRAP_SERVERS \
        --describe \
        --topic $topic
done

echo ""
echo "✅ Production topics created successfully!"
echo ""
echo "📋 Topic Summary:"
echo "• Core e-commerce: orders, payments, inventory, shipping, notifications"
echo "• Analytics: analytics-events, customer-events, metrics"
echo "• Dead Letter Queues: dlq-* topics for error handling"
echo "• Audit & Compliance: audit-logs with 1-year retention"
echo "• Regional distribution: orders-* per region"
echo "• Advanced patterns: saga-coordination, cdc-database-changes"
echo ""
echo "🌐 Access Kafka UI at: http://localhost:8080"
echo "📊 Access Grafana at: http://localhost:3000 (admin/admin)"
echo "🔧 Access Prometheus at: http://localhost:9090"
echo ""
echo "💡 Next steps:"
echo "1. Update your services to use the multi-broker configuration:"
echo "   bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094']"
echo "2. Configure your producers with proper partitioning strategy"
echo "3. Set up consumer groups with proper scaling"
echo "4. Monitor using Grafana dashboards"