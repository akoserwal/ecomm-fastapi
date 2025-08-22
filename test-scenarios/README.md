# Advanced Kafka Testing Scenarios

This directory contains comprehensive test scenarios for advanced Kafka concepts and production patterns.

## Test Scenarios

### 1. High-Throughput Testing (`test-high-throughput.py`)
Tests batch processing and high-volume message production:
- **Batch Production**: Tests sending 5000 orders in batches with throughput monitoring
- **Concurrent Producers**: Tests 3 concurrent producers with 1000 orders each
- **Consumer Scaling**: Tests consumer performance with different batch sizes (10, 50, 100, 500)

**Run with**: `make test-high-throughput`

### 2. Exactly-Once Semantics (`test-exactly-once.py`)
Tests transactional producers and idempotent processing:
- **Transactional Producer**: Tests exactly-once delivery with 1000 events in transactions
- **Idempotent Processing**: Tests duplicate detection with 20% intentional duplicates
- **Failure Recovery**: Tests exactly-once guarantees during simulated failures
- **Transaction Coordination**: Tests consumer-producer transaction coordination

**Run with**: `make test-exactly-once`

### 3. Message Ordering (`test-ordering.py`)
Tests ordering guarantees within partitions:
- **Partition-Level Ordering**: Tests order lifecycle events (Created → Payment → Shipped → Delivered)
- **Cross-Partition Violations**: Demonstrates ordering is NOT guaranteed across partitions
- **Account Balance Ordering**: Critical scenario testing balance updates in correct order
- **Timestamp vs Kafka Ordering**: Shows difference between chronological and Kafka ordering

**Run with**: `make test-ordering`

### 4. Regional Partitioning (`test-regional.py`)
Tests geographic distribution and regional processing:
- **Regional Partitioning**: Tests orders distributed by region (US, EU, Asia)
- **Regional Consumer Groups**: Tests separate consumer groups per region
- **Compliance Processing**: Tests region-specific compliance requirements (GDPR, tax ID, etc.)
- **Regional Failover**: Tests failover between regional processing centers

**Run with**: `make test-regional`

### 5. Horizontal Scaling (`test-scaling.py`)
Tests partition scaling, consumer scaling, and broker scaling:
- **Partition Scaling**: Tests throughput impact with 1, 3, 6, 12 partitions
- **Consumer Scaling**: Tests scaling consumers within groups (1, 2, 4, 8 consumers)
- **Producer Scaling**: Tests multiple concurrent producers (1, 2, 4, 6 producers)
- **Broker Distribution**: Tests load distribution across multiple brokers
- **Dynamic Partition Increase**: Tests live partition scaling from 3 to 9 partitions

**Run with**: `make test-scaling`

## Prerequisites

1. **Start Kafka Cluster**:
   ```bash
   make docker-cluster-up  # 3-broker cluster for best results
   # OR
   make docker-up          # Single broker for basic testing
   ```

2. **Create Production Topics**:
   ```bash
   ./create-production-topics.sh
   ```

## Running All Tests

```bash
# Run all advanced test scenarios
make test-all-scenarios

# Or run individually
make test-high-throughput
make test-exactly-once
make test-ordering
make test-regional
make test-scaling
```

## Test Results

Each test provides detailed results including:
- **Throughput measurements** (messages/second)
- **Accuracy percentages** (ordering, idempotency, partitioning)
- **Scaling efficiency** metrics
- **Distribution analysis** (partition, broker, regional)
- **Error rates** and **failure handling**

## Example Output

```
🚀 Starting High-Throughput Testing Scenarios
=============================================================

📦 Test 1: Batch Production (5000 orders)
Sent 5000 orders, throughput: 2850.45 orders/sec
=== HIGH-THROUGHPUT TEST RESULTS ===
Orders sent: 5000
Total time: 1.75 seconds
Average throughput: 2857.14 orders/sec
Peak throughput achieved: 2945.32 msg/sec

⚡ Test 2: Concurrent Producers (3 producers, 1000 orders each)
Producer 0: 1000 orders in 0.42s (2380.95 orders/sec)
Producer 1: 1000 orders in 0.38s (2631.58 orders/sec)
Producer 2: 1000 orders in 0.41s (2439.02 orders/sec)
=== CONCURRENT PRODUCERS TEST RESULTS ===
Combined throughput: 7317.07 orders/sec
```

## Monitoring

While tests are running, monitor performance via:
- **Kafka UI**: http://localhost:8080
- **Grafana**: http://localhost:3000 (admin/admin)
- **Prometheus**: http://localhost:9090

## Advanced Configuration

Tests automatically configure optimal settings for each scenario:
- **High-throughput**: Large batches, compression, buffering
- **Exactly-once**: Transactions, idempotence, retries
- **Ordering**: Single in-flight request, partition keys
- **Regional**: Custom partitioners, regional keys
- **Scaling**: Multiple partitions, consumer groups

## Troubleshooting

1. **Consumer timeout errors**: Normal for finite test scenarios
2. **Topic already exists**: Tests handle existing topics gracefully
3. **Low throughput**: Ensure 3-broker cluster is running for best performance
4. **Connection errors**: Verify Kafka cluster is healthy with `docker ps`