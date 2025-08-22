# Advanced Kafka Concepts for Event-Driven Architecture

## Table of Contents
1. [Horizontal Scaling with Partitions](#horizontal-scaling-with-partitions)
2. [Adding More Brokers](#adding-more-brokers)
3. [Replication Factors](#replication-factors)
4. [Offsets and Consumer Management](#offsets-and-consumer-management)
5. [Ordering Guarantees](#ordering-guarantees)
6. [Exactly-Once Semantics](#exactly-once-semantics)
7. [Advanced Production Scenarios](#advanced-production-scenarios)

## Horizontal Scaling with Partitions

### Understanding Partitions

Partitions are the fundamental unit of parallelism in Kafka. Each topic can have multiple partitions, allowing:
- **Parallel processing** by multiple consumers
- **Load distribution** across different brokers
- **Horizontal scaling** of throughput

### Current Setup Analysis
```bash
# Check current partition setup
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic orders
```

**Output Example:**
```
Topic: orders   TopicId: xyz   PartitionCount: 3   ReplicationFactor: 1
    Topic: orders   Partition: 0   Leader: 1   Replicas: 1   Isr: 1
    Topic: orders   Partition: 1   Leader: 1   Replicas: 1   Isr: 1
    Topic: orders   Partition: 2   Leader: 1   Replicas: 1   Isr: 1
```

### Scaling Scenarios

#### Scenario 1: High-Volume Order Processing

**Problem:** Single partition becomes bottleneck during peak hours (Black Friday, etc.)

**Solution:** Increase partitions for better throughput

```bash
# Increase partitions for orders topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --alter --topic orders --partitions 10

# Verify the change
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --describe --topic orders
```

**Benefits:**
- 10x theoretical maximum throughput
- Multiple consumer instances can process in parallel
- Better load distribution

#### Scenario 2: Geographic Distribution

**Problem:** Orders coming from different regions need isolated processing

**Solution:** Partition by region using custom partitioner

```python
# Enhanced producer with custom partitioning
class RegionalKafkaEventProducer(KafkaEventProducer):
    def __init__(self, bootstrap_servers: str = 'localhost:9092'):
        def region_partitioner(key_bytes, all_partitions, available_partitions):
            """Partition by customer region"""
            if key_bytes:
                key = key_bytes.decode('utf-8')
                # Extract region from customer_id or use hash
                if 'us_' in key:
                    return 0  # US region
                elif 'eu_' in key:
                    return 1  # EU region
                elif 'asia_' in key:
                    return 2  # Asia region
            # Fallback to hash-based partitioning
            return hash(key_bytes) % len(all_partitions)
        
        super().__init__(bootstrap_servers)
        self.producer = KafkaProducer(
            bootstrap_servers=[bootstrap_servers],
            value_serializer=lambda v: json.dumps(v, default=json_serializer).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            partitioner=region_partitioner,
            retries=5,
            acks='all'
        )
```

## Adding More Brokers

### Multi-Broker Setup

Create a production-like cluster with multiple brokers:

```yaml
# docker-compose-cluster.yml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    hostname: zookeeper
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka-broker-1:
    image: confluentinc/cp-kafka:7.4.0
    hostname: kafka-broker-1
    container_name: kafka-broker-1
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "9997:9997"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-1:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_JMX_PORT: 9997
      KAFKA_JMX_HOSTNAME: localhost

  kafka-broker-2:
    image: confluentinc/cp-kafka:7.4.0
    hostname: kafka-broker-2
    container_name: kafka-broker-2
    depends_on:
      - zookeeper
    ports:
      - "9093:9093"
      - "9998:9998"
    environment:
      KAFKA_BROKER_ID: 2
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-2:29093,PLAINTEXT_HOST://localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_JMX_PORT: 9998
      KAFKA_JMX_HOSTNAME: localhost

  kafka-broker-3:
    image: confluentinc/cp-kafka:7.4.0
    hostname: kafka-broker-3
    container_name: kafka-broker-3
    depends_on:
      - zookeeper
    ports:
      - "9094:9094"
      - "9999:9999"
    environment:
      KAFKA_BROKER_ID: 3
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-broker-3:29094,PLAINTEXT_HOST://localhost:9094
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_JMX_PORT: 9999
      KAFKA_JMX_HOSTNAME: localhost

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka-broker-1
      - kafka-broker-2
      - kafka-broker-3
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: multi-broker-cluster
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka-broker-1:29092,kafka-broker-2:29093,kafka-broker-3:29094
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
```

### Benefits of Multi-Broker Setup

1. **High Availability**: No single point of failure
2. **Load Distribution**: Partitions spread across brokers
3. **Fault Tolerance**: Replicas on different brokers
4. **Scalability**: Add more brokers as needed

## Replication Factors

### Understanding Replication

Replication ensures data durability and availability:

```bash
# Create topic with replication factor 3
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:29092 \
    --create --topic orders-replicated \
    --partitions 6 --replication-factor 3

# Verify replication setup
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:29092 \
    --describe --topic orders-replicated
```

**Output:**
```
Topic: orders-replicated   PartitionCount: 6   ReplicationFactor: 3
    Topic: orders-replicated   Partition: 0   Leader: 1   Replicas: 1,2,3   Isr: 1,2,3
    Topic: orders-replicated   Partition: 1   Leader: 2   Replicas: 2,3,1   Isr: 2,3,1
    Topic: orders-replicated   Partition: 2   Leader: 3   Replicas: 3,1,2   Isr: 3,1,2
```

### Replication Strategies

#### Strategy 1: Critical Data (Orders, Payments)
```bash
# High replication for critical topics
--replication-factor 3
--min-insync-replicas 2
```

#### Strategy 2: Analytics Data (Logs, Metrics)
```bash
# Lower replication for non-critical data
--replication-factor 2
--min-insync-replicas 1
```

#### Strategy 3: Temporary Data (Sessions, Cache)
```bash
# Minimal replication for temporary data
--replication-factor 1
```

## Offsets and Consumer Management

### Understanding Offsets

Offsets are sequential IDs that track message position in partitions:

```python
# Enhanced consumer with offset management
class AdvancedKafkaEventConsumer:
    def __init__(self, topics: list, group_id: str, bootstrap_servers: str = 'localhost:9092'):
        self.consumer = KafkaConsumer(
            *topics,
            group_id=group_id,
            bootstrap_servers=[bootstrap_servers],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Manual offset management
            max_poll_records=100,
            session_timeout_ms=30000,
            heartbeat_interval_ms=3000
        )
        
    def start_consuming_with_offset_management(self):
        """Consume with manual offset management"""
        try:
            for message_batch in self.consumer:
                # Process messages in batch
                messages_to_commit = []
                
                for message in message_batch:
                    try:
                        # Process individual message
                        self.process_message(message)
                        messages_to_commit.append(message)
                        
                    except Exception as e:
                        logger.error(f"Failed to process message {message.offset}: {e}")
                        # Decide: skip, retry, or send to DLQ
                        self.handle_processing_error(message, e)
                
                # Commit offsets only after successful processing
                if messages_to_commit:
                    self.consumer.commit()
                    logger.info(f"Committed {len(messages_to_commit)} messages")
                    
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.consumer.close()
    
    def handle_processing_error(self, message, error):
        """Handle message processing errors"""
        # Send to Dead Letter Queue
        error_event = {
            "original_message": message.value,
            "error": str(error),
            "timestamp": datetime.now().isoformat(),
            "partition": message.partition,
            "offset": message.offset
        }
        # Send to DLQ topic
        self.send_to_dlq(error_event)
```

### Offset Management Strategies

#### Strategy 1: At-Least-Once Processing
```python
# Commit after successful processing
enable_auto_commit=False
# Manual commit after processing
consumer.commit()
```

#### Strategy 2: At-Most-Once Processing
```python
# Commit before processing
enable_auto_commit=True
auto_commit_interval_ms=5000
```

#### Strategy 3: Exactly-Once Processing
```python
# Use idempotent producer + transactional consumer
enable_idempotence=True
transactional_id="my-transactional-id"
```

## Ordering Guarantees

### Partition-Level Ordering

Kafka guarantees ordering **within a partition**, not across partitions:

```python
class OrderingAwareProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v, default=json_serializer).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Ensure ordering within partition
            max_in_flight_requests_per_connection=1,
            retries=5,
            acks='all'
        )
    
    def publish_ordered_events(self, customer_id: str, events: List[Dict]):
        """Publish events that must maintain order for a specific customer"""
        for event in events:
            # Use customer_id as key to ensure all events for same customer
            # go to the same partition, maintaining order
            self.producer.send(
                topic='customer-events',
                key=customer_id,  # Ensures same partition
                value=event
            )
        
        # Flush to ensure all messages are sent
        self.producer.flush()
```

### Ordering Scenarios

#### Scenario 1: Order Lifecycle Events
```python
# These events must be processed in order for each order
order_events = [
    {"event": "OrderCreated", "order_id": "order_123", "timestamp": "2024-01-01T10:00:00Z"},
    {"event": "PaymentProcessed", "order_id": "order_123", "timestamp": "2024-01-01T10:01:00Z"},
    {"event": "OrderShipped", "order_id": "order_123", "timestamp": "2024-01-01T10:02:00Z"},
    {"event": "OrderDelivered", "order_id": "order_123", "timestamp": "2024-01-01T10:03:00Z"}
]

# Use order_id as partition key
for event in order_events:
    producer.send('order-lifecycle', key=event['order_id'], value=event)
```

#### Scenario 2: Account Balance Updates
```python
# Balance updates must be processed in order
balance_events = [
    {"event": "Deposit", "account_id": "acc_456", "amount": 100, "sequence": 1},
    {"event": "Withdrawal", "account_id": "acc_456", "amount": 50, "sequence": 2},
    {"event": "Deposit", "account_id": "acc_456", "amount": 25, "sequence": 3}
]

# Use account_id as partition key
for event in balance_events:
    producer.send('account-events', key=event['account_id'], value=event)
```

## Exactly-Once Semantics

### Understanding Exactly-Once

Exactly-once semantics ensures that each message is processed exactly once, even in case of failures:

```python
class ExactlyOnceProcessor:
    def __init__(self, transactional_id: str):
        # Idempotent producer
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v, default=json_serializer).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Exactly-once configuration
            enable_idempotence=True,
            transactional_id=transactional_id,
            acks='all',
            retries=MAX_INT,
            max_in_flight_requests_per_connection=5,
            batch_size=16384,
            linger_ms=5
        )
        
        # Initialize transactions
        self.producer.init_transactions()
        
        # Transactional consumer
        self.consumer = KafkaConsumer(
            'input-topic',
            group_id='exactly-once-group',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            isolation_level='read_committed'  # Only read committed messages
        )
    
    def process_exactly_once(self):
        """Process messages with exactly-once semantics"""
        try:
            for message in self.consumer:
                # Begin transaction
                self.producer.begin_transaction()
                
                try:
                    # Process the message
                    result = self.process_message(message.value)
                    
                    # Produce result to output topic
                    self.producer.send('output-topic', value=result)
                    
                    # Send offset to __consumer_offsets topic
                    offsets = {
                        TopicPartition(message.topic, message.partition): 
                        OffsetAndMetadata(message.offset + 1)
                    }
                    self.producer.send_offsets_to_transaction(
                        offsets, 
                        self.consumer.config['group_id']
                    )
                    
                    # Commit transaction
                    self.producer.commit_transaction()
                    logger.info(f"Successfully processed message {message.offset}")
                    
                except Exception as e:
                    # Abort transaction on error
                    self.producer.abort_transaction()
                    logger.error(f"Transaction aborted for message {message.offset}: {e}")
                    
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.consumer.close()
            self.producer.close()
    
    def process_message(self, message_value):
        """Business logic for message processing"""
        # Idempotent processing logic here
        # Use message keys or sequence numbers to detect duplicates
        return {"processed": True, "timestamp": datetime.now().isoformat()}
```

### Idempotency Patterns

#### Pattern 1: Database Upsert
```python
def process_order_idempotent(order_event):
    """Process order with idempotent database operations"""
    order_id = order_event['order_id']
    
    # Use UPSERT to make operation idempotent
    query = """
    INSERT INTO orders (id, customer_id, amount, status, created_at)
    VALUES (%(id)s, %(customer_id)s, %(amount)s, %(status)s, %(created_at)s)
    ON CONFLICT (id) DO UPDATE SET
        status = EXCLUDED.status,
        updated_at = CURRENT_TIMESTAMP
    """
    
    db.execute(query, {
        'id': order_id,
        'customer_id': order_event['customer_id'],
        'amount': order_event['amount'],
        'status': order_event['status'],
        'created_at': order_event['timestamp']
    })
```

#### Pattern 2: Sequence Number Tracking
```python
def process_with_sequence_tracking(event):
    """Use sequence numbers to detect duplicates"""
    event_id = event['event_id']
    sequence = event['sequence_number']
    
    # Check if already processed
    last_sequence = get_last_processed_sequence(event['entity_id'])
    
    if sequence <= last_sequence:
        logger.info(f"Event {event_id} already processed (sequence {sequence})")
        return  # Skip duplicate
    
    # Process event
    process_business_logic(event)
    
    # Update sequence tracking
    update_last_processed_sequence(event['entity_id'], sequence)
```

## Advanced Production Scenarios

### Scenario 1: Multi-Region Deployment

```yaml
# Multi-region Kafka setup
version: '3.8'
services:
  # US East Region
  kafka-us-east-1:
    image: confluentinc/cp-kafka:7.4.0
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_BROKER_RACK: us-east-1a
      # ... other config
  
  # EU West Region  
  kafka-eu-west-1:
    image: confluentinc/cp-kafka:7.4.0
    environment:
      KAFKA_BROKER_ID: 2
      KAFKA_BROKER_RACK: eu-west-1a
      # ... other config
```

### Scenario 2: Auto-Scaling Consumer Groups

```python
class AutoScalingConsumerManager:
    def __init__(self):
        self.consumer_instances = []
        self.target_lag_threshold = 1000
        
    def monitor_and_scale(self):
        """Monitor consumer lag and scale accordingly"""
        lag = self.get_consumer_lag()
        
        if lag > self.target_lag_threshold:
            self.scale_up()
        elif lag < self.target_lag_threshold / 2:
            self.scale_down()
    
    def get_consumer_lag(self):
        """Get current consumer lag from JMX metrics"""
        # Implementation to get lag from Kafka JMX
        pass
    
    def scale_up(self):
        """Add more consumer instances"""
        new_consumer = self.create_consumer_instance()
        self.consumer_instances.append(new_consumer)
        logger.info(f"Scaled up to {len(self.consumer_instances)} consumers")
    
    def scale_down(self):
        """Remove consumer instances"""
        if len(self.consumer_instances) > 1:
            consumer = self.consumer_instances.pop()
            consumer.close()
            logger.info(f"Scaled down to {len(self.consumer_instances)} consumers")
```

### Scenario 3: Schema Evolution

```python
class SchemaEvolutionHandler:
    def __init__(self):
        self.schema_registry = SchemaRegistry()
        
    def handle_schema_evolution(self, message):
        """Handle different schema versions"""
        schema_version = message.headers.get('schema_version', 'v1')
        
        if schema_version == 'v1':
            return self.process_v1_schema(message.value)
        elif schema_version == 'v2':
            return self.process_v2_schema(message.value)
        else:
            # Forward compatibility
            return self.process_latest_schema(message.value)
    
    def process_v1_schema(self, data):
        """Handle legacy v1 schema"""
        # Transform v1 to current format
        return {
            'order_id': data['id'],
            'customer_id': data['customer'],
            'amount': data['total'],
            'version': 'v1'
        }
    
    def process_v2_schema(self, data):
        """Handle v2 schema with additional fields"""
        return {
            'order_id': data['order_id'],
            'customer_id': data['customer_id'],
            'amount': data['amount'],
            'currency': data.get('currency', 'USD'),
            'version': 'v2'
        }
```

## Performance Tuning

### Producer Optimization

```python
# High-throughput producer configuration
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    # Batching for throughput
    batch_size=65536,  # 64KB batches
    linger_ms=50,      # Wait up to 50ms to batch
    
    # Compression
    compression_type='snappy',
    
    # Buffer settings
    buffer_memory=134217728,  # 128MB buffer
    
    # Network settings
    send_buffer_bytes=131072,    # 128KB
    receive_buffer_bytes=65536,  # 64KB
    
    # Retries and reliability
    retries=2147483647,  # Max retries
    retry_backoff_ms=100,
    acks='all',
    
    # Idempotence
    enable_idempotence=True,
    max_in_flight_requests_per_connection=5
)
```

### Consumer Optimization

```python
# High-throughput consumer configuration
consumer = KafkaConsumer(
    'high-volume-topic',
    group_id='high-throughput-group',
    bootstrap_servers=['localhost:9092'],
    
    # Batching
    max_poll_records=1000,
    max_poll_interval_ms=600000,  # 10 minutes
    
    # Buffer settings
    fetch_min_bytes=50000,    # 50KB minimum
    fetch_max_wait_ms=500,    # Max wait for min bytes
    
    # Network settings
    receive_buffer_bytes=131072,  # 128KB
    send_buffer_bytes=131072,     # 128KB
    
    # Offset management
    enable_auto_commit=False,
    auto_offset_reset='earliest',
    
    # Session management
    session_timeout_ms=30000,
    heartbeat_interval_ms=3000
)
```

This comprehensive guide covers advanced Kafka concepts essential for production event-driven architectures. Each concept includes practical examples and real-world scenarios to help you implement robust, scalable systems.