import json
import logging
import hashlib
from datetime import datetime
from typing import Dict, Any, Callable, List, Optional
from kafka import KafkaProducer, KafkaConsumer, TopicPartition, OffsetAndMetadata
from kafka.errors import KafkaError
from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType
import threading
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def json_serializer(obj):
    """Custom JSON serializer that handles datetime objects"""
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")

class RegionalPartitioner:
    """Custom partitioner for regional distribution"""
    
    def __init__(self, region_mapping: Dict[str, int] = None):
        self.region_mapping = region_mapping or {
            'us': 0,
            'eu': 1,
            'asia': 2,
            'default': 3
        }
    
    def __call__(self, key_bytes, all_partitions, available_partitions):
        """Partition by region extracted from key"""
        if not key_bytes:
            return available_partitions[0] if available_partitions else all_partitions[0]
        
        key = key_bytes.decode('utf-8')
        
        # Extract region from key (assumes format like "us_customer_123" or "eu_order_456")
        for region, partition_offset in self.region_mapping.items():
            if key.startswith(f"{region}_"):
                target_partition = partition_offset % len(all_partitions)
                return target_partition if target_partition in available_partitions else available_partitions[0]
        
        # Default hash-based partitioning
        return hash(key_bytes) % len(all_partitions)

class ExactlyOnceKafkaProducer:
    """Producer with exactly-once semantics"""
    
    def __init__(self, transactional_id: str, bootstrap_servers: List[str]):
        self.transactional_id = transactional_id
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=json_serializer).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Exactly-once configuration
            enable_idempotence=True,
            transactional_id=transactional_id,
            acks='all',
            retries=2147483647,  # Max retries
            max_in_flight_requests_per_connection=5,
            batch_size=16384,
            linger_ms=5,
            # Compression
            compression_type='snappy'
        )
        
        # Initialize transactions
        self.producer.init_transactions()
        logger.info(f"Exactly-once producer initialized with transactional_id: {transactional_id}")
    
    def send_transactional(self, topic: str, events: List[Dict[str, Any]], 
                          consumer_group_metadata: Optional[Dict] = None):
        """Send multiple events in a single transaction"""
        try:
            self.producer.begin_transaction()
            
            # Send all events
            for event in events:
                key = event.get('correlation_id') or event.get('order_id')
                self.producer.send(topic, value=event, key=key)
            
            # Commit consumer offsets if provided (for exactly-once consume-transform-produce)
            if consumer_group_metadata:
                offsets = {
                    TopicPartition(consumer_group_metadata['topic'], 
                                  consumer_group_metadata['partition']): 
                    OffsetAndMetadata(consumer_group_metadata['offset'] + 1)
                }
                self.producer.send_offsets_to_transaction(
                    offsets, consumer_group_metadata['group_id']
                )
            
            # Commit transaction
            self.producer.commit_transaction()
            logger.info(f"Successfully committed transaction with {len(events)} events")
            
        except Exception as e:
            logger.error(f"Transaction failed, aborting: {e}")
            self.producer.abort_transaction()
            raise
    
    def close(self):
        self.producer.close()

class HighThroughputKafkaProducer:
    """Optimized producer for high throughput scenarios"""
    
    def __init__(self, bootstrap_servers: List[str], use_regional_partitioning: bool = False):
        partitioner = RegionalPartitioner() if use_regional_partitioning else None
        
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=json_serializer).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            partitioner=partitioner,
            
            # High throughput optimizations
            batch_size=65536,  # 64KB batches
            linger_ms=50,      # Wait up to 50ms to batch
            compression_type='snappy',
            buffer_memory=134217728,  # 128MB buffer
            
            # Network optimizations
            send_buffer_bytes=131072,    # 128KB
            receive_buffer_bytes=65536,  # 64KB
            
            # Reliability
            retries=2147483647,
            retry_backoff_ms=100,
            acks='all',
            enable_idempotence=True,
            max_in_flight_requests_per_connection=5
        )
        
        # Metrics tracking
        self.messages_sent = 0
        self.start_time = time.time()
        
        logger.info("High-throughput producer initialized")
    
    def send_batch(self, topic: str, events: List[Dict[str, Any]]):
        """Send a batch of events efficiently"""
        futures = []
        
        for event in events:
            key = event.get('correlation_id') or event.get('order_id')
            future = self.producer.send(topic, value=event, key=key)
            futures.append(future)
        
        # Wait for all sends to complete
        for future in futures:
            try:
                result = future.get(timeout=10)
                self.messages_sent += 1
            except Exception as e:
                logger.error(f"Failed to send message: {e}")
        
        # Log throughput stats every 1000 messages
        if self.messages_sent % 1000 == 0:
            elapsed = time.time() - self.start_time
            throughput = self.messages_sent / elapsed if elapsed > 0 else 0
            logger.info(f"Throughput: {throughput:.2f} messages/sec ({self.messages_sent} total)")
    
    def close(self):
        self.producer.flush()
        self.producer.close()

class AdvancedKafkaConsumer:
    """Consumer with advanced features like auto-scaling and monitoring"""
    
    def __init__(self, topics: List[str], group_id: str, bootstrap_servers: List[str],
                 max_poll_records: int = 500, enable_auto_commit: bool = False):
        self.topics = topics
        self.group_id = group_id
        self.bootstrap_servers = bootstrap_servers
        self.handlers = {}
        self.metrics = {
            'messages_processed': 0,
            'processing_errors': 0,
            'start_time': time.time()
        }
        
        self.consumer = KafkaConsumer(
            *topics,
            group_id=group_id,
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            enable_auto_commit=enable_auto_commit,
            
            # High throughput settings
            max_poll_records=max_poll_records,
            max_poll_interval_ms=600000,  # 10 minutes
            fetch_min_bytes=50000,        # 50KB minimum
            fetch_max_wait_ms=500,        # Max wait for min bytes
            
            # Network settings
            receive_buffer_bytes=131072,  # 128KB
            send_buffer_bytes=131072,     # 128KB
            
            # Session management
            session_timeout_ms=30000,
            heartbeat_interval_ms=3000
        )
        
        logger.info(f"Advanced consumer created for topics: {topics}, group: {group_id}")
    
    def register_handler(self, event_type: str, handler: Callable):
        """Register event handler"""
        self.handlers[event_type] = handler
    
    def start_batch_consuming(self, batch_size: int = 100):
        """Consume messages in batches for better throughput"""
        try:
            while True:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=1000, max_records=batch_size)
                
                if not message_batch:
                    continue
                
                # Process messages by topic partition
                for topic_partition, messages in message_batch.items():
                    self.process_message_batch(messages)
                
                # Commit offsets after successful batch processing
                if not self.consumer._enable_auto_commit:
                    self.consumer.commit()
                    
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.consumer.close()
    
    def process_message_batch(self, messages: List):
        """Process a batch of messages"""
        successful_messages = 0
        
        for message in messages:
            try:
                event_data = message.value
                event_type = event_data.get('event_type')
                
                if event_type in self.handlers:
                    self.handlers[event_type](event_data)
                    successful_messages += 1
                    self.metrics['messages_processed'] += 1
                else:
                    logger.warning(f"No handler for event type: {event_type}")
                    
            except Exception as e:
                logger.error(f"Error processing message {message.offset}: {e}")
                self.metrics['processing_errors'] += 1
                # Send to DLQ or handle error appropriately
                self.handle_processing_error(message, e)
        
        # Log batch processing stats
        if successful_messages > 0:
            elapsed = time.time() - self.metrics['start_time']
            throughput = self.metrics['messages_processed'] / elapsed if elapsed > 0 else 0
            logger.info(f"Processed batch: {successful_messages} messages, "
                       f"throughput: {throughput:.2f} msg/sec")
    
    def handle_processing_error(self, message, error):
        """Handle message processing errors"""
        # Create error event for DLQ
        error_event = {
            'original_message': message.value,
            'error': str(error),
            'timestamp': datetime.now().isoformat(),
            'topic': message.topic,
            'partition': message.partition,
            'offset': message.offset,
            'consumer_group': self.group_id
        }
        
        # Send to appropriate DLQ topic
        dlq_topic = f"dlq-{message.topic}"
        # Note: In production, you'd have a separate DLQ producer
        logger.error(f"Sending message to DLQ: {dlq_topic}")
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get consumer metrics"""
        elapsed = time.time() - self.metrics['start_time']
        return {
            'messages_processed': self.metrics['messages_processed'],
            'processing_errors': self.metrics['processing_errors'],
            'throughput_msg_per_sec': self.metrics['messages_processed'] / elapsed if elapsed > 0 else 0,
            'error_rate': self.metrics['processing_errors'] / max(1, self.metrics['messages_processed']),
            'uptime_seconds': elapsed
        }

class KafkaOrderingGuarantee:
    """Utility class to ensure ordering guarantees"""
    
    @staticmethod
    def create_ordered_key(entity_id: str, sequence: int) -> str:
        """Create a key that ensures ordering for an entity"""
        return f"{entity_id}#{sequence:010d}"
    
    @staticmethod
    def extract_sequence(key: str) -> int:
        """Extract sequence number from ordered key"""
        if '#' in key:
            return int(key.split('#')[1])
        return 0
    
    @staticmethod
    def validate_ordering(events: List[Dict[str, Any]], entity_key: str = 'order_id') -> bool:
        """Validate that events are in correct order"""
        entity_sequences = {}
        
        for event in events:
            entity_id = event.get(entity_key)
            sequence = event.get('sequence_number', 0)
            
            if entity_id not in entity_sequences:
                entity_sequences[entity_id] = sequence
            else:
                if sequence <= entity_sequences[entity_id]:
                    logger.warning(f"Out-of-order event detected for {entity_id}: "
                                 f"expected > {entity_sequences[entity_id]}, got {sequence}")
                    return False
                entity_sequences[entity_id] = sequence
        
        return True

class KafkaTopicManager:
    """Manage Kafka topics programmatically"""
    
    def __init__(self, bootstrap_servers: List[str]):
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='topic-manager'
        )
    
    def increase_partitions(self, topic: str, new_partition_count: int):
        """Increase the number of partitions for a topic"""
        from kafka.admin import PartitionUpdate
        
        partition_update = {topic: PartitionUpdate(count=new_partition_count)}
        
        try:
            result = self.admin_client.create_partitions(partition_update)
            logger.info(f"Successfully increased partitions for {topic} to {new_partition_count}")
            return True
        except Exception as e:
            logger.error(f"Failed to increase partitions for {topic}: {e}")
            return False
    
    def get_topic_metadata(self, topic: str) -> Dict[str, Any]:
        """Get detailed topic metadata"""
        try:
            metadata = self.admin_client.describe_topics([topic])
            topic_metadata = metadata[topic]
            
            return {
                'topic': topic,
                'partition_count': len(topic_metadata.partitions),
                'partitions': [
                    {
                        'partition': p.partition,
                        'leader': p.leader,
                        'replicas': p.replicas,
                        'isr': p.isr
                    }
                    for p in topic_metadata.partitions
                ]
            }
        except Exception as e:
            logger.error(f"Failed to get metadata for {topic}: {e}")
            return {}
    
    def monitor_consumer_lag(self, group_id: str) -> Dict[str, Any]:
        """Monitor consumer lag for a group"""
        try:
            # Get consumer group description
            group_metadata = self.admin_client.describe_consumer_groups([group_id])
            
            # Calculate lag (simplified - in production use JMX metrics)
            lag_info = {
                'group_id': group_id,
                'state': group_metadata[group_id].state,
                'members': len(group_metadata[group_id].members),
                'total_lag': 0  # Would calculate from offsets
            }
            
            return lag_info
        except Exception as e:
            logger.error(f"Failed to get consumer lag for {group_id}: {e}")
            return {}
    
    def close(self):
        self.admin_client.close()

# Usage examples and factory functions

def create_exactly_once_producer(transactional_id: str, 
                                bootstrap_servers: List[str] = None) -> ExactlyOnceKafkaProducer:
    """Factory function for exactly-once producer"""
    if bootstrap_servers is None:
        bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
    
    return ExactlyOnceKafkaProducer(transactional_id, bootstrap_servers)

def create_high_throughput_producer(bootstrap_servers: List[str] = None, 
                                  regional: bool = False) -> HighThroughputKafkaProducer:
    """Factory function for high-throughput producer"""
    if bootstrap_servers is None:
        bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
    
    return HighThroughputKafkaProducer(bootstrap_servers, regional)

def create_advanced_consumer(topics: List[str], group_id: str,
                           bootstrap_servers: List[str] = None) -> AdvancedKafkaConsumer:
    """Factory function for advanced consumer"""
    if bootstrap_servers is None:
        bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
    
    return AdvancedKafkaConsumer(topics, group_id, bootstrap_servers)