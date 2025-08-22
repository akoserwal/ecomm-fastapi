#!/usr/bin/env python3
"""
Exactly-Once Semantics Testing Scenario
Tests transactional producers and idempotent processing
"""

import json
import time
import logging
from datetime import datetime
from typing import List, Dict, Any
import sys
import os

# Add parent directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.advanced_kafka_utils import (
    create_exactly_once_producer,
    ExactlyOnceKafkaProducer
)
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ExactlyOnceTester:
    def __init__(self):
        self.bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
        self.test_topic = 'exactly-once-orders'
        self.processed_messages = set()  # Track processed messages for idempotency
        
    def generate_test_events(self, count: int) -> List[Dict[str, Any]]:
        """Generate test events with correlation IDs"""
        events = []
        for i in range(count):
            event = {
                'correlation_id': f'corr_{i:06d}',
                'order_id': f'order_{i:06d}',
                'event_type': 'OrderCreated',
                'timestamp': datetime.now().isoformat(),
                'customer_id': f'customer_{i % 100}',
                'amount': round(100 + (i % 900), 2),
                'sequence_number': i,
                'idempotency_key': f'idem_{i:06d}_{int(time.time())}'
            }
            events.append(event)
        return events
    
    def test_transactional_producer(self, event_count: int = 1000):
        """Test exactly-once producer with transactions"""
        logger.info(f"Testing exactly-once producer with {event_count} events")
        
        transactional_id = f"exactly-once-test-{int(time.time())}"
        producer = create_exactly_once_producer(
            transactional_id=transactional_id,
            bootstrap_servers=self.bootstrap_servers
        )
        
        events = self.generate_test_events(event_count)
        batch_size = 50  # Process in batches for transaction efficiency
        
        successful_batches = 0
        failed_batches = 0
        
        try:
            for i in range(0, len(events), batch_size):
                batch = events[i:i + batch_size]
                
                try:
                    # Send batch in a single transaction
                    producer.send_transactional(self.test_topic, batch)
                    successful_batches += 1
                    
                    if i % 200 == 0:
                        logger.info(f"Sent {i + len(batch)} events in {successful_batches} transactions")
                        
                except Exception as e:
                    logger.error(f"Transaction failed for batch {i//batch_size}: {e}")
                    failed_batches += 1
            
            logger.info("=== EXACTLY-ONCE PRODUCER TEST RESULTS ===")
            logger.info(f"Total events: {event_count}")
            logger.info(f"Batch size: {batch_size}")
            logger.info(f"Successful transactions: {successful_batches}")
            logger.info(f"Failed transactions: {failed_batches}")
            logger.info(f"Success rate: {(successful_batches / (successful_batches + failed_batches)) * 100:.2f}%")
            
        finally:
            producer.close()
    
    def test_idempotent_processing(self, duplicate_percentage: int = 20):
        """Test idempotent message processing with intentional duplicates"""
        logger.info(f"Testing idempotent processing with {duplicate_percentage}% duplicates")
        
        # First, produce some messages
        events = self.generate_test_events(500)
        
        # Add some duplicates
        duplicate_count = len(events) * duplicate_percentage // 100
        duplicates = events[:duplicate_count]
        all_events = events + duplicates
        
        logger.info(f"Original events: {len(events)}")
        logger.info(f"With duplicates: {len(all_events)}")
        
        # Produce all events (including duplicates)
        producer = create_exactly_once_producer(
            transactional_id=f"idem-test-{int(time.time())}",
            bootstrap_servers=self.bootstrap_servers
        )
        
        producer.send_transactional(f'{self.test_topic}-idem', all_events)
        producer.close()
        
        # Now consume and process idempotently
        processed_count = 0
        duplicate_detections = 0
        
        consumer = KafkaConsumer(
            f'{self.test_topic}-idem',
            group_id=f'idem-test-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            consumer_timeout_ms=10000  # 10 second timeout
        )
        
        try:
            for message in consumer:
                event = message.value
                idempotency_key = event.get('idempotency_key')
                
                # Check if already processed
                if idempotency_key in self.processed_messages:
                    duplicate_detections += 1
                    logger.debug(f"Duplicate detected: {idempotency_key}")
                    continue
                
                # Process message (idempotent operation)
                self.process_order_idempotent(event)
                self.processed_messages.add(idempotency_key)
                processed_count += 1
                
        except Exception as e:
            logger.info(f"Consumer finished: {e}")
        finally:
            consumer.close()
        
        logger.info("=== IDEMPOTENT PROCESSING TEST RESULTS ===")
        logger.info(f"Total messages received: {processed_count + duplicate_detections}")
        logger.info(f"Unique messages processed: {processed_count}")
        logger.info(f"Duplicates detected and skipped: {duplicate_detections}")
        logger.info(f"Expected unique count: {len(events)}")
        logger.info(f"Idempotency accuracy: {processed_count == len(events)}")
    
    def process_order_idempotent(self, order_event: Dict[str, Any]):
        """Simulate idempotent order processing"""
        order_id = order_event['order_id']
        
        # Simulate database upsert operation
        # In real implementation, this would be a database UPSERT
        logger.debug(f"Processing order {order_id} idempotently")
        
        # Simulate some processing time
        time.sleep(0.001)  # 1ms processing time
    
    def test_failure_recovery(self):
        """Test exactly-once semantics during failure scenarios"""
        logger.info("Testing failure recovery with exactly-once semantics")
        
        events = self.generate_test_events(100)
        transactional_id = f"failure-test-{int(time.time())}"
        
        producer = create_exactly_once_producer(
            transactional_id=transactional_id,
            bootstrap_servers=self.bootstrap_servers
        )
        
        successful_events = 0
        failed_events = 0
        
        try:
            for i, event in enumerate(events):
                try:
                    # Simulate random failures during production
                    if i % 20 == 19:  # Fail every 20th message
                        raise Exception(f"Simulated failure at event {i}")
                    
                    producer.send_transactional(f'{self.test_topic}-failure', [event])
                    successful_events += 1
                    
                except Exception as e:
                    logger.warning(f"Failed to send event {i}: {e}")
                    failed_events += 1
                    # Producer automatically aborts transaction on failure
        
        finally:
            producer.close()
        
        # Verify message delivery
        consumer = KafkaConsumer(
            f'{self.test_topic}-failure',
            group_id=f'failure-verify-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=5000
        )
        
        received_events = 0
        try:
            for message in consumer:
                received_events += 1
        except:
            pass
        finally:
            consumer.close()
        
        logger.info("=== FAILURE RECOVERY TEST RESULTS ===")
        logger.info(f"Events attempted: {len(events)}")
        logger.info(f"Successful sends: {successful_events}")
        logger.info(f"Failed sends: {failed_events}")
        logger.info(f"Events received: {received_events}")
        logger.info(f"Exactly-once guarantee: {received_events == successful_events}")
    
    def test_consumer_transaction_coordination(self):
        """Test consumer-producer transaction coordination"""
        logger.info("Testing consumer-producer transaction coordination")
        
        # Produce input events
        input_events = self.generate_test_events(200)
        producer = create_exactly_once_producer(
            transactional_id=f"input-{int(time.time())}",
            bootstrap_servers=self.bootstrap_servers
        )
        
        producer.send_transactional(f'{self.test_topic}-input', input_events)
        producer.close()
        
        # Set up transactional processor
        processor_id = f"processor-{int(time.time())}"
        processor = ExactlyOnceKafkaProducer(
            transactional_id=processor_id,
            bootstrap_servers=self.bootstrap_servers
        )
        
        consumer = KafkaConsumer(
            f'{self.test_topic}-input',
            group_id=f'processor-group-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Manual offset management
            isolation_level='read_committed'
        )
        
        processed_count = 0
        
        try:
            for message in consumer:
                try:
                    # Begin transaction
                    processor.producer.begin_transaction()
                    
                    # Process the message
                    input_event = message.value
                    output_event = {
                        'original_id': input_event['order_id'],
                        'processed_at': datetime.now().isoformat(),
                        'processor_id': processor_id,
                        'status': 'processed'
                    }
                    
                    # Send to output topic
                    processor.producer.send(f'{self.test_topic}-output', value=output_event)
                    
                    # Commit consumer offset within transaction
                    from kafka import TopicPartition, OffsetAndMetadata
                    offsets = {
                        TopicPartition(message.topic, message.partition): 
                        OffsetAndMetadata(message.offset + 1)
                    }
                    processor.producer.send_offsets_to_transaction(
                        offsets, 
                        consumer.config['group_id']
                    )
                    
                    # Commit transaction
                    processor.producer.commit_transaction()
                    processed_count += 1
                    
                    if processed_count % 50 == 0:
                        logger.info(f"Processed {processed_count} messages transactionally")
                    
                except Exception as e:
                    logger.error(f"Transaction failed for message {message.offset}: {e}")
                    processor.producer.abort_transaction()
                
                if processed_count >= len(input_events):
                    break
                    
        finally:
            consumer.close()
            processor.close()
        
        logger.info("=== TRANSACTION COORDINATION TEST RESULTS ===")
        logger.info(f"Input events: {len(input_events)}")
        logger.info(f"Successfully processed: {processed_count}")
        logger.info(f"Processing success rate: {(processed_count / len(input_events)) * 100:.2f}%")

def main():
    """Run exactly-once semantics testing scenarios"""
    tester = ExactlyOnceTester()
    
    logger.info("🎯 Starting Exactly-Once Semantics Testing")
    logger.info("=" * 60)
    
    try:
        # Test 1: Transactional producer
        logger.info("\n💾 Test 1: Transactional Producer (1000 events)")
        tester.test_transactional_producer(1000)
        
        # Test 2: Idempotent processing
        logger.info("\n🔄 Test 2: Idempotent Processing (20% duplicates)")
        tester.test_idempotent_processing(20)
        
        # Test 3: Failure recovery
        logger.info("\n⚡ Test 3: Failure Recovery")
        tester.test_failure_recovery()
        
        # Test 4: Consumer-producer coordination
        logger.info("\n🔗 Test 4: Consumer-Producer Transaction Coordination")
        tester.test_consumer_transaction_coordination()
        
        logger.info("\n✅ Exactly-once semantics testing completed successfully!")
        
    except Exception as e:
        logger.error(f"❌ Exactly-once testing failed: {e}")
        raise

if __name__ == "__main__":
    main()