#!/usr/bin/env python3
"""
Horizontal Scaling Testing Scenario
Tests partition scaling, consumer scaling, and broker scaling scenarios
"""

import json
import time
import logging
from datetime import datetime
from typing import List, Dict, Any
import sys
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
from collections import defaultdict

# Add parent directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.advanced_kafka_utils import (
    create_high_throughput_producer,
    create_advanced_consumer,
    KafkaTopicManager
)
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ScalingTester:
    def __init__(self):
        self.bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
        self.topic_manager = KafkaTopicManager(self.bootstrap_servers)
        
    def create_test_topic(self, topic_name: str, partitions: int = 3, replication_factor: int = 1):
        """Create a test topic with specified configuration"""
        admin_client = KafkaAdminClient(
            bootstrap_servers=self.bootstrap_servers,
            client_id='scaling-test-admin'
        )
        
        topic = NewTopic(
            name=topic_name,
            num_partitions=partitions,
            replication_factor=replication_factor
        )
        
        try:
            admin_client.create_topics([topic])
            logger.info(f"Created topic {topic_name} with {partitions} partitions")
        except Exception as e:
            logger.info(f"Topic {topic_name} may already exist: {e}")
        finally:
            admin_client.close()
    
    def generate_load_test_data(self, count: int) -> List[Dict[str, Any]]:
        """Generate test data for load testing"""
        events = []
        for i in range(count):
            event = {
                'event_id': f'event_{i:08d}',
                'customer_id': f'customer_{i % 1000}',
                'order_id': f'order_{i:08d}',
                'event_type': 'OrderCreated',
                'timestamp': datetime.now().isoformat(),
                'amount': round(50 + (i % 950), 2),
                'product_category': ['electronics', 'clothing', 'books', 'home'][i % 4],
                'priority': ['low', 'medium', 'high'][i % 3],
                'batch_id': i // 100,  # 100 events per batch
                'sequence': i
            }
            events.append(event)
        return events
    
    def test_partition_scaling_impact(self):
        """Test the impact of different partition counts on throughput"""
        logger.info("Testing partition scaling impact on throughput")
        
        partition_counts = [1, 3, 6, 12]
        test_events = self.generate_load_test_data(5000)
        results = {}
        
        for partition_count in partition_counts:
            topic_name = f'scaling-partitions-{partition_count}'
            
            # Create topic with specific partition count
            self.create_test_topic(topic_name, partition_count)
            
            # Test producer throughput
            logger.info(f"Testing with {partition_count} partitions...")
            
            producer = create_high_throughput_producer(self.bootstrap_servers)
            start_time = time.time()
            
            try:
                # Send events in batches
                batch_size = 100
                for i in range(0, len(test_events), batch_size):
                    batch = test_events[i:i + batch_size]
                    producer.send_batch(topic_name, batch)
                
                # Wait for all sends to complete
                producer.producer.flush()
                
            finally:
                end_time = time.time()
                producer.close()
            
            duration = end_time - start_time
            throughput = len(test_events) / duration
            
            results[partition_count] = {
                'duration': duration,
                'throughput': throughput,
                'events': len(test_events)
            }
            
            logger.info(f"Partitions: {partition_count}, Throughput: {throughput:.2f} events/sec")
        
        # Analyze results
        logger.info("=== PARTITION SCALING TEST RESULTS ===")
        baseline_throughput = results[1]['throughput']
        
        for partitions, result in results.items():
            throughput = result['throughput']
            improvement = ((throughput / baseline_throughput) - 1) * 100
            
            logger.info(f"Partitions: {partitions:2d} | "
                       f"Throughput: {throughput:8.2f} events/sec | "
                       f"Improvement: {improvement:+6.1f}%")
    
    def test_consumer_scaling(self):
        """Test scaling consumers within a consumer group"""
        logger.info("Testing consumer scaling within consumer group")
        
        topic_name = 'scaling-consumers'
        self.create_test_topic(topic_name, partitions=8)  # 8 partitions for scaling
        
        # Produce test data
        test_events = self.generate_load_test_data(2000)
        producer = create_high_throughput_producer(self.bootstrap_servers)
        
        try:
            producer.send_batch(topic_name, test_events)
        finally:
            producer.close()
        
        # Test with different numbers of consumers
        consumer_counts = [1, 2, 4, 8]
        results = {}
        
        for consumer_count in consumer_counts:
            logger.info(f"Testing with {consumer_count} consumers...")
            
            group_id = f'scaling-group-{consumer_count}-{int(time.time())}'
            
            # Create multiple consumers
            consumers = []
            consumer_stats = []
            
            def consumer_worker(worker_id: int):
                """Worker function for individual consumer"""
                consumer = create_advanced_consumer(
                    topics=[topic_name],
                    group_id=group_id,
                    bootstrap_servers=self.bootstrap_servers
                )
                
                messages_processed = 0
                start_time = time.time()
                
                # Simple message handler
                def message_handler(event_data):
                    nonlocal messages_processed
                    messages_processed += 1
                    # Simulate processing time
                    time.sleep(0.001)  # 1ms per message
                
                consumer.register_handler('OrderCreated', message_handler)
                
                # Process for limited time
                processing_time = 30  # seconds
                end_time = start_time + processing_time
                
                try:
                    while time.time() < end_time:
                        message_batch = consumer.consumer.poll(timeout_ms=1000, max_records=100)
                        
                        if not message_batch:
                            continue
                        
                        for topic_partition, messages in message_batch.items():
                            consumer.process_message_batch(messages)
                        
                        consumer.consumer.commit()
                        
                        # Break if no more messages
                        if messages_processed > 0 and not message_batch:
                            break
                
                finally:
                    consumer.consumer.close()
                
                duration = time.time() - start_time
                throughput = messages_processed / duration if duration > 0 else 0
                
                return {
                    'worker_id': worker_id,
                    'messages_processed': messages_processed,
                    'duration': duration,
                    'throughput': throughput
                }
            
            # Run consumers in parallel
            start_time = time.time()
            with ThreadPoolExecutor(max_workers=consumer_count) as executor:
                futures = [
                    executor.submit(consumer_worker, i) 
                    for i in range(consumer_count)
                ]
                
                worker_results = [future.result() for future in as_completed(futures)]
            
            total_duration = time.time() - start_time
            total_processed = sum(r['messages_processed'] for r in worker_results)
            combined_throughput = total_processed / total_duration if total_duration > 0 else 0
            
            results[consumer_count] = {
                'total_processed': total_processed,
                'combined_throughput': combined_throughput,
                'worker_results': worker_results,
                'duration': total_duration
            }
            
            logger.info(f"Consumers: {consumer_count}, "
                       f"Total processed: {total_processed}, "
                       f"Combined throughput: {combined_throughput:.2f} msg/sec")
        
        # Analyze consumer scaling results
        logger.info("=== CONSUMER SCALING TEST RESULTS ===")
        baseline_throughput = results[1]['combined_throughput']
        
        for consumers, result in results.items():
            throughput = result['combined_throughput']
            efficiency = (throughput / (baseline_throughput * consumers)) * 100 if baseline_throughput > 0 else 0
            
            logger.info(f"Consumers: {consumers} | "
                       f"Throughput: {throughput:8.2f} msg/sec | "
                       f"Scaling efficiency: {efficiency:5.1f}%")
    
    def test_producer_scaling(self):
        """Test scaling multiple producers"""
        logger.info("Testing producer scaling")
        
        topic_name = 'scaling-producers'
        self.create_test_topic(topic_name, partitions=12)  # Many partitions for scaling
        
        producer_counts = [1, 2, 4, 6]
        events_per_producer = 1000
        results = {}
        
        for producer_count in producer_counts:
            logger.info(f"Testing with {producer_count} producers...")
            
            def producer_worker(worker_id: int):
                """Worker function for individual producer"""
                producer = create_high_throughput_producer(self.bootstrap_servers)
                events = self.generate_load_test_data(events_per_producer)
                
                # Add worker ID to events
                for event in events:
                    event['producer_id'] = worker_id
                    event['event_id'] = f'p{worker_id}_{event["event_id"]}'
                
                start_time = time.time()
                
                try:
                    producer.send_batch(topic_name, events)
                finally:
                    duration = time.time() - start_time
                    producer.close()
                
                throughput = len(events) / duration if duration > 0 else 0
                
                return {
                    'worker_id': worker_id,
                    'events_sent': len(events),
                    'duration': duration,
                    'throughput': throughput
                }
            
            # Run producers in parallel
            start_time = time.time()
            with ThreadPoolExecutor(max_workers=producer_count) as executor:
                futures = [
                    executor.submit(producer_worker, i) 
                    for i in range(producer_count)
                ]
                
                worker_results = [future.result() for future in as_completed(futures)]
            
            total_duration = time.time() - start_time
            total_sent = sum(r['events_sent'] for r in worker_results)
            combined_throughput = total_sent / total_duration if total_duration > 0 else 0
            
            results[producer_count] = {
                'total_sent': total_sent,
                'combined_throughput': combined_throughput,
                'worker_results': worker_results,
                'duration': total_duration
            }
            
            logger.info(f"Producers: {producer_count}, "
                       f"Total sent: {total_sent}, "
                       f"Combined throughput: {combined_throughput:.2f} events/sec")
        
        # Analyze producer scaling results
        logger.info("=== PRODUCER SCALING TEST RESULTS ===")
        baseline_throughput = results[1]['combined_throughput']
        
        for producers, result in results.items():
            throughput = result['combined_throughput']
            linear_scaling = baseline_throughput * producers
            efficiency = (throughput / linear_scaling) * 100 if linear_scaling > 0 else 0
            
            logger.info(f"Producers: {producers} | "
                       f"Throughput: {throughput:8.2f} events/sec | "
                       f"Scaling efficiency: {efficiency:5.1f}%")
    
    def test_broker_distribution(self):
        """Test how load is distributed across multiple brokers"""
        logger.info("Testing broker load distribution")
        
        topic_name = 'scaling-brokers'
        # Create topic with high replication factor to test broker distribution
        self.create_test_topic(topic_name, partitions=9, replication_factor=3)
        
        # Get topic metadata to see broker distribution
        metadata = self.topic_manager.get_topic_metadata(topic_name)
        
        logger.info("=== TOPIC METADATA ===")
        logger.info(f"Topic: {metadata.get('topic', 'N/A')}")
        logger.info(f"Partition count: {metadata.get('partition_count', 'N/A')}")
        
        # Track which brokers are leaders/replicas
        broker_roles = defaultdict(lambda: {'leader': 0, 'replica': 0})
        
        for partition_info in metadata.get('partitions', []):
            leader = partition_info.get('leader')
            replicas = partition_info.get('replicas', [])
            
            if leader is not None:
                broker_roles[leader]['leader'] += 1
            
            for replica in replicas:
                broker_roles[replica]['replica'] += 1
        
        logger.info("=== BROKER LOAD DISTRIBUTION ===")
        for broker_id, roles in broker_roles.items():
            logger.info(f"Broker {broker_id}: Leader for {roles['leader']} partitions, "
                       f"Replica for {roles['replica']} partitions")
        
        # Test actual message distribution
        test_events = self.generate_load_test_data(3000)
        producer = create_high_throughput_producer(self.bootstrap_servers)
        
        try:
            producer.send_batch(topic_name, test_events)
        finally:
            producer.close()
        
        # Analyze partition distribution by consuming
        consumer = KafkaConsumer(
            topic_name,
            group_id=f'broker-test-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=15000
        )
        
        partition_message_counts = defaultdict(int)
        
        try:
            for message in consumer:
                partition_message_counts[message.partition] += 1
        except:
            pass
        finally:
            consumer.close()
        
        logger.info("=== MESSAGE DISTRIBUTION BY PARTITION ===")
        total_messages = sum(partition_message_counts.values())
        
        for partition, count in sorted(partition_message_counts.items()):
            percentage = (count / total_messages) * 100 if total_messages > 0 else 0
            logger.info(f"Partition {partition}: {count} messages ({percentage:.1f}%)")
        
        # Calculate distribution uniformity
        if partition_message_counts:
            avg_per_partition = total_messages / len(partition_message_counts)
            variance = sum((count - avg_per_partition) ** 2 for count in partition_message_counts.values()) / len(partition_message_counts)
            std_dev = variance ** 0.5
            uniformity = (1 - (std_dev / avg_per_partition)) * 100 if avg_per_partition > 0 else 0
            
            logger.info(f"Distribution uniformity: {uniformity:.1f}% (100% = perfectly uniform)")
    
    def test_dynamic_partition_increase(self):
        """Test increasing partitions on existing topic"""
        logger.info("Testing dynamic partition increase")
        
        topic_name = 'scaling-dynamic'
        initial_partitions = 3
        
        # Create initial topic
        self.create_test_topic(topic_name, initial_partitions)
        
        # Send some initial data
        initial_events = self.generate_load_test_data(500)
        producer = create_high_throughput_producer(self.bootstrap_servers)
        
        try:
            producer.send_batch(topic_name, initial_events)
        finally:
            producer.close()
        
        logger.info(f"Sent {len(initial_events)} events to {initial_partitions} partitions")
        
        # Increase partitions
        new_partition_count = 9
        success = self.topic_manager.increase_partitions(topic_name, new_partition_count)
        
        if success:
            logger.info(f"Successfully increased partitions from {initial_partitions} to {new_partition_count}")
            
            # Send more data to test new partitions
            additional_events = self.generate_load_test_data(1000)
            producer = create_high_throughput_producer(self.bootstrap_servers)
            
            try:
                producer.send_batch(topic_name, additional_events)
            finally:
                producer.close()
            
            logger.info(f"Sent {len(additional_events)} additional events")
            
            # Analyze distribution across all partitions
            consumer = KafkaConsumer(
                topic_name,
                group_id=f'dynamic-test-{int(time.time())}',
                bootstrap_servers=self.bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='earliest',
                consumer_timeout_ms=15000
            )
            
            partition_counts = defaultdict(int)
            
            try:
                for message in consumer:
                    partition_counts[message.partition] += 1
            except:
                pass
            finally:
                consumer.close()
            
            logger.info("=== DYNAMIC PARTITION SCALING RESULTS ===")
            total_messages = sum(partition_counts.values())
            
            for partition in range(new_partition_count):
                count = partition_counts.get(partition, 0)
                percentage = (count / total_messages) * 100 if total_messages > 0 else 0
                status = "Original" if partition < initial_partitions else "New"
                
                logger.info(f"Partition {partition} ({status}): {count} messages ({percentage:.1f}%)")
        
        else:
            logger.error("Failed to increase partitions")

def main():
    """Run horizontal scaling testing scenarios"""
    tester = ScalingTester()
    
    logger.info("📈 Starting Horizontal Scaling Testing")
    logger.info("=" * 60)
    
    try:
        # Test 1: Partition scaling impact
        logger.info("\n📊 Test 1: Partition Scaling Impact")
        tester.test_partition_scaling_impact()
        
        # Test 2: Consumer scaling
        logger.info("\n👥 Test 2: Consumer Scaling")
        tester.test_consumer_scaling()
        
        # Test 3: Producer scaling
        logger.info("\n⚡ Test 3: Producer Scaling")
        tester.test_producer_scaling()
        
        # Test 4: Broker distribution
        logger.info("\n🏢 Test 4: Broker Load Distribution")
        tester.test_broker_distribution()
        
        # Test 5: Dynamic partition increase
        logger.info("\n🔄 Test 5: Dynamic Partition Increase")
        tester.test_dynamic_partition_increase()
        
        logger.info("\n✅ Horizontal scaling testing completed successfully!")
        
    except Exception as e:
        logger.error(f"❌ Scaling testing failed: {e}")
        raise
    
    finally:
        tester.topic_manager.close()

if __name__ == "__main__":
    main()