#!/usr/bin/env python3
"""
High-Throughput Testing Scenario
Tests batch processing and high-volume message production
"""

import json
import time
import asyncio
import logging
from datetime import datetime
from typing import List, Dict, Any
from concurrent.futures import ThreadPoolExecutor
import sys
import os

# Add parent directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.advanced_kafka_utils import (
    create_high_throughput_producer, 
    create_advanced_consumer,
    json_serializer
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class HighThroughputTester:
    def __init__(self):
        self.bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
        self.test_topic = 'high-throughput-orders'
        
    def generate_test_orders(self, count: int) -> List[Dict[str, Any]]:
        """Generate test order data"""
        orders = []
        for i in range(count):
            order = {
                'order_id': f'order_{i:06d}',
                'customer_id': f'customer_{i % 1000}',  # 1000 unique customers
                'event_type': 'OrderCreated',
                'timestamp': datetime.now().isoformat(),
                'amount': round(50 + (i % 500), 2),
                'items': [
                    {
                        'product_id': f'product_{i % 100}',  # 100 unique products
                        'quantity': 1 + (i % 3),
                        'price': round(10 + (i % 50), 2)
                    }
                ],
                'region': ['us', 'eu', 'asia'][i % 3],
                'batch_id': f'batch_{i // 100}',  # 100 orders per batch
                'sequence': i
            }
            orders.append(order)
        return orders
    
    def test_batch_production(self, order_count: int = 5000):
        """Test high-throughput batch production"""
        logger.info(f"Starting high-throughput test with {order_count} orders")
        
        # Create high-throughput producer
        producer = create_high_throughput_producer(
            bootstrap_servers=self.bootstrap_servers,
            regional=True
        )
        
        # Generate test data
        orders = self.generate_test_orders(order_count)
        
        # Batch size for sending
        batch_size = 100
        start_time = time.time()
        
        try:
            # Send orders in batches
            for i in range(0, len(orders), batch_size):
                batch = orders[i:i + batch_size]
                producer.send_batch(self.test_topic, batch)
                
                if i % 1000 == 0:
                    elapsed = time.time() - start_time
                    throughput = i / elapsed if elapsed > 0 else 0
                    logger.info(f"Sent {i} orders, throughput: {throughput:.2f} orders/sec")
            
            # Final statistics
            total_time = time.time() - start_time
            final_throughput = order_count / total_time
            
            logger.info("=== HIGH-THROUGHPUT TEST RESULTS ===")
            logger.info(f"Orders sent: {order_count}")
            logger.info(f"Total time: {total_time:.2f} seconds")
            logger.info(f"Average throughput: {final_throughput:.2f} orders/sec")
            logger.info(f"Peak throughput achieved: {producer.messages_sent / (time.time() - producer.start_time):.2f} msg/sec")
            
        finally:
            producer.close()
    
    def test_concurrent_producers(self, producer_count: int = 3, orders_per_producer: int = 1000):
        """Test multiple concurrent producers"""
        logger.info(f"Testing {producer_count} concurrent producers, {orders_per_producer} orders each")
        
        def producer_worker(worker_id: int):
            producer = create_high_throughput_producer(
                bootstrap_servers=self.bootstrap_servers,
                regional=True
            )
            
            orders = self.generate_test_orders(orders_per_producer)
            # Add worker ID to distinguish orders
            for order in orders:
                order['producer_id'] = worker_id
                order['order_id'] = f'worker_{worker_id}_{order["order_id"]}'
            
            start_time = time.time()
            
            try:
                producer.send_batch(f'{self.test_topic}-concurrent', orders)
                elapsed = time.time() - start_time
                throughput = orders_per_producer / elapsed
                
                logger.info(f"Producer {worker_id}: {orders_per_producer} orders in {elapsed:.2f}s ({throughput:.2f} orders/sec)")
                return throughput
                
            finally:
                producer.close()
        
        # Run concurrent producers
        start_time = time.time()
        with ThreadPoolExecutor(max_workers=producer_count) as executor:
            futures = [
                executor.submit(producer_worker, i) 
                for i in range(producer_count)
            ]
            
            throughputs = [future.result() for future in futures]
        
        total_time = time.time() - start_time
        total_orders = producer_count * orders_per_producer
        combined_throughput = total_orders / total_time
        
        logger.info("=== CONCURRENT PRODUCERS TEST RESULTS ===")
        logger.info(f"Producers: {producer_count}")
        logger.info(f"Orders per producer: {orders_per_producer}")
        logger.info(f"Total orders: {total_orders}")
        logger.info(f"Total time: {total_time:.2f} seconds")
        logger.info(f"Combined throughput: {combined_throughput:.2f} orders/sec")
        logger.info(f"Individual throughputs: {[f'{t:.2f}' for t in throughputs]}")
    
    def test_consumer_scaling(self, message_count: int = 2000):
        """Test consumer scaling with high message volume"""
        logger.info(f"Testing consumer scaling with {message_count} messages")
        
        # First, produce messages
        producer = create_high_throughput_producer(self.bootstrap_servers)
        orders = self.generate_test_orders(message_count)
        
        logger.info("Producing test messages...")
        producer.send_batch(f'{self.test_topic}-scaling', orders)
        producer.close()
        
        # Test consumer with different batch sizes
        batch_sizes = [10, 50, 100, 500]
        
        for batch_size in batch_sizes:
            logger.info(f"Testing consumer with batch size {batch_size}")
            
            consumer = create_advanced_consumer(
                topics=[f'{self.test_topic}-scaling'],
                group_id=f'scaling-test-{batch_size}',
                bootstrap_servers=self.bootstrap_servers
            )
            
            def order_handler(event_data):
                # Simulate processing time
                time.sleep(0.001)  # 1ms processing per message
            
            consumer.register_handler('OrderCreated', order_handler)
            
            # Consume for a limited time
            start_time = time.time()
            timeout = 30  # 30 seconds max
            
            try:
                while time.time() - start_time < timeout:
                    message_batch = consumer.consumer.poll(timeout_ms=1000, max_records=batch_size)
                    
                    if not message_batch:
                        break
                    
                    for topic_partition, messages in message_batch.items():
                        consumer.process_message_batch(messages)
                    
                    consumer.consumer.commit()
                
                metrics = consumer.get_metrics()
                logger.info(f"Batch size {batch_size}: {metrics['messages_processed']} messages, "
                          f"{metrics['throughput_msg_per_sec']:.2f} msg/sec")
                
            finally:
                consumer.consumer.close()

def main():
    """Run high-throughput testing scenarios"""
    tester = HighThroughputTester()
    
    logger.info("🚀 Starting High-Throughput Testing Scenarios")
    logger.info("=" * 60)
    
    try:
        # Test 1: Batch production
        logger.info("\n📦 Test 1: Batch Production (5000 orders)")
        tester.test_batch_production(5000)
        
        # Test 2: Concurrent producers
        logger.info("\n⚡ Test 2: Concurrent Producers (3 producers, 1000 orders each)")
        tester.test_concurrent_producers(3, 1000)
        
        # Test 3: Consumer scaling
        logger.info("\n📈 Test 3: Consumer Scaling (2000 messages)")
        tester.test_consumer_scaling(2000)
        
        logger.info("\n✅ High-throughput testing completed successfully!")
        
    except Exception as e:
        logger.error(f"❌ High-throughput testing failed: {e}")
        raise

if __name__ == "__main__":
    main()