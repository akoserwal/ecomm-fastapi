#!/usr/bin/env python3
"""
Message Ordering Testing Scenario
Tests ordering guarantees within partitions and across different scenarios
"""

import json
import time
import logging
from datetime import datetime, timedelta
from typing import List, Dict, Any
import sys
import os
from collections import defaultdict

# Add parent directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.advanced_kafka_utils import (
    create_high_throughput_producer,
    create_advanced_consumer,
    KafkaOrderingGuarantee
)
from kafka import KafkaProducer, KafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class OrderingTester:
    def __init__(self):
        self.bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
        self.test_topic = 'ordering-test'
        
    def generate_order_lifecycle_events(self, order_count: int = 100) -> List[Dict[str, Any]]:
        """Generate ordered lifecycle events for multiple orders"""
        events = []
        
        for order_id in range(order_count):
            order_key = f"order_{order_id:06d}"
            base_time = datetime.now() - timedelta(hours=1)
            
            # Each order goes through these stages in order
            lifecycle_events = [
                {
                    'order_id': order_key,
                    'event_type': 'OrderCreated',
                    'timestamp': (base_time + timedelta(seconds=order_id * 10)).isoformat(),
                    'sequence_number': 1,
                    'customer_id': f'customer_{order_id % 50}',
                    'amount': round(100 + (order_id % 900), 2)
                },
                {
                    'order_id': order_key,
                    'event_type': 'PaymentInitiated',
                    'timestamp': (base_time + timedelta(seconds=order_id * 10 + 2)).isoformat(),
                    'sequence_number': 2,
                    'payment_method': 'credit_card'
                },
                {
                    'order_id': order_key,
                    'event_type': 'PaymentCompleted',
                    'timestamp': (base_time + timedelta(seconds=order_id * 10 + 5)).isoformat(),
                    'sequence_number': 3,
                    'transaction_id': f'txn_{order_id}'
                },
                {
                    'order_id': order_key,
                    'event_type': 'OrderShipped',
                    'timestamp': (base_time + timedelta(seconds=order_id * 10 + 8)).isoformat(),
                    'sequence_number': 4,
                    'tracking_number': f'track_{order_id}'
                },
                {
                    'order_id': order_key,
                    'event_type': 'OrderDelivered',
                    'timestamp': (base_time + timedelta(seconds=order_id * 10 + 12)).isoformat(),
                    'sequence_number': 5,
                    'delivery_confirmation': True
                }
            ]
            
            events.extend(lifecycle_events)
        
        return events
    
    def test_partition_level_ordering(self, order_count: int = 50):
        """Test that messages with same key maintain order within partition"""
        logger.info(f"Testing partition-level ordering with {order_count} orders")
        
        # Generate ordered events
        events = self.generate_order_lifecycle_events(order_count)
        
        # Producer with ordering guarantees
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Ensure ordering within partition
            max_in_flight_requests_per_connection=1,
            retries=5,
            acks='all'
        )
        
        # Send events using order_id as key to ensure same partition
        sent_events = 0
        try:
            for event in events:
                producer.send(
                    f'{self.test_topic}-ordering',
                    key=event['order_id'],
                    value=event
                )
                sent_events += 1
            
            # Ensure all messages are sent
            producer.flush()
            
        finally:
            producer.close()
        
        logger.info(f"Sent {sent_events} events with ordering constraints")
        
        # Consume and validate ordering
        consumer = KafkaConsumer(
            f'{self.test_topic}-ordering',
            group_id=f'ordering-validator-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            consumer_timeout_ms=15000  # 15 second timeout
        )
        
        # Track order sequences per order ID
        order_sequences = defaultdict(list)
        received_events = 0
        
        try:
            for message in consumer:
                event = message.value
                order_id = event['order_id']
                sequence = event['sequence_number']
                
                order_sequences[order_id].append(sequence)
                received_events += 1
                
        except Exception as e:
            logger.info(f"Consumer finished: {e}")
        finally:
            consumer.close()
        
        # Validate ordering
        ordering_violations = 0
        valid_orders = 0
        
        for order_id, sequences in order_sequences.items():
            expected_sequence = list(range(1, 6))  # [1, 2, 3, 4, 5]
            
            if sequences == expected_sequence:
                valid_orders += 1
            else:
                ordering_violations += 1
                logger.warning(f"Ordering violation for {order_id}: expected {expected_sequence}, got {sequences}")
        
        logger.info("=== PARTITION-LEVEL ORDERING TEST RESULTS ===")
        logger.info(f"Events sent: {sent_events}")
        logger.info(f"Events received: {received_events}")
        logger.info(f"Orders with correct ordering: {valid_orders}")
        logger.info(f"Orders with violations: {ordering_violations}")
        logger.info(f"Ordering accuracy: {(valid_orders / len(order_sequences)) * 100:.2f}%")
    
    def test_cross_partition_ordering_violation(self):
        """Demonstrate that ordering is NOT guaranteed across partitions"""
        logger.info("Testing cross-partition ordering (should show violations)")
        
        # Generate events for single order but use different keys (different partitions)
        order_id = "order_cross_partition"
        events = [
            {
                'order_id': order_id,
                'event_type': 'OrderCreated',
                'sequence_number': 1,
                'partition_key': 'key_1',  # Different key = different partition
                'timestamp': datetime.now().isoformat()
            },
            {
                'order_id': order_id,
                'event_type': 'PaymentCompleted',
                'sequence_number': 2,
                'partition_key': 'key_2',  # Different key = different partition
                'timestamp': datetime.now().isoformat()
            },
            {
                'order_id': order_id,
                'event_type': 'OrderShipped',
                'sequence_number': 3,
                'partition_key': 'key_3',  # Different key = different partition
                'timestamp': datetime.now().isoformat()
            }
        ]
        
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        try:
            # Send to different partitions intentionally
            for event in events:
                producer.send(
                    f'{self.test_topic}-cross-partition',
                    key=event['partition_key'],  # Different keys
                    value=event
                )
            producer.flush()
            
        finally:
            producer.close()
        
        # Consume and check if order is maintained
        consumer = KafkaConsumer(
            f'{self.test_topic}-cross-partition',
            group_id=f'cross-partition-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=10000
        )
        
        received_sequences = []
        try:
            for message in consumer:
                event = message.value
                received_sequences.append(event['sequence_number'])
        except:
            pass
        finally:
            consumer.close()
        
        logger.info("=== CROSS-PARTITION ORDERING TEST RESULTS ===")
        logger.info(f"Expected sequence: [1, 2, 3]")
        logger.info(f"Received sequence: {received_sequences}")
        logger.info(f"Ordering preserved: {received_sequences == [1, 2, 3]}")
        logger.info("Note: Cross-partition ordering is NOT guaranteed in Kafka")
    
    def test_account_balance_ordering(self):
        """Test critical ordering scenario: account balance updates"""
        logger.info("Testing account balance updates (critical ordering scenario)")
        
        accounts = ['account_001', 'account_002', 'account_003']
        balance_events = []
        
        # Generate balance update events for each account
        for account_id in accounts:
            # Each account gets a series of operations that must be processed in order
            operations = [
                {'type': 'deposit', 'amount': 1000, 'sequence': 1},
                {'type': 'withdrawal', 'amount': 200, 'sequence': 2},
                {'type': 'deposit', 'amount': 500, 'sequence': 3},
                {'type': 'withdrawal', 'amount': 300, 'sequence': 4},
                {'type': 'deposit', 'amount': 100, 'sequence': 5}
            ]
            
            for op in operations:
                event = {
                    'account_id': account_id,
                    'event_type': 'BalanceUpdate',
                    'operation': op['type'],
                    'amount': op['amount'],
                    'sequence_number': op['sequence'],
                    'timestamp': datetime.now().isoformat(),
                    'correlation_id': f'{account_id}_{op["sequence"]}'
                }
                balance_events.append(event)
        
        # Use ordering utilities
        ordering_util = KafkaOrderingGuarantee()
        
        # Validate events are in correct order before sending
        is_valid = ordering_util.validate_ordering(balance_events, 'account_id')
        logger.info(f"Generated events ordering validation: {is_valid}")
        
        # Send events with account_id as key
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            max_in_flight_requests_per_connection=1,  # Ensure ordering
            acks='all'
        )
        
        try:
            for event in balance_events:
                # Create ordered key
                ordered_key = ordering_util.create_ordered_key(
                    event['account_id'], 
                    event['sequence_number']
                )
                
                producer.send(
                    f'{self.test_topic}-balance',
                    key=event['account_id'],  # Partition by account
                    value=event
                )
            
            producer.flush()
            
        finally:
            producer.close()
        
        # Consume and validate balance calculations
        consumer = KafkaConsumer(
            f'{self.test_topic}-balance',
            group_id=f'balance-processor-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=10000
        )
        
        # Track balances per account
        account_balances = defaultdict(lambda: {'balance': 0, 'operations': []})
        
        try:
            for message in consumer:
                event = message.value
                account_id = event['account_id']
                operation = event['operation']
                amount = event['amount']
                
                # Process balance update
                if operation == 'deposit':
                    account_balances[account_id]['balance'] += amount
                elif operation == 'withdrawal':
                    account_balances[account_id]['balance'] -= amount
                
                account_balances[account_id]['operations'].append(
                    f"{operation}:{amount}"
                )
                
        except:
            pass
        finally:
            consumer.close()
        
        # Calculate expected final balances
        expected_balance = 1000 - 200 + 500 - 300 + 100  # 1100
        
        logger.info("=== ACCOUNT BALANCE ORDERING TEST RESULTS ===")
        for account_id, data in account_balances.items():
            balance = data['balance']
            operations = data['operations']
            is_correct = balance == expected_balance
            
            logger.info(f"Account {account_id}:")
            logger.info(f"  Operations: {operations}")
            logger.info(f"  Final balance: {balance}")
            logger.info(f"  Expected: {expected_balance}")
            logger.info(f"  Correct: {is_correct}")
    
    def test_timestamp_ordering_vs_kafka_ordering(self):
        """Test the difference between timestamp ordering and Kafka's partition ordering"""
        logger.info("Testing timestamp vs Kafka ordering differences")
        
        # Generate events with timestamps that don't match send order
        events = []
        base_time = datetime.now()
        
        # Create events with non-sequential timestamps
        timestamps = [
            base_time + timedelta(seconds=10),  # Future
            base_time + timedelta(seconds=1),   # Past
            base_time + timedelta(seconds=5),   # Middle
            base_time + timedelta(seconds=2),   # Past
            base_time + timedelta(seconds=15)   # Future
        ]
        
        for i, ts in enumerate(timestamps):
            event = {
                'event_id': f'event_{i}',
                'timestamp': ts.isoformat(),
                'send_order': i + 1,
                'message': f'Event sent at position {i + 1}'
            }
            events.append(event)
        
        # Send events
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        try:
            for event in events:
                producer.send(
                    f'{self.test_topic}-timestamp',
                    key='same_partition',  # All to same partition
                    value=event
                )
            producer.flush()
        finally:
            producer.close()
        
        # Consume and compare orders
        consumer = KafkaConsumer(
            f'{self.test_topic}-timestamp',
            group_id=f'timestamp-test-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=10000
        )
        
        kafka_order = []
        timestamp_order = []
        
        try:
            for message in consumer:
                event = message.value
                kafka_order.append(event['send_order'])
                timestamp_order.append((event['timestamp'], event['send_order']))
        except:
            pass
        finally:
            consumer.close()
        
        # Sort by timestamp
        timestamp_order.sort(key=lambda x: x[0])
        timestamp_ordered_sends = [x[1] for x in timestamp_order]
        
        logger.info("=== TIMESTAMP VS KAFKA ORDERING TEST RESULTS ===")
        logger.info(f"Kafka order (order received): {kafka_order}")
        logger.info(f"Timestamp order (chronological): {timestamp_ordered_sends}")
        logger.info(f"Orders match: {kafka_order == timestamp_ordered_sends}")
        logger.info("Note: Kafka preserves send order, not timestamp order")

def main():
    """Run message ordering testing scenarios"""
    tester = OrderingTester()
    
    logger.info("📋 Starting Message Ordering Testing")
    logger.info("=" * 60)
    
    try:
        # Test 1: Partition-level ordering
        logger.info("\n🔄 Test 1: Partition-Level Ordering (50 orders)")
        tester.test_partition_level_ordering(50)
        
        # Test 2: Cross-partition ordering violation
        logger.info("\n❌ Test 2: Cross-Partition Ordering (should show violations)")
        tester.test_cross_partition_ordering_violation()
        
        # Test 3: Account balance ordering
        logger.info("\n💰 Test 3: Account Balance Ordering (critical scenario)")
        tester.test_account_balance_ordering()
        
        # Test 4: Timestamp vs Kafka ordering
        logger.info("\n⏰ Test 4: Timestamp vs Kafka Ordering")
        tester.test_timestamp_ordering_vs_kafka_ordering()
        
        logger.info("\n✅ Message ordering testing completed successfully!")
        
    except Exception as e:
        logger.error(f"❌ Ordering testing failed: {e}")
        raise

if __name__ == "__main__":
    main()