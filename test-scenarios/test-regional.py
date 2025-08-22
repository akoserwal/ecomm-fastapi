#!/usr/bin/env python3
"""
Regional Partitioning Testing Scenario
Tests geographic distribution and regional processing
"""

import json
import time
import logging
from datetime import datetime
from typing import List, Dict, Any
import sys
import os
from collections import defaultdict

# Add parent directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.advanced_kafka_utils import (
    create_high_throughput_producer,
    RegionalPartitioner,
    create_advanced_consumer
)
from kafka import KafkaProducer, KafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class RegionalTester:
    def __init__(self):
        self.bootstrap_servers = ['localhost:9092', 'localhost:9093', 'localhost:9094']
        self.regions = ['us', 'eu', 'asia', 'default']
        self.test_topic = 'regional-orders'
        
    def generate_regional_orders(self, orders_per_region: int = 100) -> List[Dict[str, Any]]:
        """Generate orders from different regions"""
        orders = []
        
        for region in self.regions:
            for i in range(orders_per_region):
                # Create region-specific order ID
                order_id = f"{region}_order_{i:06d}"
                
                order = {
                    'order_id': order_id,
                    'customer_id': f'{region}_customer_{i % 50}',
                    'event_type': 'OrderCreated',
                    'region': region,
                    'timestamp': datetime.now().isoformat(),
                    'amount': round(50 + (i % 500), 2),
                    'currency': self.get_regional_currency(region),
                    'items': [
                        {
                            'product_id': f'{region}_product_{i % 20}',
                            'quantity': 1 + (i % 3),
                            'price': round(10 + (i % 100), 2)
                        }
                    ],
                    'shipping_address': self.get_regional_address(region, i),
                    'local_time': self.get_regional_time(region),
                    'compliance_requirements': self.get_regional_compliance(region)
                }
                orders.append(order)
        
        return orders
    
    def get_regional_currency(self, region: str) -> str:
        """Get currency for region"""
        currencies = {
            'us': 'USD',
            'eu': 'EUR',
            'asia': 'JPY',
            'default': 'USD'
        }
        return currencies.get(region, 'USD')
    
    def get_regional_address(self, region: str, index: int) -> str:
        """Generate region-appropriate address"""
        addresses = {
            'us': f"{100 + index} Main St, New York, NY {10000 + index}",
            'eu': f"{100 + index} High Street, London, UK SW{index % 10}A {index % 10}BC",
            'asia': f"{100 + index} Shibuya, Tokyo, Japan {100 + index}-0001",
            'default': f"{100 + index} Global Ave, International City"
        }
        return addresses.get(region, addresses['default'])
    
    def get_regional_time(self, region: str) -> str:
        """Get current time in regional format"""
        from datetime import timezone, timedelta
        
        # Simulate different timezones
        offsets = {
            'us': timedelta(hours=-5),    # EST
            'eu': timedelta(hours=1),     # CET
            'asia': timedelta(hours=9),   # JST
            'default': timedelta(hours=0) # UTC
        }
        
        tz = timezone(offsets.get(region, timedelta(hours=0)))
        return datetime.now(tz).isoformat()
    
    def get_regional_compliance(self, region: str) -> Dict[str, Any]:
        """Get region-specific compliance requirements"""
        compliance = {
            'us': {'requires_tax_id': True, 'data_retention_days': 2555},  # 7 years
            'eu': {'gdpr_compliant': True, 'data_retention_days': 2190},   # 6 years
            'asia': {'local_storage_required': True, 'data_retention_days': 1825},  # 5 years
            'default': {'standard_compliance': True, 'data_retention_days': 1095}   # 3 years
        }
        return compliance.get(region, compliance['default'])
    
    def test_regional_partitioning(self, orders_per_region: int = 200):
        """Test that orders are correctly partitioned by region"""
        logger.info(f"Testing regional partitioning with {orders_per_region} orders per region")
        
        orders = self.generate_regional_orders(orders_per_region)
        
        # Create producer with regional partitioning
        producer = create_high_throughput_producer(
            bootstrap_servers=self.bootstrap_servers,
            use_regional_partitioning=True
        )
        
        sent_count = 0
        try:
            # Send orders using region-based keys
            for order in orders:
                # Key format: "region_entityid" for partitioner
                key = f"{order['region']}_{order['order_id']}"
                producer.producer.send(
                    f'{self.test_topic}-partitioned',
                    key=key,
                    value=order
                )
                sent_count += 1
            
            # Ensure all messages are sent
            producer.producer.flush()
            
        finally:
            producer.close()
        
        logger.info(f"Sent {sent_count} orders with regional partitioning")
        
        # Verify partition distribution
        self.verify_partition_distribution(f'{self.test_topic}-partitioned')
    
    def verify_partition_distribution(self, topic: str):
        """Verify that orders are distributed correctly across partitions"""
        logger.info(f"Verifying partition distribution for topic: {topic}")
        
        # Create consumer to check partition distribution
        consumer = KafkaConsumer(
            topic,
            group_id=f'partition-verifier-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            consumer_timeout_ms=15000
        )
        
        # Track which regions end up in which partitions
        partition_regions = defaultdict(lambda: defaultdict(int))
        total_messages = 0
        
        try:
            for message in consumer:
                order = message.value
                region = order['region']
                partition = message.partition
                
                partition_regions[partition][region] += 1
                total_messages += 1
                
        except Exception as e:
            logger.info(f"Consumer finished: {e}")
        finally:
            consumer.close()
        
        # Analyze distribution
        logger.info("=== PARTITION DISTRIBUTION RESULTS ===")
        logger.info(f"Total messages: {total_messages}")
        
        for partition, regions in partition_regions.items():
            logger.info(f"Partition {partition}:")
            for region, count in regions.items():
                percentage = (count / total_messages) * 100
                logger.info(f"  {region}: {count} messages ({percentage:.1f}%)")
        
        # Check if regions are properly isolated
        region_isolation = True
        for partition, regions in partition_regions.items():
            if len(regions) > 1:
                # Multiple regions in same partition - check if it's expected
                dominant_region = max(regions.keys(), key=lambda r: regions[r])
                total_in_partition = sum(regions.values())
                dominant_percentage = (regions[dominant_region] / total_in_partition) * 100
                
                if dominant_percentage < 90:  # Less than 90% dominant
                    region_isolation = False
                    logger.warning(f"Partition {partition} has mixed regions: {dict(regions)}")
        
        logger.info(f"Regional isolation achieved: {region_isolation}")
    
    def test_regional_consumer_groups(self):
        """Test separate consumer groups for different regions"""
        logger.info("Testing regional consumer groups")
        
        # First, produce some regional orders
        orders = self.generate_regional_orders(100)
        
        producer = create_high_throughput_producer(
            bootstrap_servers=self.bootstrap_servers,
            use_regional_partitioning=True
        )
        
        try:
            for order in orders:
                key = f"{order['region']}_{order['order_id']}"
                producer.producer.send(
                    f'{self.test_topic}-consumer-groups',
                    key=key,
                    value=order
                )
            producer.producer.flush()
        finally:
            producer.close()
        
        # Create region-specific consumer groups
        regional_consumers = {}
        regional_stats = {}
        
        for region in self.regions:
            consumer = create_advanced_consumer(
                topics=[f'{self.test_topic}-consumer-groups'],
                group_id=f'{region}-processing-group',
                bootstrap_servers=self.bootstrap_servers
            )
            
            # Handler that only processes orders from specific region
            def create_regional_handler(target_region):
                def regional_handler(event_data):
                    if event_data.get('region') == target_region:
                        logger.debug(f"Processing {target_region} order: {event_data['order_id']}")
                        return True
                    else:
                        logger.debug(f"Skipping non-{target_region} order: {event_data['order_id']}")
                        return False
                return regional_handler
            
            consumer.register_handler('OrderCreated', create_regional_handler(region))
            regional_consumers[region] = consumer
            regional_stats[region] = {'processed': 0, 'skipped': 0}
        
        # Process messages for a limited time
        processing_time = 20  # seconds
        start_time = time.time()
        
        try:
            while time.time() - start_time < processing_time:
                all_idle = True
                
                for region, consumer in regional_consumers.items():
                    message_batch = consumer.consumer.poll(timeout_ms=1000, max_records=50)
                    
                    if message_batch:
                        all_idle = False
                        for topic_partition, messages in message_batch.items():
                            for message in messages:
                                event = message.value
                                if event.get('region') == region:
                                    regional_stats[region]['processed'] += 1
                                else:
                                    regional_stats[region]['skipped'] += 1
                        
                        consumer.consumer.commit()
                
                if all_idle:
                    time.sleep(0.1)
                    
        finally:
            for consumer in regional_consumers.values():
                consumer.consumer.close()
        
        logger.info("=== REGIONAL CONSUMER GROUPS TEST RESULTS ===")
        for region, stats in regional_stats.items():
            total = stats['processed'] + stats['skipped']
            if total > 0:
                accuracy = (stats['processed'] / total) * 100
                logger.info(f"{region.upper()} consumer group:")
                logger.info(f"  Processed: {stats['processed']}")
                logger.info(f"  Skipped: {stats['skipped']}")
                logger.info(f"  Regional accuracy: {accuracy:.1f}%")
    
    def test_regional_compliance_processing(self):
        """Test region-specific compliance processing"""
        logger.info("Testing regional compliance processing")
        
        orders = self.generate_regional_orders(50)
        
        # Send orders
        producer = create_high_throughput_producer(self.bootstrap_servers)
        
        try:
            for order in orders:
                producer.producer.send(
                    f'{self.test_topic}-compliance',
                    key=order['region'],
                    value=order
                )
            producer.producer.flush()
        finally:
            producer.close()
        
        # Process with compliance rules
        consumer = KafkaConsumer(
            f'{self.test_topic}-compliance',
            group_id=f'compliance-processor-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=10000
        )
        
        compliance_results = defaultdict(list)
        
        try:
            for message in consumer:
                order = message.value
                region = order['region']
                compliance = order['compliance_requirements']
                
                # Apply region-specific compliance processing
                result = self.process_compliance(order, compliance)
                compliance_results[region].append(result)
                
        except:
            pass
        finally:
            consumer.close()
        
        # Report compliance results
        logger.info("=== REGIONAL COMPLIANCE PROCESSING RESULTS ===")
        for region, results in compliance_results.items():
            compliant_count = sum(1 for r in results if r['compliant'])
            total_count = len(results)
            compliance_rate = (compliant_count / total_count) * 100 if total_count > 0 else 0
            
            logger.info(f"{region.upper()} region:")
            logger.info(f"  Orders processed: {total_count}")
            logger.info(f"  Compliant orders: {compliant_count}")
            logger.info(f"  Compliance rate: {compliance_rate:.1f}%")
            
            # Show specific compliance requirements
            if results:
                sample_req = results[0]['requirements']
                logger.info(f"  Requirements: {sample_req}")
    
    def process_compliance(self, order: Dict[str, Any], requirements: Dict[str, Any]) -> Dict[str, Any]:
        """Process order according to regional compliance requirements"""
        region = order['region']
        compliant = True
        issues = []
        
        # Check GDPR compliance for EU
        if region == 'eu' and requirements.get('gdpr_compliant'):
            if 'customer_consent' not in order:
                issues.append("Missing GDPR consent")
                compliant = False
        
        # Check tax ID for US
        if region == 'us' and requirements.get('requires_tax_id'):
            if 'tax_id' not in order:
                issues.append("Missing tax ID")
                compliant = False
        
        # Check local storage for Asia
        if region == 'asia' and requirements.get('local_storage_required'):
            if not order.get('local_storage_consent'):
                issues.append("Missing local storage consent")
                compliant = False
        
        return {
            'order_id': order['order_id'],
            'region': region,
            'compliant': compliant,
            'issues': issues,
            'requirements': requirements
        }
    
    def test_regional_failover(self):
        """Test failover between regional processing centers"""
        logger.info("Testing regional failover scenarios")
        
        # Simulate orders during regional outage
        orders = []
        
        # Primary region orders
        for i in range(50):
            order = {
                'order_id': f'us_order_{i:06d}',
                'region': 'us',
                'primary_region': 'us',
                'backup_region': 'eu',
                'event_type': 'OrderCreated',
                'timestamp': datetime.now().isoformat(),
                'amount': 100 + i
            }
            orders.append(order)
        
        # Simulate US region outage - orders should go to EU backup
        for i in range(25):  # Simulate partial outage
            order = orders[i].copy()
            order['processing_region'] = 'eu'  # Failover to EU
            order['failover_reason'] = 'us_region_outage'
            orders[i] = order
        
        # Send orders
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        try:
            for order in orders:
                # Use processing region for partitioning during failover
                processing_region = order.get('processing_region', order['region'])
                key = f"{processing_region}_{order['order_id']}"
                
                producer.send(
                    f'{self.test_topic}-failover',
                    key=key,
                    value=order
                )
            producer.flush()
        finally:
            producer.close()
        
        # Analyze failover results
        consumer = KafkaConsumer(
            f'{self.test_topic}-failover',
            group_id=f'failover-analyzer-{int(time.time())}',
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            consumer_timeout_ms=10000
        )
        
        failover_stats = {'normal': 0, 'failover': 0}
        
        try:
            for message in consumer:
                order = message.value
                if 'failover_reason' in order:
                    failover_stats['failover'] += 1
                else:
                    failover_stats['normal'] += 1
        except:
            pass
        finally:
            consumer.close()
        
        logger.info("=== REGIONAL FAILOVER TEST RESULTS ===")
        logger.info(f"Normal processing: {failover_stats['normal']} orders")
        logger.info(f"Failover processing: {failover_stats['failover']} orders")
        total = sum(failover_stats.values())
        if total > 0:
            failover_rate = (failover_stats['failover'] / total) * 100
            logger.info(f"Failover rate: {failover_rate:.1f}%")

def main():
    """Run regional partitioning testing scenarios"""
    tester = RegionalTester()
    
    logger.info("🌍 Starting Regional Partitioning Testing")
    logger.info("=" * 60)
    
    try:
        # Test 1: Regional partitioning
        logger.info("\n🗺️  Test 1: Regional Partitioning (200 orders per region)")
        tester.test_regional_partitioning(200)
        
        # Test 2: Regional consumer groups
        logger.info("\n👥 Test 2: Regional Consumer Groups")
        tester.test_regional_consumer_groups()
        
        # Test 3: Regional compliance processing
        logger.info("\n📋 Test 3: Regional Compliance Processing")
        tester.test_regional_compliance_processing()
        
        # Test 4: Regional failover
        logger.info("\n🔄 Test 4: Regional Failover")
        tester.test_regional_failover()
        
        logger.info("\n✅ Regional partitioning testing completed successfully!")
        
    except Exception as e:
        logger.error(f"❌ Regional testing failed: {e}")
        raise

if __name__ == "__main__":
    main()