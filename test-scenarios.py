#!/usr/bin/env python3
"""
Advanced test scenarios for the event-driven e-commerce system
"""

import asyncio
import json
import time
import uuid
from datetime import datetime
from typing import List, Dict, Any
import aiohttp
import sys
import os

# Color codes for output
class Colors:
    RED = '\033[0;31m'
    GREEN = '\033[0;32m'
    YELLOW = '\033[1;33m'
    BLUE = '\033[0;34m'
    PURPLE = '\033[0;35m'
    CYAN = '\033[0;36m'
    NC = '\033[0m'  # No Color

class EventFlowTester:
    def __init__(self, base_url: str = "http://localhost:8001"):
        self.base_url = base_url
        self.session = None
        self.test_results = []
        
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.session.close()
    
    def log(self, level: str, message: str):
        color_map = {
            'INFO': Colors.BLUE,
            'SUCCESS': Colors.GREEN,
            'WARNING': Colors.YELLOW,
            'ERROR': Colors.RED,
            'TEST': Colors.PURPLE
        }
        color = color_map.get(level, Colors.NC)
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{color}[{timestamp}] {level}: {message}{Colors.NC}")
    
    async def create_order(self, customer_id: str, items: List[Dict], shipping_address: str = None) -> Dict:
        """Create an order and return the response"""
        if shipping_address is None:
            shipping_address = f"123 Test St, Test City, TS {customer_id[-3:]}"
        
        order_data = {
            "customer_id": customer_id,
            "customer_email": f"{customer_id}@example.com",
            "items": items,
            "shipping_address": shipping_address
        }
        
        try:
            async with self.session.post(f"{self.base_url}/orders", json=order_data) as response:
                if response.status == 200:
                    result = await response.json()
                    self.log('SUCCESS', f"Order created: {result.get('order_id')}")
                    return result
                else:
                    error_text = await response.text()
                    self.log('ERROR', f"Failed to create order: {response.status} - {error_text}")
                    return None
        except Exception as e:
            self.log('ERROR', f"Exception creating order: {e}")
            return None
    
    async def get_order(self, order_id: str) -> Dict:
        """Get order details"""
        try:
            async with self.session.get(f"{self.base_url}/orders/{order_id}") as response:
                if response.status == 200:
                    return await response.json()
                else:
                    self.log('WARNING', f"Failed to get order {order_id}: {response.status}")
                    return None
        except Exception as e:
            self.log('ERROR', f"Exception getting order: {e}")
            return None
    
    async def health_check(self) -> bool:
        """Check if the order service is healthy"""
        try:
            async with self.session.get(f"{self.base_url}/health") as response:
                if response.status == 200:
                    self.log('SUCCESS', "Order service is healthy")
                    return True
                else:
                    self.log('ERROR', f"Order service health check failed: {response.status}")
                    return False
        except Exception as e:
            self.log('ERROR', f"Cannot reach order service: {e}")
            return False
    
    async def test_scenario_single_item(self):
        """Test scenario: Single item order"""
        self.log('TEST', "Running scenario: Single item order")
        
        order = await self.create_order(
            customer_id="customer_single",
            items=[{"product_id": "laptop", "quantity": 1, "price": 999.99}]
        )
        
        if order:
            await asyncio.sleep(2)  # Wait for event processing
            updated_order = await self.get_order(order['order_id'])
            self.test_results.append({
                "scenario": "single_item",
                "order_id": order['order_id'],
                "status": "completed",
                "total_amount": order.get('total_amount')
            })
        else:
            self.test_results.append({
                "scenario": "single_item",
                "status": "failed"
            })
    
    async def test_scenario_multiple_items(self):
        """Test scenario: Multiple items order"""
        self.log('TEST', "Running scenario: Multiple items order")
        
        order = await self.create_order(
            customer_id="customer_multi",
            items=[
                {"product_id": "laptop", "quantity": 2, "price": 999.99},
                {"product_id": "phone", "quantity": 1, "price": 599.99}
            ]
        )
        
        if order:
            await asyncio.sleep(2)
            updated_order = await self.get_order(order['order_id'])
            self.test_results.append({
                "scenario": "multiple_items",
                "order_id": order['order_id'],
                "status": "completed",
                "item_count": len(order.get('items', [])),
                "total_amount": order.get('total_amount')
            })
        else:
            self.test_results.append({
                "scenario": "multiple_items",
                "status": "failed"
            })
    
    async def test_scenario_high_volume(self):
        """Test scenario: Multiple concurrent orders"""
        self.log('TEST', "Running scenario: High volume concurrent orders")
        
        tasks = []
        for i in range(5):
            customer_id = f"customer_volume_{i}"
            items = [{"product_id": f"product_{i % 3}", "quantity": 1, "price": 199.99}]
            tasks.append(self.create_order(customer_id, items))
        
        orders = await asyncio.gather(*tasks)
        successful_orders = [order for order in orders if order is not None]
        
        self.log('INFO', f"Created {len(successful_orders)} out of {len(tasks)} orders")
        
        self.test_results.append({
            "scenario": "high_volume",
            "orders_requested": len(tasks),
            "orders_created": len(successful_orders),
            "status": "completed"
        })
    
    async def test_scenario_inventory_edge_case(self):
        """Test scenario: Orders that might exceed inventory"""
        self.log('TEST', "Running scenario: Inventory edge case (large quantities)")
        
        order = await self.create_order(
            customer_id="customer_inventory",
            items=[{"product_id": "laptop", "quantity": 50, "price": 999.99}]
        )
        
        if order:
            await asyncio.sleep(3)  # More time for inventory processing
            updated_order = await self.get_order(order['order_id'])
            self.test_results.append({
                "scenario": "inventory_edge_case",
                "order_id": order['order_id'],
                "status": "completed",
                "large_quantity": True
            })
        else:
            self.test_results.append({
                "scenario": "inventory_edge_case",
                "status": "failed"
            })
    
    async def test_scenario_payment_stress(self):
        """Test scenario: Multiple rapid payments"""
        self.log('TEST', "Running scenario: Payment stress test")
        
        tasks = []
        for i in range(3):
            customer_id = f"customer_payment_{i}"
            items = [{"product_id": "phone", "quantity": 1, "price": 899.99}]
            tasks.append(self.create_order(customer_id, items))
        
        # Create orders with minimal delay
        orders = []
        for task in tasks:
            order = await task
            if order:
                orders.append(order)
            await asyncio.sleep(0.5)  # Small delay between orders
        
        self.test_results.append({
            "scenario": "payment_stress",
            "orders_created": len(orders),
            "status": "completed"
        })
    
    async def monitor_order_progression(self, order_id: str, duration: int = 15):
        """Monitor an order's progression through the system"""
        self.log('TEST', f"Monitoring order {order_id} for {duration} seconds")
        
        start_time = time.time()
        previous_status = None
        
        while time.time() - start_time < duration:
            order = await self.get_order(order_id)
            if order:
                current_status = order.get('status')
                if current_status != previous_status:
                    self.log('INFO', f"Order {order_id} status: {current_status}")
                    previous_status = current_status
            
            await asyncio.sleep(2)
    
    def generate_report(self):
        """Generate a comprehensive test report"""
        report = {
            "test_run": {
                "timestamp": datetime.now().isoformat(),
                "total_scenarios": len(self.test_results),
                "successful_scenarios": len([r for r in self.test_results if r.get('status') == 'completed']),
                "failed_scenarios": len([r for r in self.test_results if r.get('status') == 'failed'])
            },
            "scenarios": self.test_results,
            "recommendations": [
                "Monitor Kafka topics for event flow",
                "Check service logs for any errors",
                "Verify inventory levels after high-volume tests",
                "Test payment failure scenarios",
                "Monitor system performance under load"
            ]
        }
        
        report_file = f"test_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(report_file, 'w') as f:
            json.dump(report, f, indent=2)
        
        self.log('SUCCESS', f"Test report generated: {report_file}")
        return report
    
    async def run_all_tests(self):
        """Run all test scenarios"""
        self.log('INFO', "Starting comprehensive event flow testing")
        
        # Health check first
        if not await self.health_check():
            self.log('ERROR', "Health check failed. Ensure services are running.")
            return
        
        # Run test scenarios
        await self.test_scenario_single_item()
        await asyncio.sleep(1)
        
        await self.test_scenario_multiple_items()
        await asyncio.sleep(1)
        
        await self.test_scenario_high_volume()
        await asyncio.sleep(2)
        
        await self.test_scenario_inventory_edge_case()
        await asyncio.sleep(1)
        
        await self.test_scenario_payment_stress()
        await asyncio.sleep(2)
        
        # Monitor one order progression
        if self.test_results and 'order_id' in self.test_results[0]:
            await self.monitor_order_progression(self.test_results[0]['order_id'])
        
        # Generate report
        report = self.generate_report()
        
        # Summary
        self.log('SUCCESS', "All test scenarios completed!")
        self.log('INFO', f"Total scenarios: {report['test_run']['total_scenarios']}")
        self.log('INFO', f"Successful: {report['test_run']['successful_scenarios']}")
        self.log('INFO', f"Failed: {report['test_run']['failed_scenarios']}")

async def main():
    """Main test execution"""
    print(f"{Colors.CYAN}")
    print("=" * 60)
    print("  EVENT-DRIVEN E-COMMERCE ARCHITECTURE TEST SUITE")
    print("=" * 60)
    print(f"{Colors.NC}")
    
    async with EventFlowTester() as tester:
        await tester.run_all_tests()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print(f"\n{Colors.YELLOW}Test execution interrupted by user{Colors.NC}")
    except Exception as e:
        print(f"{Colors.RED}Test execution failed: {e}{Colors.NC}")
        sys.exit(1)