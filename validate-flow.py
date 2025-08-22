#!/usr/bin/env python3
"""
Flow validation script that creates an order and tracks it through the entire system
"""

import asyncio
import aiohttp
import json
import time
from datetime import datetime
from typing import Dict, List

class FlowValidator:
    def __init__(self, base_url: str = "http://localhost:8001"):
        self.base_url = base_url
        self.session = None
        
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.session.close()
    
    def log(self, message: str, color: str = "\033[0;34m"):
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{color}[{timestamp}] {message}\033[0m")
    
    async def create_test_order(self) -> Dict:
        """Create a test order and return the response"""
        order_data = {
            "customer_id": "flow_test_customer",
            "customer_email": "flowtest@example.com",
            "items": [
                {"product_id": "laptop", "quantity": 1, "price": 1299.99}
            ],
            "shipping_address": "123 Flow Test St, Test City, TS 12345"
        }
        
        self.log("Creating test order...", "\033[0;32m")
        
        try:
            async with self.session.post(f"{self.base_url}/orders", json=order_data) as response:
                if response.status == 200:
                    result = await response.json()
                    order_id = result.get('order_id')
                    self.log(f"✅ Order created successfully: {order_id}", "\033[0;32m")
                    return result
                else:
                    error_text = await response.text()
                    self.log(f"❌ Failed to create order: {response.status} - {error_text}", "\033[0;31m")
                    return None
        except Exception as e:
            self.log(f"❌ Exception creating order: {e}", "\033[0;31m")
            return None
    
    async def get_order_flow(self, order_id: str) -> List[Dict]:
        """Get the complete event flow for an order"""
        try:
            async with self.session.get(f"{self.base_url}/monitor/flow/{order_id}") as response:
                if response.status == 200:
                    result = await response.json()
                    return result.get('events', [])
                else:
                    self.log(f"⚠️  Failed to get order flow: {response.status}", "\033[1;33m")
                    return []
        except Exception as e:
            self.log(f"❌ Exception getting order flow: {e}", "\033[0;31m")
            return []
    
    async def get_system_health(self) -> Dict:
        """Get overall system health"""
        try:
            async with self.session.get(f"{self.base_url}/monitor/health") as response:
                if response.status == 200:
                    return await response.json()
                else:
                    self.log(f"⚠️  Failed to get system health: {response.status}", "\033[1;33m")
                    return {}
        except Exception as e:
            self.log(f"❌ Exception getting system health: {e}", "\033[0;31m")
            return {}
    
    async def get_recent_events(self, limit: int = 20) -> List[Dict]:
        """Get recent events across all services"""
        try:
            async with self.session.get(f"{self.base_url}/monitor/events?limit={limit}") as response:
                if response.status == 200:
                    result = await response.json()
                    return result.get('events', [])
                else:
                    self.log(f"⚠️  Failed to get recent events: {response.status}", "\033[1;33m")
                    return []
        except Exception as e:
            self.log(f"❌ Exception getting recent events: {e}", "\033[0;31m")
            return []
    
    def analyze_flow(self, events: List[Dict]) -> Dict:
        """Analyze the event flow and provide insights"""
        analysis = {
            "total_events": len(events),
            "services_involved": set(),
            "event_types": set(),
            "flow_stages": {
                "order_created": False,
                "inventory_processed": False,
                "payment_processed": False,
                "shipping_created": False,
                "notifications_sent": False
            },
            "timeline": [],
            "issues": []
        }
        
        for event in events:
            service_name = event.get('service_name', 'unknown')
            event_type = event.get('event_type', 'unknown')
            status = event.get('status', 'unknown')
            timestamp = event.get('timestamp', 'unknown')
            
            analysis["services_involved"].add(service_name)
            analysis["event_types"].add(event_type)
            analysis["timeline"].append({
                "time": timestamp,
                "service": service_name,
                "event": event_type,
                "status": status
            })
            
            # Check flow stages
            if event_type == "OrderCreated" and status == "completed":
                analysis["flow_stages"]["order_created"] = True
            elif event_type == "InventoryUpdated" and status == "completed":
                analysis["flow_stages"]["inventory_processed"] = True
            elif event_type == "PaymentProcessed" and status == "completed":
                analysis["flow_stages"]["payment_processed"] = True
            elif event_type == "OrderShipped" and status == "completed":
                analysis["flow_stages"]["shipping_created"] = True
            elif event_type == "EmailSent" and status == "completed":
                analysis["flow_stages"]["notifications_sent"] = True
            
            # Check for issues
            if status == "failed":
                analysis["issues"].append(f"{service_name}: {event_type} failed")
        
        # Convert sets to lists for JSON serialization
        analysis["services_involved"] = list(analysis["services_involved"])
        analysis["event_types"] = list(analysis["event_types"])
        
        return analysis
    
    async def validate_complete_flow(self):
        """Create an order and validate the complete event flow"""
        self.log("🚀 Starting complete flow validation", "\033[1;36m")
        
        # Create test order
        order = await self.create_test_order()
        if not order:
            return False
        
        order_id = order['order_id']
        
        # Wait for events to propagate
        self.log("⏳ Waiting for events to propagate through the system...", "\033[1;33m")
        await asyncio.sleep(8)
        
        # Get order flow
        self.log("📊 Retrieving event flow...", "\033[0;34m")
        events = await self.get_order_flow(order_id)
        
        if not events:
            self.log("❌ No events found for the order", "\033[0;31m")
            return False
        
        # Analyze flow
        analysis = self.analyze_flow(events)
        
        # Display results
        self.log("📈 Flow Analysis Results:", "\033[1;35m")
        print(f"  • Total Events: {analysis['total_events']}")
        print(f"  • Services Involved: {', '.join(analysis['services_involved'])}")
        print(f"  • Event Types: {', '.join(analysis['event_types'])}")
        
        # Check flow completion
        self.log("✅ Flow Stage Completion:", "\033[1;32m")
        for stage, completed in analysis['flow_stages'].items():
            status = "✅" if completed else "❌"
            print(f"  {status} {stage.replace('_', ' ').title()}")
        
        # Show issues
        if analysis['issues']:
            self.log("⚠️  Issues Found:", "\033[1;31m")
            for issue in analysis['issues']:
                print(f"  • {issue}")
        else:
            self.log("✅ No issues detected", "\033[1;32m")
        
        # Show timeline
        self.log("📅 Event Timeline:", "\033[0;36m")
        for event in sorted(analysis['timeline'], key=lambda x: x['time']):
            time_str = event['time'][:19] if len(event['time']) > 19 else event['time']
            print(f"  {time_str} | {event['service']} | {event['event']} | {event['status']}")
        
        # Calculate success rate
        completed_stages = sum(1 for completed in analysis['flow_stages'].values() if completed)
        total_stages = len(analysis['flow_stages'])
        success_rate = (completed_stages / total_stages) * 100
        
        self.log(f"📊 Overall Success Rate: {success_rate:.1f}% ({completed_stages}/{total_stages} stages)", 
                "\033[1;32m" if success_rate >= 80 else "\033[1;33m")
        
        return success_rate >= 80
    
    async def system_health_check(self):
        """Check overall system health"""
        self.log("🏥 Checking system health...", "\033[1;34m")
        
        health = await self.get_system_health()
        if not health:
            self.log("❌ Unable to retrieve system health", "\033[0;31m")
            return False
        
        print(f"  • Total Events: {health.get('total_events', 0)}")
        print(f"  • Failed Events: {health.get('failed_events', 0)}")
        print(f"  • Success Rate: {health.get('success_rate', 0):.1f}%")
        
        services = health.get('services', {})
        self.log("🔧 Service Status:", "\033[1;34m")
        for service_name, status in services.items():
            health_status = status.get('status', 'unknown')
            last_seen = status.get('last_seen', 0)
            
            if health_status == 'healthy' and last_seen < 30:
                print(f"  ✅ {service_name}: {health_status} (last seen {last_seen:.0f}s ago)")
            else:
                print(f"  ⚠️  {service_name}: {health_status} (last seen {last_seen:.0f}s ago)")
        
        return True
    
    async def run_validation(self):
        """Run complete validation suite"""
        print("\033[1;36m" + "="*60)
        print("  EVENT-DRIVEN ARCHITECTURE FLOW VALIDATION")
        print("="*60 + "\033[0m")
        
        # System health check
        await self.system_health_check()
        print()
        
        # Flow validation
        success = await self.validate_complete_flow()
        print()
        
        # Final result
        if success:
            self.log("🎉 Flow validation PASSED! System is working correctly.", "\033[1;32m")
        else:
            self.log("❌ Flow validation FAILED! Check system components.", "\033[1;31m")
        
        return success

async def main():
    """Main validation execution"""
    async with FlowValidator() as validator:
        success = await validator.run_validation()
        return 0 if success else 1

if __name__ == "__main__":
    import sys
    try:
        exit_code = asyncio.run(main())
        sys.exit(exit_code)
    except KeyboardInterrupt:
        print(f"\n\033[1;33mValidation interrupted by user\033[0m")
        sys.exit(1)
    except Exception as e:
        print(f"\033[1;31mValidation failed: {e}\033[0m")
        sys.exit(1)