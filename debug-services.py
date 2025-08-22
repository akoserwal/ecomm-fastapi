#!/usr/bin/env python3
"""
Debug script to check service status and Kafka topic activity
"""

import asyncio
import aiohttp
import subprocess
import json
import time
from datetime import datetime

class ServiceDebugger:
    def __init__(self):
        self.order_service_url = "http://localhost:8001"
        
    def log(self, message: str, color: str = "\033[0;34m"):
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"{color}[{timestamp}] {message}\033[0m")
    
    def check_kafka_topics(self):
        """Check what Kafka topics exist"""
        self.log("🔍 Checking Kafka topics...", "\033[1;34m")
        
        try:
            # Check if docker containers are running
            result = subprocess.run(
                ["docker", "ps", "--filter", "name=kafka", "--format", "table {{.Names}}\t{{.Status}}"],
                capture_output=True, text=True, timeout=10
            )
            
            if result.returncode == 0:
                print(result.stdout)
                if "kafka" not in result.stdout:
                    self.log("❌ Kafka container not running!", "\033[0;31m")
                    return False
            else:
                self.log("❌ Docker not available or Kafka not found", "\033[0;31m")
                return False
                
            # List Kafka topics
            self.log("📋 Listing Kafka topics...", "\033[0;36m")
            result = subprocess.run([
                "docker", "exec", "kafka", "kafka-topics",
                "--bootstrap-server", "localhost:9092", "--list"
            ], capture_output=True, text=True, timeout=10)
            
            if result.returncode == 0:
                topics = result.stdout.strip().split('\n')
                topics = [t for t in topics if t.strip()]  # Remove empty lines
                
                if topics:
                    print("  Available topics:")
                    for topic in topics:
                        print(f"    • {topic}")
                else:
                    print("  ⚠️  No topics found")
                return True
            else:
                self.log(f"❌ Failed to list topics: {result.stderr}", "\033[0;31m")
                return False
                
        except subprocess.TimeoutExpired:
            self.log("❌ Timeout checking Kafka", "\033[0;31m")
            return False
        except Exception as e:
            self.log(f"❌ Error checking Kafka: {e}", "\033[0;31m")
            return False
    
    def check_topic_messages(self, topic: str, max_messages: int = 5):
        """Check messages in a specific topic"""
        self.log(f"📨 Checking messages in topic '{topic}'...", "\033[0;35m")
        
        try:
            result = subprocess.run([
                "docker", "exec", "kafka", "kafka-console-consumer",
                "--bootstrap-server", "localhost:9092",
                "--topic", topic,
                "--from-beginning",
                "--max-messages", str(max_messages),
                "--timeout-ms", "5000"
            ], capture_output=True, text=True, timeout=10)
            
            if result.stdout.strip():
                print(f"  Recent messages in '{topic}':")
                messages = result.stdout.strip().split('\n')
                for i, msg in enumerate(messages[:max_messages], 1):
                    try:
                        # Try to parse as JSON for better formatting
                        parsed = json.loads(msg)
                        print(f"    {i}. {parsed.get('event_type', 'Unknown')} - {parsed.get('timestamp', 'No timestamp')}")
                    except:
                        print(f"    {i}. {msg[:100]}...")
            else:
                print(f"  ⚠️  No messages found in topic '{topic}'")
                
        except subprocess.TimeoutExpired:
            print(f"  ⏰ Timeout reading from topic '{topic}'")
        except Exception as e:
            print(f"  ❌ Error reading topic '{topic}': {e}")
    
    async def check_order_service(self):
        """Check if order service is responding"""
        self.log("🏥 Checking Order Service health...", "\033[1;32m")
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{self.order_service_url}/health", timeout=5) as response:
                    if response.status == 200:
                        data = await response.json()
                        print(f"  ✅ Order Service: {data}")
                        return True
                    else:
                        print(f"  ❌ Order Service responded with status {response.status}")
                        return False
        except asyncio.TimeoutError:
            print(f"  ❌ Order Service timeout")
            return False
        except Exception as e:
            print(f"  ❌ Order Service error: {e}")
            return False
    
    async def check_monitoring_endpoints(self):
        """Check monitoring endpoints"""
        self.log("📊 Checking monitoring endpoints...", "\033[1;33m")
        
        endpoints = [
            ("/monitor/health", "System Health"),
            ("/monitor/events?limit=10", "Recent Events")
        ]
        
        try:
            async with aiohttp.ClientSession() as session:
                for endpoint, name in endpoints:
                    try:
                        async with session.get(f"{self.order_service_url}{endpoint}", timeout=5) as response:
                            if response.status == 200:
                                data = await response.json()
                                print(f"  ✅ {name}: Available")
                                
                                if "events" in data:
                                    event_count = len(data.get("events", []))
                                    print(f"    • Recent events: {event_count}")
                                    
                                    if event_count > 0:
                                        print("    • Latest events:")
                                        for event in data["events"][:3]:
                                            service = event.get("service_name", "unknown")
                                            event_type = event.get("event_type", "unknown")
                                            status = event.get("status", "unknown")
                                            print(f"      - {service}: {event_type} ({status})")
                                
                                if "services" in data:
                                    services = data.get("services", {})
                                    print(f"    • Active services: {len(services)}")
                                    for service_name, status in services.items():
                                        health = status.get("status", "unknown")
                                        last_seen = status.get("last_seen", 0)
                                        print(f"      - {service_name}: {health} (last seen {last_seen:.0f}s ago)")
                            else:
                                print(f"  ❌ {name}: Status {response.status}")
                    except Exception as e:
                        print(f"  ❌ {name}: {e}")
        except Exception as e:
            print(f"  ❌ Error checking monitoring: {e}")
    
    async def create_test_order_and_monitor(self):
        """Create a test order and monitor its flow"""
        self.log("🚀 Creating test order and monitoring flow...", "\033[1;36m")
        
        order_data = {
            "customer_id": "debug_test_customer",
            "customer_email": "debug@example.com",
            "items": [
                {"product_id": "laptop", "quantity": 1, "price": 999.99}
            ],
            "shipping_address": "123 Debug St, Test City, TS 12345"
        }
        
        try:
            async with aiohttp.ClientSession() as session:
                # Create order
                async with session.post(f"{self.order_service_url}/orders", json=order_data) as response:
                    if response.status == 200:
                        order = await response.json()
                        order_id = order['order_id']
                        print(f"  ✅ Order created: {order_id}")
                        
                        # Wait a moment for processing
                        await asyncio.sleep(3)
                        
                        # Check order flow
                        async with session.get(f"{self.order_service_url}/monitor/flow/{order_id}") as flow_response:
                            if flow_response.status == 200:
                                flow_data = await flow_response.json()
                                events = flow_data.get("events", [])
                                print(f"  📊 Events tracked: {len(events)}")
                                
                                if events:
                                    print("  📝 Event flow:")
                                    for event in events:
                                        service = event.get("service_name", "unknown")
                                        event_type = event.get("event_type", "unknown")
                                        status = event.get("status", "unknown")
                                        timestamp = event.get("timestamp", "")[:19]
                                        print(f"    • {timestamp} | {service} | {event_type} | {status}")
                                else:
                                    print("  ⚠️  No events found for this order")
                            else:
                                print(f"  ❌ Failed to get order flow: {flow_response.status}")
                        
                        return order_id
                    else:
                        error = await response.text()
                        print(f"  ❌ Failed to create order: {response.status} - {error}")
                        return None
        except Exception as e:
            print(f"  ❌ Error creating test order: {e}")
            return None
    
    def check_service_processes(self):
        """Check if service processes are running"""
        self.log("🔍 Checking for service processes...", "\033[1;35m")
        
        service_patterns = [
            ("Order Service", "services/order/main.py"),
            ("Inventory Service", "services/inventory/main.py"),
            ("Payment Service", "services/payment/main.py"),
            ("Shipping Service", "services/shipping/main.py"),
            ("Notification Service", "services/notification/main.py")
        ]
        
        try:
            result = subprocess.run(["ps", "aux"], capture_output=True, text=True)
            processes = result.stdout
            
            for service_name, pattern in service_patterns:
                if pattern in processes:
                    print(f"  ✅ {service_name}: Running")
                else:
                    print(f"  ❌ {service_name}: Not found")
                    
        except Exception as e:
            print(f"  ❌ Error checking processes: {e}")
    
    async def run_debug(self):
        """Run complete debug suite"""
        print("\033[1;36m" + "="*60)
        print("  MICROSERVICES DEBUG SUITE")
        print("="*60 + "\033[0m")
        
        # Check Kafka
        kafka_ok = self.check_kafka_topics()
        print()
        
        # Check service processes
        self.check_service_processes()
        print()
        
        # Check order service
        order_service_ok = await self.check_order_service()
        print()
        
        # Check monitoring
        await self.check_monitoring_endpoints()
        print()
        
        if kafka_ok and order_service_ok:
            # Check topic messages
            topics_to_check = ["orders", "inventory", "payments", "shipping", "notifications"]
            for topic in topics_to_check:
                self.check_topic_messages(topic)
                print()
            
            # Create test order and monitor
            order_id = await self.create_test_order_and_monitor()
            print()
            
            # Check topics again after creating order
            if order_id:
                self.log("🔄 Checking topics after order creation...", "\033[1;34m")
                await asyncio.sleep(2)
                for topic in ["orders", "inventory", "payments"]:
                    self.check_topic_messages(topic, 2)
                    print()
        
        # Final recommendations
        self.log("💡 Debugging Complete - Recommendations:", "\033[1;32m")
        print("  1. Ensure all services are started: ./run-all-services.sh")
        print("  2. Check service logs in logs/ directory")
        print("  3. Verify Kafka is running: docker ps")
        print("  4. Check Kafka UI: http://localhost:8080")
        print("  5. Monitor events: curl http://localhost:8001/monitor/events")

async def main():
    debugger = ServiceDebugger()
    await debugger.run_debug()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print(f"\n\033[1;33mDebug interrupted by user\033[0m")
    except Exception as e:
        print(f"\033[1;31mDebug failed: {e}\033[0m")