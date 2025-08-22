import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

import logging
from typing import Dict
from shared.kafka_utils import KafkaEventConsumer, KafkaEventProducer
from shared.events import InventoryUpdated
from shared.monitoring import monitor

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class InventoryService:
    def __init__(self):
        self.inventory = {
            "product_1": 100,
            "product_2": 50,
            "product_3": 75,
            "laptop": 25,
            "phone": 40
        }
        self.producer = KafkaEventProducer()
        self.consumer = KafkaEventConsumer(
            topics=["orders"],
            group_id="inventory-service"
        )
        self.consumer.register_handler("OrderCreated", self.handle_order_created)
    
    def handle_order_created(self, event_data: Dict):
        logger.info(f"Processing inventory for order: {event_data['order_id']}")
        
        order_id = event_data["order_id"]
        items = event_data["items"]
        
        # Log event reception
        monitor.log_event(
            event_type="OrderCreated",
            service_name="inventory-service",
            correlation_id=order_id,
            status="received"
        )
        
        for item in items:
            product_id = item["product_id"]
            quantity = item["quantity"]
            
            if product_id in self.inventory:
                if self.inventory[product_id] >= quantity:
                    self.inventory[product_id] -= quantity
                    
                    inventory_event = InventoryUpdated(
                        correlation_id=event_data["correlation_id"],
                        order_id=order_id,
                        product_id=product_id,
                        quantity_reduced=quantity,
                        remaining_stock=self.inventory[product_id]
                    )
                    
                    self.producer.publish_event(
                        topic="inventory",
                        event_data=inventory_event.model_dump(),
                        key=order_id
                    )
                    
                    logger.info(f"Inventory updated for product {product_id}: {self.inventory[product_id]} remaining")
                    
                    # Log successful inventory update
                    monitor.log_event(
                        event_type="InventoryUpdated",
                        service_name="inventory-service",
                        correlation_id=order_id,
                        status="completed",
                        details={"product_id": product_id, "quantity_reduced": quantity, "remaining": self.inventory[product_id]}
                    )
                else:
                    logger.warning(f"Insufficient stock for product {product_id}. Available: {self.inventory[product_id]}, Requested: {quantity}")
                    
                    # Log insufficient stock
                    monitor.log_event(
                        event_type="InventoryCheck",
                        service_name="inventory-service",
                        correlation_id=order_id,
                        status="failed",
                        details={"product_id": product_id, "requested": quantity, "available": self.inventory[product_id]}
                    )
            else:
                logger.error(f"Product {product_id} not found in inventory")
                
                # Log product not found
                monitor.log_event(
                    event_type="InventoryCheck",
                    service_name="inventory-service",
                    correlation_id=order_id,
                    status="failed",
                    details={"product_id": product_id, "error": "product_not_found"}
                )
    
    def start(self):
        logger.info("Starting Inventory Service...")
        monitor.update_service_status("inventory-service", "healthy")
        self.consumer.start_consuming()

if __name__ == "__main__":
    service = InventoryService()
    try:
        service.start()
    except KeyboardInterrupt:
        logger.info("Inventory service stopped")