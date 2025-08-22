import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

import logging
import uuid
import random
from datetime import datetime, timedelta
from typing import Dict
from shared.kafka_utils import KafkaEventConsumer, KafkaEventProducer
from shared.events import OrderShipped, PaymentStatus
from shared.monitoring import monitor

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ShippingService:
    def __init__(self):
        self.producer = KafkaEventProducer()
        self.consumer = KafkaEventConsumer(
            topics=["payments"],
            group_id="shipping-service"
        )
        self.consumer.register_handler("PaymentProcessed", self.handle_payment_processed)
        self.carriers = ["FedEx", "UPS", "DHL", "USPS"]
    
    def generate_tracking_number(self) -> str:
        return f"TRK{random.randint(100000, 999999)}"
    
    def calculate_delivery_date(self) -> datetime:
        days_to_delivery = random.randint(3, 7)
        return datetime.now() + timedelta(days=days_to_delivery)
    
    def handle_payment_processed(self, event_data: Dict):
        # Log event reception
        monitor.log_event(
            event_type="PaymentProcessed",
            service_name="shipping-service",
            correlation_id=event_data['order_id'],
            status="received"
        )
        
        if event_data["status"] == PaymentStatus.PROCESSED:
            logger.info(f"Preparing shipment for order: {event_data['order_id']}")
            
            order_id = event_data["order_id"]
            tracking_number = self.generate_tracking_number()
            carrier = random.choice(self.carriers)
            estimated_delivery = self.calculate_delivery_date()
            
            shipping_event = OrderShipped(
                correlation_id=event_data["correlation_id"],
                order_id=order_id,
                tracking_number=tracking_number,
                shipping_carrier=carrier,
                estimated_delivery=estimated_delivery
            )
            
            self.producer.publish_event(
                topic="shipping",
                event_data=shipping_event.model_dump(),
                key=order_id
            )
            
            logger.info(f"Order {order_id} shipped with {carrier}, tracking: {tracking_number}")
            
            # Log successful shipping
            monitor.log_event(
                event_type="OrderShipped",
                service_name="shipping-service",
                correlation_id=order_id,
                status="completed",
                details={"tracking_number": tracking_number, "carrier": carrier}
            )
        else:
            logger.info(f"Payment failed for order {event_data['order_id']}, shipping cancelled")
    
    def start(self):
        logger.info("Starting Shipping Service...")
        monitor.update_service_status("shipping-service", "healthy")
        self.consumer.start_consuming()

if __name__ == "__main__":
    service = ShippingService()
    try:
        service.start()
    except KeyboardInterrupt:
        logger.info("Shipping service stopped")