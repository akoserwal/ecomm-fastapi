import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

import logging
import uuid
import random
from typing import Dict
from shared.kafka_utils import KafkaEventConsumer, KafkaEventProducer
from shared.events import PaymentProcessed, PaymentStatus
from shared.monitoring import monitor

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PaymentService:
    def __init__(self):
        self.producer = KafkaEventProducer()
        self.consumer = KafkaEventConsumer(
            topics=["orders"],
            group_id="payment-service"
        )
        self.consumer.register_handler("OrderCreated", self.handle_order_created)
    
    def process_payment(self, order_id: str, amount: float) -> PaymentStatus:
        success_rate = 0.9
        if random.random() < success_rate:
            logger.info(f"Payment successful for order {order_id}, amount: ${amount}")
            return PaymentStatus.PROCESSED
        else:
            logger.warning(f"Payment failed for order {order_id}")
            return PaymentStatus.FAILED
    
    def handle_order_created(self, event_data: Dict):
        logger.info(f"Processing payment for order: {event_data['order_id']}")
        
        # Log event reception
        monitor.log_event(
            event_type="OrderCreated",
            service_name="payment-service",
            correlation_id=event_data['order_id'],
            status="received"
        )
        
        order_id = event_data["order_id"]
        amount = event_data["total_amount"]
        payment_id = str(uuid.uuid4())
        
        payment_status = self.process_payment(order_id, amount)
        
        payment_event = PaymentProcessed(
            correlation_id=event_data["correlation_id"],
            order_id=order_id,
            payment_id=payment_id,
            amount=amount,
            status=payment_status
        )
        
        self.producer.publish_event(
            topic="payments",
            event_data=payment_event.model_dump(),
            key=order_id
        )
        
        logger.info(f"Payment event published for order {order_id} with status: {payment_status}")
        
        # Log payment processing completion
        monitor.log_event(
            event_type="PaymentProcessed",
            service_name="payment-service",
            correlation_id=order_id,
            status="completed" if payment_status == PaymentStatus.PROCESSED else "failed",
            details={"amount": amount, "payment_status": payment_status.value}
        )
    
    def start(self):
        logger.info("Starting Payment Service...")
        monitor.update_service_status("payment-service", "healthy")
        self.consumer.start_consuming()

if __name__ == "__main__":
    service = PaymentService()
    try:
        service.start()
    except KeyboardInterrupt:
        logger.info("Payment service stopped")