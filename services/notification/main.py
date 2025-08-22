import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

import logging
from typing import Dict
from shared.kafka_utils import KafkaEventConsumer, KafkaEventProducer
from shared.events import EmailSent
from shared.monitoring import monitor

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class NotificationService:
    def __init__(self):
        self.producer = KafkaEventProducer()
        self.consumer = KafkaEventConsumer(
            topics=["orders", "payments", "shipping"],
            group_id="notification-service"
        )
        
        self.consumer.register_handler("OrderCreated", self.handle_order_created)
        self.consumer.register_handler("PaymentProcessed", self.handle_payment_processed)
        self.consumer.register_handler("OrderShipped", self.handle_order_shipped)
    
    def send_email(self, customer_email: str, subject: str, body: str, email_type: str) -> bool:
        logger.info(f"Sending {email_type} email to {customer_email}")
        logger.info(f"Subject: {subject}")
        logger.info(f"Body: {body}")
        
        return True
    
    def handle_order_created(self, event_data: Dict):
        # Log event reception
        monitor.log_event(
            event_type="OrderCreated",
            service_name="notification-service",
            correlation_id=event_data['order_id'],
            status="received"
        )
        
        customer_email = event_data["customer_email"]
        order_id = event_data["order_id"]
        total_amount = event_data["total_amount"]
        
        subject = "Order Confirmation"
        body = f"""
        Thank you for your order!
        
        Order ID: {order_id}
        Total Amount: ${total_amount:.2f}
        
        We'll send you updates as your order is processed.
        """
        
        success = self.send_email(customer_email, subject, body, "order_confirmation")
        
        email_event = EmailSent(
            correlation_id=event_data["correlation_id"],
            order_id=order_id,
            customer_email=customer_email,
            email_type="order_confirmation",
            status="sent" if success else "failed"
        )
        
        self.producer.publish_event(
            topic="notifications",
            event_data=email_event.model_dump(),
            key=order_id
        )
        
        # Log email sent
        monitor.log_event(
            event_type="EmailSent",
            service_name="notification-service",
            correlation_id=order_id,
            status="completed",
            details={"email_type": "order_confirmation", "customer_email": customer_email}
        )
    
    def handle_payment_processed(self, event_data: Dict):
        order_id = event_data["order_id"]
        status = event_data["status"]
        amount = event_data["amount"]
        
        logger.info(f"Payment {status} for order {order_id}")
        
    def handle_order_shipped(self, event_data: Dict):
        order_id = event_data["order_id"]
        tracking_number = event_data["tracking_number"]
        carrier = event_data["shipping_carrier"]
        estimated_delivery = event_data["estimated_delivery"]
        
        logger.info(f"Order {order_id} shipped with {carrier}, tracking: {tracking_number}")
        logger.info(f"Estimated delivery: {estimated_delivery}")
        
        subject = "Your Order Has Shipped!"
        body = f"""
        Great news! Your order has been shipped.
        
        Order ID: {order_id}
        Tracking Number: {tracking_number}
        Carrier: {carrier}
        Estimated Delivery: {estimated_delivery}
        
        You can track your package using the tracking number above.
        """
        
        logger.info(f"Shipping notification prepared for order {order_id}")
    
    def start(self):
        logger.info("Starting Notification Service...")
        monitor.update_service_status("notification-service", "healthy")
        self.consumer.start_consuming()

if __name__ == "__main__":
    service = NotificationService()
    try:
        service.start()
    except KeyboardInterrupt:
        logger.info("Notification service stopped")