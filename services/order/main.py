import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

import uuid
from datetime import datetime
from typing import List
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from shared.kafka_utils import KafkaEventProducer
from shared.events import OrderCreated, OrderItem, OrderStatus
from shared.monitoring import monitor

app = FastAPI(title="Order Service", version="1.0.0")

class CreateOrderRequest(BaseModel):
    customer_id: str
    customer_email: str
    items: List[OrderItem]
    shipping_address: str

class Order(BaseModel):
    order_id: str
    customer_id: str
    customer_email: str
    items: List[OrderItem]
    total_amount: float
    shipping_address: str
    status: OrderStatus
    created_at: datetime

class OrderService:
    def __init__(self):
        self.producer = KafkaEventProducer()
        self.orders = {}
    
    def create_order(self, order_request: CreateOrderRequest) -> Order:
        order_id = str(uuid.uuid4())
        total_amount = sum(item.price * item.quantity for item in order_request.items)
        
        order = Order(
            order_id=order_id,
            customer_id=order_request.customer_id,
            customer_email=order_request.customer_email,
            items=order_request.items,
            total_amount=total_amount,
            shipping_address=order_request.shipping_address,
            status=OrderStatus.PENDING,
            created_at=datetime.now()
        )
        
        self.orders[order_id] = order
        
        order_created_event = OrderCreated(
            correlation_id=order_id,
            order_id=order_id,
            customer_id=order_request.customer_id,
            customer_email=order_request.customer_email,
            items=order_request.items,
            total_amount=total_amount,
            shipping_address=order_request.shipping_address
        )
        
        # Log event in monitoring system
        monitor.log_event(
            event_type="OrderCreated",
            service_name="order-service",
            correlation_id=order_id,
            status="processing",
            details={"total_amount": total_amount, "item_count": len(order_request.items)}
        )
        
        self.producer.publish_event(
            topic="orders",
            event_data=order_created_event.model_dump(),
            key=order_id
        )
        
        # Update monitoring status
        monitor.log_event(
            event_type="OrderCreated",
            service_name="order-service", 
            correlation_id=order_id,
            status="completed"
        )
        
        return order
    
    def get_order(self, order_id: str) -> Order:
        if order_id not in self.orders:
            raise HTTPException(status_code=404, detail="Order not found")
        return self.orders[order_id]

order_service = OrderService()

@app.post("/orders", response_model=Order)
async def place_order(order_request: CreateOrderRequest):
    return order_service.create_order(order_request)

@app.get("/orders/{order_id}", response_model=Order)
async def get_order(order_id: str):
    return order_service.get_order(order_id)

@app.get("/health")
async def health_check():
    monitor.update_service_status("order-service", "healthy")
    return {"status": "healthy", "service": "order-service"}

@app.get("/monitor/flow/{order_id}")
async def get_order_flow(order_id: str):
    """Get the complete event flow for a specific order"""
    flow = monitor.get_event_flow(order_id)
    return {
        "order_id": order_id,
        "event_count": len(flow),
        "events": [event.model_dump() for event in flow]
    }

@app.get("/monitor/health")
async def get_system_health():
    """Get overall system health and monitoring data"""
    return monitor.get_flow_summary()

@app.get("/monitor/events")
async def get_recent_events(limit: int = 50):
    """Get recent events across all services"""
    events = monitor.get_recent_events(limit)
    return {
        "event_count": len(events),
        "events": [event.model_dump() for event in events]
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)