from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel, Field
from enum import Enum

class OrderStatus(str, Enum):
    PENDING = "pending"
    CONFIRMED = "confirmed"
    PAID = "paid"
    SHIPPED = "shipped"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"

class PaymentStatus(str, Enum):
    PENDING = "pending"
    PROCESSED = "processed"
    FAILED = "failed"

class OrderItem(BaseModel):
    product_id: str
    quantity: int
    price: float

class BaseEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(datetime.now().timestamp()))
    event_type: str
    timestamp: datetime = Field(default_factory=datetime.now)
    correlation_id: str

class OrderCreated(BaseEvent):
    event_type: str = "OrderCreated"
    order_id: str
    customer_id: str
    customer_email: str
    items: List[OrderItem]
    total_amount: float
    shipping_address: str

class PaymentProcessed(BaseEvent):
    event_type: str = "PaymentProcessed"
    order_id: str
    payment_id: str
    amount: float
    status: PaymentStatus

class InventoryUpdated(BaseEvent):
    event_type: str = "InventoryUpdated"
    order_id: str
    product_id: str
    quantity_reduced: int
    remaining_stock: int

class OrderShipped(BaseEvent):
    event_type: str = "OrderShipped"
    order_id: str
    tracking_number: str
    shipping_carrier: str
    estimated_delivery: datetime

class EmailSent(BaseEvent):
    event_type: str = "EmailSent"
    order_id: str
    customer_email: str
    email_type: str
    status: str