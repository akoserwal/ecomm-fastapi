# Event-Driven E-commerce Architecture Flow

## Overview

This document explains the complete event flow in our e-commerce microservices architecture, from order placement to final delivery notification.

## Architecture Diagram

```mermaid
graph TD
    A[Customer] --> B[Order Service API]
    B --> C[Kafka Topic: orders]
    C --> D[Inventory Service]
    C --> E[Payment Service]
    C --> F[Notification Service]
    
    D --> G[Kafka Topic: inventory]
    E --> H[Kafka Topic: payments]
    H --> I[Shipping Service]
    I --> J[Kafka Topic: shipping]
    
    F --> K[Email Service]
    J --> F
    G --> L[Stock Database]
    
    M[Kafka UI] --> N[Topic Monitoring]
    O[Service Logs] --> P[Event Tracking]
```

## Event Flow Sequence

### 1. Order Placement
```
Customer → Order Service → OrderCreated Event
```

**What happens:**
- Customer sends POST request to `/orders` endpoint
- Order Service validates the request
- Creates new order with unique ID
- Publishes `OrderCreated` event to `orders` topic
- Returns order confirmation to customer

**Event Data:**
```json
{
  "event_type": "OrderCreated",
  "order_id": "uuid-string",
  "customer_id": "customer_123",
  "customer_email": "customer@example.com",
  "items": [...],
  "total_amount": 999.99,
  "timestamp": "2024-01-15T10:30:00Z"
}
```

### 2. Inventory Processing
```
OrderCreated → Inventory Service → InventoryUpdated Event
```

**What happens:**
- Inventory Service consumes `OrderCreated` event
- Checks available stock for each product
- Reduces inventory quantities
- Publishes `InventoryUpdated` event to `inventory` topic
- Logs stock changes

**Event Data:**
```json
{
  "event_type": "InventoryUpdated",
  "order_id": "uuid-string",
  "product_id": "laptop",
  "quantity_reduced": 1,
  "remaining_stock": 24,
  "timestamp": "2024-01-15T10:30:01Z"
}
```

### 3. Payment Processing
```
OrderCreated → Payment Service → PaymentProcessed Event
```

**What happens:**
- Payment Service consumes `OrderCreated` event
- Simulates payment processing (90% success rate)
- Creates payment record with unique payment ID
- Publishes `PaymentProcessed` event to `payments` topic
- Handles both success and failure scenarios

**Event Data:**
```json
{
  "event_type": "PaymentProcessed",
  "order_id": "uuid-string",
  "payment_id": "payment-uuid",
  "amount": 999.99,
  "status": "PROCESSED", // or "FAILED"
  "timestamp": "2024-01-15T10:30:02Z"
}
```

### 4. Shipping Preparation
```
PaymentProcessed → Shipping Service → OrderShipped Event
```

**What happens:**
- Shipping Service consumes `PaymentProcessed` event
- Only processes if payment status is "PROCESSED"
- Generates tracking number and selects carrier
- Calculates estimated delivery date
- Publishes `OrderShipped` event to `shipping` topic

**Event Data:**
```json
{
  "event_type": "OrderShipped",
  "order_id": "uuid-string",
  "tracking_number": "TRK123456",
  "shipping_carrier": "FedEx",
  "estimated_delivery": "2024-01-20T18:00:00Z",
  "timestamp": "2024-01-15T10:30:03Z"
}
```

### 5. Customer Notifications
```
Multiple Events → Notification Service → EmailSent Events
```

**What happens:**
- Notification Service listens to multiple topics:
  - `orders` for order confirmations
  - `payments` for payment status
  - `shipping` for shipping notifications
- Sends appropriate emails for each event type
- Publishes `EmailSent` events to `notifications` topic

**Event Data:**
```json
{
  "event_type": "EmailSent",
  "order_id": "uuid-string",
  "customer_email": "customer@example.com",
  "email_type": "order_confirmation", // or "shipping_notification"
  "status": "sent",
  "timestamp": "2024-01-15T10:30:04Z"
}
```

## Complete Flow Timeline

| Time | Service | Event | Description |
|------|---------|-------|-------------|
| T+0s | Order Service | OrderCreated | Customer places order |
| T+1s | Inventory Service | InventoryUpdated | Stock reduced |
| T+1s | Payment Service | PaymentProcessed | Payment processed |
| T+1s | Notification Service | EmailSent | Order confirmation sent |
| T+2s | Shipping Service | OrderShipped | Shipment created |
| T+3s | Notification Service | EmailSent | Shipping notification sent |

## Error Scenarios

### Payment Failure
```
OrderCreated → Payment Service → PaymentProcessed (FAILED)
```
- Shipping Service ignores failed payments
- Customer receives payment failure notification
- Order remains in "PENDING" status

### Insufficient Inventory
```
OrderCreated → Inventory Service → Warning Log
```
- Inventory Service logs insufficient stock warning
- Order processing continues (business decision)
- Stock goes negative (handled by business logic)

### Service Downtime
```
Event Published → Service Unavailable → Kafka Retry
```
- Kafka retains events until services are available
- Consumer groups ensure no event loss
- Services process events upon restart

## Event Guarantees

### At-Least-Once Delivery
- Kafka ensures events are delivered at least once
- Services must be idempotent
- Duplicate event handling is graceful

### Event Ordering
- Events within same partition are ordered
- Order ID used as partition key ensures order events are sequential
- Cross-service events may arrive out of order

### Durability
- Events persisted in Kafka topics
- Configurable retention periods
- Replay capability for debugging

## Monitoring and Observability

### Kafka UI Dashboard
- **URL:** http://localhost:8080
- **Features:**
  - Topic message inspection
  - Consumer group monitoring
  - Event flow visualization
  - Partition and offset tracking

### Service Health Endpoints
- **Order Service:** http://localhost:8001/health
- **Individual Services:** Check logs for event processing

### Event Correlation
- All events share `correlation_id` (order_id)
- Enables end-to-end tracing
- Facilitates debugging and monitoring

## Testing the Flow

### Manual Testing
```bash
# 1. Place an order
curl -X POST "http://localhost:8001/orders" \
  -H "Content-Type: application/json" \
  -d '{"customer_id": "test", "items": [...]}'

# 2. Monitor Kafka UI
open http://localhost:8080

# 3. Check service logs
tail -f logs/*.log
```

### Automated Testing
```bash
# Simple test
make test-order

# Comprehensive flow test
make test-flow

# Advanced scenarios
make test-advanced
```

## Best Practices

### Event Design
- ✅ Include correlation IDs
- ✅ Use meaningful event types
- ✅ Include timestamps
- ✅ Keep events immutable
- ✅ Version event schemas

### Service Implementation
- ✅ Implement health checks
- ✅ Handle duplicate events gracefully
- ✅ Log all event processing
- ✅ Use structured logging
- ✅ Implement circuit breakers

### Operations
- ✅ Monitor topic lag
- ✅ Set up alerting
- ✅ Regular backup strategies
- ✅ Capacity planning
- ✅ Performance testing

## Troubleshooting

### Common Issues

1. **Events not flowing**
   - Check Kafka broker status
   - Verify topic creation
   - Check consumer group membership

2. **Service not processing events**
   - Verify service is running
   - Check consumer group lag
   - Review service logs

3. **Duplicate processing**
   - Implement idempotency
   - Check consumer offset management
   - Review error handling

### Debug Commands
```bash
# Check topic messages
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders --from-beginning

# Check consumer groups
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --list

# Service health
curl http://localhost:8001/health
```

## Scaling Considerations

### Horizontal Scaling
- Add more service instances
- Increase topic partitions
- Configure consumer groups properly

### Performance Optimization
- Batch event processing
- Async event publishing
- Connection pooling
- Message compression

### Reliability Improvements
- Multi-AZ Kafka deployment
- Replication factor > 1
- Regular backup procedures
- Disaster recovery planning