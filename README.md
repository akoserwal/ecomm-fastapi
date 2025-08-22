# Event-Driven E-commerce Architecture with FastAPI and Kafka

This project demonstrates an event-driven microservices architecture for an e-commerce system using FastAPI and Apache Kafka.

## Architecture Overview

The system consists of the following services:

1. **Order Service** (Port 8001) - FastAPI REST API for creating orders
2. **Inventory Service** - Listens for OrderCreated events to update stock
3. **Payment Service** - Processes payments when orders are created
4. **Shipping Service** - Handles shipping when payments are successful
5. **Notification Service** - Sends email notifications for various events

## Event Flow

1. User places order via Order Service API
2. OrderCreated event published to "orders" topic
3. Inventory Service reduces stock and publishes InventoryUpdated event
4. Payment Service processes payment and publishes PaymentProcessed event
5. Shipping Service creates shipment (if payment successful) and publishes OrderShipped event
6. Notification Service sends emails at each step

## Getting Started

### Prerequisites

- Python 3.8+
- [uv](https://docs.astral.sh/uv/) - Fast Python package installer and resolver
- Docker and Docker Compose

### Quick Setup with Makefile

1. Complete setup (creates venv, installs deps, starts Kafka):
```bash
make setup
```

2. Run all services:
```bash
# Option 1: In separate terminals
make services  # Shows instructions for manual terminal setup

# Option 2: Run all in background
./run-all-services.sh
```

3. Test the system:
```bash
# Simple test
make test-order

# Comprehensive event flow test
make test-flow

# Advanced test scenarios
make test-advanced

# Validate complete flow with monitoring
make validate-flow
```

4. Stop everything:
```bash
# Stop background services
./stop-all-services.sh

# Or stop everything including Kafka
make stop
```

### Manual Setup

1. Create and activate virtual environment with uv:
```bash
# Install uv if you haven't already
curl -LsSf https://astral.sh/uv/install.sh | sh

make venv          # Create virtual environment
make install       # Install dependencies
make docker-up     # Start Kafka infrastructure
```

2. Start individual services:
```bash
make order         # Order Service (port 8001)
make inventory     # Inventory Service
make payment       # Payment Service
make shipping      # Shipping Service
make notification  # Notification Service
```

### Available Make Targets

- `make help` - Show all available targets
- `make setup` - Complete project setup
- `make venv` - Create virtual environment
- `make install` - Install dependencies
- `make docker-up` - Start Kafka infrastructure
- `make docker-down` - Stop Kafka infrastructure
- `make services` - Instructions for running all services
- `make test-order` - Send test order to API
- `make test-flow` - Run comprehensive event flow test
- `make test-advanced` - Run advanced Python test scenarios
- `make validate-flow` - Validate complete event flow with monitoring
- `make stop` - Stop everything
- `make clean` - Remove virtual environment

### Testing the System

1. Place an order:
```bash
curl -X POST "http://localhost:8001/orders" \
     -H "Content-Type: application/json" \
     -d '{
       "customer_id": "customer_123",
       "customer_email": "customer@example.com",
       "items": [
         {
           "product_id": "laptop",
           "quantity": 1,
           "price": 999.99
         }
       ],
       "shipping_address": "123 Main St, City, State 12345"
     }'
```

2. Check the order status:
```bash
curl "http://localhost:8001/orders/{order_id}"
```

3. Monitor Kafka topics using Kafka UI at http://localhost:8080

## Topics

- `orders` - OrderCreated events
- `inventory` - InventoryUpdated events
- `payments` - PaymentProcessed events
- `shipping` - OrderShipped events
- `notifications` - EmailSent events

## Event Types

- **OrderCreated** - When a new order is placed
- **InventoryUpdated** - When stock is reduced
- **PaymentProcessed** - When payment is processed (success/failure)
- **OrderShipped** - When order is shipped
- **EmailSent** - When email notifications are sent