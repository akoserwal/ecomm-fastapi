# Troubleshooting Guide

## Common Issues and Solutions

### 1. No Messages in Kafka Topics

**Symptoms:**
- Services are running but no messages appear in Kafka UI
- Topics exist but are empty
- Events not flowing between services

**Solutions:**

#### A. Check Service Status
```bash
# Check if all services are running
make debug-services

# Check service processes
ps aux | grep "services/"
```

#### B. Create Topics Manually
```bash
# Create topics explicitly
make create-topics

# Verify topics exist
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

#### C. Check Kafka Consumer Configuration
The issue was likely that consumers were set to `auto_offset_reset='latest'`, which means they only read NEW messages after starting. This has been fixed to `'earliest'`.

#### D. Restart Services in Correct Order
```bash
# Stop all services
make stop

# Start Kafka
make docker-up

# Wait for Kafka to be ready
sleep 10

# Start all services
./run-all-services.sh
```

### 2. Services Not Connecting to Kafka

**Symptoms:**
- Connection errors in service logs
- "Failed to create Kafka producer/consumer" errors

**Solutions:**

#### A. Check Kafka Status
```bash
# Check if Kafka container is running
docker ps | grep kafka

# Check Kafka logs
docker logs kafka

# Test Kafka connection
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

#### B. Network Issues
```bash
# Check if ports are accessible
nc -zv localhost 9092
telnet localhost 9092
```

#### C. Docker Network Issues
```bash
# Restart Docker containers
docker-compose down
docker-compose up -d
```

### 3. Consumer Groups Not Processing Messages

**Symptoms:**
- Messages exist in topics but consumers aren't processing them
- Consumer lag increasing

**Solutions:**

#### A. Check Consumer Groups
```bash
# List consumer groups
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Check specific group
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group inventory-service --describe
```

#### B. Reset Consumer Groups (if needed)
```bash
# Reset consumer group to earliest
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group inventory-service --reset-offsets --to-earliest --topic orders --execute
```

### 4. Event Flow Validation

**Test the complete flow:**
```bash
# Run debug suite
make debug-services

# Validate flow
make validate-flow

# Check specific order flow
curl http://localhost:8001/monitor/flow/{ORDER_ID}
```

### 5. Service-Specific Issues

#### Order Service
```bash
# Check if Order Service is running
curl http://localhost:8001/health

# Check monitoring endpoints
curl http://localhost:8001/monitor/health
curl http://localhost:8001/monitor/events
```

#### Inventory Service
```bash
# Check logs for inventory processing
tail -f logs/inventory.log

# Look for these log messages:
# - "Starting Inventory Service..."
# - "Processing inventory for order: ..."
# - "Inventory updated for product ..."
```

#### Payment Service
```bash
# Check payment processing logs
tail -f logs/payment.log

# Look for these log messages:
# - "Starting Payment Service..."
# - "Processing payment for order: ..."
# - "Payment successful/failed for order ..."
```

#### Shipping Service
```bash
# Check shipping logs
tail -f logs/shipping.log

# Look for these log messages:
# - "Starting Shipping Service..."
# - "Preparing shipment for order: ..."
# - "Order ... shipped with ..."
```

#### Notification Service
```bash
# Check notification logs
tail -f logs/notification.log

# Look for these log messages:
# - "Starting Notification Service..."
# - "Sending ... email to ..."
# - "Email sent successfully"
```

### 6. Debugging Commands

#### Check All Topics and Messages
```bash
# List all topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check messages in orders topic
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 5

# Check messages in inventory topic
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic inventory --from-beginning --max-messages 5

# Check messages in payments topic
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic payments --from-beginning --max-messages 5
```

#### Monitor Topic Activity in Real-time
```bash
# Terminal 1: Monitor orders topic
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders

# Terminal 2: Monitor inventory topic
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic inventory

# Terminal 3: Create test order
make test-order
```

### 7. Complete Reset Procedure

If nothing works, try a complete reset:

```bash
# 1. Stop everything
make stop
./stop-all-services.sh

# 2. Clean up Docker
docker-compose down -v
docker system prune -f

# 3. Start fresh
make setup

# 4. Create topics
make create-topics

# 5. Start services
./run-all-services.sh

# 6. Test flow
make test-order
make validate-flow
```

### 8. Log Analysis

**Important log patterns to look for:**

✅ **Success Patterns:**
- `"Kafka producer created with bootstrap_servers"`
- `"Kafka consumer created for topics"`
- `"✅ Event successfully published to topic"`
- `"Successfully processed event"`

❌ **Error Patterns:**
- `"Failed to create Kafka producer/consumer"`
- `"❌ Failed to publish event to topic"`
- `"Error processing event"`
- `"Connection refused"`
- `"No handler found for event type"`

### 9. Performance Issues

**If services are slow or timing out:**

```bash
# Increase Kafka timeouts in shared/kafka_utils.py
# - consumer_timeout_ms
# - session_timeout_ms
# - producer timeout

# Check system resources
top
docker stats
```

### 10. Monitoring and Alerting

**Use these tools for ongoing monitoring:**

- **Kafka UI:** http://localhost:8080
- **Order Service Monitoring:** http://localhost:8001/monitor/health
- **Service Logs:** `tail -f logs/*.log`
- **Debug Script:** `make debug-services`

### 11. Getting Help

If issues persist:

1. Run `make debug-services` and save the output
2. Check all service logs in `logs/` directory
3. Verify Kafka UI shows topics and messages
4. Test with a simple order: `make test-order`
5. Check the GitHub issues page for known problems