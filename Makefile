.PHONY: help venv install docker-up docker-down docker-cluster-up docker-cluster-down services order inventory payment shipping notification test-order test-high-throughput test-exactly-once test-ordering test-regional test-scaling test-all-scenarios clean stop

# Default target
help:
	@echo "Available targets:"
	@echo "  venv           - Create virtual environment with uv"
	@echo "  install        - Install dependencies"
	@echo "  docker-up      - Start Kafka infrastructure"
	@echo "  docker-down    - Stop Kafka infrastructure"
	@echo "  services       - Run all microservices (requires separate terminals)"
	@echo "  order          - Run order service only"
	@echo "  inventory      - Run inventory service only"
	@echo "  payment        - Run payment service only"
	@echo "  shipping       - Run shipping service only"
	@echo "  notification   - Run notification service only"
	@echo "  test-order     - Send a test order to the API"
	@echo "  test-flow      - Run comprehensive event flow test"
	@echo "  test-advanced  - Run advanced Python test scenarios"
	@echo "  validate-flow  - Validate complete event flow with monitoring"
	@echo "  "
	@echo "Advanced Testing Scenarios:"
	@echo "  docker-cluster-up    - Start 3-broker Kafka cluster for production testing"
	@echo "  docker-cluster-down  - Stop Kafka cluster"
	@echo "  test-high-throughput - Test high-throughput producer with batching"
	@echo "  test-exactly-once    - Test exactly-once semantics"
	@echo "  test-ordering        - Test message ordering guarantees"
	@echo "  test-regional        - Test regional partitioning"
	@echo "  test-scaling         - Test horizontal scaling scenarios"
	@echo "  test-all-scenarios   - Run all advanced test scenarios"
	@echo "  create-topics  - Create Kafka topics manually"
	@echo "  debug-services - Debug service status and Kafka topics"
	@echo "  setup          - Complete setup (venv + install + docker-up)"
	@echo "  stop           - Stop all services and docker"
	@echo "  clean          - Clean up virtual environment"

# Create virtual environment
venv:
	@echo "Creating virtual environment with uv..."
	uv venv
	@echo "Virtual environment created. Activate with: source .venv/bin/activate"

# Install dependencies
install:
	@echo "Installing dependencies..."
	uv pip install -r requirements.txt
	@echo "Dependencies installed successfully!"

# Start Kafka infrastructure
docker-up:
	@echo "Starting Kafka infrastructure..."
	docker-compose up -d
	@echo "Waiting for Kafka to be ready..."
	@sleep 10
	@echo "Creating Kafka topics..."
	@./create-topics.sh || echo "Topics may already exist or will be auto-created"
	@echo "Kafka infrastructure started! UI available at http://localhost:8080"

# Stop Kafka infrastructure
docker-down:
	@echo "Stopping Kafka infrastructure..."
	docker-compose down
	@echo "Kafka infrastructure stopped!"

# Start production Kafka cluster
docker-cluster-up:
	@echo "Starting 3-broker Kafka cluster..."
	docker-compose -f docker-compose-cluster.yml up -d
	@echo "Waiting for cluster to be ready..."
	@sleep 20
	@echo "Creating production topics..."
	@./create-production-topics.sh || echo "Topics may already exist"
	@echo "Kafka cluster started!"
	@echo "  - Kafka UI: http://localhost:8080"
	@echo "  - Grafana: http://localhost:3000 (admin/admin)"
	@echo "  - Prometheus: http://localhost:9090"

# Stop production Kafka cluster
docker-cluster-down:
	@echo "Stopping Kafka cluster..."
	docker-compose -f docker-compose-cluster.yml down
	@echo "Kafka cluster stopped!"

# Complete setup
setup: venv install docker-up
	@echo "Setup complete! You can now run services with 'make services'"

# Run individual services
order:
	@echo "Starting Order Service on port 8001..."
	uv run services/order/main.py

inventory:
	@echo "Starting Inventory Service..."
	uv run services/inventory/main.py

payment:
	@echo "Starting Payment Service..."
	uv run services/payment/main.py

shipping:
	@echo "Starting Shipping Service..."
	uv run services/shipping/main.py

notification:
	@echo "Starting Notification Service..."
	uv run services/notification/main.py

# Instructions for running all services
services:
	@echo "To run all services, open 5 separate terminals and run:"
	@echo ""
	@echo "Terminal 1: make order"
	@echo "Terminal 2: make inventory"
	@echo "Terminal 3: make payment"
	@echo "Terminal 4: make shipping"
	@echo "Terminal 5: make notification"
	@echo ""
	@echo "Or use the run-all-services.sh script to run in background"

# Test order creation
test-order:
	@echo "Sending test order..."
	curl -X POST "http://localhost:8001/orders" \
		-H "Content-Type: application/json" \
		-d '{ \
			"customer_id": "customer_123", \
			"customer_email": "test@example.com", \
			"items": [ \
				{ \
					"product_id": "laptop", \
					"quantity": 1, \
					"price": 999.99 \
				} \
			], \
			"shipping_address": "123 Main St, City, State 12345" \
		}'
	@echo ""

# Run comprehensive event flow test
test-flow:
	@echo "Running comprehensive event flow test..."
	./test-flow.sh

# Run advanced Python test scenarios
test-advanced:
	@echo "Running advanced test scenarios..."
	uv run test-scenarios.py

# Validate complete event flow with monitoring
validate-flow:
	@echo "Validating complete event flow..."
	uv run validate-flow.py

# Create Kafka topics manually
create-topics:
	@echo "Creating Kafka topics..."
	./create-topics.sh

# Debug service status and Kafka topics
debug-services:
	@echo "Running service debug suite..."
	uv run debug-services.py

# Stop all services and docker
stop: docker-down
	@echo "Stopping all services..."
	@pkill -f "services/" || true
	@echo "All services stopped!"

# Test high-throughput scenarios
test-high-throughput:
	@echo "Testing high-throughput producer with batching..."
	uv run test-scenarios/test-high-throughput.py

# Test exactly-once semantics
test-exactly-once:
	@echo "Testing exactly-once semantics..."
	uv run test-scenarios/test-exactly-once.py

# Test message ordering guarantees
test-ordering:
	@echo "Testing message ordering guarantees..."
	uv run test-scenarios/test-ordering.py

# Test regional partitioning
test-regional:
	@echo "Testing regional partitioning..."
	uv run test-scenarios/test-regional.py

# Test horizontal scaling
test-scaling:
	@echo "Testing horizontal scaling scenarios..."
	uv run test-scenarios/test-scaling.py

# Run all advanced test scenarios
test-all-scenarios: test-high-throughput test-exactly-once test-ordering test-regional test-scaling
	@echo "All advanced test scenarios completed!"

# Clean up
clean:
	@echo "Removing virtual environment..."
	rm -rf .venv
	@echo "Virtual environment removed!"