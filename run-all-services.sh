#!/bin/bash

# Script to run all services in background
echo "Starting all microservices..."

# Function to run service in background and capture PID
run_service() {
    local service_name=$1
    local service_path=$2
    echo "Starting $service_name..."
    uv run $service_path > logs/${service_name}.log 2>&1 &
    echo $! > pids/${service_name}.pid
    echo "$service_name started with PID $(cat pids/${service_name}.pid)"
}

# Create directories for logs and PIDs
mkdir -p logs pids

# Start all services
run_service "order" "services/order/main.py"
sleep 2
run_service "inventory" "services/inventory/main.py"
sleep 2
run_service "payment" "services/payment/main.py"
sleep 2
run_service "shipping" "services/shipping/main.py"
sleep 2
run_service "notification" "services/notification/main.py"

echo ""
echo "All services started! Check logs in the 'logs' directory."
echo "Order service available at: http://localhost:8001"
echo "Kafka UI available at: http://localhost:8080"
echo ""
echo "To stop all services, run: ./stop-all-services.sh"
echo "To view logs: tail -f logs/[service_name].log"