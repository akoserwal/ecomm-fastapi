#!/bin/bash

# Script to stop all services
echo "Stopping all microservices..."

# Function to stop service by PID
stop_service() {
    local service_name=$1
    if [ -f "pids/${service_name}.pid" ]; then
        local pid=$(cat pids/${service_name}.pid)
        if ps -p $pid > /dev/null 2>&1; then
            echo "Stopping $service_name (PID: $pid)..."
            kill $pid
            sleep 1
            # Force kill if still running
            if ps -p $pid > /dev/null 2>&1; then
                echo "Force stopping $service_name..."
                kill -9 $pid
            fi
        else
            echo "$service_name was not running"
        fi
        rm -f pids/${service_name}.pid
    else
        echo "No PID file found for $service_name"
    fi
}

# Stop all services
stop_service "order"
stop_service "inventory"
stop_service "payment"
stop_service "shipping"
stop_service "notification"

# Clean up PID directory if empty
if [ -d "pids" ] && [ -z "$(ls -A pids)" ]; then
    rmdir pids
fi

echo "All services stopped!"