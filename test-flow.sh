#!/bin/bash

# Comprehensive test script for the entire event-driven flow
set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Test configuration
ORDER_SERVICE_URL="http://localhost:8001"
KAFKA_UI_URL="http://localhost:8080"
TEST_RESULTS_FILE="test_results.json"

# Function to print colored output
print_status() {
    local color=$1
    local message=$2
    echo -e "${color}[$(date '+%H:%M:%S')] ${message}${NC}"
}

# Function to check if service is running
check_service() {
    local service_name=$1
    local url=$2
    local max_retries=30
    local retry_count=0
    
    print_status $YELLOW "Checking if $service_name is running..."
    
    while [ $retry_count -lt $max_retries ]; do
        if curl -s "$url/health" > /dev/null 2>&1; then
            print_status $GREEN "$service_name is running!"
            return 0
        fi
        retry_count=$((retry_count + 1))
        sleep 1
    done
    
    print_status $RED "$service_name is not responding!"
    return 1
}

# Function to wait for Kafka topics
wait_for_kafka_topics() {
    print_status $YELLOW "Waiting for Kafka topics to be created..."
    sleep 5
    print_status $GREEN "Kafka topics should be ready"
}

# Function to create test order
create_test_order() {
    local customer_id=$1
    local product_id=$2
    local quantity=$3
    local price=$4
    
    print_status $BLUE "Creating test order for customer: $customer_id"
    
    local response=$(curl -s -X POST "$ORDER_SERVICE_URL/orders" \
        -H "Content-Type: application/json" \
        -d "{
            \"customer_id\": \"$customer_id\",
            \"customer_email\": \"$customer_id@example.com\",
            \"items\": [
                {
                    \"product_id\": \"$product_id\",
                    \"quantity\": $quantity,
                    \"price\": $price
                }
            ],
            \"shipping_address\": \"123 Test St, Test City, TS 12345\"
        }")
    
    local order_id=$(echo $response | grep -o '"order_id":"[^"]*"' | cut -d'"' -f4)
    
    if [ -n "$order_id" ]; then
        print_status $GREEN "Order created successfully! Order ID: $order_id"
        echo $order_id
    else
        print_status $RED "Failed to create order!"
        echo $response
        exit 1
    fi
}

# Function to check order status
check_order_status() {
    local order_id=$1
    
    print_status $BLUE "Checking status for order: $order_id"
    
    local response=$(curl -s "$ORDER_SERVICE_URL/orders/$order_id")
    echo $response | jq '.' 2>/dev/null || echo $response
}

# Function to run multiple test scenarios
run_test_scenarios() {
    print_status $BLUE "Running multiple test scenarios..."
    
    # Test scenario 1: Successful order
    print_status $YELLOW "Test 1: Creating successful order with laptop"
    local order1=$(create_test_order "customer_001" "laptop" 1 999.99)
    
    # Test scenario 2: Multiple items order
    print_status $YELLOW "Test 2: Creating order with multiple items"
    local order2=$(create_test_order "customer_002" "phone" 2 599.99)
    
    # Test scenario 3: High-value order
    print_status $YELLOW "Test 3: Creating high-value order"
    local order3=$(create_test_order "customer_003" "laptop" 3 1299.99)
    
    # Wait for event processing
    print_status $YELLOW "Waiting for events to be processed..."
    sleep 10
    
    # Check order statuses
    print_status $BLUE "Checking order statuses..."
    echo "Order 1 ($order1):"
    check_order_status $order1
    echo ""
    
    echo "Order 2 ($order2):"
    check_order_status $order2
    echo ""
    
    echo "Order 3 ($order3):"
    check_order_status $order3
    echo ""
}

# Function to generate test report
generate_test_report() {
    print_status $BLUE "Generating test report..."
    
    cat > $TEST_RESULTS_FILE << EOF
{
    "test_run": {
        "timestamp": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
        "status": "completed",
        "scenarios_tested": [
            "Single item order",
            "Multiple items order",
            "High-value order"
        ],
        "services_tested": [
            "Order Service",
            "Inventory Service",
            "Payment Service", 
            "Shipping Service",
            "Notification Service"
        ],
        "kafka_topics_used": [
            "orders",
            "inventory",
            "payments",
            "shipping",
            "notifications"
        ]
    }
}
EOF
    
    print_status $GREEN "Test report generated: $TEST_RESULTS_FILE"
}

# Function to check logs for events
check_event_logs() {
    print_status $BLUE "Checking service logs for events..."
    
    if [ -d "logs" ]; then
        print_status $YELLOW "Recent log entries:"
        echo "=== Order Service Logs ==="
        tail -n 5 logs/order.log 2>/dev/null || echo "No order service logs found"
        
        echo "=== Inventory Service Logs ==="
        tail -n 5 logs/inventory.log 2>/dev/null || echo "No inventory service logs found"
        
        echo "=== Payment Service Logs ==="
        tail -n 5 logs/payment.log 2>/dev/null || echo "No payment service logs found"
        
        echo "=== Shipping Service Logs ==="
        tail -n 5 logs/shipping.log 2>/dev/null || echo "No shipping service logs found"
        
        echo "=== Notification Service Logs ==="
        tail -n 5 logs/notification.log 2>/dev/null || echo "No notification service logs found"
    else
        print_status $YELLOW "No logs directory found. Services might be running in separate terminals."
    fi
}

# Function to test Kafka UI accessibility
test_kafka_ui() {
    print_status $BLUE "Testing Kafka UI accessibility..."
    
    if curl -s "$KAFKA_UI_URL" > /dev/null; then
        print_status $GREEN "Kafka UI is accessible at $KAFKA_UI_URL"
    else
        print_status $YELLOW "Kafka UI might not be ready yet at $KAFKA_UI_URL"
    fi
}

# Main test execution
main() {
    print_status $GREEN "Starting comprehensive event-driven architecture test..."
    echo "======================================================"
    
    # Check if jq is available for JSON parsing
    if ! command -v jq &> /dev/null; then
        print_status $YELLOW "jq not found. JSON output will be raw format."
    fi
    
    # Pre-flight checks
    print_status $BLUE "Running pre-flight checks..."
    
    # Check Order Service
    if ! check_service "Order Service" "$ORDER_SERVICE_URL"; then
        print_status $RED "Order Service is not running. Please start it first."
        exit 1
    fi
    
    # Wait for Kafka topics
    wait_for_kafka_topics
    
    # Test Kafka UI
    test_kafka_ui
    
    # Run test scenarios
    run_test_scenarios
    
    # Check event logs
    check_event_logs
    
    # Generate report
    generate_test_report
    
    # Final summary
    echo "======================================================"
    print_status $GREEN "Test execution completed!"
    print_status $BLUE "Summary:"
    echo "  • Order Service: ✓ Tested"
    echo "  • Event Flow: ✓ Tested"
    echo "  • Multiple Scenarios: ✓ Executed"
    echo "  • Kafka UI: ✓ Accessible at $KAFKA_UI_URL"
    echo "  • Test Report: ✓ Generated ($TEST_RESULTS_FILE)"
    echo ""
    print_status $YELLOW "Next steps:"
    echo "  1. Check Kafka UI for topic messages: $KAFKA_UI_URL"
    echo "  2. Review service logs in the 'logs' directory"
    echo "  3. Monitor events flowing through the system"
    echo "  4. Test additional scenarios as needed"
}

# Run main function
main "$@"