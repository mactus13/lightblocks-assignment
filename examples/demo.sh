#!/bin/bash

echo "Lightblocks Demo Script"
echo "========================"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Check if binaries exist
if [ ! -f "./bin/server" ] || [ ! -f "./bin/client" ]; then
    echo -e "${YELLOW}Building binaries...${NC}"
    make build
fi

# Check if RabbitMQ is running
echo -e "${BLUE}Checking RabbitMQ connection...${NC}"
if ! curl -s http://localhost:15672 > /dev/null 2>&1; then
    echo -e "${YELLOW}Starting RabbitMQ with Docker...${NC}"
    docker run -d --name rabbitmq-demo -p 5672:5672 -p 15672:15672 rabbitmq:3.13-management
    echo "Waiting for RabbitMQ to start..."
    sleep 10
fi

# Create output directory
mkdir -p ./outputs

echo -e "${GREEN}Starting server in background...${NC}"
./bin/server --rmq-url amqp://guest:guest@localhost:5672/ --queue kv-commands --workers 4 --output-dir ./outputs --log-level info &
SERVER_PID=$!

# Wait for server to start
sleep 2

echo -e "${GREEN}Server started with PID: $SERVER_PID${NC}"

# Function to cleanup on exit
cleanup() {
    echo -e "\n${YELLOW}Cleaning up...${NC}"
    kill $SERVER_PID 2>/dev/null || true
    docker stop rabbitmq-demo 2>/dev/null || true
    docker rm rabbitmq-demo 2>/dev/null || true
    echo -e "${GREEN}Cleanup complete!${NC}"
}
trap cleanup EXIT

echo -e "\n${BLUE}=== Demo 1: Basic Operations ===${NC}"

# Create a test file with commands
cat > demo_commands.txt << EOF
addItem('user1', 'John Doe')
addItem('user2', 'Jane Smith')
addItem('user3', 'Bob Johnson')
getItem('user1')
getAllItems()
deleteItem('user2')
getAllItems()
EOF

echo "Sending commands from file..."
./bin/client --file demo_commands.txt

echo -e "\n${BLUE}=== Demo 2: JSON Commands ===${NC}"

# Send JSON commands
echo "Sending JSON commands..."
./bin/client --json '{"op":"addItem","key":"product1","value":"Laptop"}'
./bin/client --json '{"op":"addItem","key":"product2","value":"Mouse"}'
./bin/client --json '{"op":"getItem","key":"product1","response_file":"product1.txt"}'
./bin/client --json '{"op":"getAllItems","response_file":"all_products.txt"}'

echo -e "\n${BLUE}=== Demo 3: Interactive Commands ===${NC}"

# Send interactive commands
echo "Sending interactive commands..."
echo "addItem('config', 'production')" | ./bin/client
echo "getItem('config')" | ./bin/client

echo -e "\n${BLUE}=== Demo 4: Error Handling ===${NC}"

# Test error cases
echo "Testing error handling..."
echo "addItem('', 'empty key')" | ./bin/client || echo "Expected error: empty key not allowed"
echo "getItem('nonexistent')" | ./bin/client || echo "Expected: key not found"

echo -e "\n${BLUE}=== Demo 5: Concurrent Operations ===${NC}"

# Create concurrent operations
cat > concurrent_commands.txt << EOF
addItem('concurrent1', 'value1')
addItem('concurrent2', 'value2')
addItem('concurrent3', 'value3')
getItem('concurrent1')
getItem('concurrent2')
getItem('concurrent3')
getAllItems()
EOF

echo "Sending concurrent commands..."
./bin/client --file concurrent_commands.txt

echo -e "\n${BLUE}=== Checking Output Files ===${NC}"

# List output files
echo "Output files created:"
ls -la ./outputs/

echo -e "\n${BLUE}=== Sample Output Files ===${NC}"

# Show content of some output files
for file in ./outputs/*.txt; do
    if [ -f "$file" ]; then
        echo -e "\n${GREEN}File: $(basename "$file")${NC}"
        cat "$file"
    fi
done

echo -e "\n${GREEN}=== Demo Complete! ===${NC}"
echo "The server is still running. Press Ctrl+C to stop it and clean up."

# Wait for user input
read -p "Press Enter to stop the server and clean up..."

echo -e "\n${GREEN}Demo finished successfully!${NC}"
