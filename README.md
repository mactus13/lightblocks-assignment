# Lightblocks Assignment

A simple client-server application that implements an in-memory ordered map with RabbitMQ message queuing.

## Features

- **Ordered Map**: O(1) get/add/delete operations with insertion order preservation
- **RabbitMQ Integration**: Message queuing for client-server communication
- **Multiple Input Methods**: Command-line, file input, and JSON message support
- **Docker Support**: Easy setup with Docker Compose

## Quick Start

### 1. Start RabbitMQ
```bash
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3.13-management
```

### 2. Build and Run
```bash
# Build binaries
make build

# Start server
./bin/server --rmq-url amqp://guest:guest@localhost:5672/ --queue kv-commands --workers 4 --output-dir ./outputs

# Send commands (in another terminal)
echo "addItem('key1', 'value1')" | ./bin/client
echo "getItem('key1')" | ./bin/client
```

### 3. Run Demo
```bash
./examples/demo.sh
```

## Usage

### Server
```bash
./bin/server --rmq-url amqp://guest:guest@localhost:5672/ --queue kv-commands --workers 4 --output-dir ./outputs
```

### Client
```bash
# Interactive mode
./bin/client

# File input
echo -e "addItem('key1', 'value1')\ngetItem('key1')\ngetAllItems()" > commands.txt
./bin/client --file commands.txt

# JSON message
./bin/client --json '{"op":"addItem","key":"test","value":"data"}'
```

## Commands

### DSL Commands
```
addItem('key', 'value')     # Add or update a key-value pair
deleteItem('key')           # Delete a key
getItem('key')              # Get a single item (outputs to file)
getAllItems()               # Get all items in insertion order (outputs to file)
```

### JSON Commands
```json
{"op": "addItem", "key": "mykey", "value": "myvalue"}
{"op": "getItem", "key": "mykey", "response_file": "output.txt"}
{"op": "getAllItems", "response_file": "all_items.txt"}
```

## Testing

```bash
# Unit tests
make test-unit

# Integration tests (requires RabbitMQ)
make test-integration

# All tests
make test
```

## Docker

```bash
# Start all services
make docker-up

# Stop services
make docker-down
```

## Project Structure

```
├── cmd/
│   ├── client/           # Client application
│   └── server/           # Server application
├── internal/
│   ├── orderedmap/       # Custom ordered map implementation
│   ├── output/           # File output writer
│   ├── parser/           # Command parser (DSL and JSON)
│   ├── proto/            # Message protocol definitions
│   ├── queue/            # RabbitMQ integration
│   └── server/           # Server worker logic
├── test/integration/     # Integration tests
└── examples/             # Demo scripts and examples
```

## Requirements

- Go 1.22.0 or later
- RabbitMQ server
- Docker (optional, for containerized deployment)