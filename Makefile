.PHONY: build test test-unit test-integration run-server run-client docker-up docker-down clean

build:
	go mod tidy
	go build -o bin/server ./cmd/server
	go build -o bin/client ./cmd/client

test: test-unit test-integration

test-unit:
	go test ./internal/... -race -count=1 -v

test-integration:
	@echo "Starting RabbitMQ for integration tests..."
	@docker run -d --name rabbitmq-test -p 5672:5672 rabbitmq:3.13-management || true
	@sleep 5
	@echo "Running integration tests..."
	go test ./test/integration -v -timeout=60s
	@echo "Cleaning up RabbitMQ test container..."
	@docker stop rabbitmq-test || true
	@docker rm rabbitmq-test || true

test-all:
	go test ./... -race -count=1 -v

run-server:
	./bin/server --rmq-url amqp://guest:guest@localhost:5672/ --queue kv-commands --workers 8 --output-dir ./outputs

run-client:
	./bin/client --rmq-url amqp://guest:guest@localhost:5672/ --queue kv-commands

docker-up:
	docker compose -f docker/docker-compose.yml up --build -d

docker-down:
	docker compose -f docker/docker-compose.yml down -v

clean:
	rm -rf bin/
	rm -rf outputs/
	docker stop rabbitmq-test || true
	docker rm rabbitmq-test || true

help:
	@echo "Available targets:"
	@echo "  build          - Build server and client binaries"
	@echo "  test           - Run all tests (unit + integration)"
	@echo "  test-unit      - Run unit tests only"
	@echo "  test-integration - Run integration tests only"
	@echo "  test-all       - Run all tests with verbose output"
	@echo "  run-server     - Start the server"
	@echo "  run-client     - Start the client (interactive)"
	@echo "  docker-up      - Start services with Docker Compose"
	@echo "  docker-down    - Stop Docker Compose services"
	@echo "  clean          - Clean build artifacts and test containers"
	@echo "  help           - Show this help message"
