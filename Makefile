.PHONY: build test benchmark clean docker-build docker-up docker-down run-server run-client help

# Build targets
build: build-server build-client

build-server:
	@echo "Building server..."
	go build -o bin/server ./cmd/server

build-client:
	@echo "Building client..."
	go build -o bin/client ./cmd/client

# Test targets
test:
	@echo "Running tests..."
	go test -v ./...

test-coverage:
	@echo "Running tests with coverage..."
	go test -v -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

benchmark:
	@echo "Running benchmarks..."
	go test -bench=. -benchmem ./...

# Docker targets
docker-build:
	@echo "Building Docker image..."
	docker build -t kvdb:latest .

docker-up: docker-build
	@echo "Starting Docker Compose cluster..."
	docker-compose up -d

docker-down:
	@echo "Stopping Docker Compose cluster..."
	docker-compose down -v

docker-logs:
	@echo "Showing logs..."
	docker-compose logs -f

# Single node targets
run-server:
	@echo "Starting single server node..."
	mkdir -p data
	./bin/server \
		-node-id=single \
		-address=:8080 \
		-data-dir=./data \
		-max-memory=1GB \
		-enable-metrics=true

run-client:
	@echo "Starting interactive client..."
	./bin/client -address=localhost:8080

# Cluster targets
run-cluster: build
	@echo "Starting 3-node cluster..."
	mkdir -p data/node1 data/node2 data/node3
	./bin/server \
		-node-id=node1 \
		-address=:8081 \
		-peers=localhost:8082,localhost:8083 \
		-data-dir=./data/node1 \
		-max-memory=512MB \
		-enable-raft=true \
		-enable-metrics=true &
	sleep 2
	./bin/server \
		-node-id=node2 \
		-address=:8082 \
		-peers=localhost:8081,localhost:8083 \
		-data-dir=./data/node2 \
		-max-memory=512MB \
		-enable-raft=true \
		-enable-metrics=true &
	sleep 2
	./bin/server \
		-node-id=node3 \
		-address=:8083 \
		-peers=localhost:8081,localhost:8082 \
		-data-dir=./data/node3 \
		-max-memory=512MB \
		-enable-raft=true \
		-enable-metrics=true &
	@echo "Cluster started. Connect with: make client-node1, make client-node2, or make client-node3"

client-node1:
	./bin/client -address=localhost:8081

client-node2:
	./bin/client -address=localhost:8082

client-node3:
	./bin/client -address=localhost:8083

# Performance testing
load-test: build-client
	@echo "Running load test..."
	./bin/client -address=localhost:8080 -batch <<< "BENCHMARK 10000 load_test_ 512"

stress-test: build-client
	@echo "Running stress test with concurrent clients..."
	for i in {1..10}; do \
		./bin/client -address=localhost:8080 -batch <<< "BENCHMARK 1000 stress_$$i_ 256" & \
	done; \
	wait

# Development targets
fmt:
	@echo "Formatting code..."
	go fmt ./...

lint:
	@echo "Running linter..."
	golangci-lint run

mod-tidy:
	@echo "Tidying modules..."
	go mod tidy

# Cleanup targets
clean:
	@echo "Cleaning build artifacts..."
	rm -rf bin/
	rm -rf data/
	rm -f coverage.out coverage.html

clean-docker:
	@echo "Cleaning Docker resources..."
	docker-compose down -v --rmi all
	docker system prune -f

# Utility targets
stats:
	@echo "Getting cluster stats..."
	curl -s http://localhost:8081/stats | jq . || echo "Node 1 not responding"
	curl -s http://localhost:8082/stats | jq . || echo "Node 2 not responding"
	curl -s http://localhost:8083/stats | jq . || echo "Node 3 not responding"

health-check:
	@echo "Checking cluster health..."
	./bin/client -address=localhost:8081 -batch <<< "STATS"
	./bin/client -address=localhost:8082 -batch <<< "STATS"
	./bin/client -address=localhost:8083 -batch <<< "STATS"

help:
	@echo "Available targets:"
	@echo "  build          - Build both server and client"
	@echo "  test           - Run unit tests"
	@echo "  benchmark      - Run performance benchmarks"
	@echo "  docker-up      - Start Docker cluster"
	@echo "  docker-down    - Stop Docker cluster"
	@echo "  run-server     - Start single server"
	@echo "  run-client     - Start interactive client"
	@echo "  run-cluster    - Start 3-node cluster"
	@echo "  load-test      - Run load test"
	@echo "  stress-test    - Run stress test"
	@echo "  clean          - Clean build artifacts"
	@echo "  help           - Show this help"