.PHONY: help init up down clean demo bench chaos test test-integration lint proto build

SHELL := /bin/bash
BIN_DIR := bin
CLIENT_BIN := $(BIN_DIR)/client
BENCH_BIN := $(BIN_DIR)/bench

# Benchmark defaults (override via: make bench JOBS=500 CONCURRENCY=25)
JOBS ?= 1000
CONCURRENCY ?= 50
TENANTS ?= 10
SLEEP_MS ?= 50

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

init: ## Create .env with random local credentials if missing
	@if [ ! -f .env ]; then \
		echo "Creating .env with random local credentials..."; \
		printf "POSTGRES_PASSWORD=%s\nAPI_TOKEN=%s\nWORKER_TOKEN=%s\nGRAFANA_PASSWORD=%s\n" \
			"$$(openssl rand -hex 16)" \
			"$$(openssl rand -hex 24)" \
			"$$(openssl rand -hex 24)" \
			"$$(openssl rand -hex 12)" > .env; \
		echo ".env created."; \
	fi

build: ## Build CLI client and benchmark harness binaries
	@mkdir -p $(BIN_DIR)
	go build -o $(CLIENT_BIN) ./client
	@if [ -d cmd/bench ]; then go build -o $(BENCH_BIN) ./cmd/bench; fi

up: init ## Build & start the HA stack (2 schedulers, 3 workers, Postgres, Prom, Grafana)
	docker compose up -d --build
	@echo "Waiting for schedulers to report ready..."
	@for i in $$(seq 1 30); do \
		s1=$$(curl -sf http://localhost:9090/ready 2>/dev/null || true); \
		s2=$$(curl -sf http://localhost:9092/ready 2>/dev/null || true); \
		if echo "$$s1" | grep -q '"ready":true' && echo "$$s2" | grep -q '"ready":true'; then \
			echo "  scheduler:         $$s1"; \
			echo "  scheduler-standby: $$s2"; \
			break; \
		fi; \
		sleep 1; \
	done
	@echo "Cronix stack is up! Grafana: http://localhost:3000 | Prometheus: http://localhost:9091"

down: ## Stop the Docker Compose stack
	docker compose down

clean: ## Stop stack, remove volumes and built binaries
	docker compose -f docker-compose.yml -f docker-compose.chaos.yml down -v 2>/dev/null || docker compose down -v
	rm -rf $(BIN_DIR)

demo: init ## Submit mixed sample jobs, inspect DLQ autopsy, replay dead-lettered job, show logs
	@mkdir -p $(BIN_DIR)
	@go build -o $(CLIENT_BIN) ./client
	@set -a && source .env && set +a && \
		SCHEDULER_ADDRS="localhost:50051,localhost:50053" ./$(CLIENT_BIN) demo
	@echo ""
	@echo "=== Recent Scheduler Logs ==="
	@docker compose logs --tail=15 scheduler scheduler-standby

bench: init ## Run Go load & failover benchmark harness (JOBS=1000 CONCURRENCY=50)
	@mkdir -p $(BIN_DIR)
	@go build -o $(BENCH_BIN) ./cmd/bench
	docker compose -f docker-compose.yml -f docker-compose.bench.yml up -d --build
	@echo "Waiting for benchmark cluster..."
	@for i in $$(seq 1 30); do \
		if curl -sf http://localhost:9090/ready | grep -q '"ready":true' && \
		   curl -sf http://localhost:9092/ready | grep -q '"ready":true'; then \
			break; \
		fi; \
		sleep 1; \
	done
	@sleep 2
	@set -a && source .env && set +a && \
		./$(BENCH_BIN) \
			--jobs $(JOBS) \
			--concurrency $(CONCURRENCY) \
			--tenants $(TENANTS) \
			--sleep-ms $(SLEEP_MS) \
			--addrs "localhost:50051,localhost:50053" \
			--http-addrs "http://localhost:9090,http://localhost:9092" \
			--failover

chaos: init ## Run automated chaos & fault-injection test (leader kill + worker kill + fencing)
	@chmod +x scripts/chaos_test.sh
	./scripts/chaos_test.sh

test: ## Run unit tests with race detector
	go test -race -v ./...

test-integration: ## Run PostgreSQL Testcontainers integration tests with race detector
	go test -race -v -tags=integration ./internal/db/... ./scheduler/...

lint: ## Run golangci-lint
	golangci-lint run ./...

proto: ## Regenerate Go protobuf & gRPC stubs
	PATH="$$(go env GOPATH)/bin:$$PATH" protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/scheduler.proto
