.PHONY: up down logs ps tidy admin producer \
        processor analytics notification all-consumers build api \
        web-install web-dev web-build

# ─── Docker ──────────────────────────────────────────────────────────────────

## Start all containers (Zookeeper + Kafka + Kafka UI)
up:
	docker compose up -d
	@echo ""
	@echo "  Kafka UI → http://localhost:8080"
	@echo "  Kafka    → localhost:9092"
	@echo ""

## Stop and remove containers + volumes
down:
	docker compose down -v

## Follow Kafka broker logs
logs:
	docker compose logs -f kafka

## Show container status
ps:
	docker compose ps

# ─── Go ──────────────────────────────────────────────────────────────────────

## Download and tidy Go dependencies
tidy:
	go mod tidy

## Create Kafka topics (run once after 'make up')
admin:
	go run ./admin

## Start the producer (sends 1 order/second)
producer:
	go run ./producer

## ── 3 Specialised Consumers (fan-out from "orders" topic) ───────────────────
##
## Each consumer uses a DIFFERENT GroupID so they all receive every message
## independently (fan-out / pub-sub pattern).
##
## orders ──┬─► processor    (group: order-processor-group)
##          ├─► analytics    (group: analytics-group)
##          └─► notification (group: notification-group)

## [Consumer 1] Validates order → reserves inventory → publishes to orders.events
processor:
	go run ./consumers/processor

## [Consumer 2] Aggregates stats: revenue · top products · hourly breakdown
analytics:
	go run ./consumers/analytics

## [Consumer 3] Formats and publishes email + sms + push to "notifications" topic
notification:
	go run ./consumers/notification

## Start all 3 consumers simultaneously (requires bash / Git Bash on Windows)
all-consumers:
	go run ./consumers/processor   & \
	go run ./consumers/analytics   & \
	go run ./consumers/notification & \
	wait

# ─── Web (React) ─────────────────────────────────────────────────────────────

## Install web dependencies
web-install:
	cd web && npm install

## Start Vite dev server (proxies /api → localhost:3001)
web-dev:
	cd web && npm run dev

## Build React app into api/frontend/ for embedding
web-build:
	cd web && npm run build

## Start the Go API server + embedded frontend (http://localhost:3001)
## Run 'make web-build' first to get the latest frontend.
api:
	go run ./api

## Compile all binaries into ./bin/
build: web-build
	go build -o bin/producer      ./producer
	go build -o bin/admin         ./admin
	go build -o bin/processor     ./consumers/processor
	go build -o bin/analytics     ./consumers/analytics
	go build -o bin/notification  ./consumers/notification
	go build -o bin/api           ./api
