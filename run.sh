#!/usr/bin/env bash
# run.sh — starts the full Kafka experiment stack
# Usage:  bash run.sh
# Stops:  Ctrl+C  (kills all background services cleanly)

set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

# ── Colors ────────────────────────────────────────────────────────────────────
GREEN='\033[0;32m'; CYAN='\033[0;36m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
info() { echo -e "${GREEN}▶ $*${NC}"; }
step() { echo -e "${CYAN}  · $*${NC}"; }
die()  { echo -e "${RED}✗ $*${NC}"; exit 1; }

# ── Graceful shutdown ─────────────────────────────────────────────────────────
PIDS=()
cleanup() {
  echo ""
  echo -e "${YELLOW}Shutting down all services…${NC}"
  for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  echo -e "${GREEN}Done.${NC}"
}
trap cleanup EXIT INT TERM

# ── Prerequisites ─────────────────────────────────────────────────────────────
command -v docker >/dev/null 2>&1 || die "docker not found — please install Docker Desktop"
command -v go     >/dev/null 2>&1 || die "go not found — please install Go 1.22+"

# ── 1. Build React frontend ───────────────────────────────────────────────────
if command -v npm >/dev/null 2>&1; then
  info "Building React frontend…"
  cd web
  npm install --silent
  npm run build
  cd "$ROOT"
else
  echo -e "${YELLOW}⚠ npm not found — skipping frontend build (using cached api/frontend/)${NC}"
fi

# ── 2. Start Docker stack ─────────────────────────────────────────────────────
info "Starting Docker stack (Zookeeper · Kafka · Kafka UI)…"
docker compose up -d

# ── 3. Wait for Kafka broker ──────────────────────────────────────────────────
info "Waiting for Kafka broker to become healthy…"
for i in $(seq 1 40); do
  if docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
    echo -e "${GREEN}  Kafka is ready!${NC}"
    break
  fi
  [ "$i" -eq 40 ] && die "Kafka did not become ready in time — check: docker compose logs kafka"
  printf '.'
  sleep 2
done

# ── 4. Build Go binaries ──────────────────────────────────────────────────────
info "Building Go binaries…"
mkdir -p bin
step "admin"        && go build -o bin/admin          ./admin
step "producer"     && go build -o bin/producer       ./producer
step "processor"    && go build -o bin/processor      ./consumers/processor
step "analytics"    && go build -o bin/analytics      ./consumers/analytics
step "notification" && go build -o bin/notification   ./consumers/notification
step "api"          && go build -o bin/api            ./api

# ── 5. Create topics ──────────────────────────────────────────────────────────
info "Creating Kafka topics…"
./bin/admin

# ── 6. Start background services ─────────────────────────────────────────────
info "Starting producer…"
./bin/producer &
PIDS+=($!)

info "Starting consumers (processor · analytics · notification)…"
./bin/processor &
PIDS+=($!)
./bin/analytics &
PIDS+=($!)
./bin/notification &
PIDS+=($!)

# ── 7. Dashboard API (foreground — Ctrl+C stops everything) ──────────────────
echo ""
echo -e "${GREEN}══════════════════════════════════════════════════════${NC}"
echo -e "${GREEN}  Dashboard   →  http://localhost:3001                ${NC}"
echo -e "${GREEN}  Kafka UI    →  http://localhost:8080                ${NC}"
echo -e "${GREEN}══════════════════════════════════════════════════════${NC}"
echo -e "${CYAN}  Press Ctrl+C to stop all services${NC}"
echo ""
./bin/api
