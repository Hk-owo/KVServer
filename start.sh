#!/bin/bash
set -e

PROJECT_ROOT="$(cd "$(dirname "$0")" && pwd)"
BIN="$PROJECT_ROOT/bin/server"
LOG_DIR="$PROJECT_ROOT/logs"

mkdir -p "$PROJECT_ROOT/bin" "$LOG_DIR"

echo "==> Building..."
cd "$PROJECT_ROOT"
go build -o "$BIN" ./cmd/server

echo "==> Starting cluster..."

"$BIN" -config configs/config1.yaml > "$LOG_DIR/node1.log" 2>&1 &
echo "Node 1 started (PID $!)"

"$BIN" -config configs/config2.yaml > "$LOG_DIR/node2.log" 2>&1 &
echo "Node 2 started (PID $!)"

"$BIN" -config configs/config3.yaml > "$LOG_DIR/node3.log" 2>&1 &
echo "Node 3 started (PID $!)"

echo ""
echo "==> Logs: $LOG_DIR/"
echo "    To stop: kill \$(lsof -ti :7001,:7002,:7003)"
