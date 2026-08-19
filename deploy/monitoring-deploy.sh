#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.monitoring.yml"

echo "==> Pulling latest code..."
git -C "$SCRIPT_DIR/.." pull

echo "==> Restarting monitoring stack..."
docker compose -f "$COMPOSE_FILE" pull
docker compose -f "$COMPOSE_FILE" up -d --remove-orphans

echo "==> Waiting for services to be healthy..."
sleep 15
docker compose -f "$COMPOSE_FILE" ps

echo "==> Done. Grafana: http://$(hostname -I | awk '{print $1}'):3000"
