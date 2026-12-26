#!/usr/bin/env bash
# Start an isolated local S3 server, run pytest, then remove only this test stack.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME="minis3-test-$$"
export GARAGE_RPC_SECRET GARAGE_DEFAULT_ACCESS_KEY GARAGE_DEFAULT_SECRET_KEY
GARAGE_RPC_SECRET=$(openssl rand -hex 32)
GARAGE_DEFAULT_ACCESS_KEY="GK$(openssl rand -hex 12)"
GARAGE_DEFAULT_SECRET_KEY=$(openssl rand -hex 32)
trap 'docker compose down' EXIT
docker compose up -d --wait --wait-timeout 45
MINIS3_TEST_ENDPOINT=$(docker compose port garage 3900)
export MINIS3_TEST_ENDPOINT
export MINIS3_TEST_ACCESS_KEY="$GARAGE_DEFAULT_ACCESS_KEY"
export MINIS3_TEST_SECRET_KEY="$GARAGE_DEFAULT_SECRET_KEY"
python -m pytest tests/ -m 'live and not legacy' "$@"
