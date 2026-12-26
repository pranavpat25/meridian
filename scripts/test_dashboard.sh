#!/usr/bin/env bash
# Run the dashboard tests and a production build in a Node container.
# Run from the repo root: scripts/test_dashboard.sh
set -eu
docker run --rm -v "$PWD/dashboard":/app -w /app node:22-alpine \
    sh -c "npm ci --silent && npm test && npm run build"
