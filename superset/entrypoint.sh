#!/bin/bash
# entrypoint.sh - prepares Superset (first start) and then runs the web server
set -e

superset db upgrade                      # create Superset's own small SQLite database
superset fab create-admin \
  --username "$SUPERSET_ADMIN_USER" --firstname Admin --lastname User \
  --email admin@example.com --password "$SUPERSET_ADMIN_PASSWORD" || true   # ok if it exists
superset init                            # create roles and permissions

exec /app/docker/entrypoints/run-server.sh   # start the web server on port 8088