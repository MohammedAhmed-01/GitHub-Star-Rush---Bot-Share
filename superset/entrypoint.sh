#!/bin/bash
# entrypoint.sh - prepares Superset (first start) and then runs the web server
set -e

superset db upgrade            # create Superset's own small SQLite database
superset fab create-admin \
  --username "$SUPERSET_ADMIN_USER" --firstname Admin --lastname User \
  --email admin@example.com --password "$SUPERSET_ADMIN_PASSWORD" || true   # ok if it already exists
superset init                  # create roles and permissions

# Start the web server directly with gunicorn (does not depend on helper scripts of the image)
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --worker-class gthread --threads 4 \
  --timeout 120 --limit-request-line 0 --limit-request-field_size 0 \
  "superset.app:create_app()"