# Superset + the driver that lets it talk to Spark (PyHive uses the Thrift protocol)
ARG SUPERSET_VERSION=6.1.0
FROM apache/superset:${SUPERSET_VERSION}

USER root

# Install the Spark driver into Superset's Python environment.
# Superset 6 uses "uv" and /app/.venv; if either is missing we fall back safely.
RUN set -e; \
    if [ -x /app/.venv/bin/python ]; then PY=/app/.venv/bin/python; \
    else PY="$(command -v python3 || command -v python)"; fi; \
    if command -v uv >/dev/null 2>&1; then \
        uv pip install --no-cache-dir --python "$PY" pyhive==0.7.0 thrift==0.16.0; \
    else \
        "$PY" -m pip install --no-cache-dir pyhive==0.7.0 thrift==0.16.0; \
    fi

COPY superset_config.py /app/pythonpath/superset_config.py
COPY entrypoint.sh /app/entrypoint-gsr.sh

# sed removes Windows line endings (CRLF), they would break the bash script
RUN sed -i 's/\r$//' /app/entrypoint-gsr.sh && chmod +x /app/entrypoint-gsr.sh

USER superset