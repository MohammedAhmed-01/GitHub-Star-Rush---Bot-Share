# Superset + the driver that lets it talk to Spark (PyHive uses the Thrift protocol)
ARG SUPERSET_VERSION=6.1.0
FROM apache/superset:${SUPERSET_VERSION}

USER root

# Install the Spark driver into Superset's Python environment (/app/.venv).
# Superset 6 uses "uv"; if it is missing we fall back to plain pip.
RUN . /app/.venv/bin/activate && \
    (uv pip install --no-cache-dir pyhive==0.7.0 thrift==0.16.0 \
     || pip install --no-cache-dir pyhive==0.7.0 thrift==0.16.0)

COPY superset_config.py /app/pythonpath/superset_config.py
COPY entrypoint.sh /app/entrypoint-gsr.sh

# sed removes Windows line endings (CRLF), they would break the bash script
RUN sed -i 's/\r$//' /app/entrypoint-gsr.sh && chmod +x /app/entrypoint-gsr.sh

USER superset