# Superset + the driver that lets it talk to Spark (PyHive uses the Thrift protocol)
ARG SUPERSET_VERSION=6.1.0
FROM apache/superset:${SUPERSET_VERSION}

USER root
# Superset 6 keeps its Python packages in /app/.venv and installs them with uv
RUN . /app/.venv/bin/activate && uv pip install --no-cache-dir pyhive==0.7.0 thrift==0.16.0
COPY superset_config.py /app/pythonpath/superset_config.py
COPY entrypoint.sh /app/entrypoint-gsr.sh
RUN chmod +x /app/entrypoint-gsr.sh
USER superset