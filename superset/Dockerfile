# Superset + the driver that lets it talk to Spark (PyHive uses the Thrift protocol)
FROM apache/superset:4.0.2

USER root
RUN pip install --no-cache-dir pyhive==0.7.0 thrift==0.16.0
COPY superset_config.py /app/pythonpath/superset_config.py
COPY entrypoint.sh /app/entrypoint-gsr.sh
RUN chmod +x /app/entrypoint-gsr.sh
USER superset
