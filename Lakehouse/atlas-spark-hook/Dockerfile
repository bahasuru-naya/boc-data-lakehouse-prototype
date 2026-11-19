# Atlas Spark Hook - Captures Spark job lineage
FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    requests \
    kafka-python \
    pyspark==3.4.0 \
    python-json-logger

COPY spark_hook.py .

CMD ["python", "spark_hook.py"]