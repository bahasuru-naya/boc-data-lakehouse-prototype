# Atlas Trino Hook - Captures Trino query lineage
FROM python:3.11-slim

WORKDIR /app

# Install dependencies
RUN pip install --no-cache-dir \
    requests \
    kafka-python \
    python-json-logger

# Copy hook script
COPY trino_hook.py .

# Run hook
CMD ["python", "trino_hook.py"]