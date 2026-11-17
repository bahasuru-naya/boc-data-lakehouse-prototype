FROM python:3.11-slim

WORKDIR /app

# Copy all source simulator files
COPY . /app

# Ensure landing dir exists
RUN mkdir -p /data/landing

EXPOSE 8090

# Standard library only, no pip dependencies needed
CMD ["python", "server.py", "--host", "0.0.0.0", "--port", "8090", "--lake", "/data/landing"]
