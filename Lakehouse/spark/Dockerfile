FROM apache/spark:3.5.1-python3

USER root

# Install system tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl wget netcat-traditional && rm -rf /var/lib/apt/lists/*

# Download Delta + S3A + PostgreSQL JARs
RUN wget -q -P /opt/spark/jars/ \
    https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar \
    https://repo1.maven.org/maven2/io/delta/delta-storage/3.1.0/delta-storage-3.1.0.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar

# Install Python dependencies for the scheduler/jobs
RUN pip install --no-cache-dir \
    delta-spark==3.1.0 \
    pyspark==3.5.1 \
    apscheduler==3.10.4 \
    boto3==1.34.0 \
    psycopg2-binary==2.9.9

# Copy Spark conf and job files
COPY conf/ /opt/spark/conf/
COPY jobs/ /app/jobs/

WORKDIR /app

ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:$PYTHONPATH

USER spark
