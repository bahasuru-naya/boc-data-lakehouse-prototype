#!/usr/bin/env python3
"""
Atlas Spark Hook - Captures Spark job lineage and sends to Atlas
This runs as a sidecar that monitors Spark applications
"""
import os
import json
import time
import logging
import threading
from datetime import datetime
from typing import Dict, Any, List, Optional
import requests
from kafka import KafkaProducer, KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener

# Configuration
ATLAS_SERVER_URL = os.getenv("ATLAS_SERVER_URL", "http://atlas:21000")
ATLAS_USERNAME = os.getenv("ATLAS_USERNAME", "admin")
ATLAS_PASSWORD = os.getenv("ATLAS_PASSWORD", "AtlasAdmin2026!")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "spark_job_events")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("atlas-spark-hook")

class AtlasSparkHook:
    def __init__(self):
        self.session = requests.Session()
        self.session.auth = (ATLAS_USERNAME, ATLAS_PASSWORD)
        self.session.headers.update({"Content-Type": "application/json", "Accept": "application/json"})
        self.kafka_producer = None
        self._init_kafka()

    def _init_kafka(self):
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3
            )
            logger.info("Kafka producer initialized")
        except Exception as e:
            logger.warning(f"Kafka producer init failed: {e}")

    def create_spark_process_entity(self, app_id: str, app_name: str, user: str,
                                     input_datasets: List[str], output_datasets: List[str],
                                     start_time: int, end_time: int,
                                     spark_config: Dict[str, Any]) -> Dict[str, Any]:
        """Create Atlas process entity for Spark job"""
        process = {
            "typeName": "spark_process",
            "attributes": {
                "name": f"spark_{app_name}_{app_id}",
                "qualifiedName": f"spark_{app_name}_{app_id}@boc_hadoop",
                "appId": app_id,
                "appName": app_name,
                "sparkUser": user,
                "sparkMaster": SPARK_MASTER,
                "startTime": start_time,
                "endTime": end_time,
                "durationMs": end_time - start_time,
                "inputDatasets": input_datasets,
                "outputDatasets": output_datasets,
                "sparkConfig": json.dumps(spark_config)
            },
            "classifications": []
        }
        return process

    def send_to_atlas(self, entity: Dict[str, Any]) -> bool:
        """Send entity to Atlas REST API"""
        url = f"{ATLAS_SERVER_URL}/api/atlas/v2/entity/bulk"
        payload = {"entities": [entity]}
        try:
            response = self.session.post(url, json=payload, timeout=30)
            if response.status_code in (200, 201):
                logger.info(f"Spark job sent to Atlas: {entity['attributes']['qualifiedName']}")
                return True
            else:
                logger.error(f"Atlas API error: {response.status_code} - {response.text}")
                return False
        except Exception as e:
            logger.error(f"Failed to send to Atlas: {e}")
            return False

    def send_to_kafka(self, topic: str, key: str, value: Dict[str, Any]) -> bool:
        """Send event to Kafka"""
        if not self.kafka_producer:
            return False
        try:
            future = self.kafka_producer.send(topic, key=key, value=value)
            future.get(timeout=10)
            return True
        except Exception as e:
            logger.error(f"Kafka send failed: {e}")
            return False

    def extract_datasets_from_plan(self, logical_plan: str) -> tuple:
        """Extract input/output datasets from Spark logical plan"""
        import re
        inputs = []
        outputs = []

        # Look for data source references
        read_patterns = [
            r'ReadSchema:.*?(\w+\.\w+)',
            r'Relation\[.*?(\w+\.\w+)',
            r'FileSourceScan.*?(\w+\.\w+)',
            r'kafka.*?topic.*?(\w+)',
            r'jdbc.*?table.*?(\w+\.\w+)'
        ]

        write_patterns = [
            r'WriteToDataSourceV2.*?(\w+\.\w+)',
            r'InsertInto.*?(\w+\.\w+)',
            r'SaveIntoDataSourceCommand.*?(\w+\.\w+)'
        ]

        for pattern in read_patterns:
            matches = re.findall(pattern, logical_plan, re.IGNORECASE)
            inputs.extend(matches)

        for pattern in write_patterns:
            matches = re.findall(pattern, logical_plan, re.IGNORECASE)
            outputs.extend(matches)

        return list(set(inputs)), list(set(outputs))

    def process_spark_event(self, event: Dict[str, Any]):
        """Process a Spark job event"""
        app_id = event.get("appId", f"app_{int(time.time() * 1000)}")
        app_name = event.get("appName", "unknown")
        user = event.get("sparkUser", "unknown")
        start_time = event.get("startTime", int(time.time() * 1000))
        end_time = event.get("endTime", int(time.time() * 1000))
        logical_plan = event.get("logicalPlan", "")
        spark_config = event.get("sparkConfig", {})

        # Extract datasets
        input_datasets, output_datasets = self.extract_datasets_from_plan(logical_plan)

        # Create process entity
        process = self.create_spark_process_entity(
            app_id=app_id,
            app_name=app_name,
            user=user,
            input_datasets=input_datasets,
            output_datasets=output_datasets,
            start_time=start_time,
            end_time=end_time,
            spark_config=spark_config
        )

        # Send to Atlas
        self.send_to_atlas(process)

        # Also send to Kafka
        self.send_to_kafka(KAFKA_TOPIC, app_id, {
            "appId": app_id,
            "appName": app_name,
            "user": user,
            "inputDatasets": input_datasets,
            "outputDatasets": output_datasets,
            "timestamp": end_time
        })

    def run_kafka_consumer(self):
        """Consume Spark events from Kafka"""
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id="atlas-spark-hook",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=True
        )

        logger.info(f"Starting Kafka consumer on topic: {KAFKA_TOPIC}")
        for message in consumer:
            try:
                self.process_spark_event(message.value)
            except Exception as e:
                logger.error(f"Error processing Spark event: {e}")

    def run_spark_listener(self):
        """Run as Spark StreamingQueryListener (requires running in Spark cluster)"""
        logger.info("Spark listener mode requires running inside Spark cluster")
        # This would be implemented as a Spark listener JAR in production
        while True:
            time.sleep(60)

def main():
    hook = AtlasSparkHook()
    mode = os.getenv("HOOK_MODE", "kafka")

    if mode == "kafka":
        hook.run_kafka_consumer()
    elif mode == "spark_listener":
        hook.run_spark_listener()
    else:
        logger.info("Running in polling mode")
        while True:
            time.sleep(60)

if __name__ == "__main__":
    main()