#!/usr/bin/env python3
"""
Atlas Trino Hook - Captures Trino query execution and sends lineage to Atlas
"""
import os
import json
import time
import logging
import threading
from datetime import datetime
from typing import Dict, Any, Optional
import requests
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError

# Configuration
ATLAS_SERVER_URL = os.getenv("ATLAS_SERVER_URL", "http://atlas:21000")
ATLAS_USERNAME = os.getenv("ATLAS_USERNAME", "admin")
ATLAS_PASSWORD = os.getenv("ATLAS_PASSWORD", "AtlasAdmin2026!")
TRINO_CATALOG = os.getenv("TRINO_CATALOG", "hive")
TRINO_SCHEMA = os.getenv("TRINO_SCHEMA", "bronze")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "trino_query_events")
KAFKA_OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "ATLAS_LINEAGE")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("atlas-trino-hook")

class AtlasTrinoHook:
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
                retries=3,
                max_in_flight_requests_per_connection=1
            )
            logger.info("Kafka producer initialized")
        except Exception as e:
            logger.warning(f"Kafka producer init failed: {e}")

    def create_process_entity(self, query_id: str, query_text: str, user: str,
                              input_tables: list, output_tables: list,
                              start_time: int, end_time: int) -> Dict[str, Any]:
        """Create Atlas process entity for Trino query"""
        process = {
            "typeName": "trino_query",
            "attributes": {
                "name": f"trino_query_{query_id}",
                "qualifiedName": f"trino_query_{query_id}@boc_hadoop",
                "queryId": query_id,
                "queryText": query_text[:10000],  # Truncate long queries
                "queryUser": user,
                "catalog": TRINO_CATALOG,
                "schema": TRINO_SCHEMA,
                "startTime": start_time,
                "endTime": end_time,
                "durationMs": end_time - start_time,
                "inputTables": input_tables,
                "outputTables": output_tables
            },
            "classifications": []
        }
        return process

    def send_to_atlas(self, entity: Dict[str, Any]) -> bool:
        """Send entity to Atlas REST API"""
        url = f"{ATLAS_SERVER_URL}/api/atlas/v2/entity/bulk"
        payload = {
            "entities": [entity]
        }
        try:
            response = self.session.post(url, json=payload, timeout=30)
            if response.status_code in (200, 201):
                logger.info(f"Entity sent to Atlas: {entity['attributes']['qualifiedName']}")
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

    def parse_query_lineage(self, query_text: str) -> tuple:
        """Simple SQL parser to extract input/output tables"""
        import re
        query_upper = query_text.upper()

        # Extract tables from FROM/JOIN clauses (input)
        from_pattern = r'\b(FROM|JOIN)\s+([`\w.]+)'
        input_tables = []
        for match in re.finditer(from_pattern, query_upper):
            table = match.group(2).strip('`')
            if '.' in table and not table.startswith('SYSTEM'):
                input_tables.append(table.lower())

        # Extract tables from INSERT INTO/CREATE TABLE AS (output)
        output_tables = []
        insert_pattern = r'\b(INSERT\s+INTO|CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?|WITH\s+\w+\s+AS)\s+([`\w.]+)'
        for match in re.finditer(insert_pattern, query_upper):
            table = match.group(2).strip('`')
            if '.' in table:
                output_tables.append(table.lower())

        return list(set(input_tables)), list(set(output_tables))

    def process_query_event(self, event: Dict[str, Any]):
        """Process a Trino query event"""
        query_id = event.get("queryId", f"q_{int(time.time() * 1000)}")
        query_text = event.get("query", "")
        user = event.get("user", "unknown")
        start_time = event.get("startTime", int(time.time() * 1000))
        end_time = event.get("endTime", int(time.time() * 1000))

        # Parse lineage
        input_tables, output_tables = self.parse_query_lineage(query_text)

        # Create process entity
        process = self.create_process_entity(
            query_id=query_id,
            query_text=query_text,
            user=user,
            input_tables=input_tables,
            output_tables=output_tables,
            start_time=start_time,
            end_time=end_time
        )

        # Send to Atlas
        self.send_to_atlas(process)

        # Also send to Kafka for downstream processing
        self.send_to_kafka(KAFKA_OUTPUT_TOPIC, query_id, {
            "queryId": query_id,
            "user": user,
            "inputTables": input_tables,
            "outputTables": output_tables,
            "timestamp": end_time
        })

    def run_kafka_consumer(self):
        """Consume query events from Kafka"""
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id="atlas-trino-hook",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=True
        )

        logger.info(f"Starting Kafka consumer on topic: {KAFKA_TOPIC}")
        for message in consumer:
            try:
                self.process_query_event(message.value)
            except Exception as e:
                logger.error(f"Error processing event: {e}")

    def run_polling_mode(self):
        """Poll Trino API for completed queries (alternative to Kafka)"""
        trino_url = os.getenv("TRINO_URL", "http://trino:8080")
        logger.info("Starting Trino polling mode")

        while True:
            try:
                # This would need Trino's query history API
                # For now, sleep and log
                time.sleep(60)
            except Exception as e:
                logger.error(f"Polling error: {e}")
                time.sleep(30)

def main():
    hook = AtlasTrinoHook()

    # Choose mode based on environment
    mode = os.getenv("HOOK_MODE", "kafka")

    if mode == "kafka":
        hook.run_kafka_consumer()
    else:
        hook.run_polling_mode()

if __name__ == "__main__":
    main()