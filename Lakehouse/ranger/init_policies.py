#!/usr/bin/env python3
"""
Ranger Policy Initialization Script for BOC Data Lakehouse
Creates policies based on governance/access_matrix.yaml
"""
import os
import json
import time
import logging
import requests
from typing import Dict, List, Any

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ranger-init")

RANGER_URL = os.getenv("RANGER_URL", "http://localhost:6080")
RANGER_USER = os.getenv("RANGER_USER", "admin")
RANGER_PASSWORD = os.getenv("RANGER_PASSWORD", "RangerAdmin2026!")

class RangerPolicyManager:
    def __init__(self):
        self.session = requests.Session()
        self.session.auth = (RANGER_USER, RANGER_PASSWORD)
        self.session.headers.update({"Content-Type": "application/json", "Accept": "application/json"})
        self.service_name = "boc_hadoop"
        self.service_id = None

    def wait_for_ranger(self, max_retries=40):
        """Wait for Ranger to be ready"""
        for i in range(max_retries):
            try:
                resp = self.session.get(f"{RANGER_URL}/service/xusers/users?pageSize=1", timeout=10)
                if resp.status_code == 200:
                    logger.info("Ranger is ready")
                    return True
                if resp.status_code == 401:
                    logger.warning("Ranger responded 401 Unauthorized (check RANGER_USER/RANGER_PASSWORD); retrying (%d/%d)", i + 1, max_retries)
            except Exception:
                logger.info(f"Waiting for Ranger... ({i+1}/{max_retries})")
            time.sleep(5)
        raise Exception("Ranger not ready after maximum retries")

    def create_service(self):
        """Create Hadoop SQL service"""
        service_def = {
            "name": self.service_name,
            "type": "hive",
            "description": "BOC Hadoop SQL Service",
            "configs": {
                "username": "hive",
                "password": "hive",
                "jdbc.driverClassName": "org.apache.hive.jdbc.HiveDriver",
                "jdbc.url": "jdbc:hive2://hive-metastore:9083/;transportMode=http;httpPath=cliservice",
                "commonNameForCertificate": "",
                "ranger.plugin.audit.filters": ""
            },
            "tagService": "",
            "policyVersion": 1
        }

        # Check if service exists
        resp = self.session.get(f"{RANGER_URL}/service/public/v2/api/service/name/{self.service_name}")
        if resp.status_code == 200:
            self.service_id = resp.json()["id"]
            logger.info(f"Service '{self.service_name}' already exists (ID: {self.service_id})")
            return

        resp = self.session.post(f"{RANGER_URL}/service/public/v2/api/service", json=service_def)
        if resp.status_code in (200, 201):
            self.service_id = resp.json()["id"]
            logger.info(f"Created service '{self.service_name}' (ID: {self.service_id})")
        else:
            logger.error(f"Failed to create service: {resp.status_code} - {resp.text}")
            raise Exception("Service creation failed")

    def create_policy(self, policy: Dict[str, Any]):
        """Create or update a policy, merging cleanly if a matching-resource policy exists"""
        policy["service"] = self.service_name
        policy["serviceType"] = "hive"

        resp = self.session.get(f"{RANGER_URL}/service/public/v2/api/policy", params={"serviceName": self.service_name})
        all_policies = resp.json() if resp.status_code == 200 and isinstance(resp.json(), list) else []

        def resource_key(res):
            return tuple(
                (k, tuple(sorted(v.get("values", []))), bool(v.get("isExcludes", False)))
                for k, v in sorted((res or {}).items())
            )

        existing = next((p for p in all_policies if p.get("name") == policy["name"]), None)
        if existing is None:
            target_rk = resource_key(policy.get("resources"))
            existing = next(
                (
                    p for p in all_policies
                    if p.get("policyType", 0) == policy.get("policyType", 0)
                    and resource_key(p.get("resources")) == target_rk
                ),
                None,
            )

        if existing:
            policy_id = existing["id"]
            policy["id"] = policy_id
            # Preserve existing name if updating a built-in default policy
            if existing.get("name") != policy["name"]:
                policy["name"] = existing["name"]
            resp = self.session.put(f"{RANGER_URL}/service/public/v2/api/policy/{policy_id}", json=policy)
            action = "Updated"
        else:
            resp = self.session.post(f"{RANGER_URL}/service/public/v2/api/policy", json=policy)
            action = "Created"

        if resp.status_code in (200, 201):
            logger.info(f"{action} policy: {policy['name']}")
        else:
            logger.error(f"Failed to {action.lower()} policy {policy['name']}: {resp.status_code} - {resp.text}")

    def build_policies(self) -> List[Dict[str, Any]]:
        """Build access and data-masking policies from access matrix"""
        policies = []

        # All databases/tables/columns (*/*/*): admin, data_steward, auditor + hive/{OWNER}
        policies.append({
            "name": "all - database, table, column",
            "policyType": 0,
            "priority": 0,
            "isEnabled": True,
            "description": "Global access for hive, owner, admin, data_steward, and auditor",
            "resources": {
                "database": {"values": ["*"], "isExcludes": False, "isRecursive": False},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": False},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": False}
            },
            "policyItems": [
                {
                    "accesses": [
                        {"type": "select", "isAllowed": True},
                        {"type": "update", "isAllowed": True},
                        {"type": "create", "isAllowed": True},
                        {"type": "drop", "isAllowed": True},
                        {"type": "alter", "isAllowed": True},
                        {"type": "index", "isAllowed": True},
                        {"type": "lock", "isAllowed": True},
                        {"type": "all", "isAllowed": True},
                        {"type": "read", "isAllowed": True},
                        {"type": "write", "isAllowed": True}
                    ],
                    "users": ["hive", "admin"],
                    "groups": ["admin"],
                    "conditions": [],
                    "delegateAdmin": True
                },
                {
                    "accesses": [{"type": "all", "isAllowed": True}],
                    "users": ["{OWNER}"],
                    "groups": [],
                    "conditions": [],
                    "delegateAdmin": True
                },
                {
                    "accesses": [
                        {"type": "select", "isAllowed": True},
                        {"type": "create", "isAllowed": True},
                        {"type": "drop", "isAllowed": True},
                        {"type": "read", "isAllowed": True}
                    ],
                    "users": ["data_steward"],
                    "groups": ["data_steward"],
                    "conditions": []
                },
                {
                    "accesses": [
                        {"type": "select", "isAllowed": True},
                        {"type": "read", "isAllowed": True}
                    ],
                    "users": ["auditor"],
                    "groups": ["auditor"],
                    "conditions": []
                }
            ],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
        })

        # Data Engineer - bronze, silver, gold, audit with write
        policies.append({
            "name": "boc_data_engineer_readwrite",
            "policyType": 0,
            "priority": 10,
            "isEnabled": True,
            "description": "Data Engineer read/write access to bronze, silver, gold",
            "resources": {
                "database": {"values": ["bronze", "silver", "gold", "audit"], "isExcludes": False, "isRecursive": False},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": False},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": False}
            },
            "policyItems": [{
                "accesses": [
                    {"type": "select", "isAllowed": True},
                    {"type": "update", "isAllowed": True},
                    {"type": "create", "isAllowed": True},
                    {"type": "drop", "isAllowed": True},
                    {"type": "alter", "isAllowed": True},
                    {"type": "read", "isAllowed": True},
                    {"type": "write", "isAllowed": True}
                ],
                "users": ["data_engineer"],
                "groups": ["data_engineer"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
        })

        # Analyst & Data User - gold only
        policies.append({
            "name": "boc_analyst_gold_read",
            "policyType": 0,
            "priority": 20,
            "isEnabled": True,
            "description": "Analyst and Data User read access to gold layer",
            "resources": {
                "database": {"values": ["gold"], "isExcludes": False, "isRecursive": False},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": False},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": False}
            },
            "policyItems": [{
                "accesses": [{"type": "select", "isAllowed": True}, {"type": "read", "isAllowed": True}],
                "users": ["analyst"],
                "groups": ["analyst", "data_user"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
        })

        # Risk Officer - gold + fraud_aml silver
        policies.append({
            "name": "boc_risk_officer_read",
            "policyType": 0,
            "priority": 30,
            "isEnabled": True,
            "description": "Risk Officer read access to gold and fraud_aml silver",
            "resources": {
                "database": {"values": ["gold", "silver"], "isExcludes": False, "isRecursive": False},
                "table": {"values": ["*", "fraud_aml*"], "isExcludes": False, "isRecursive": False},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": False}
            },
            "policyItems": [{
                "accesses": [{"type": "select", "isAllowed": True}, {"type": "read", "isAllowed": True}],
                "users": ["risk_officer"],
                "groups": ["risk_officer"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
        })

        # Dedicated PII Data-Masking Policy (policyType=1)
        policies.append({
            "name": "boc_pii_column_masking",
            "policyType": 1,
            "priority": 10,
            "isEnabled": True,
            "description": "Mask PII/PCI columns for non-admin roles",
            "resources": {
                "database": {"values": ["*"], "isExcludes": False, "isRecursive": False},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": False},
                "column": {"values": ["nic", "mobile", "name", "card_token", "auth_code", "bin", "last4"], "isExcludes": False, "isRecursive": False}
            },
            "dataMaskPolicyItems": [
                {
                    "accesses": [{"type": "select", "isAllowed": True}],
                    "users": ["data_engineer", "analyst", "risk_officer", "data_steward", "auditor"],
                    "groups": ["data_engineer", "analyst", "risk_officer", "data_steward", "data_user", "auditor"],
                    "dataMaskInfo": {"dataMaskType": "MASK"}
                }
            ],
        })

        return policies

    def run(self):
        logger.info("Initializing Ranger policies for BOC Data Lakehouse...")
        self.wait_for_ranger()
        self.create_service()

        policies = self.build_policies()
        for policy in policies:
            self.create_policy(policy)

        logger.info("Ranger policy initialization complete!")


if __name__ == "__main__":
    manager = RangerPolicyManager()
    manager.run()