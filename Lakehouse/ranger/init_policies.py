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

    def wait_for_ranger(self, max_retries=30):
        """Wait for Ranger to be ready"""
        for i in range(max_retries):
            try:
                resp = self.session.get(f"{RANGER_URL}/service/xusers/secure/users", timeout=10)
                if resp.status_code == 200:
                    logger.info("Ranger is ready")
                    return True
            except Exception as e:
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
                "jdbc.driverClassName": "org.apache.hive.jdbc.HiveDriver",
                "jdbc.url": "jdbc:hive2://hive-metastore:9083/;transportMode=http;httpPath=cliservice",
                "jdbc.user": "hive",
                "jdbc.password": "hive",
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
        """Create or update a policy"""
        policy["service"] = self.service_name
        policy["serviceType"] = "hive"

        # Check if policy exists
        resp = self.session.get(f"{RANGER_URL}/service/public/v2/api/policy", params={"serviceName": self.service_name, "policyName": policy["name"]})
        existing_policies = resp.json() if resp.status_code == 200 else []

        if existing_policies:
            policy_id = existing_policies[0]["id"]
            policy["id"] = policy_id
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
        """Build policies from access matrix"""
        policies = []

        # Admin - full access
        policies.append({
            "name": "boc_admin_all_access",
            "policyType": 0,
            "priority": 0,
            "isEnabled": True,
            "description": "Admin full access to all databases/tables",
            "resources": {
                "database": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": True}
            },
            "policyItems": [{
                "accesses": [
                    {"type": "select", "isAllowed": True},
                    {"type": "insert", "isAllowed": True},
                    {"type": "update", "isAllowed": True},
                    {"type": "delete", "isAllowed": True},
                    {"type": "create", "isAllowed": True},
                    {"type": "drop", "isAllowed": True},
                    {"type": "alter", "isAllowed": True},
                    {"type": "index", "isAllowed": True},
                    {"type": "lock", "isAllowed": True},
                    {"type": "all", "isAllowed": True}
                ],
                "users": ["admin"],
                "groups": ["admin"],
                "conditions": [],
                "delegateAdmin": True
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
            "dataMaskPolicyItems": [],
            "rowFilterPolicyItems": []
        })

        # Data Engineer - bronze, silver, gold with write
        policies.append({
            "name": "boc_data_engineer_readwrite",
            "policyType": 0,
            "priority": 10,
            "isEnabled": True,
            "description": "Data Engineer read/write access to bronze, silver, gold",
            "resources": {
                "database": {"values": ["bronze", "silver", "gold", "audit"], "isExcludes": False, "isRecursive": True},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": True}
            },
            "policyItems": [{
                "accesses": [
                    {"type": "select", "isAllowed": True},
                    {"type": "insert", "isAllowed": True},
                    {"type": "update", "isAllowed": True},
                    {"type": "create", "isAllowed": True},
                    {"type": "drop", "isAllowed": True},
                    {"type": "alter", "isAllowed": True}
                ],
                "users": ["data_engineer"],
                "groups": ["data_engineer"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
            "dataMaskPolicyItems": [
                {
                    "accesses": [{"type": "select", "isAllowed": True}],
                    "users": ["data_engineer"],
                    "groups": ["data_engineer"],
                    "dataMaskInfo": {
                        "dataMaskType": "MASK",
                        "conditionExpr": "1=1"
                    },
                    "resource": {
                        "database": {"values": ["*"], "isExcludes": False},
                        "table": {"values": ["*"], "isExcludes": False},
                        "column": {"values": ["nic", "mobile", "name", "card_token", "auth_code", "bin", "last4"], "isExcludes": False}
                    }
                }
            ],
            "rowFilterPolicyItems": []
        })

        # Analyst - gold only, read with masking
        policies.append({
            "name": "boc_analyst_gold_read",
            "policyType": 0,
            "priority": 20,
            "isEnabled": True,
            "description": "Analyst read access to gold layer with PII masking",
            "resources": {
                "database": {"values": ["gold"], "isExcludes": False, "isRecursive": True},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": True}
            },
            "policyItems": [{
                "accesses": [{"type": "select", "isAllowed": True}],
                "users": ["analyst"],
                "groups": ["analyst"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
            "dataMaskPolicyItems": [
                {
                    "accesses": [{"type": "select", "isAllowed": True}],
                    "users": ["analyst"],
                    "groups": ["analyst"],
                    "dataMaskInfo": {
                        "dataMaskType": "MASK",
                        "conditionExpr": "1=1"
                    },
                    "resource": {
                        "database": {"values": ["gold"], "isExcludes": False},
                        "table": {"values": ["*"], "isExcludes": False},
                        "column": {"values": ["nic", "mobile", "name", "card_token", "auth_code", "bin", "last4"], "isExcludes": False}
                    }
                }
            ],
            "rowFilterPolicyItems": []
        })

        # Risk Officer - gold + fraud_aml silver
        policies.append({
            "name": "boc_risk_officer_read",
            "policyType": 0,
            "priority": 30,
            "isEnabled": True,
            "description": "Risk Officer read access to gold and fraud_aml silver",
            "resources": {
                "database": {"values": ["gold", "silver"], "isExcludes": False, "isRecursive": True},
                "table": {"values": ["*", "fraud_aml*"], "isExcludes": False, "isRecursive": True},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": True}
            },
            "policyItems": [{
                "accesses": [{"type": "select", "isAllowed": True}],
                "users": ["risk_officer"],
                "groups": ["risk_officer"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
            "dataMaskPolicyItems": [
                {
                    "accesses": [{"type": "select", "isAllowed": True}],
                    "users": ["risk_officer"],
                    "groups": ["risk_officer"],
                    "dataMaskInfo": {
                        "dataMaskType": "MASK",
                        "conditionExpr": "1=1"
                    },
                    "resource": {
                        "database": {"values": ["gold", "silver"], "isExcludes": False},
                        "table": {"values": ["*"], "isExcludes": False},
                        "column": {"values": ["nic", "mobile", "name", "card_token"], "isExcludes": False}
                    }
                }
            ],
            "rowFilterPolicyItems": []
        })

        # Data Steward - metadata access
        policies.append({
            "name": "boc_data_steward_metadata",
            "policyType": 0,
            "priority": 40,
            "isEnabled": True,
            "description": "Data Steward metadata and governance access",
            "resources": {
                "database": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": True}
            },
            "policyItems": [{
                "accesses": [
                    {"type": "select", "isAllowed": True},
                    {"type": "create", "isAllowed": True},
                    {"type": "drop", "isAllowed": True}
                ],
                "users": ["data_steward"],
                "groups": ["data_steward"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
            "dataMaskPolicyItems": [
                {
                    "accesses": [{"type": "select", "isAllowed": True}],
                    "users": ["data_steward"],
                    "groups": ["data_steward"],
                    "dataMaskInfo": {
                        "dataMaskType": "MASK",
                        "conditionExpr": "1=1"
                    },
                    "resource": {
                        "database": {"values": ["*"], "isExcludes": False},
                        "table": {"values": ["*"], "isExcludes": False},
                        "column": {"values": ["nic", "mobile", "name", "card_token", "auth_code", "bin", "last4"], "isExcludes": False}
                    }
                }
            ],
            "rowFilterPolicyItems": []
        })

        # Data User - gold read only
        policies.append({
            "name": "boc_data_user_gold_read",
            "policyType": 0,
            "priority": 50,
            "isEnabled": True,
            "description": "Basic data user read access to gold layer",
            "resources": {
                "database": {"values": ["gold"], "isExcludes": False, "isRecursive": True},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": True}
            },
            "policyItems": [{
                "accesses": [{"type": "select", "isAllowed": True}],
                "users": ["data_user"],
                "groups": ["data_user"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
            "dataMaskPolicyItems": [
                {
                    "accesses": [{"type": "select", "isAllowed": True}],
                    "users": ["data_user"],
                    "groups": ["data_user"],
                    "dataMaskInfo": {
                        "dataMaskType": "MASK",
                        "conditionExpr": "1=1"
                    },
                    "resource": {
                        "database": {"values": ["gold"], "isExcludes": False},
                        "table": {"values": ["*"], "isExcludes": False},
                        "column": {"values": ["nic", "mobile", "name", "card_token", "auth_code", "bin", "last4"], "isExcludes": False}
                    }
                }
            ],
            "rowFilterPolicyItems": []
        })

        # Auditor - read only all
        policies.append({
            "name": "boc_auditor_read_all",
            "policyType": 0,
            "priority": 60,
            "isEnabled": True,
            "description": "Auditor read-only access to all layers",
            "resources": {
                "database": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "table": {"values": ["*"], "isExcludes": False, "isRecursive": True},
                "column": {"values": ["*"], "isExcludes": False, "isRecursive": True}
            },
            "policyItems": [{
                "accesses": [{"type": "select", "isAllowed": True}],
                "users": ["auditor"],
                "groups": ["auditor"],
                "conditions": []
            }],
            "denyPolicyItems": [],
            "allowExceptions": [],
            "denyExceptions": [],
            "dataMaskPolicyItems": [
                {
                    "accesses": [{"type": "select", "isAllowed": True}],
                    "users": ["auditor"],
                    "groups": ["auditor"],
                    "dataMaskInfo": {
                        "dataMaskType": "MASK",
                        "conditionExpr": "1=1"
                    },
                    "resource": {
                        "database": {"values": ["*"], "isExcludes": False},
                        "table": {"values": ["*"], "isExcludes": False},
                        "column": {"values": ["nic", "mobile", "name", "card_token", "auth_code", "bin", "last4"], "isExcludes": False}
                    }
                }
            ],
            "rowFilterPolicyItems": []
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