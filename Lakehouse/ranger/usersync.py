#!/usr/bin/env python3
"""
Lightweight Keycloak -> Apache Ranger User & Group Sync Daemon.
Syncs realm users and groups from Keycloak Admin API into Ranger REST API.
Runs inside the existing apache/ranger image with minimal RAM (~25 MB).
"""
import os
import time
import signal
import sys
import logging
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ranger-usersync: %(message)s",
)
log = logging.getLogger("ranger-usersync")

KEYCLOAK_URL = os.getenv("KEYCLOAK_INTERNAL_URL", "http://keycloak:8080").rstrip("/")
KEYCLOAK_ADMIN = os.getenv("KEYCLOAK_ADMIN", "admin")
KEYCLOAK_ADMIN_PASSWORD = os.getenv("KEYCLOAK_ADMIN_PASSWORD", "KeycloakBOC2026!")
KEYCLOAK_REALM = os.getenv("KEYCLOAK_REALM", "boc")

RANGER_URL = os.getenv("RANGER_URL", "http://ranger-admin:6080").rstrip("/")
RANGER_USER = os.getenv("RANGER_ADMIN_USER", "admin")
RANGER_PASSWORD = os.getenv("RANGER_ADMIN_PASSWORD", "RangerAdmin2026!")
SYNC_INTERVAL = int(os.getenv("SYNC_INTERVAL", "300"))

running = True


def _handle_signal(signum, _frame):
    global running
    log.info("Received signal %s, shutting down...", signum)
    running = False


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)


def get_keycloak_token() -> str:
    resp = requests.post(
        f"{KEYCLOAK_URL}/realms/master/protocol/openid-connect/token",
        data={
            "grant_type": "password",
            "client_id": "admin-cli",
            "username": KEYCLOAK_ADMIN,
            "password": KEYCLOAK_ADMIN_PASSWORD,
        },
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def fetch_keycloak_users_and_groups(kc_token: str):
    headers = {"Authorization": f"Bearer {kc_token}"}
    users_resp = requests.get(
        f"{KEYCLOAK_URL}/admin/realms/{KEYCLOAK_REALM}/users?max=200",
        headers=headers,
        timeout=15,
    )
    users_resp.raise_for_status()
    users = [
        u for u in users_resp.json()
        if u.get("enabled", True) and not u.get("username", "").startswith("service-account-")
    ]

    groups_resp = requests.get(
        f"{KEYCLOAK_URL}/admin/realms/{KEYCLOAK_REALM}/groups",
        headers=headers,
        timeout=15,
    )
    groups_resp.raise_for_status()
    groups = []

    def collect_groups(g_list):
        for g in g_list:
            groups.append(g["name"])
            if g.get("subGroups"):
                collect_groups(g["subGroups"])

    collect_groups(groups_resp.json())

    # Also include realm roles as Ranger group names so policies matching role/group names work
    roles_resp = requests.get(
        f"{KEYCLOAK_URL}/admin/realms/{KEYCLOAK_REALM}/roles",
        headers=headers,
        timeout=15,
    )
    roles_resp.raise_for_status()
    for r in roles_resp.json():
        name = r.get("name", "")
        if name and not name.startswith("default-roles-") and name not in ("offline_access", "uma_authorization"):
            if name not in groups:
                groups.append(name)

    return users, groups


def sync_once():
    session = requests.Session()
    session.auth = (RANGER_USER, RANGER_PASSWORD)
    session.headers.update({"Content-Type": "application/json", "Accept": "application/json"})

    # Check Ranger availability
    r_groups_resp = session.get(f"{RANGER_URL}/service/xusers/groups?pageSize=200", timeout=15)
    r_groups_resp.raise_for_status()
    existing_groups = {
        g["name"]: g for g in (r_groups_resp.json().get("vXGroups") or [])
    }

    r_users_resp = session.get(f"{RANGER_URL}/service/xusers/users?pageSize=200", timeout=15)
    r_users_resp.raise_for_status()
    existing_users = {
        u["name"]: u for u in (r_users_resp.json().get("vXUsers") or [])
    }

    kc_token = get_keycloak_token()
    kc_users, kc_groups = fetch_keycloak_users_and_groups(kc_token)

    created_groups = 0
    for gname in kc_groups:
        if gname not in existing_groups:
            resp = session.post(
                f"{RANGER_URL}/service/xusers/secure/groups",
                json={"name": gname, "description": f"Synced from Keycloak realm '{KEYCLOAK_REALM}'", "groupType": 1},
                timeout=15,
            )
            if resp.status_code in (200, 201):
                created_groups += 1
            else:
                log.warning("Failed creating group '%s': %s %s", gname, resp.status_code, resp.text[:150])

    created_users = 0
    for u in kc_users:
        uname = u.get("username")
        if not uname or uname in existing_users:
            continue
        payload = {
            "name": uname,
            "firstName": u.get("firstName") or uname,
            "lastName": u.get("lastName") or "User",
            "emailAddress": u.get("email") or f"{uname}@boc.lk",
            "password": os.getenv("RANGER_SYNCED_USER_DEFAULT_PWD", "BocUser2026!"),
            "userRoleList": ["ROLE_USER"],
            "status": 1,
        }
        resp = session.post(f"{RANGER_URL}/service/xusers/secure/users", json=payload, timeout=15)
        if resp.status_code == 400 and "email" in resp.text.lower() and payload["emailAddress"] != f"{uname}@boc.lk":
            payload["emailAddress"] = f"{uname}@boc.lk"
            resp = session.post(f"{RANGER_URL}/service/xusers/secure/users", json=payload, timeout=15)
        if resp.status_code in (200, 201):
            created_users += 1
        else:
            log.warning("Failed creating user '%s': %s %s", uname, resp.status_code, resp.text[:150])

    log.info(
        "Sync complete: keycloak_users=%d keycloak_groups=%d (created_users=%d, created_groups=%d)",
        len(kc_users), len(kc_groups), created_users, created_groups,
    )


def main():
    # Also ensure Keycloak OIDC client settings stay synced on startup
    try:
        sys.path.insert(0, "/opt/keycloak")
        import sync_realm
        sync_realm.sync_all()
    except Exception as exc:
        log.warning("Keycloak realm sync skipped or failed: %s", exc)

    while running:
        try:
            sync_once()
        except Exception as exc:
            log.error("UserSync cycle failed: %s", exc)
        for _ in range(max(1, SYNC_INTERVAL)):
            if not running:
                break
            time.sleep(1)


if __name__ == "__main__":
    main()
