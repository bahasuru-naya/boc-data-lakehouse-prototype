#!/usr/bin/env python3
"""
Idempotently synchronize critical OIDC client redirect URIs and protocol mappers
into an existing Keycloak 'boc' realm via Keycloak Admin REST API.
Preserves all existing users (including manually created users) and passwords.
"""
import os
import json
import logging
import urllib.request
import urllib.parse
import urllib.error

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] keycloak-sync: %(message)s",
)
log = logging.getLogger("keycloak-sync")

KEYCLOAK_URL = os.getenv("KEYCLOAK_INTERNAL_URL", "http://keycloak:8080").rstrip("/")
KEYCLOAK_ADMIN = os.getenv("KEYCLOAK_ADMIN", "admin")
KEYCLOAK_ADMIN_PASSWORD = os.getenv("KEYCLOAK_ADMIN_PASSWORD", "KeycloakBOC2026!")
REALM = os.getenv("KEYCLOAK_REALM", "boc")


def _request(method: str, path: str, token: str = None, data=None, form: bool = False):
    url = f"{KEYCLOAK_URL}{path}"
    headers = {}
    body = None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if data is not None:
        if form:
            body = urllib.parse.urlencode(data).encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        else:
            body = json.dumps(data).encode("utf-8")
            headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else None


def get_admin_token() -> str:
    resp = _request(
        "POST",
        "/realms/master/protocol/openid-connect/token",
        data={
            "grant_type": "password",
            "client_id": "admin-cli",
            "username": KEYCLOAK_ADMIN,
            "password": KEYCLOAK_ADMIN_PASSWORD,
        },
        form=True,
    )
    return resp["access_token"]


def ensure_mapper(mappers: list, mapper_def: dict) -> bool:
    for existing in mappers:
        if existing.get("name") == mapper_def["name"] or (
            existing.get("config", {}).get("claim.name")
            == mapper_def.get("config", {}).get("claim.name")
            and existing.get("protocolMapper") == mapper_def.get("protocolMapper")
        ):
            # Ensure access.token.claim and id.token.claim are enabled
            cfg = existing.setdefault("config", {})
            changed = False
            for k, v in mapper_def.get("config", {}).items():
                if cfg.get(k) != v:
                    cfg[k] = v
                    changed = True
            return changed
    mappers.append(mapper_def)
    return True


def sync_trino_client(token: str):
    clients = _request("GET", f"/admin/realms/{REALM}/clients?clientId=trino", token=token)
    if not clients:
        log.warning("Keycloak client 'trino' not found in realm '%s'", REALM)
        return
    trino = clients[0]
    changed = False

    desired_redirects = ["https://localhost:8085/oauth2/callback", "https://localhost:8085/*"]
    current_redirects = set(trino.get("redirectUris") or [])
    if not set(desired_redirects).issubset(current_redirects) or "http://localhost:8085/*" in current_redirects:
        merged = [u for u in (trino.get("redirectUris") or []) if u != "http://localhost:8085/*"]
        for u in desired_redirects:
            if u not in merged:
                merged.append(u)
        trino["redirectUris"] = merged
        changed = True

    desired_origins = ["https://localhost:8085"]
    if not set(desired_origins).issubset(set(trino.get("webOrigins") or [])):
        trino["webOrigins"] = list(set(trino.get("webOrigins") or []) | set(desired_origins))
        changed = True

    mappers = trino.setdefault("protocolMappers", [])
    username_mapper = {
        "name": "trino-username",
        "protocol": "openid-connect",
        "protocolMapper": "oidc-usermodel-property-mapper",
        "consentRequired": False,
        "config": {
            "userinfo.token.claim": "true",
            "user.attribute": "username",
            "id.token.claim": "true",
            "access.token.claim": "true",
            "claim.name": "preferred_username",
            "jsonType.label": "String",
        },
    }
    roles_mapper = {
        "name": "trino-realm-roles",
        "protocol": "openid-connect",
        "protocolMapper": "oidc-usermodel-realm-role-mapper",
        "consentRequired": False,
        "config": {
            "multivalued": "true",
            "userinfo.token.claim": "true",
            "id.token.claim": "true",
            "access.token.claim": "true",
            "claim.name": "roles",
            "jsonType.label": "String",
        },
    }
    if ensure_mapper(mappers, username_mapper):
        changed = True
    if ensure_mapper(mappers, roles_mapper):
        changed = True

    if changed:
        _request("PUT", f"/admin/realms/{REALM}/clients/{trino['id']}", token=token, data=trino)
        log.info("Updated Keycloak client 'trino' redirect URIs and OIDC claim mappers")
    else:
        log.info("Keycloak client 'trino' is already up to date")


def sync_client_scopes(token: str):
    scopes = _request("GET", f"/admin/realms/{REALM}/client-scopes", token=token) or []
    scope_map = {s["name"]: s for s in scopes}

    desired = {
        "profile": [
            {
                "name": "username",
                "protocol": "openid-connect",
                "protocolMapper": "oidc-usermodel-property-mapper",
                "consentRequired": False,
                "config": {
                    "userinfo.token.claim": "true",
                    "user.attribute": "username",
                    "id.token.claim": "true",
                    "access.token.claim": "true",
                    "claim.name": "preferred_username",
                    "jsonType.label": "String",
                },
            }
        ],
        "email": [
            {
                "name": "email",
                "protocol": "openid-connect",
                "protocolMapper": "oidc-usermodel-property-mapper",
                "consentRequired": False,
                "config": {
                    "userinfo.token.claim": "true",
                    "user.attribute": "email",
                    "id.token.claim": "true",
                    "access.token.claim": "true",
                    "claim.name": "email",
                    "jsonType.label": "String",
                },
            }
        ],
        "roles": [
            {
                "name": "realm roles",
                "protocol": "openid-connect",
                "protocolMapper": "oidc-usermodel-realm-role-mapper",
                "consentRequired": False,
                "config": {
                    "multivalued": "true",
                    "userinfo.token.claim": "true",
                    "id.token.claim": "true",
                    "access.token.claim": "true",
                    "claim.name": "roles",
                    "jsonType.label": "String",
                },
            }
        ],
    }

    for scope_name, mapper_list in desired.items():
        scope = scope_map.get(scope_name)
        if not scope:
            continue
        existing = _request(
            "GET",
            f"/admin/realms/{REALM}/client-scopes/{scope['id']}/protocol-mappers/models",
            token=token,
        ) or []
        for mapper_def in mapper_list:
            found = next(
                (m for m in existing if m.get("name") == mapper_def["name"]),
                None,
            )
            if not found:
                _request(
                    "POST",
                    f"/admin/realms/{REALM}/client-scopes/{scope['id']}/protocol-mappers/models",
                    token=token,
                    data=mapper_def,
                )
                log.info("Added '%s' mapper to client scope '%s'", mapper_def["name"], scope_name)


def sync_all():
    token = get_admin_token()
    sync_client_scopes(token)
    sync_trino_client(token)


if __name__ == "__main__":
    sync_all()
