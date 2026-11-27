# BOC Superset Configuration with Keycloak OIDC Integration
import os
from flask_appbuilder.security.manager import AUTH_OAUTH
from superset.security import SupersetSecurityManager

# ========================================================================
# DATABASE
# ========================================================================
SQLALCHEMY_DATABASE_URI = os.getenv(
    "SQLALCHEMY_DATABASE_URI",
    "postgresql+psycopg2://boc_user:BocLake2026!@postgres:5432/boc_lakehouse"
)

# ========================================================================
# SECURITY & AUTHENTICATION
# ========================================================================
SECRET_KEY = os.getenv("SUPERSET_SECRET_KEY", "SupersetBOC2026SecretKey!")

# Enable OIDC Authentication
AUTH_TYPE = AUTH_OAUTH
AUTH_USER_REGISTRATION = True
AUTH_USER_REGISTRATION_ROLE = "Gamma"

# Keycloak OIDC Configuration
OIDC_CLIENT_ID = os.getenv("SUPERSET_OIDC_CLIENT_ID", "superset")
OIDC_CLIENT_SECRET = os.getenv("SUPERSET_OIDC_CLIENT_SECRET", "superset-secret-2026")
OAUTH_PROVIDERS = [
    {
        "name": "keycloak",
        "token_key": "access_token",
        "icon": "fa-key",
        "remote_app": {
            "client_id": OIDC_CLIENT_ID,
            "client_secret": OIDC_CLIENT_SECRET,
            "api_base_url": "http://keycloak:8080/realms/boc/",
            "access_token_url": "http://keycloak:8080/realms/boc/protocol/openid-connect/token",
            "authorize_url": "http://localhost:8182/realms/boc/protocol/openid-connect/auth",
            "issuer": "http://localhost:8182/realms/boc",
            "jwks_uri": "http://keycloak:8080/realms/boc/protocol/openid-connect/certs",
            "client_kwargs": {
                "scope": "openid profile email"
            },
        }
    }
]

# Map Keycloak roles to Superset roles
AUTH_ROLES_MAPPING = {
    "admin": ["Admin"],
    "data_engineer": ["Admin", "Alpha", "Gamma"],
    "analyst": ["Alpha", "Gamma"],
    "risk_officer": ["Alpha", "Gamma"],
    "data_steward": ["Alpha", "Gamma"],
    "data_user": ["Gamma"],
    "auditor": ["Gamma"]
}

# Custom role permissions
AUTH_ROLES_SYNC_AT_LOGIN = True


class BOCSecurityManager(SupersetSecurityManager):
    def __init__(self, appbuilder):
        super().__init__(appbuilder)
        remote = self.oauth_remotes.get("keycloak")
        if remote:
            remote.server_metadata.update({
                "issuer": "http://localhost:8182/realms/boc",
                "jwks_uri": "http://keycloak:8080/realms/boc/protocol/openid-connect/certs",
                "userinfo_endpoint": "http://keycloak:8080/realms/boc/protocol/openid-connect/userinfo",
            })

    def auth_user_oauth(self, userinfo):
        # Prefer the existing Superset account when Keycloak's username differs
        # but its email claim matches that account.
        if userinfo.get("email") and userinfo.get("username"):
            user = self.find_user(username=userinfo["username"])
            if not user:
                user = self.find_user(email=userinfo["email"])
                if user:
                    userinfo["username"] = user.username
        return super().auth_user_oauth(userinfo)

    def get_oauth_user_info(self, provider, resp):
        if provider == "keycloak":
            response = self.appbuilder.sm.oauth_remotes[provider].get(
                "http://keycloak:8080/realms/boc/protocol/openid-connect/userinfo"
            )
            response.raise_for_status()
            user_info = response.json()
            username = (
                user_info.get("preferred_username")
                or user_info.get("email")
                or user_info.get("sub")
            )
            if not username:
                return {}
            role_keys = user_info.get("roles") or user_info.get("realm_access", {}).get("roles", [])
            return {
                "username": username,
                "first_name": user_info.get("given_name") or user_info.get("name") or username,
                "last_name": user_info.get("family_name", ""),
                "email": user_info.get("email", ""),
                "role_keys": role_keys,
            }
        return super().get_oauth_user_info(provider, resp)


CUSTOM_SECURITY_MANAGER = BOCSecurityManager

# ========================================================================
# FEATURE FLAGS
# ========================================================================
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "DASHBOARD_RBAC": True,
    "ENABLE_ADVANCED_DATA_TYPES": True,
    "LISTVIEWS_DEFAULT_CARD_VIEW": True,
    "EMBEDDED_SUPERSET": True,
    "ALERT_REPORTS": True,
    "DASHBOARD_NATIVE_FILTERS_SET": True,
    "ENABLE_EXPLORE_JSON_CSRF_PROTECTION": False,
    "ENABLE_DND_WITH_CLICK_UX": True,
    "VERSIONED_EXPORT": True,
    "DASHBOARD_VIRTUALIZATION": True,
}

# ========================================================================
# CACHE CONFIGURATION
# ========================================================================
CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "superset_",
}

DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "superset_data_",
}

FILTER_STATE_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 3600,
    "CACHE_KEY_PREFIX": "superset_filter_",
}

EXPLORE_FORM_DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "superset_explore_",
}

# ========================================================================
# SESSION & CSRF
# ========================================================================
SESSION_COOKIE_SECURE = False
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
PERMANENT_SESSION_LIFETIME = 3600

WTF_CSRF_ENABLED = True
WTF_CSRF_TIME_LIMIT = None

# ========================================================================
# EMAIL (for alerts/reports)
# ========================================================================
EMAIL_NOTIFICATIONS = True
SMTP_HOST = os.getenv("SMTP_HOST", "mail.boc.lk")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "")
SMTP_MAIL_FROM = os.getenv("SMTP_MAIL_FROM", "superset@boc.lk")
SMTP_STARTTLS = True
SMTP_SSL = False

# ========================================================================
# LOGGING
# ========================================================================
import logging
from logging.config import dictConfig

dictConfig({
    "version": 1,
    "formatters": {
        "default": {
            "format": "[%(asctime)s] %(levelname)s in %(module)s: %(message)s",
        }
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "formatter": "default",
            "stream": "ext://sys.stdout",
        },
    },
    "root": {
        "level": "INFO",
        "handlers": ["console"]
    },
    "loggers": {
        "superset": {
            "level": "INFO",
            "handlers": ["console"],
            "propagate": False
        },
        "flask_appbuilder": {
            "level": "INFO",
            "handlers": ["console"],
            "propagate": False
        }
    }
})

# ========================================================================
# ROW LEVEL SECURITY (RLS)
# ========================================================================
ROW_LEVEL_SECURITY = True

# ========================================================================
# THUMBNAILS
# ========================================================================
THUMBNAIL_SELENIUM_USER = "admin"
THUMBNAIL_SELENIUM_PASSWORD = os.getenv("SUPERSET_ADMIN_PASSWORD", "admin")

# ========================================================================
# ALERT REPORTS
# ========================================================================
ALERT_REPORT_SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")

# ========================================================================
# CUSTOM SECURITY MANAGER (Optional - for advanced role mapping)
# ========================================================================
# from superset.security import SupersetSecurityManager
# from flask_appbuilder.security.manager import AUTH_OID
#
# class BOCSecurityManager(SupersetSecurityManager):
#     def get_user_roles(self, user):
#         roles = super().get_user_roles(user)
#         # Add custom role logic based on Keycloak claims
#         return roles
#
# SECURITY_MANAGER_CLASS = BOCSecurityManager

# ========================================================================
# QUERY & EXECUTION
# ========================================================================
SQL_MAX_ROW = 100000
SQLLAB_ASYNC_TIME_LIMIT_SEC = 3600
SQLLAB_TIMEOUT = 300
SUPERSET_WEBSERVER_TIMEOUT = 60

# ========================================================================
# PLUGINS & CUSTOMIZATION
# ========================================================================
APP_NAME = "BOC Data Platform"

# ========================================================================
# THRIFT (for Presto/Trino)
# ========================================================================
THRIFT_TRANSPORT = "buffered"
THRIFT_PROTOCOL = "binary"