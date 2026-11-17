import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "SupersetBOC2026SecretKey!")

SQLALCHEMY_DATABASE_URI = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg2://boc_user:BocLake2026!@postgres:5432/boc_lakehouse"
)

WTF_CSRF_ENABLED = True
WTF_CSRF_TIME_LIMIT = 60 * 60 * 24 * 365

SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SECURE = False
SESSION_COOKIE_SAMESITE = "Lax"

TALISMAN_ENABLED = False

FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "ALERT_REPORTS": False,
    "THUMBNAILS": False,
    "LISTVIEWS_DEFAULT_CARD_VIEW": False,
}

# Memory-conscious settings
ROW_LIMIT = 10000
VIZ_ROW_LIMIT = 10000
SUPERSET_WEBSERVER_TIMEOUT = 60
SUPERSET_WEBSERVER_ADDRESS = "0.0.0.0"
SUPERSET_WEBSERVER_PORT = 8088

# Reduce worker memory usage
SUPERSET_WORKERS = 1
SUPERSET_CELERY_WORKERS = 0

# Cache (use simple in-memory cache to avoid Redis dependency)
CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
}

# Database connection pool — keep small to save memory
SQLALCHEMY_POOL_SIZE = 2
SQLALCHEMY_MAX_OVERFLOW = 2
SQLALCHEMY_POOL_TIMEOUT = 30
