# superset_config.py - small settings file for Superset
import os

SECRET_KEY = os.getenv("SUPERSET_SECRET_KEY", "change-me")   # signs the login cookies
APP_NAME = "GitHub Star Rush"

# Local demo settings (do NOT use these in production)
WTF_CSRF_ENABLED = False        # lets our setup script call the REST API easily
TALISMAN_ENABLED = False        # no extra browser security headers

# Dashboard auto-refresh choices (seconds)
DASHBOARD_AUTO_REFRESH_INTERVALS = [
    [5, "5 seconds"], [10, "10 seconds"], [30, "30 seconds"], [60, "1 minute"],
]

FEATURE_FLAGS = {
    "DASHBOARD_CROSS_FILTERS": True,
}
# # Real time: never cache chart data, so every refresh asks Spark again
# DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
# CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}