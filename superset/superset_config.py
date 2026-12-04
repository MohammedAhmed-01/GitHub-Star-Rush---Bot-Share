# superset_config.py - small settings file for Superset
import os

SECRET_KEY = os.getenv("SUPERSET_SECRET_KEY", "change-me")   # signs the login cookies
APP_NAME = "GitHub Star Rush"

# Local demo settings (do NOT use these in production)
WTF_CSRF_ENABLED = False        # lets our setup script call the REST API easily
TALISMAN_ENABLED = False        # no extra browser security headers

# Dashboard auto-refresh choices: [seconds, label]
DASHBOARD_AUTO_REFRESH_INTERVALS = [
    [5, "5 seconds"], [10, "10 seconds"], [30, "30 seconds"], [60, "1 minute"],
]

FEATURE_FLAGS = {
    "DASHBOARD_CROSS_FILTERS": True,
}

# Let the dashboard banner use HTML with inline styles (colours, gradient, rounded chips).
# Without this Superset removes the "style" attribute and the banner looks like plain text.
HTML_SANITIZATION = True
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {"*": ["style", "className"]},
    "tagNames": ["style"],
}

# Our own colour palette ("GSR"). The dashboard charts use it, so every chart looks the same.
EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    {
        "id": "gsrColors",
        "description": "GitHub Star Rush palette",
        "label": "GSR palette",
        "isDefault": False,
        "colors": [
            "#4F46E5", "#F59E0B", "#10B981", "#EF4444", "#0EA5E9",
            "#8B5CF6", "#EC4899", "#14B8A6", "#F97316", "#64748B",
        ],
    }
]

# Look of the whole Superset UI (Superset 6 theme tokens; older versions simply ignore it)
THEME_DEFAULT = {
    "token": {
        "colorPrimary": "#4F46E5",
        "colorLink": "#4F46E5",
        "borderRadius": 10,
        "fontFamily": "Inter, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif",
    }
}

# Note: Superset does not cache chart data by default (NullCache),
# so every refresh asks Spark again. Nothing to configure here.