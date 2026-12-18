"""Constants for the Exchange Calendar integration."""
from datetime import timedelta

DOMAIN = "exchange_calendar"

# Authentication types
AUTH_TYPE_NTLM = "ntlm"
AUTH_TYPE_BASIC = "basic"
AUTH_TYPE_OAUTH2 = "oauth2"
AUTH_TYPE_CBA = "cba"

# Configuration keys (stored in config_entry.data)
CONF_AUTH_TYPE = "auth_type"
CONF_SERVER = "server"
CONF_EMAIL = "email"
CONF_USERNAME = "username"
CONF_PASSWORD = "password"
CONF_DOMAIN = "domain"
CONF_CLIENT_ID = "client_id"
CONF_CLIENT_SECRET = "client_secret"
CONF_TENANT_ID = "tenant_id"
CONF_CERT_PATH = "cert_path"
CONF_KEY_PATH = "key_path"
CONF_ALLOW_INSECURE_SSL = "allow_insecure_ssl"

# Options keys (stored in config_entry.options)
CONF_DAYS_TO_FETCH = "days_to_fetch"
CONF_MAX_EVENTS = "max_events"
CONF_UPDATE_INTERVAL = "update_interval"
CONF_READ_ONLY = "read_only"
CONF_CALENDARS = "calendars"
# Optional custom User-Agent for EWS connections. exchangelib only supports a
# process-wide value, so this applies to every EWS connection in the HA instance.
CONF_USERAGENT = "useragent"

# Sentinel key for the mailbox's default (primary) calendar. Used both as the
# coordinator data key and as the stored selection value so that the default
# calendar entity can keep its original unique_id for backward compatibility.
DEFAULT_CALENDAR_KEY = "__default__"

# Defaults (aligned with MMM-Exchange where applicable)
DEFAULT_DAYS_TO_FETCH = 30
DEFAULT_MAX_EVENTS = 50
DEFAULT_ALLOW_INSECURE_SSL = False
DEFAULT_UPDATE_INTERVAL = 5  # minutes
DEFAULT_READ_ONLY = False

# Caps applied when converting events for the HA calendar UI. Oversized
# subjects/bodies coming from Exchange can break the frontend.
MAX_SUMMARY_LENGTH = 255
MAX_DESCRIPTION_LENGTH = 4000

# Platforms
PLATFORMS = ["calendar"]

# Minimum update interval
MIN_UPDATE_INTERVAL = timedelta(minutes=1)

# How often the past segment of the event cache (the earlier days of the
# current month view) is re-fetched. It rarely changes, so it is refreshed
# less often than the upcoming events; a day change or a change made from
# Home Assistant triggers a re-fetch as well.
PAST_SEGMENT_REFRESH = timedelta(minutes=30)
