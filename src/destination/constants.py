"""Constants used throughout the destination data-loading pipeline.

These mirror the Singer specification message keys and the Mage integrations
column-type vocabulary so that the rest of the codebase can rely on a single
source of truth.
"""

# ── Column types (JSON Schema vocabulary) ──────────────────────────
COLUMN_FORMAT_DATETIME = "date-time"

COLUMN_TYPE_ARRAY = "array"
COLUMN_TYPE_BOOLEAN = "boolean"
COLUMN_TYPE_INTEGER = "integer"
COLUMN_TYPE_NULL = "null"
COLUMN_TYPE_NUMBER = "number"
COLUMN_TYPE_OBJECT = "object"
COLUMN_TYPE_STRING = "string"

# ── Internal metadata columns ──────────────────────────────────────
DATETIME_COLUMN_SCHEMA = {"format": "date-time", "type": ["null", "string"]}

INTERNAL_COLUMN_CREATED_AT = "_mage_created_at"
INTERNAL_COLUMN_UPDATED_AT = "_mage_updated_at"

INTERNAL_COLUMN_SCHEMA = {
    INTERNAL_COLUMN_CREATED_AT: DATETIME_COLUMN_SCHEMA,
    INTERNAL_COLUMN_UPDATED_AT: DATETIME_COLUMN_SCHEMA,
}

# ── Stream override settings ───────────────────────────────────────
STREAM_OVERRIDE_SETTINGS_KEY = "_streams"
STREAM_OVERRIDE_SETTINGS_COLUMNS_KEY = "columns"
STREAM_OVERRIDE_SETTINGS_PARTITION_KEYS_KEY = "partition_keys"

# ── Singer message keys ────────────────────────────────────────────
KEY_BOOKMARK_PROPERTIES = "bookmark_properties"
KEY_DISABLE_COLUMN_TYPE_CHECK = "disable_column_type_check"
KEY_KEY_PROPERTIES = "key_properties"
KEY_PARTITION_KEYS = "partition_keys"
KEY_RECORD = "record"
KEY_REPLICATION_METHOD = "replication_method"
KEY_SCHEMA = "schema"
KEY_STREAM = "stream"
KEY_TYPE = "type"
KEY_UNIQUE_CONFLICT_METHOD = "unique_conflict_method"
KEY_UNIQUE_CONSTRAINTS = "unique_constraints"
KEY_VALUE = "value"
KEY_VERSION = "version"

# ── Singer message types ───────────────────────────────────────────
TYPE_ACTIVATE_VERSION = "ACTIVATE_VERSION"
TYPE_LOG = "LOG"
TYPE_RECORD = "RECORD"
TYPE_SCHEMA = "SCHEMA"
TYPE_STATE = "STATE"

# ── Batch size ─────────────────────────────────────────────────────
MAXIMUM_BATCH_SIZE_MB = 100

# ── Replication methods ────────────────────────────────────────────
REPLICATION_METHOD_FULL_TABLE = "FULL_TABLE"
REPLICATION_METHOD_INCREMENTAL = "INCREMENTAL"
REPLICATION_METHOD_LOG_BASED = "LOG_BASED"

# ── Unique conflict methods ────────────────────────────────────────
UNIQUE_CONFLICT_METHOD_IGNORE = "IGNORE"
UNIQUE_CONFLICT_METHOD_UPDATE = "UPDATE"
