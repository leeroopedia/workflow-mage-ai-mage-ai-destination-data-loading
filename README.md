# Destination Data Loading Pipeline

> Load extracted data into target systems using the Singer protocol with batch processing, schema validation, and checkpoint-based state management.

## Overview

### What is this?

A Python framework for building Singer-compatible destination connectors (targets). It reads Singer-protocol messages (SCHEMA, RECORD, STATE) from a source tap and loads the data into a target system -- such as a database, data warehouse, or file store -- with automatic JSON Schema validation and configurable batch accumulation.

### Why use this?

When moving data between systems via the Singer protocol, you need a reliable way to receive records, validate them against a schema, accumulate them into efficient batches, and persist state for resumable loads. Without a framework like this, you would have to manually parse Singer messages, implement batch buffering logic, handle schema registration, and track bookmark state -- all common boilerplate that this pipeline handles for you.

### When to use this?

Use this pipeline when you need to:
- Consume Singer-formatted output from any tap (source connector) and load it into a target system
- Validate incoming records against their declared JSON Schema before writing
- Batch records in memory and flush based on configurable size limits for efficient bulk operations
- Track state bookmarks so that interrupted loads can resume from the last checkpoint

**Example use cases:**
- Loading data from a Singer tap into a PostgreSQL or BigQuery warehouse
- Writing extracted records to JSONL files for downstream processing
- Building a custom destination connector for a proprietary data store
- Validating Singer message streams during pipeline development

---

## Quick Start

### Prerequisites

- Python 3.10+
- `jsonschema` and `pyyaml` packages

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-mage-ai-mage-ai-destination-data-loading.git
cd workflow-mage-ai-mage-ai-destination-data-loading
pip install -r requirements.txt
```

### Basic Usage

```bash
# Load example Singer messages and print records to console
python scripts/run_destination.py --input examples/singer_messages.jsonl

# Pipe from a Singer tap
my_singer_tap | python scripts/run_destination.py

# Write to JSONL files instead
python scripts/run_destination.py \
    --input examples/singer_messages.jsonl \
    --exporter jsonl \
    --output-dir /tmp/loaded_data

# Validate messages without loading
python scripts/validate_messages.py examples/singer_messages.jsonl
```

---

## Project Structure

```
workflow-mage-ai-mage-ai-destination-data-loading/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml        # Default pipeline configuration
├── src/
│   ├── __init__.py
│   ├── destination/                 # Core message processing pipeline
│   │   ├── __init__.py
│   │   ├── base.py                  # Destination base class (7-step pipeline)
│   │   └── constants.py             # Singer message keys, column types
│   ├── validators/                  # Schema validation layer
│   │   ├── __init__.py
│   │   └── schema_validator.py      # JSON Schema Draft 4 validator wrapper
│   ├── exporters/                   # Concrete target implementations
│   │   ├── __init__.py
│   │   ├── console_exporter.py      # Prints records to stdout (dev/debug)
│   │   └── jsonl_exporter.py        # Writes records to .jsonl files
│   ├── state/                       # Bookmark state persistence
│   │   ├── __init__.py
│   │   └── manager.py               # Load/save/merge state bookmarks
│   └── utils/                       # Shared utility functions
│       ├── __init__.py
│       ├── dictionary.py            # Deep merge, key extraction
│       └── records.py               # Column cleaning, record flattening
├── scripts/
│   ├── run_destination.py           # Main CLI entry point
│   └── validate_messages.py         # Message validation tool
├── examples/
│   └── singer_messages.jsonl        # Sample Singer messages for testing
└── tests/
    ├── __init__.py
    ├── test_destination.py          # Destination pipeline tests
    ├── test_validators.py           # Schema validator tests
    └── test_utils.py                # Utility function tests
```

**Why this structure?** The pipeline is an ETL data-loading system, so the code is organized by responsibility: `destination/` handles message ingestion and orchestration, `validators/` handles schema enforcement, `exporters/` provides pluggable target backends, `state/` manages checkpoint bookmarks, and `utils/` contains shared helpers. This separation lets you swap or extend any layer independently.

---

## Configuration

Configuration is loaded from a YAML file or passed directly as a Python dictionary.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `batch_processing` | Accumulate records into batches before export | `true` |
| `maximum_batch_size_mb` | Flush batch when accumulated bytes reach this limit (MB) | `100` |
| `state_file_path` | Path to write state output (`null` = stdout) | `null` |
| `output_dir` | Directory for JSONL exporter output files | `"output"` |
| `_streams.columns` | Static columns injected into every record | -- |
| `_streams.partition_keys` | Extra partition keys added per stream | -- |

### Example Config

```yaml
batch_processing: true
maximum_batch_size_mb: 100
target:
  type: "postgresql"
  host: "localhost"
  port: 5432
  database: "analytics"
  username: "loader"
  password: "secret"
  schema: "public"
```

---

## Detailed Usage

### Step-by-Step Pipeline Flow

The destination processes Singer messages through seven stages:

1. **Target Configuration** -- Load connection credentials, batch settings, and catalog.
2. **Singer Message Ingestion** -- Read JSONL lines from stdin or a file, dispatch by type.
3. **Schema Registration** -- Register stream schemas, build `Draft4Validator` instances, store key/bookmark properties.
4. **Record Validation & Batch Accumulation** -- Validate each record, coerce column types, and buffer in memory until the batch size limit is reached.
5. **Batch Export** -- Flush accumulated records to the target via `export_batch_data()`.
6. **State Management** -- Merge and emit bookmark state after each successful batch drain.
7. **Cleanup & Finalization** -- Drain remaining records, emit final state, release resources.

### Writing a Custom Exporter

Subclass `Destination` and implement two methods:

```python
from src.destination.base import Destination

class MyDatabaseTarget(Destination):
    def test_connection(self):
        # Verify the database is reachable
        ...

    def export_batch_data(self, record_data, stream, tags=None):
        # Write records to your target system
        for entry in record_data:
            record = entry["record"]
            # INSERT INTO stream_table ...
```

### CLI Options

```
python scripts/run_destination.py --help

Options:
  --config       Path to YAML config file
  --input        Path to JSONL Singer messages (default: stdin)
  --state-file   Path to write state output (default: stdout)
  --exporter     Target exporter: console | jsonl
  --output-dir   Output directory for JSONL exporter
  --batch-size   Max batch size in MB before flushing
  --test-connection  Only test target connectivity
```

---

## Development

### Running Tests

```bash
pip install -r requirements.txt
python -m pytest tests/ -v
```

### Code Style

The project uses type hints throughout and follows PEP 8 conventions. All modules include docstrings.

---

## References

- [Singer Specification](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md) -- The protocol this pipeline implements
- [Mage AI Integrations](https://github.com/mage-ai/mage-ai) -- Source implementation this workflow is derived from
- [Mage Integrations Documentation](https://docs.mage.ai/integrations/overview) -- Official Mage integration docs
- [JSON Schema Draft 4](https://json-schema.org/specification-links#draft-4) -- Validation standard used for records

---

## License

MIT
