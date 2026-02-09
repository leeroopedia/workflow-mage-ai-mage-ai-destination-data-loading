#!/usr/bin/env python3
"""Validate a file of Singer messages without loading them to a target.

Reads Singer-protocol JSONL and checks that:
- Every line is valid JSON with a ``type`` field.
- SCHEMA messages contain valid JSON Schema definitions.
- RECORD messages conform to the most recently seen schema for their stream.
- STATE messages contain a ``value`` key.

Usage:
    python scripts/validate_messages.py examples/singer_messages.jsonl
    python scripts/validate_messages.py --strict examples/singer_messages.jsonl
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.validators.schema_validator import SchemaValidator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("file", help="Path to a JSONL file of Singer messages.")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit with non-zero status on the first validation error.",
    )
    args = parser.parse_args()

    validators: dict[str, SchemaValidator] = {}
    errors: list[str] = []
    line_count = 0
    record_count = 0
    schema_count = 0
    state_count = 0

    with open(args.file) as f:
        for line_number, line in enumerate(f, start=1):
            line_count += 1
            line = line.strip()
            if not line:
                continue

            try:
                msg = json.loads(line)
            except json.JSONDecodeError as e:
                err = f"Line {line_number}: Invalid JSON -- {e}"
                errors.append(err)
                logger.error(err)
                if args.strict:
                    sys.exit(1)
                continue

            msg_type = msg.get("type")
            if not msg_type:
                err = f"Line {line_number}: Missing 'type' field."
                errors.append(err)
                logger.error(err)
                if args.strict:
                    sys.exit(1)
                continue

            if msg_type == "SCHEMA":
                schema_count += 1
                stream = msg.get("stream")
                schema = msg.get("schema")
                if not stream or not schema:
                    err = f"Line {line_number}: SCHEMA missing 'stream' or 'schema'."
                    errors.append(err)
                    logger.error(err)
                else:
                    validators[stream] = SchemaValidator(schema)
                    logger.info("Registered schema for stream '%s'.", stream)

            elif msg_type == "RECORD":
                record_count += 1
                stream = msg.get("stream")
                record = msg.get("record")
                if stream and stream in validators and record:
                    record_errors = validators[stream].validate_record(record)
                    if record_errors:
                        for re_ in record_errors:
                            err = f"Line {line_number}: RECORD validation error for '{stream}': {re_}"
                            errors.append(err)
                            logger.error(err)
                            if args.strict:
                                sys.exit(1)

            elif msg_type == "STATE":
                state_count += 1
                if "value" not in msg:
                    err = f"Line {line_number}: STATE missing 'value'."
                    errors.append(err)
                    logger.error(err)

    # Summary
    logger.info("--- Validation Summary ---")
    logger.info("Lines processed: %d", line_count)
    logger.info("SCHEMA messages: %d", schema_count)
    logger.info("RECORD messages: %d", record_count)
    logger.info("STATE messages:  %d", state_count)
    logger.info("Errors found:    %d", len(errors))

    if errors:
        logger.warning("Validation completed with %d error(s).", len(errors))
        sys.exit(1)
    else:
        logger.info("All messages are valid.")


if __name__ == "__main__":
    main()
