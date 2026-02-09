#!/usr/bin/env python3
"""Run the Singer destination data-loading pipeline.

Reads Singer-protocol messages (SCHEMA, RECORD, STATE) from stdin or a
file and loads them into the configured target system.

Usage:
    # Read from stdin (pipe from a Singer source/tap):
    python scripts/run_destination.py --config config/pipeline_config.yaml

    # Read from a file of Singer messages:
    python scripts/run_destination.py --config config/pipeline_config.yaml \\
        --input examples/singer_messages.jsonl

    # Write state to a file instead of stdout:
    python scripts/run_destination.py --config config/pipeline_config.yaml \\
        --input examples/singer_messages.jsonl \\
        --state-file /tmp/state_output.json

    # Use the JSONL file exporter instead of console:
    python scripts/run_destination.py --config config/pipeline_config.yaml \\
        --input examples/singer_messages.jsonl \\
        --exporter jsonl --output-dir /tmp/loaded_data

    # Test the target connection only:
    python scripts/run_destination.py --config config/pipeline_config.yaml \\
        --test-connection
"""

import argparse
import logging
import sys
from pathlib import Path

# Allow running from the repo root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.exporters.console_exporter import ConsoleExporter
from src.exporters.jsonl_exporter import JsonlFileExporter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def build_config(args: argparse.Namespace) -> dict:
    """Build a config dict from CLI arguments and config file."""
    import yaml

    config: dict = {}
    if args.config:
        with open(args.config) as f:
            config = yaml.safe_load(f) or {}

    if args.output_dir:
        config["output_dir"] = args.output_dir
    if args.batch_size:
        config["maximum_batch_size_mb"] = args.batch_size

    return config


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default=None,
        help="Path to YAML pipeline configuration file.",
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help="Path to a JSONL file of Singer messages (default: read stdin).",
    )
    parser.add_argument(
        "--state-file",
        type=str,
        default=None,
        help="Path to write state output (default: stdout).",
    )
    parser.add_argument(
        "--exporter",
        type=str,
        choices=["console", "jsonl"],
        default="console",
        help="Which exporter to use (default: console).",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=None,
        help="Output directory for JSONL exporter.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Maximum batch size in MB before flushing (default: 100).",
    )
    parser.add_argument(
        "--test-connection",
        action="store_true",
        help="Only test the target connection, then exit.",
    )
    args = parser.parse_args()

    config = build_config(args)

    # Select the exporter class
    exporter_cls = ConsoleExporter if args.exporter == "console" else JsonlFileExporter

    destination = exporter_cls(
        config=config,
        batch_processing=config.get("batch_processing", True),
        input_file_path=args.input,
        state_file_path=args.state_file,
        test_connection=args.test_connection,
    )

    logger.info("Starting destination data loading pipeline...")
    logger.info("Exporter: %s", args.exporter)
    logger.info("Batch processing: %s", destination.batch_processing)

    destination.process(sys.stdin.buffer)

    logger.info("Pipeline completed successfully.")


if __name__ == "__main__":
    main()
