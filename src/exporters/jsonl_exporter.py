"""JSONL file exporter -- writes loaded records to newline-delimited JSON files.

Each stream is written to a separate ``.jsonl`` file inside the configured
output directory.  This exporter is useful for staging data on disk before
bulk-loading into a warehouse or object store.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict, List, Optional

from src.destination.base import Destination

logger = logging.getLogger(__name__)


class JsonlFileExporter(Destination):
    """Destination that writes each stream's records to a JSONL file.

    Config keys:

    * ``output_dir`` (str) -- directory for output files (default ``"output"``).

    Example::

        target = JsonlFileExporter(
            config={"output_dir": "/tmp/loaded_data"},
            batch_processing=True,
        )
        target.process(sys.stdin.buffer)
    """

    def test_connection(self) -> None:
        """Ensure the output directory is writable."""
        output_dir = self.config.get("output_dir", "output")
        os.makedirs(output_dir, exist_ok=True)
        logger.info("Output directory ready: %s", output_dir)

    def export_batch_data(
        self,
        record_data: List[Dict[str, Any]],
        stream: str,
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Append records for *stream* to ``<output_dir>/<stream>.jsonl``.

        Args:
            record_data: Batch of validated records.
            stream: Stream name (used as file name).
            tags: Optional logging context.
        """
        output_dir = self.config.get("output_dir", "output")
        os.makedirs(output_dir, exist_ok=True)
        file_path = os.path.join(output_dir, f"{stream}.jsonl")

        logger.info(
            "Appending %d records for stream '%s' to %s.",
            len(record_data),
            stream,
            file_path,
        )

        with open(file_path, "a") as f:
            for entry in record_data:
                record = entry.get("record", entry)
                f.write(json.dumps(record, default=str) + "\n")
