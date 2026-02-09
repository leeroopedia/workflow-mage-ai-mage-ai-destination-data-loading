"""Console exporter -- prints loaded records to stdout.

Useful for debugging and verifying the pipeline without writing to an
actual database or warehouse.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Optional

from src.destination.base import Destination

logger = logging.getLogger(__name__)


class ConsoleExporter(Destination):
    """A destination that writes records as JSON to stdout.

    This is primarily used for development and testing.  It validates
    incoming records just like any other destination but the export step
    simply prints them.

    Example::

        target = ConsoleExporter(
            config={"target": {"type": "console"}},
            batch_processing=True,
        )
        target.process(sys.stdin.buffer)
    """

    def test_connection(self) -> None:
        """No remote connection to test for console output."""
        logger.info("Console exporter -- connection test is a no-op.")

    def export_batch_data(
        self,
        record_data: List[Dict[str, Any]],
        stream: str,
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Print each record in the batch to stdout.

        Args:
            record_data: Batch of validated records.
            stream: Stream name.
            tags: Optional logging context.
        """
        logger.info(
            "Exporting %d records for stream '%s' to console.",
            len(record_data),
            stream,
        )
        for entry in record_data:
            record = entry.get("record", entry)
            print(json.dumps({"stream": stream, "record": record}, default=str))
