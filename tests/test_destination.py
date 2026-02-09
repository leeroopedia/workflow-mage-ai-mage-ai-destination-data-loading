"""Tests for the Destination base class and batch processing pipeline."""

import io
import json
import sys
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.destination.base import Destination


class StubDestination(Destination):
    """Minimal concrete destination for testing."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.exported_batches: List[dict] = []

    def test_connection(self) -> None:
        pass

    def export_batch_data(
        self,
        record_data: List[Dict[str, Any]],
        stream: str,
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.exported_batches.append({"stream": stream, "records": record_data})


def _make_input(lines: list[str]) -> io.BytesIO:
    """Build a BytesIO buffer from a list of JSON-serialisable dicts."""
    raw = "\n".join(json.dumps(line) if isinstance(line, dict) else line for line in lines)
    return io.BytesIO(raw.encode("utf-8"))


class TestSchemaRegistration(unittest.TestCase):
    def test_schema_is_registered(self):
        dest = StubDestination(config={}, batch_processing=True)
        buf = _make_input([
            {"type": "SCHEMA", "stream": "users", "schema": {
                "type": "object", "properties": {"id": {"type": "integer"}}
            }, "key_properties": ["id"]},
        ])
        dest.process(buf)
        self.assertIn("users", dest.schemas)
        self.assertIn("id", dest.schemas["users"]["properties"])

    def test_internal_columns_added(self):
        dest = StubDestination(config={}, batch_processing=True)
        buf = _make_input([
            {"type": "SCHEMA", "stream": "t", "schema": {
                "type": "object", "properties": {"x": {"type": "string"}}
            }, "key_properties": []},
        ])
        dest.process(buf)
        self.assertIn("_mage_created_at", dest.schemas["t"]["properties"])
        self.assertIn("_mage_updated_at", dest.schemas["t"]["properties"])


class TestRecordBatchProcessing(unittest.TestCase):
    def test_records_exported_in_batch(self):
        dest = StubDestination(config={}, batch_processing=True)
        buf = _make_input([
            {"type": "SCHEMA", "stream": "items", "schema": {
                "type": "object", "properties": {"id": {"type": "integer"}}
            }, "key_properties": ["id"]},
            {"type": "RECORD", "stream": "items", "record": {"id": 1}},
            {"type": "RECORD", "stream": "items", "record": {"id": 2}},
        ])
        dest.process(buf)
        self.assertEqual(len(dest.exported_batches), 1)
        self.assertEqual(dest.exported_batches[0]["stream"], "items")
        self.assertEqual(len(dest.exported_batches[0]["records"]), 2)

    def test_non_batch_mode_exports_immediately(self):
        dest = StubDestination(config={}, batch_processing=False)
        buf = _make_input([
            {"type": "SCHEMA", "stream": "items", "schema": {
                "type": "object", "properties": {"id": {"type": "integer"}}
            }, "key_properties": ["id"]},
            {"type": "RECORD", "stream": "items", "record": {"id": 1}},
            {"type": "RECORD", "stream": "items", "record": {"id": 2}},
        ])
        dest.process(buf)
        # Each record triggers a separate export + final batch set drain
        self.assertGreaterEqual(len(dest.exported_batches), 2)


class TestStateProcessing(unittest.TestCase):
    def test_state_emitted_to_stdout(self):
        dest = StubDestination(config={}, batch_processing=True)
        state_msg = {
            "type": "STATE",
            "stream": "items",
            "value": {"bookmarks": {"items": {"id": 10}}},
        }
        buf = _make_input([
            {"type": "SCHEMA", "stream": "items", "schema": {
                "type": "object", "properties": {"id": {"type": "integer"}}
            }, "key_properties": ["id"]},
            {"type": "RECORD", "stream": "items", "record": {"id": 1}},
            state_msg,
        ])

        captured = io.StringIO()
        with patch("sys.stdout", captured):
            dest.process(buf)

        output = captured.getvalue()
        self.assertIn("bookmarks", output)


if __name__ == "__main__":
    unittest.main()
