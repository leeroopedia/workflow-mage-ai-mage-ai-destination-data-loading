"""Tests for the SchemaValidator class."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.validators.schema_validator import SchemaValidator


class TestSchemaValidator(unittest.TestCase):
    def setUp(self):
        self.schema = {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": "string"},
                "email": {"type": "string"},
            },
            "required": ["id", "name"],
        }
        self.validator = SchemaValidator(self.schema)

    def test_valid_record_passes(self):
        record = {"id": 1, "name": "Alice", "email": "alice@example.com"}
        self.assertTrue(self.validator.is_valid(record))
        self.assertEqual(self.validator.validate_record(record), [])

    def test_missing_required_field_fails(self):
        record = {"id": 1}  # missing 'name'
        self.assertFalse(self.validator.is_valid(record))
        errors = self.validator.validate_record(record)
        self.assertTrue(len(errors) > 0)

    def test_wrong_type_fails(self):
        record = {"id": "not_an_integer", "name": "Alice"}
        self.assertFalse(self.validator.is_valid(record))

    def test_validate_or_raise(self):
        from jsonschema import ValidationError
        record = {"id": 1}  # missing 'name'
        with self.assertRaises(ValidationError):
            self.validator.validate_or_raise(record)


if __name__ == "__main__":
    unittest.main()
