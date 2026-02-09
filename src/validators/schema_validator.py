"""JSON Schema validation wrapper for Singer RECORD messages.

This module encapsulates the Draft 4 JSON Schema validation that is
applied to each incoming record before it is passed to the export layer.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from jsonschema import Draft4Validator, ValidationError

logger = logging.getLogger(__name__)


class SchemaValidator:
    """Validate records against a registered JSON Schema.

    Args:
        schema: A JSON Schema dictionary describing the expected
            record structure.

    Example::

        validator = SchemaValidator(schema_dict)
        errors = validator.validate_record(record)
        if errors:
            print("Validation failed:", errors)
    """

    def __init__(self, schema: Dict[str, Any]) -> None:
        self._schema = schema
        self._validator = Draft4Validator(schema)

    @property
    def schema(self) -> Dict[str, Any]:
        """Return the underlying JSON Schema dictionary."""
        return self._schema

    def validate_record(self, record: Dict[str, Any]) -> List[str]:
        """Validate a single record against the schema.

        Args:
            record: The record dictionary to validate.

        Returns:
            A list of validation error messages. Empty if valid.
        """
        errors: List[str] = []
        for error in self._validator.iter_errors(record):
            errors.append(f"{'.'.join(str(p) for p in error.absolute_path)}: {error.message}")
        return errors

    def is_valid(self, record: Dict[str, Any]) -> bool:
        """Check whether a record conforms to the schema.

        Args:
            record: The record dictionary to check.

        Returns:
            ``True`` if the record passes all validation checks.
        """
        return self._validator.is_valid(record)

    def validate_or_raise(self, record: Dict[str, Any]) -> None:
        """Validate a record, raising on the first error.

        Args:
            record: The record dictionary to validate.

        Raises:
            jsonschema.ValidationError: If the record is invalid.
        """
        self._validator.validate(record)
