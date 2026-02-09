"""Record-level utility functions for column naming and metadata injection."""

import re
from collections.abc import MutableMapping
from datetime import datetime, timezone
from typing import Any, Dict, List, Union

INTERNAL_COLUMN_CREATED_AT = "_mage_created_at"
INTERNAL_COLUMN_UPDATED_AT = "_mage_updated_at"


def clean_column_name(column_name: str, lower_case: bool = True) -> str:
    """Normalise a column name by lowering case and replacing non-word chars.

    Args:
        column_name: Raw column name.
        lower_case: Whether to convert to lower case.

    Returns:
        The cleaned column name.
    """
    if lower_case:
        column_name = column_name.lower()
    return re.sub(r"\W", "_", column_name)


def flatten_record(
    d: Dict[str, Any],
    parent_key: str = "",
    sep: str = "__",
) -> Dict[str, Any]:
    """Flatten a nested dictionary into a single-level dict using *sep* as delimiter.

    Args:
        d: Dictionary to flatten.
        parent_key: Prefix for the flattened keys.
        sep: Separator between parent and child key.

    Returns:
        Flattened dictionary.
    """
    items: List[tuple] = []
    for k, v in d.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, MutableMapping):
            items.extend(flatten_record(v, new_key, sep=sep).items())
        else:
            items.append((new_key, str(v) if isinstance(v, list) else v))
    return dict(items)


def update_record_with_internal_columns(record: Dict[str, Any]) -> Dict[str, Any]:
    """Inject internal timestamp columns into a record.

    Args:
        record: The record dictionary to update.

    Returns:
        The record with ``_mage_created_at`` and ``_mage_updated_at`` set.
    """
    curr_time = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    record[INTERNAL_COLUMN_CREATED_AT] = curr_time
    record[INTERNAL_COLUMN_UPDATED_AT] = curr_time
    return record
