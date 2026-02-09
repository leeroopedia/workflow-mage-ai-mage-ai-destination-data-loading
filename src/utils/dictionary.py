"""Dictionary utility functions for record and state manipulation."""

from typing import Any, Dict, Iterable


def merge_dict(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Deep-merge *override* into *base*, returning a new dictionary.

    For nested dicts the merge is recursive; all other types are
    replaced by the value from *override*.

    Args:
        base: The base dictionary.
        override: Dictionary whose values take priority.

    Returns:
        A new dictionary containing the merged result.
    """
    result = base.copy()
    for key, value in override.items():
        if (
            key in result
            and isinstance(result[key], dict)
            and isinstance(value, dict)
        ):
            result[key] = merge_dict(result[key], value)
        else:
            result[key] = value
    return result


def extract(record: Dict[str, Any], keys: Iterable[str]) -> Dict[str, Any]:
    """Return a new dict containing only the specified *keys* from *record*.

    Args:
        record: Source dictionary.
        keys: Keys to keep.

    Returns:
        Filtered dictionary.
    """
    key_set = set(keys)
    return {k: v for k, v in record.items() if k in key_set}
