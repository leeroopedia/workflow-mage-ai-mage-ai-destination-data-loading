"""State manager for persisting and loading Singer bookmark state.

The ``StateManager`` handles reading a previous state file (for resumable
loads) and writing the latest state after each successful batch drain.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, Optional

from src.utils.dictionary import merge_dict

logger = logging.getLogger(__name__)


class StateManager:
    """Read, merge, and persist Singer state bookmarks.

    Args:
        state_file_path: Path to the state JSON file. If ``None``,
            state is emitted to stdout only.

    Example::

        mgr = StateManager("/tmp/state.json")
        previous = mgr.load()
        # ... process records ...
        mgr.save({"bookmarks": {"users": {"updated_at": "2024-01-01"}}})
    """

    def __init__(self, state_file_path: Optional[str] = None) -> None:
        self._state_file_path = state_file_path
        self._current_state: Dict[str, Any] = {}

    @property
    def current_state(self) -> Dict[str, Any]:
        """Return the most recently saved state."""
        return self._current_state

    def load(self) -> Dict[str, Any]:
        """Load state from the configured file.

        Returns:
            The loaded state dictionary, or an empty dict if the file
            does not exist.
        """
        if not self._state_file_path:
            return {}

        path = Path(self._state_file_path)
        if not path.exists():
            logger.info("No existing state file found at %s.", self._state_file_path)
            return {}

        with open(path) as f:
            content = f.read().strip()
            if not content:
                return {}
            state = json.loads(content)
            self._current_state = state
            logger.info("Loaded state from %s.", self._state_file_path)
            return state

    def save(self, state: Dict[str, Any]) -> None:
        """Persist *state* to the configured file and update internal state.

        Args:
            state: The state dictionary to persist.
        """
        self._current_state = state

        if not self._state_file_path:
            logger.debug("No state file path configured; state not written to file.")
            return

        with open(self._state_file_path, "w") as f:
            f.write(json.dumps(state) + "\n")
        logger.info("State saved to %s.", self._state_file_path)

    def merge_bookmarks(
        self,
        existing: Dict[str, Any],
        incoming: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Deep-merge incoming bookmark values into existing bookmarks.

        Args:
            existing: Previously accumulated bookmarks.
            incoming: New bookmark values from a STATE message.

        Returns:
            Merged bookmarks dictionary.
        """
        merged: Dict[str, Any] = {}
        for k, v in existing.items():
            merged[k] = v
        for k, v in incoming.items():
            if k in merged and isinstance(v, dict) and isinstance(merged[k], dict):
                merged[k] = merge_dict(merged[k], v)
            else:
                merged[k] = v
        return merged
