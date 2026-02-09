"""Destination base class implementing the Singer target data-loading pipeline.

This module provides the abstract ``Destination`` class that handles the
complete lifecycle of consuming Singer-protocol messages:

1. **Configuration** -- load config/catalog, initialise internal state.
2. **Message ingestion** -- read JSONL lines from stdin / file.
3. **Schema registration** -- build JSON-Schema validators per stream.
4. **Record validation & batch accumulation** -- validate, coerce types,
   and buffer records until the configured batch size is reached.
5. **Batch export** -- flush accumulated records to the target system
   (subclass implements ``export_batch_data``).
6. **State management** -- persist bookmark state for checkpoint recovery.
7. **Cleanup** -- drain remaining records and release resources.
"""

from __future__ import annotations

import ast
import io
import json
import logging
import os
import sys
import traceback
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional

import yaml
from jsonschema.validators import Draft4Validator

from src.destination.constants import (
    COLUMN_TYPE_ARRAY,
    COLUMN_TYPE_OBJECT,
    COLUMN_TYPE_STRING,
    INTERNAL_COLUMN_SCHEMA,
    KEY_BOOKMARK_PROPERTIES,
    KEY_DISABLE_COLUMN_TYPE_CHECK,
    KEY_KEY_PROPERTIES,
    KEY_PARTITION_KEYS,
    KEY_RECORD,
    KEY_REPLICATION_METHOD,
    KEY_SCHEMA,
    KEY_STREAM,
    KEY_TYPE,
    KEY_UNIQUE_CONFLICT_METHOD,
    KEY_UNIQUE_CONSTRAINTS,
    KEY_VALUE,
    KEY_VERSION,
    MAXIMUM_BATCH_SIZE_MB,
    STREAM_OVERRIDE_SETTINGS_COLUMNS_KEY,
    STREAM_OVERRIDE_SETTINGS_KEY,
    STREAM_OVERRIDE_SETTINGS_PARTITION_KEYS_KEY,
    TYPE_ACTIVATE_VERSION,
    TYPE_LOG,
    TYPE_RECORD,
    TYPE_SCHEMA,
    TYPE_STATE,
)
from src.utils.dictionary import extract, merge_dict

logger = logging.getLogger(__name__)


class Destination(ABC):
    """Abstract base class for Singer target destinations.

    Subclasses must implement:
    * ``test_connection()`` -- verify the target system is reachable.
    * ``export_batch_data(record_data, stream, tags)`` -- write a batch of
      validated records to the target.

    Example usage::

        class MyTarget(Destination):
            def test_connection(self) -> None:
                ...
            def export_batch_data(self, record_data, stream, tags=None):
                ...

        target = MyTarget(config=my_config, batch_processing=True)
        target.process(sys.stdin.buffer)
    """

    # ── Construction ────────────────────────────────────────────────

    def __init__(
        self,
        *,
        batch_processing: bool = False,
        catalog: Optional[Dict[str, Any]] = None,
        config: Optional[Dict[str, Any]] = None,
        config_file_path: Optional[str] = None,
        debug: bool = False,
        input_file_path: Optional[str] = None,
        log_to_stdout: bool = False,
        settings: Optional[Dict[str, Any]] = None,
        settings_file_path: Optional[str] = None,
        state_file_path: Optional[str] = None,
        test_connection: bool = False,
    ) -> None:
        """Initialise a Destination.

        Args:
            batch_processing: When ``True``, records are accumulated in
                memory and flushed in batches rather than exported one
                at a time.
            catalog: Pre-loaded Singer catalog dictionary.
            config: Target connection / processing configuration.
            config_file_path: Path to a JSON config file (alternative to
                passing *config* directly).
            debug: Enable verbose debug logging.
            input_file_path: Read Singer messages from a file instead of
                stdin.
            log_to_stdout: Emit log output to stdout.
            settings: Additional settings dictionary.
            settings_file_path: Path to a YAML settings file.
            state_file_path: File path for writing state output instead
                of stdout.
            test_connection: If ``True``, only validate connectivity and
                exit.
        """
        self._config = config
        self._settings = settings
        self.catalog = catalog
        self.batch_processing = batch_processing
        self.config_file_path = config_file_path
        self.debug = debug
        self.input_file_path = input_file_path
        self.log_to_stdout = log_to_stdout
        self.settings_file_path = settings_file_path
        self.state_file_path = state_file_path
        self.should_test_connection = test_connection

        # Per-stream registries -- populated during process()
        self.bookmark_properties: Dict[str, Any] = {}
        self.disable_column_type_check: Dict[str, bool] = {}
        self.key_properties: Dict[str, List[str]] = {}
        self.partition_keys: Dict[str, List[str]] = {}
        self.replication_methods: Dict[str, str] = {}
        self.schemas: Dict[str, Dict] = {}
        self.unique_conflict_methods: Dict[str, Optional[str]] = {}
        self.unique_constraints: Dict[str, Optional[List[str]]] = {}
        self.validators: Dict[str, Draft4Validator] = {}
        self.versions: Dict[str, Any] = {}

        self._streams_from_catalog: Optional[Dict[str, Dict]] = None

    # ── Config / settings properties ────────────────────────────────

    @property
    def config(self) -> Dict[str, Any]:
        """Return the resolved config dictionary."""
        if self._config is not None:
            return self._config
        if self.config_file_path:
            with open(self.config_file_path, "r") as f:
                self._config = json.load(f)
            return self._config
        if self._settings and self._settings.get("config"):
            return self._settings["config"]
        raise ValueError("Config and config file path are both missing.")

    @config.setter
    def config(self, value: Optional[Dict[str, Any]]) -> None:
        self._config = value

    @property
    def settings(self) -> Dict[str, Any]:
        """Return the resolved settings dictionary."""
        if self._settings:
            return self._settings
        if self.settings_file_path:
            with open(self.settings_file_path) as f:
                self._settings = yaml.safe_load(f.read())
            return self._settings
        return {}

    @settings.setter
    def settings(self, value: Optional[Dict[str, Any]]) -> None:
        self._settings = value

    @property
    def streams_from_catalog(self) -> Dict[str, Dict]:
        """Map stream IDs to their catalog entry dicts."""
        if self._streams_from_catalog is not None:
            return self._streams_from_catalog

        self._streams_from_catalog = {}
        if self.catalog and self.catalog.get("streams"):
            for stream_dict in self.catalog["streams"]:
                stream_id = (
                    stream_dict.get("tap_stream_id") or stream_dict.get("stream")
                )
                self._streams_from_catalog[stream_id] = stream_dict
        return self._streams_from_catalog

    @property
    def streams_override_settings(self) -> Dict[str, Any]:
        """Return per-stream override settings from config."""
        return self.config.get(STREAM_OVERRIDE_SETTINGS_KEY, {})

    # ── Abstract / hook methods ─────────────────────────────────────

    @abstractmethod
    def test_connection(self) -> None:
        """Verify that the target system is reachable.

        Raises:
            Exception: If the connection cannot be established.
        """
        raise NotImplementedError("Subclasses must implement test_connection.")

    @abstractmethod
    def export_batch_data(
        self,
        record_data: List[Dict[str, Any]],
        stream: str,
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Write a batch of validated records to the target system.

        Args:
            record_data: List of dicts, each with ``record``, ``stream``
                keys (and optionally ``schema``, ``tags``).
            stream: The stream name the batch belongs to.
            tags: Optional logging context tags.
        """
        raise NotImplementedError("Subclasses must implement export_batch_data.")

    def before_process(self) -> None:
        """Hook called before message processing begins."""

    def after_process(self) -> None:
        """Hook called after all messages have been processed."""

    # ── Single-record export (non-batch fallback) ───────────────────

    def export_data(
        self,
        stream: str,
        schema: Dict[str, Any],
        record: Dict[str, Any],
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Export a single record by wrapping it in a one-element batch.

        Args:
            stream: Stream name.
            schema: JSON Schema for the stream.
            record: The prepared record dict.
            tags: Optional logging context tags.
        """
        self.export_batch_data(
            [{"record": record, "schema": schema, "stream": stream, "tags": tags or {}}],
            stream,
        )

    # ── Record processing ───────────────────────────────────────────

    def process_record(
        self,
        stream: str,
        schema: Dict[str, Any],
        row: Dict[str, Any],
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Validate, prepare, and export a single record immediately.

        Used when *batch_processing* is ``False``.

        Args:
            stream: Stream name.
            schema: JSON Schema dict.
            row: Raw RECORD message.
            tags: Optional logging context.
        """
        tags = tags or {}
        logger.info("%s process record started.", self.__class__.__name__)

        self.export_data(
            record=self._validate_and_prepare_record(
                stream=stream, schema=schema, row=row, tags=tags,
            ),
            schema=schema,
            stream=stream,
            tags=tags,
        )

        logger.info("%s process record completed.", self.__class__.__name__)

    def process_record_data(
        self,
        record_data: List[Dict[str, Any]],
        stream: str,
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Validate, prepare, and batch-export a list of record dicts.

        Args:
            record_data: List of dicts with ``stream``, ``schema``,
                ``row``, and ``tags`` keys.
            stream: Stream name.
            tags: Optional logging context.
        """
        tags = tags or {}
        batch_data = [
            {"record": self._validate_and_prepare_record(**rd), "stream": stream}
            for rd in record_data
        ]

        tags = merge_dict(tags, {"records": len(batch_data), "stream": stream})
        logger.info(
            "%s process_record_data for stream %s started (%d records).",
            self.__class__.__name__,
            stream,
            len(batch_data),
        )

        if batch_data:
            self.export_batch_data(batch_data, stream, tags=tags)
            logger.info(
                "%s process_record_data for stream %s completed.",
                self.__class__.__name__,
                stream,
            )
        else:
            logger.info(
                "%s process_record_data for stream %s -- no records.",
                self.__class__.__name__,
                stream,
            )

    # ── Schema registration ─────────────────────────────────────────

    def process_schema(
        self,
        stream: str,
        schema: Dict[str, Any],
        row: Dict[str, Any],
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Register a stream schema, build a validator, and store metadata.

        Called when a ``SCHEMA`` message is encountered.

        Args:
            stream: Stream name.
            schema: The JSON Schema dict.
            row: Full SCHEMA message dict.
            tags: Optional logging context.
        """
        if not stream:
            raise ValueError(f"Required key {KEY_STREAM!r} is missing from row.")

        self.bookmark_properties[stream] = row.get(KEY_BOOKMARK_PROPERTIES)

        should_disable = row.get(KEY_DISABLE_COLUMN_TYPE_CHECK)
        self.disable_column_type_check[stream] = (
            True if should_disable is None else should_disable
        )

        self.key_properties[stream] = row.get(KEY_KEY_PROPERTIES)
        self.partition_keys[stream] = row.get(KEY_PARTITION_KEYS, [])
        self.replication_methods[stream] = row.get(KEY_REPLICATION_METHOD)
        self.schemas[stream] = schema

        # Add internal metadata columns
        schema["properties"] = merge_dict(schema["properties"], INTERNAL_COLUMN_SCHEMA)

        # Merge override columns into schema
        if STREAM_OVERRIDE_SETTINGS_COLUMNS_KEY in self.streams_override_settings:
            static_columns_schema = {
                k: {"type": [COLUMN_TYPE_STRING]}
                for k in self.streams_override_settings[
                    STREAM_OVERRIDE_SETTINGS_COLUMNS_KEY
                ]
            }
            schema["properties"] = merge_dict(
                schema["properties"], static_columns_schema,
            )

        if STREAM_OVERRIDE_SETTINGS_PARTITION_KEYS_KEY in self.streams_override_settings:
            self.partition_keys[stream] += self.streams_override_settings[
                STREAM_OVERRIDE_SETTINGS_PARTITION_KEYS_KEY
            ]

        self.unique_conflict_methods[stream] = row.get(KEY_UNIQUE_CONFLICT_METHOD)
        self.unique_constraints[stream] = row.get(KEY_UNIQUE_CONSTRAINTS)
        self.validators[stream] = Draft4Validator(schema)

        logger.info("Schema registered for stream %s.", stream)

    # ── State management ────────────────────────────────────────────

    def process_state(
        self,
        row: Dict[str, Any],
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Process a STATE message by emitting the contained bookmark value.

        Args:
            row: The STATE message dict.
            tags: Optional logging context.
        """
        state = row.get(KEY_VALUE)
        if state:
            self._emit_state(state)
        else:
            raise ValueError("A state message is missing a state value.")

    def _emit_state(self, state: Dict[str, Any]) -> None:
        """Write state JSON to the configured output (file or stdout).

        Args:
            state: The state dictionary to persist.
        """
        if not state:
            return
        line = json.dumps(state)
        text = f"{line}\n"
        if self.state_file_path:
            with open(self.state_file_path, "w") as f:
                f.write(text)
            logger.debug("State written to %s", self.state_file_path)
        else:
            sys.stdout.write(text)
            sys.stdout.flush()

    # ── Main processing loop ────────────────────────────────────────

    def process(self, input_buffer: Any) -> None:
        """Run the full destination pipeline.

        Calls ``before_process()``, dispatches to ``_process()`` for the
        main message loop, then ``after_process()`` for cleanup.

        Args:
            input_buffer: A readable binary buffer (typically
                ``sys.stdin.buffer``).
        """
        self.before_process()

        class_name = self.__class__.__name__
        logger.info("%s process started.", class_name)

        # Reset per-stream registries
        self.bookmark_properties = {}
        self.disable_column_type_check = {}
        self.key_properties = {}
        self.partition_keys = {}
        self.replication_methods = {}
        self.schemas = {}
        self.unique_conflict_methods = {}
        self.unique_constraints = {}
        self.validators = {}
        self.versions = {}

        try:
            if self.should_test_connection:
                logger.info("Testing connection...")
                self.test_connection()
            else:
                self._process(input_buffer)
        except Exception as err:
            message = f"{class_name} process failed: {err}"
            logger.error(message, exc_info=True)
            raise RuntimeError(message) from err

        self.after_process()
        logger.info("%s process completed.", class_name)

    def _process(self, input_buffer: Any) -> None:
        """Core message loop: read lines, dispatch by type, manage batches.

        Args:
            input_buffer: Readable binary buffer or file handle.
        """
        batch_number = 0
        batches_by_stream: Dict[str, Dict[str, list]] = {}
        final_record_data = None
        final_state_data = None
        current_byte_size = 0

        for line in self._text_input(input_buffer):
            tags: Dict[str, Any] = {}

            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                logger.warning("Unable to parse line: %s", line.strip())
                continue

            if not row:
                logger.warning("Empty row for line: %s", line.strip())
                continue

            row_type = row.get(KEY_TYPE)
            if row_type:
                tags["row_type"] = row_type
            else:
                raise ValueError(
                    f"Required key {KEY_TYPE!r} is missing from row."
                )

            stream = row.get(KEY_STREAM)

            # Resolve stream from STATE messages
            if TYPE_STATE == row_type:
                row_value = row["value"]
                if row_value.get("current_stream"):
                    stream = row_value["current_stream"]
                elif row_value.get("bookmarks"):
                    bookmarks = row_value["bookmarks"]
                    stream = list(bookmarks.keys())[0]
                elif row_value.keys():
                    stream = list(row_value.keys())[0]
                else:
                    continue

            if stream:
                tags["stream"] = stream

            # Auto-register schema from catalog if not yet registered
            schema = None
            if stream not in self.schemas:
                if self.streams_from_catalog and stream in self.streams_from_catalog:
                    stream_settings = self.streams_from_catalog[stream]
                    schema = stream_settings.get("schema")
                    self.process_schema(stream, schema, stream_settings, tags=tags)

            if not schema:
                schema = self.schemas.get(stream)

            if stream and stream not in batches_by_stream:
                batches_by_stream[stream] = {"record_data": [], "state_data": []}

            # ── Dispatch by message type ────────────────────────────
            if TYPE_ACTIVATE_VERSION == row_type:
                self.versions[stream] = row.get(KEY_VERSION)

            elif TYPE_LOG == row_type:
                continue

            elif TYPE_SCHEMA == row_type:
                if not self.streams_from_catalog or stream not in self.streams_from_catalog:
                    schema = row.get(KEY_SCHEMA)
                    self.process_schema(stream, schema, row, tags=tags)
                else:
                    logger.info(
                        "Schema for stream %s already loaded from catalog.", stream,
                    )

            elif TYPE_RECORD == row_type:
                record_data = {
                    "row": row,
                    "schema": schema,
                    "stream": stream,
                    "tags": tags,
                }
                if self.batch_processing:
                    batches_by_stream[stream]["record_data"].append(record_data)
                else:
                    self.process_record(**record_data)
                    final_record_data = record_data

            elif TYPE_STATE == row_type:
                state_data = {"row": row, "tags": tags}
                if self.batch_processing:
                    if "value" in row and "bookmarks" in row["value"]:
                        stream_keys = row["value"]["bookmarks"].keys()
                    else:
                        stream_keys = [stream]
                    for stream_inner in stream_keys:
                        batches_by_stream[stream_inner]["state_data"].append(state_data)
                else:
                    self.process_state(**state_data)
                    final_state_data = state_data

            else:
                raise ValueError(
                    f"Unknown message type {row_type!r} in message {row}."
                )

            # ── Flush batch when size limit reached ─────────────────
            if self.batch_processing and TYPE_RECORD == row_type:
                current_byte_size += sys.getsizeof(json.dumps(record_data))
                max_bytes = (
                    self.config.get("maximum_batch_size_mb", MAXIMUM_BATCH_SIZE_MB)
                    * 1024
                    * 1024
                )
                if current_byte_size >= max_bytes:
                    self._process_batch_set(
                        batches_by_stream,
                        final_record_data,
                        final_state_data,
                        tags={"batch": batch_number, "batch_byte_size": current_byte_size},
                    )
                    batches_by_stream = {}
                    final_record_data = None
                    final_state_data = None
                    current_byte_size = 0
                    batch_number += 1

        # Drain remaining records
        self._process_batch_set(
            batches_by_stream,
            final_record_data,
            final_state_data,
            tags=merge_dict(tags, {"batch": batch_number}),
        )

    # ── Batch set processing ────────────────────────────────────────

    def _process_batch_set(
        self,
        batches_by_stream: Dict[str, Dict[str, list]],
        final_record_data: Optional[Dict] = None,
        final_state_data: Optional[Dict] = None,
        tags: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Process all accumulated batches across streams.

        For each stream the accumulated records are validated, prepared,
        and exported.  State bookmarks are merged and emitted after all
        streams succeed.  If an individual stream fails, the error is
        collected so that other streams can still be persisted.

        Args:
            batches_by_stream: Mapping of stream name to record/state lists.
            final_record_data: Most recent record data (for logging).
            final_state_data: Most recent state data (for logging).
            tags: Logging context tags.
        """
        tags = tags or {}
        logger.info("Process batch set started. %s", tags)

        errors: List[Exception] = []
        stream_bookmarks: Dict[str, Dict] = {}

        for stream, batches in batches_by_stream.items():
            record_data = batches["record_data"]
            if not record_data:
                continue

            try:
                self.process_record_data(record_data, stream, tags=tags)
                final_record_data = record_data[-1]

                states = batches["state_data"]
                if states:
                    merged_bookmarks: Dict[str, Any] = {}
                    for state in states:
                        state_bookmarks = state["row"][KEY_VALUE]["bookmarks"]
                        for k, v in state_bookmarks.items():
                            if (
                                k in merged_bookmarks
                                and isinstance(v, dict)
                                and isinstance(merged_bookmarks[k], dict)
                            ):
                                merged_bookmarks[k] = merge_dict(
                                    merged_bookmarks[k], v,
                                )
                            else:
                                merged_bookmarks[k] = v
                    stream_bookmarks[stream] = merged_bookmarks
            except Exception as err:
                logger.error("Batch export failed for stream %s: %s", stream, err)
                errors.append(err)

        # Emit merged state
        if stream_bookmarks:
            bookmarks: Dict[str, Any] = {}
            for bookmark in stream_bookmarks.values():
                bookmarks.update(bookmark)
            state_data_dict = {"row": {KEY_VALUE: {"bookmarks": bookmarks}}}
            self.process_state(**state_data_dict)
            final_state_data = state_data_dict

        if final_state_data:
            logger.info("Final state emitted: %s", final_state_data["row"][KEY_VALUE])

        for err in errors:
            raise err

        logger.info("Process batch set completed. %s", tags)

    # ── Record preparation ──────────────────────────────────────────

    def _prepare_record(
        self,
        stream: str,
        schema: Dict[str, Any],
        row: Dict[str, Any],
        tags: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Extract, coerce types, and inject override columns for a record.

        Args:
            stream: Stream name.
            schema: JSON Schema dict.
            row: Raw RECORD message.
            tags: Optional logging context.

        Returns:
            The prepared record dictionary.
        """
        if not stream:
            raise ValueError(f"Required key {KEY_STREAM!r} is missing from row.")
        if not schema:
            raise ValueError(
                f"A record for stream {stream!r} was encountered before "
                "a corresponding schema."
            )

        record = row.get(KEY_RECORD, {})
        record_adjusted = record.copy()

        # Filter to catalog-selected columns
        if self.streams_from_catalog and stream in self.streams_from_catalog:
            record_adjusted = extract(record_adjusted, schema["properties"].keys())

        # Coerce array/object column types
        for k in record:
            if k not in schema["properties"]:
                continue

            prop_k = schema["properties"][k]
            prop_types: List[str] = []

            if "type" in prop_k:
                t = prop_k["type"]
                prop_types.extend(t if isinstance(t, list) else [t])
            if "anyOf" in prop_k:
                for any_of in prop_k["anyOf"]:
                    any_of_type = any_of.get("type")
                    if any_of_type is not None:
                        if isinstance(any_of_type, list):
                            prop_types += any_of_type
                        else:
                            prop_types.append(any_of_type)

            if COLUMN_TYPE_ARRAY not in prop_types:
                continue

            v1 = record[k]
            if not v1:
                continue

            if isinstance(v1, list) and schema["properties"][k].get("items"):
                items_dict = schema["properties"][k]["items"]
                item_types: List[str] = []
                if "type" in items_dict:
                    item_types.append(items_dict["type"])
                if "anyOf" in items_dict:
                    for any_of in items_dict["anyOf"]:
                        aot = any_of["type"]
                        if isinstance(aot, list):
                            item_types += aot
                        else:
                            item_types.append(aot)

                if COLUMN_TYPE_OBJECT in item_types:
                    record_adjusted[k] = [
                        json.loads(s) if isinstance(s, str) else s for s in v1
                    ]
            elif isinstance(v1, str):
                try:
                    record_adjusted[k] = json.loads(v1)
                except json.JSONDecodeError:
                    record_adjusted[k] = ast.literal_eval(v1)

        # Inject override columns
        if STREAM_OVERRIDE_SETTINGS_COLUMNS_KEY in self.streams_override_settings:
            for k, v in self.streams_override_settings[
                STREAM_OVERRIDE_SETTINGS_COLUMNS_KEY
            ].items():
                record_adjusted[k] = v

        return record_adjusted

    def _validate_and_prepare_record(
        self,
        stream: str,
        schema: Dict[str, Any],
        row: Dict[str, Any],
        tags: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Prepare a record and optionally validate it against its schema.

        Args:
            stream: Stream name.
            schema: JSON Schema dict.
            row: Raw RECORD message.
            tags: Optional logging context.

        Returns:
            The validated and prepared record dictionary.
        """
        record_adjusted = self._prepare_record(stream, schema, row, tags or {})

        if not self.disable_column_type_check.get(stream, False):
            schema_properties = schema["properties"]
            for col, value in record_adjusted.items():
                column_properties = schema_properties.get(col, {})
                column_types = column_properties.get("type", [])

                valid = False
                if COLUMN_TYPE_OBJECT in column_types:
                    valid = isinstance(value, (dict, list))
                elif COLUMN_TYPE_ARRAY in column_types:
                    valid = isinstance(value, list)

                if not valid:
                    self.validators[stream].validate({col: value})

        return record_adjusted

    # ── Input helpers ───────────────────────────────────────────────

    def _text_input(self, input_buffer: Any):
        """Yield text lines from *input_buffer* or the configured input file.

        Args:
            input_buffer: A binary IO buffer (e.g. ``sys.stdin.buffer``).

        Yields:
            Individual text lines.
        """
        if self.input_file_path:
            logger.info(
                "Reading %d bytes from %s.",
                os.path.getsize(self.input_file_path),
                self.input_file_path,
            )
            with open(self.input_file_path) as f:
                yield from f
        else:
            text_input = io.TextIOWrapper(input_buffer, encoding="utf-8")
            yield from text_input
