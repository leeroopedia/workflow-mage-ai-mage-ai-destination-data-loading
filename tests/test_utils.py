"""Tests for utility functions."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.utils.dictionary import extract, merge_dict
from src.utils.records import clean_column_name, flatten_record


class TestMergeDict(unittest.TestCase):
    def test_simple_merge(self):
        result = merge_dict({"a": 1}, {"b": 2})
        self.assertEqual(result, {"a": 1, "b": 2})

    def test_override(self):
        result = merge_dict({"a": 1}, {"a": 2})
        self.assertEqual(result, {"a": 2})

    def test_deep_merge(self):
        result = merge_dict(
            {"x": {"a": 1, "b": 2}},
            {"x": {"b": 3, "c": 4}},
        )
        self.assertEqual(result, {"x": {"a": 1, "b": 3, "c": 4}})


class TestExtract(unittest.TestCase):
    def test_keeps_selected_keys(self):
        result = extract({"a": 1, "b": 2, "c": 3}, ["a", "c"])
        self.assertEqual(result, {"a": 1, "c": 3})

    def test_missing_keys_ignored(self):
        result = extract({"a": 1}, ["a", "z"])
        self.assertEqual(result, {"a": 1})


class TestCleanColumnName(unittest.TestCase):
    def test_spaces_replaced(self):
        self.assertEqual(clean_column_name("my column"), "my_column")

    def test_special_chars_replaced(self):
        self.assertEqual(clean_column_name("col@#$name"), "col___name")

    def test_no_lowercase(self):
        self.assertEqual(clean_column_name("MyCol", lower_case=False), "MyCol")


class TestFlattenRecord(unittest.TestCase):
    def test_flat_dict_unchanged(self):
        self.assertEqual(flatten_record({"a": 1}), {"a": 1})

    def test_nested_dict_flattened(self):
        result = flatten_record({"a": {"b": 1, "c": 2}})
        self.assertEqual(result, {"a__b": 1, "a__c": 2})


if __name__ == "__main__":
    unittest.main()
