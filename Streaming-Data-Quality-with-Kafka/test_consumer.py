"""Regression tests for the flight data-quality validator."""

import json
import unittest
from pathlib import Path

from consumer import routed_value, validate_payload


class ValidationTests(unittest.TestCase):
    def test_valid_record_is_cleaned(self):
        result = validate_payload(
            '{"ORIGIN_COUNTRY_NAME":"  united states ",'
            '"DEST_COUNTRY_NAME":"france","count":12,"legacy":true}'
        )
        self.assertTrue(result.is_valid)
        self.assertEqual(
            result.cleaned,
            {
                "ORIGIN_COUNTRY_NAME": "United States",
                "DEST_COUNTRY_NAME": "France",
                "count": 12,
            },
        )

    def test_bad_data_has_specific_errors(self):
        cases = {
            "THIS_IS_NOT_JSON": ("malformed_json",),
            '{"DEST_COUNTRY_NAME":"France","count":1}': (
                "missing_origin_country",
            ),
            '{"ORIGIN_COUNTRY_NAME":"US","DEST_COUNTRY_NAME":"","count":1}': (
                "empty_destination_country",
            ),
            '{"ORIGIN_COUNTRY_NAME":"US","DEST_COUNTRY_NAME":"FR","count":"1"}': (
                "invalid_count_type",
            ),
            '{"ORIGIN_COUNTRY_NAME":"US","DEST_COUNTRY_NAME":"FR","count":-1}': (
                "negative_count",
            ),
        }
        for raw, expected in cases.items():
            with self.subTest(raw=raw):
                self.assertEqual(validate_payload(raw).errors, expected)

    def test_every_source_line_routes_without_crashing(self):
        source = Path(__file__).with_name("flights_summary.json")
        counts = {"flights.valid": 0, "flights.invalid": 0}
        for offset, raw in enumerate(source.read_bytes().splitlines()):
            topic, output = routed_value(
                raw, "flights.raw", 0, offset, "flights.valid", "flights.invalid"
            )
            counts[topic] += 1
            json.dumps(output)
        self.assertEqual(sum(counts.values()), len(source.read_bytes().splitlines()))
        self.assertGreater(counts["flights.valid"], 0)
        self.assertGreater(counts["flights.invalid"], 0)

    def test_invalid_utf8_routes_to_invalid(self):
        result = validate_payload(b"\xff")
        self.assertEqual(result.errors, ("invalid_utf8",))


if __name__ == "__main__":
    unittest.main()
