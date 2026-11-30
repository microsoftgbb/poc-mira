import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location(
    "content_free", Path(__file__).resolve().parents[1] / "content_free.py"
)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class ContentFreeTests(unittest.TestCase):
    def test_arbitrary_content_is_not_exported_at_any_level(self):
        marker = "PRIVATE-CONTENT"
        span = {
            "name": marker, "attributes": [{"key": marker, "value": marker}],
            "events": [{"name": marker}], "links": [{"traceState": marker}],
            "traceState": marker, "status": {"code": 2, "message": marker},
            "traceId": "a" * 32, "spanId": "b" * 16,
            "startTimeUnixNano": "123", "endTimeUnixNano": "456",
        }
        payload = {"resourceSpans": [{
            "resource": {"attributes": [marker]}, "schemaUrl": marker,
            "scopeSpans": [{
                "scope": {"name": marker, "version": marker},
                "schemaUrl": marker, "spans": [span],
            }],
        }]}
        result = MODULE.project(payload)
        self.assertNotIn(marker, json.dumps(result))
        projected = result["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        self.assertEqual(projected["traceId"], "a" * 32)
        self.assertEqual(projected["status"], {"code": 2})
        self.assertEqual(projected["name"], "mira.operation")

    def test_invalid_correlation_and_status_are_dropped(self):
        self.assertEqual(MODULE.project_span({
            "name": "router.procedure", "traceId": "0" * 32,
            "spanId": "private", "parentSpanId": "x" * 16,
            "startTimeUnixNano": "-1", "endTimeUnixNano": str(2**64),
            "status": {"code": True},
        }), {"name": "router.procedure"})
        self.assertEqual(MODULE.project_span({"name": ["untrusted"]}),
                         {"name": "mira.operation"})

    def test_malformed_and_oversized_batches_fail_closed(self):
        for payload in (
            [], {"resourceSpans": "invalid"}, {"resourceSpans": [None]},
            {"resourceSpans": [{"scopeSpans": [None]}]},
            {"resourceSpans": [{"scopeSpans": [{"spans": [None]}]}]},
            {"resourceSpans": [{"scopeSpans": [{"spans": [{}] * 4097}]}]},
        ):
            with self.subTest(payload_type=type(payload)), self.assertRaises(ValueError):
                MODULE.project(payload)


if __name__ == "__main__":
    unittest.main()
