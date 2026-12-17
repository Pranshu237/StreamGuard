import unittest
from datetime import datetime, timedelta, timezone

from config import settings
from validation import Window, decode, utc_string, validate


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.good = dict(event_id="id-1", entity_id="acct-1", region="south", channel="upi",
                         currency="INR", amount=130.5, timestamp=utc_string(self.now))
        self.window = Window([100, 120, 140, 160] * 20)

    def check(self, **changes):
        return validate({**self.good, **changes}, self.now, self.window)

    def test_valid(self):
        result = self.check()
        self.assertEqual(result.outcome, "VALID")
        self.assertEqual(result.after, self.good)

    def test_audit(self):
        source = {**self.good, "timestamp": int(self.now.timestamp() * 1000), "txn_amount": "130.50"}
        del source["region"], source["amount"]
        before = source.copy()
        result = validate(source, self.now, self.window, "south")
        self.assertEqual(result.before, before)
        self.assertEqual(result.after, self.good)
        self.assertEqual(result.outcome, "HEALED")
        self.assertEqual(len(result.actions), 4)
        self.assertEqual(result.actions[1]["old"], "130.50")

    def test_duplicate(self):
        result = validate(self.good, self.now, self.window, duplicate=True)
        self.assertIsNone(result.after)
        self.assertEqual(result.outcome, "SUPPRESSED")

    def test_bad_types(self):
        for value in (True, {}, [], -1, None, "infinity", "12x", "0"):
            with self.subTest(amount=value):
                self.assertEqual(self.check(amount=value).outcome, "DLQ")

    def test_missing_and_unknown_fields(self):
        source = self.good.copy()
        del source["entity_id"]
        self.assertIn("MISSING_ENTITY_ID", validate(source, self.now, self.window).reasons)
        self.assertIn("UNKNOWN_FIELD", self.check(unexpected=3).reasons)
        self.assertIn("INVALID_EVENT_ID", self.check(event_id=[]).reasons)

    def test_clock(self):
        self.assertEqual(self.check(timestamp="2026-01-01T05:30:00+05:30").after, self.good)
        for direction in (-1, 1):
            dt = self.now + timedelta(seconds=direction * (settings.max_skew_seconds + 2))
            self.assertEqual(self.check(timestamp=utc_string(dt)).reasons, ["TIMESTAMP_SKEW"])
        self.assertEqual(self.check(timestamp="2026-01-01").reasons, ["INVALID_TIMESTAMP"])

    def test_baseline(self):
        self.assertIsNone(Window([1] * 29).score(1))
        self.assertEqual(self.check(amount=50000).reasons, ["AMOUNT_ZSCORE"])
        window = Window([5] * settings.window_size + [10] * settings.window_size)
        self.assertEqual(window.score(10), 0)
        self.assertGreater(window.score(11), 10)

    def test_malformed(self):
        for raw in (b'{"x":1,"x":2}', b'{"x":NaN}', b'bad', b'"\\u0000"', b'{"x":1e999}'):
            self.assertEqual(decode(raw)[1], "INVALID_JSON")
        self.assertEqual(decode(b"x" * 65537)[1], "OVERSIZE")
        self.assertEqual(decode(None)[1], "EMPTY_RECORD")


if __name__ == "__main__":
    unittest.main()
