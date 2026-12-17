import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pydantic import ValidationError

from benchmark import Burst, peak_rate, score
from contracts import Snapshot, Stored, defaults
from observability import amount, causes
from validation import Window, utc_string, validate


def policy(name="amount", kind="range", strategy=None, **params):
    return Stored(
        id="test",
        field_name=name,
        rule_type=kind,
        parameters=params,
        severity="AUTO_HEAL" if strategy else "QUARANTINE",
        repair_strategy=strategy,
    )


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.item = dict(
            event_id="e1",
            entity_id="shop-1",
            amount=900,
            currency="INR",
            timestamp=utc_string(self.now),
            region="south",
            channel="upi",
        )

    def evaluate(self, rules, **changes):
        return validate(
            {**self.item, **changes}, self.now, Window(), contract=Snapshot.build(2, rules)
        )

    def test_live_toggle_and_scope(self):
        r = policy(maximum=200000, channel="UPI")
        self.assertEqual(self.evaluate([r], amount=200001).reasons, ["RULE_test"])
        self.assertEqual(self.evaluate([r], amount=200000).outcome, "VALID")
        self.assertEqual(self.evaluate([r], amount=200001, channel="card").outcome, "VALID")
        r.enabled = False
        self.assertEqual(self.evaluate([r], amount=200001).outcome, "VALID")

    def test_clamp_and_revalidate(self):
        cap = policy(strategy="clamp_range", minimum=10, maximum=100)
        repaired = self.evaluate([cap])
        self.assertEqual(repaired.after["amount"], 100)
        self.assertEqual(repaired.before["amount"], 900)
        self.assertEqual(causes(repaired), {("CLAMP_RANGE", "amount")})
        self.assertEqual(self.evaluate([cap, policy(maximum=80)]).outcome, "DLQ")

    def test_numeric_strategy_switch(self):
        rules = defaults()
        rules[1].enabled = False
        self.assertEqual(self.evaluate(rules, amount="900").outcome, "DLQ")
        rules[1].enabled = True
        self.assertEqual(self.evaluate(rules, amount="900").outcome, "HEALED")

    def test_custom_alias(self):
        r = policy(strategy="rename_field", source="gross", maximum=1000)
        del self.item["amount"]
        self.assertEqual(self.evaluate([r], gross=900).after["amount"], 900)

    def test_skew_regex_enum(self):
        rules = [policy("timestamp", "max_skew", seconds=1)]
        self.assertEqual(
            self.evaluate(rules, timestamp=utc_string(self.now - timedelta(seconds=2))).outcome,
            "DLQ",
        )
        self.assertEqual(
            self.evaluate([policy("entity_id", "regex", pattern="shop-[0-9]+")]).outcome, "VALID"
        )
        self.assertEqual(
            self.evaluate([policy("entity_id", "regex", pattern="shop")]).outcome, "DLQ"
        )
        self.assertEqual(self.evaluate([policy("channel", "enum", values=["card"])]).outcome, "DLQ")

    def test_invalid_policies(self):
        with self.assertRaises(ValidationError):
            policy("region", "regex", pattern="[")
        with self.assertRaises(ValidationError):
            policy(minimum=20, maximum=10)
        with self.assertRaises(ValidationError):
            policy(strategy="cache_impute", minimum=1)
        with self.assertRaises(ValidationError):
            policy(strategy="rename_field", source="currency", minimum=1)

    def test_cohort_minimum(self):
        global_window = Window([900] * 40)
        local = Window([500] * 29)
        cohorts = {("upi", "south"): local}
        self.assertEqual(
            validate(self.item, self.now, global_window, cohorts=cohorts).outcome, "VALID"
        )
        local.add(500)
        self.assertEqual(
            validate(self.item, self.now, global_window, cohorts=cohorts).reasons, ["AMOUNT_ZSCORE"]
        )
        self.assertEqual(
            validate(
                {**self.item, "region": "west"}, self.now, global_window, cohorts=cohorts
            ).outcome,
            "VALID",
        )

    def test_impact(self):
        self.assertEqual(amount({"currency": "INR", "txn_amount": "13.80"}), Decimal("13.80"))
        for v in (None, True, {}, -1, "NaN", "unknown"):
            self.assertIsNone(amount({"currency": "INR", "amount": v}))
        self.assertIsNone(amount({"currency": "USD", "amount": 100}))


class BenchmarkTests(unittest.TestCase):
    def test_exact_mix(self):
        for size in [100, 5000, 10000, 50000]:
            self.assertEqual(Burst(size=size).size, size)
        for size in (99, 501, 1000000):
            with self.assertRaises(ValidationError):
                Burst(size=size)

    def test_peak(self):
        self.assertEqual(peak_rate([1_000_000, 0, 700_000, 1_100_000]), 3)

    def test_score_units(self):
        rows = [
            dict(
                sent_us=0,
                ack_us=i * 1000,
                kind="repairable",
                outcome="HEALED" if i <= 75 else "DLQ",
            )
            for i in range(1, 101)
        ]
        s = score(rows, [1, 2, 7, 3], 14)
        self.assertEqual(
            [s[k] for k in ("mean_ms", "p50_ms", "p95_ms", "p99_ms")], [50.5, 50, 95, 99]
        )
        self.assertEqual(s["peak_partition_lag"], 7)
        self.assertEqual(s["recovery_pct"], 75)


if __name__ == "__main__":
    unittest.main()
