import math
import unittest
from dataclasses import asdict

from src.sequence_model import ReturnModel


class ReturnModelTests(unittest.TestCase):
    def test_warmup_requires_prior_returns(self):
        model = ReturnModel(warmup=3)
        first = model.update(100.0)
        self.assertIsNone(first["predicted_price"])

        for _ in range(3):
            result = model.update(100.0)
            self.assertFalse(result["ready"])

        result = model.update(100.0)
        self.assertTrue(result["ready"])
        self.assertEqual(result["history_count"], 3)

    def test_constant_prices_do_not_trigger_alerts(self):
        model = ReturnModel()
        for _ in range(100):
            result = model.update(100.0)
            self.assertFalse(result["is_anomaly"])
        self.assertEqual(result["z_score"], 0.0)

    def test_jump_is_scored_before_model_update(self):
        model = ReturnModel()
        for _ in range(40):
            model.update(100.0)

        prior_mean = model.mean
        prior_sigma = max(
            math.sqrt(model.variance), model.min_sigma
        )
        result = model.update(110.0)

        self.assertAlmostEqual(result["predicted_price"], 100.0)
        self.assertAlmostEqual(
            result["z_score"],
            (math.log(1.1) - prior_mean) / prior_sigma,
        )
        self.assertTrue(result["is_anomaly"])
        self.assertGreater(model.mean, prior_mean)

    def test_state_restore_matches_continuous_processing(self):
        original = ReturnModel()
        for price in [100.0, 100.1, 99.9, 100.2] * 12:
            original.update(price)

        restored = ReturnModel(**asdict(original))

        self.assertEqual(
            original.update(101.0),
            restored.update(101.0),
        )
        self.assertEqual(asdict(original), asdict(restored))

    def test_invalid_prices_leave_state_unchanged(self):
        model = ReturnModel()
        model.update(100.0)

        for price in [0.0, -1.0, float("nan"), float("inf")]:
            before = asdict(model)
            with self.assertRaises(ValueError):
                model.update(price)
            self.assertEqual(asdict(model), before)


if __name__ == "__main__":
    unittest.main()
