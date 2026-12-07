import math
from dataclasses import dataclass


@dataclass
class ReturnModel:
    alpha: float = 0.05
    warmup: int = 30
    min_sigma: float = 0.00001
    threshold: float = 4.0
    previous_price: float | None = None
    count: int = 0
    mean: float = 0.0
    variance: float = 0.0

    def update(self, price: float) -> dict:
        if not math.isfinite(price) or price <= 0:
            raise ValueError("Price must be finite and positive")

        if self.previous_price is None:
            self.previous_price = price
            return {
                "log_return": None,
                "predicted_price": None,
                "expected_return": None,
                "expected_sigma": None,
                "z_score": None,
                "ready": False,
                "is_anomaly": False,
                "history_count": 0,
            }

        # All prediction parameters come from earlier events.
        prior_mean = self.mean
        prior_sigma = max(math.sqrt(self.variance), self.min_sigma)
        prior_count = self.count
        ready = prior_count >= self.warmup

        predicted_price = self.previous_price * math.exp(prior_mean)
        log_return = math.log(price / self.previous_price)
        z_score = (
            (log_return - prior_mean) / prior_sigma
            if ready else None
        )

        result = {
            "log_return": log_return,
            "predicted_price": predicted_price,
            "expected_return": prior_mean,
            "expected_sigma": prior_sigma,
            "z_score": z_score,
            "ready": ready,
            "is_anomaly": (
                ready and abs(z_score) >= self.threshold
            ),
            "history_count": prior_count,
        }

        # Update the model only after scoring the current observation.
        if self.count == 0:
            self.mean = log_return
            self.variance = 0.0
        else:
            delta = log_return - self.mean
            self.mean += self.alpha * delta
            self.variance = (1 - self.alpha) * (
                self.variance + self.alpha * delta * delta
            )

        self.count += 1
        self.previous_price = price
        return result
