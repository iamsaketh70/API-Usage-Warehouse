"""
Synthetic data generator for the AI Inference Billing Data Warehouse.

Generates realistic users, API keys, subscription changes, and API request logs
that simulate a production AI API platform like Together AI / OpenRouter.
"""

import csv
import hashlib
import os
import random
import uuid
from datetime import datetime, timedelta, date

from faker import Faker

from src.utils.spark_session import get_config

fake = Faker()
Faker.seed(42)
random.seed(42)


class AIInferenceDataGenerator:
    """Generates all raw datasets for the billing data warehouse."""

    def __init__(self, config: dict = None):
        self.config = config or get_config()
        gen_cfg = self.config["generator"]
        self.num_users = gen_cfg["num_users"]
        self.num_api_keys = gen_cfg["num_api_keys"]
        self.num_request_logs = gen_cfg["num_request_logs"]
        self.num_subscription_changes = gen_cfg["num_subscription_changes"]
        self.start_date = datetime.strptime(gen_cfg["date_range_start"], "%Y-%m-%d")
        self.end_date = datetime.strptime(gen_cfg["date_range_end"], "%Y-%m-%d")
        self.models = self.config["models"]
        self.tiers = self.config["subscription_tiers"]
        self.raw_path = self.config["data_paths"]["raw"]

        self.users = []
        self.api_keys = []

    # ──────────────────── helpers ────────────────────

    def _random_ts(self, start: datetime = None, end: datetime = None) -> datetime:
        s = start or self.start_date
        e = end or self.end_date
        delta = (e - s).total_seconds()
        return s + timedelta(seconds=random.uniform(0, delta))

    @staticmethod
    def _hash_key(raw: str) -> str:
        return hashlib.sha256(raw.encode()).hexdigest()[:40]

    def _pick_tier(self) -> str:
        tiers = [t["tier"] for t in self.tiers]
        weights = [t["weight"] for t in self.tiers]
        return random.choices(tiers, weights=weights, k=1)[0]

    # ──────────────────── users ──────────────────────

    def generate_users(self) -> list[dict]:
        self.users = []
        for _ in range(self.num_users):
            signup = self._random_ts()
            self.users.append(
                {
                    "user_id": str(uuid.uuid4()),
                    "email": fake.unique.email(),
                    "company_name": fake.company() if random.random() > 0.3 else None,
                    "signup_date": signup.strftime("%Y-%m-%d"),
                    "country": fake.country_code(),
                    "subscription_tier": self._pick_tier(),
                    "is_active": random.random() > 0.08,
                    "created_at": signup.isoformat(),
                }
            )
        return self.users

    # ──────────────────── api keys ───────────────────

    def generate_api_keys(self) -> list[dict]:
        if not self.users:
            self.generate_users()

        self.api_keys = []
        for _ in range(self.num_api_keys):
            user = random.choice(self.users)
            created = self._random_ts(
                start=datetime.fromisoformat(user["created_at"])
            )
            raw_key = f"sk-{uuid.uuid4().hex}"
            self.api_keys.append(
                {
                    "api_key_id": str(uuid.uuid4()),
                    "user_id": user["user_id"],
                    "api_key_hash": self._hash_key(raw_key),
                    "key_name": random.choice(
                        ["production", "staging", "dev", "test", "notebook", "ci-cd"]
                    ),
                    "created_at": created.isoformat(),
                    "is_active": random.random() > 0.12,
                    "last_used_at": (
                        self._random_ts(start=created).isoformat()
                        if random.random() > 0.2
                        else None
                    ),
                }
            )
        return self.api_keys

    # ──────────────────── models reference ───────────

    def generate_models(self) -> list[dict]:
        return [
            {
                "model_name": m["name"],
                "provider": m["provider"],
                "input_cost_per_1k_tokens": m["input_cost_per_1k"],
                "output_cost_per_1k_tokens": m["output_cost_per_1k"],
                "max_context_window": m["max_context"],
            }
            for m in self.models
        ]

    # ──────────────────── subscription changes ──────

    def generate_subscription_changes(self) -> list[dict]:
        if not self.users:
            self.generate_users()

        tier_names = [t["tier"] for t in self.tiers]
        changes = []
        candidates = random.sample(
            self.users, min(self.num_subscription_changes, len(self.users))
        )

        for user in candidates:
            old_tier = user["subscription_tier"]
            new_tier = random.choice([t for t in tier_names if t != old_tier])
            change_dt = self._random_ts(
                start=datetime.fromisoformat(user["created_at"])
            )
            changes.append(
                {
                    "change_id": str(uuid.uuid4()),
                    "user_id": user["user_id"],
                    "old_tier": old_tier,
                    "new_tier": new_tier,
                    "change_date": change_dt.strftime("%Y-%m-%d"),
                    "change_reason": random.choice(
                        [
                            "upgrade",
                            "downgrade",
                            "trial_expired",
                            "cost_optimization",
                            "team_growth",
                            "project_ended",
                        ]
                    ),
                }
            )
        return changes

    # ──────────────────── request logs ───────────────

    def generate_request_logs(self) -> list[dict]:
        if not self.api_keys:
            self.generate_api_keys()

        active_keys = [k for k in self.api_keys if k["is_active"]]
        user_map = {u["user_id"]: u for u in self.users}

        endpoints = [
            "/v1/chat/completions",
            "/v1/completions",
            "/v1/embeddings",
        ]
        user_agents = [
            "python-requests/2.31.0",
            "openai-python/1.30.0",
            "curl/8.4.0",
            "together-python/1.1.0",
            "langchain/0.2.0",
            "httpx/0.27.0",
        ]
        error_messages = [
            None,
            "rate_limit_exceeded",
            "model_overloaded",
            "invalid_request",
            "context_length_exceeded",
            "internal_server_error",
        ]

        logs = []
        for _ in range(self.num_request_logs):
            key = random.choice(active_keys)
            model = random.choice(self.models)
            ts = self._random_ts()

            is_error = random.random() < 0.04
            status = random.choice([429, 500, 400, 422]) if is_error else 200

            input_tok = random.randint(10, min(model["max_context"] // 2, 8000))
            output_tok = 0 if is_error else random.randint(1, 4096)

            logs.append(
                {
                    "request_id": str(uuid.uuid4()),
                    "api_key_id": key["api_key_id"],
                    "user_id": key["user_id"],
                    "model_name": model["name"],
                    "request_timestamp": ts.isoformat(),
                    "input_tokens": input_tok,
                    "output_tokens": output_tok,
                    "total_tokens": input_tok + output_tok,
                    "latency_ms": (
                        random.randint(50, 800)
                        if not is_error
                        else random.randint(5, 100)
                    ),
                    "status_code": status,
                    "error_message": (
                        random.choice([e for e in error_messages if e])
                        if is_error
                        else None
                    ),
                    "endpoint": random.choice(endpoints),
                    "ip_address": fake.ipv4_public(),
                    "user_agent": random.choice(user_agents),
                }
            )

        # inject ~2% duplicates to test dedup logic in Silver
        num_dupes = int(len(logs) * 0.02)
        dupes = [dict(row) for row in random.sample(logs, num_dupes)]
        logs.extend(dupes)
        random.shuffle(logs)

        return logs

    # ──────────────────── write to CSV ──────────────

    @staticmethod
    def _write_csv(rows: list[dict], path: str):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if not rows:
            return
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)

    def generate_all(self) -> dict[str, str]:
        """Generate all datasets and write to CSV. Returns file paths."""
        users = self.generate_users()
        api_keys = self.generate_api_keys()
        models = self.generate_models()
        sub_changes = self.generate_subscription_changes()
        request_logs = self.generate_request_logs()

        paths = {
            "users": os.path.join(self.raw_path, "users.csv"),
            "api_keys": os.path.join(self.raw_path, "api_keys.csv"),
            "models": os.path.join(self.raw_path, "models.csv"),
            "subscription_changes": os.path.join(
                self.raw_path, "subscription_changes.csv"
            ),
            "request_logs": os.path.join(self.raw_path, "request_logs.csv"),
        }

        self._write_csv(users, paths["users"])
        self._write_csv(api_keys, paths["api_keys"])
        self._write_csv(models, paths["models"])
        self._write_csv(sub_changes, paths["subscription_changes"])
        self._write_csv(request_logs, paths["request_logs"])

        print(f"Generated {len(users)} users")
        print(f"Generated {len(api_keys)} API keys")
        print(f"Generated {len(models)} model definitions")
        print(f"Generated {len(sub_changes)} subscription changes")
        print(f"Generated {len(request_logs)} request logs (includes ~2% duplicates)")

        return paths


if __name__ == "__main__":
    generator = AIInferenceDataGenerator()
    generator.generate_all()
