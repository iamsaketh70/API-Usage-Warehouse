"""Unit tests for the synthetic data generator."""

import pytest
from src.generators.data_generator import AIInferenceDataGenerator
from src.utils.spark_session import get_config


@pytest.fixture
def config():
    cfg = get_config()
    cfg["generator"]["num_users"] = 20
    cfg["generator"]["num_api_keys"] = 30
    cfg["generator"]["num_request_logs"] = 200
    cfg["generator"]["num_subscription_changes"] = 10
    return cfg


@pytest.fixture
def generator(config):
    return AIInferenceDataGenerator(config)


class TestDataGenerator:
    def test_generate_users_count(self, generator, config):
        users = generator.generate_users()
        assert len(users) == config["generator"]["num_users"]

    def test_user_ids_are_unique(self, generator):
        users = generator.generate_users()
        ids = [u["user_id"] for u in users]
        assert len(ids) == len(set(ids))

    def test_user_has_required_fields(self, generator):
        users = generator.generate_users()
        required = {"user_id", "email", "signup_date", "subscription_tier", "is_active"}
        for user in users:
            assert required.issubset(user.keys())

    def test_api_keys_reference_valid_users(self, generator):
        generator.generate_users()
        keys = generator.generate_api_keys()
        user_ids = {u["user_id"] for u in generator.users}
        for key in keys:
            assert key["user_id"] in user_ids

    def test_subscription_tiers_are_valid(self, generator, config):
        users = generator.generate_users()
        valid_tiers = {t["tier"] for t in config["subscription_tiers"]}
        for user in users:
            assert user["subscription_tier"] in valid_tiers

    def test_request_logs_have_duplicates(self, generator):
        generator.generate_users()
        generator.generate_api_keys()
        logs = generator.generate_request_logs()
        ids = [log["request_id"] for log in logs]
        assert len(ids) > len(set(ids)), "Expected ~2% duplicates in raw logs"

    def test_subscription_changes_valid_tiers(self, generator, config):
        generator.generate_users()
        changes = generator.generate_subscription_changes()
        valid_tiers = {t["tier"] for t in config["subscription_tiers"]}
        for change in changes:
            assert change["old_tier"] in valid_tiers
            assert change["new_tier"] in valid_tiers
            assert change["old_tier"] != change["new_tier"]

    def test_models_reference_config(self, generator, config):
        models = generator.generate_models()
        assert len(models) == len(config["models"])
        for model in models:
            assert model["input_cost_per_1k_tokens"] > 0
            assert model["output_cost_per_1k_tokens"] > 0
