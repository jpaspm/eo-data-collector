"""Tests for configuration loading."""

import pytest

from common.exceptions import ConfigurationError
from config.settings import load_settings


def test_load_settings_uses_defaults() -> None:
    settings = load_settings({})
    assert settings.environment == "development"
    assert settings.max_records_per_invocation == 1000


def test_load_settings_rejects_invalid_record_limit() -> None:
    with pytest.raises(ConfigurationError):
        load_settings({"MAX_RECORDS_PER_INVOCATION": "not-a-number"})
