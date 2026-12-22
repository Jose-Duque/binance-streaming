import pytest

from gold_job import main as gold_main
from gold_job import parse_args
from pipeline import app, maintenance
from pipeline.config import adls_writes_enabled


def test_adls_writes_are_disabled_by_default():
    assert not adls_writes_enabled({})


@pytest.mark.parametrize(("value", "expected"), [("true", True), ("false", False)])
def test_adls_writes_setting(value, expected):
    assert adls_writes_enabled({"ADLS_WRITES_ENABLED": value}) is expected


def test_adls_writes_setting_rejects_invalid_values():
    with pytest.raises(ValueError, match="ADLS_WRITES_ENABLED"):
        adls_writes_enabled({"ADLS_WRITES_ENABLED": "yes"})


def test_streaming_and_maintenance_do_not_start_without_adls_writes(monkeypatch):
    monkeypatch.delenv("ADLS_WRITES_ENABLED", raising=False)

    app.main()
    maintenance.main()


def test_gold_job_does_not_start_without_explicit_adls_opt_in():
    assert not parse_args([]).enable_adls_writes
    gold_main([])

