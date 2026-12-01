import json
import sqlite3
from datetime import date

import pytest

from banking_fx_data_pipeline import flow as flow_module

SAMPLE_PAYLOAD = [
    {
        "date": "2026-11-23",
        "base": "EUR",
        "quote": "USD",
        "rate": 1.1000,
    },
    {
        "date": "2026-11-24",
        "base": "EUR",
        "quote": "USD",
        "rate": 1.1050,
    },
    {
        "date": "2026-11-25",
        "base": "EUR",
        "quote": "USD",
        "rate": 1.1020,
    },
]


def test_banking_fx_pipeline_end_to_end(tmp_path, monkeypatch):
    """Test the complete FX pipeline using sample data."""

    # Use temporary storage so we don't touch the real project data.
    database_path = tmp_path / "test.db"
    bronze_path = tmp_path / "bronze"

    monkeypatch.setattr(flow_module.config, "DATABASE", database_path)
    monkeypatch.setattr(flow_module.config, "BRONZE_DIR", bronze_path)

    # Replace the real API request with our sample records.
    monkeypatch.setattr(
        flow_module.extract,
        "fetch_rates",
        lambda start, end: SAMPLE_PAYLOAD,
    )

    # Run the pipeline using our sample date range.
    flow_module.banking_fx_pipeline(
        start=date(2026, 11, 23),
        end=date(2026, 11, 25),
    )

    # Check that the original response was saved in Bronze.
    bronze_files = list(bronze_path.rglob("*.json"))

    assert len(bronze_files) == 1

    bronze_record = json.loads(bronze_files[0].read_text())

    assert bronze_record["payload"] == SAMPLE_PAYLOAD

    # Connect to the temporary database.
    connection = sqlite3.connect(database_path)

    try:
        silver_rows = connection.execute("SELECT COUNT(*) FROM fx_silver").fetchone()[0]

        gold_rows = connection.execute("SELECT COUNT(*) FROM fx_gold").fetchone()[0]

        assert silver_rows == 3
        assert gold_rows == 3

        # Check the Gold calculations for November 24.
        result = connection.execute(
            """
            SELECT previous_rate, daily_change, daily_change_pct
            FROM fx_gold
            WHERE date = '2026-11-24' AND quote = 'USD'
            """
        ).fetchone()

        assert result[0] == pytest.approx(1.1000)
        assert result[1] == pytest.approx(0.0050)
        assert result[2] == pytest.approx(0.4545)

    finally:
        connection.close()


def test_fetch_retries_temporary_errors(monkeypatch):
    """Test that fetch retries a temporary source error."""

    attempts = 0

    def unreliable_source(start, end):
        nonlocal attempts
        attempts += 1

        if attempts == 1:
            raise flow_module.extract.TemporarySourceError("Simulated temporary API failure")

        return SAMPLE_PAYLOAD

    monkeypatch.setattr(
        flow_module.extract,
        "fetch_rates",
        unreliable_source,
    )

    fast_fetch = flow_module.fetch.with_options(
        retry_delay_seconds=0,
    )

    result = fast_fetch(
        start=date(2026, 11, 23),
        end=date(2026, 11, 25),
    )

    assert attempts == 2
    assert result == SAMPLE_PAYLOAD


def test_pipeline_catches_up_after_missed_run(tmp_path, monkeypatch):
    """Test that the pipeline uses the watermark to catch up."""

    database_path = tmp_path / "catchup.db"
    bronze_path = tmp_path / "bronze"

    monkeypatch.setattr(flow_module.config, "DATABASE", database_path)
    monkeypatch.setattr(flow_module.config, "BRONZE_DIR", bronze_path)

    # First run: process November 23 to November 25.
    first_payload = SAMPLE_PAYLOAD

    monkeypatch.setattr(
        flow_module.extract,
        "fetch_rates",
        lambda start, end: first_payload,
    )
    flow_module.banking_fx_pipeline(
        start=date(2026, 11, 23),
        end=date(2026, 11, 25),
    )

    # Second run: simulate a missed run and catch up.
    requested_dates = {}

    def fake_fetch(start, end):
        requested_dates["start"] = start
        requested_dates["end"] = end
        return SAMPLE_PAYLOAD

    monkeypatch.setattr(
        flow_module.extract,
        "fetch_rates",
        fake_fetch,
    )

    flow_module.banking_fx_pipeline(
        end=date(2026, 11, 30),
    )

    assert requested_dates["start"] == date(2026, 11, 22)
    assert requested_dates["end"] == date(2026, 11, 30)
