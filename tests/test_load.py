import polars as pl
import pytest

from banking_fx_data_pipeline import load
from banking_fx_data_pipeline.load import (
    create_tables,
    get_connection,
    save_pipeline_data,
    upsert_gold,
    upsert_silver,
)


def test_upsert_silver_inserts_records(tmp_path):
    database_path = tmp_path / "test.db"
    connection = get_connection(database_path)

    create_tables(connection)

    records = [
        {
            "date": "2026-11-25",
            "base": "EUR",
            "quote": "USD",
            "rate": 1.1020,
        },
        {
            "date": "2026-11-25",
            "base": "EUR",
            "quote": "GBP",
            "rate": 0.8350,
        },
    ]

    upsert_silver(connection, records)

    rows = connection.execute(
        "SELECT date, base, quote, rate FROM fx_silver ORDER BY quote"
    ).fetchall()

    assert len(rows) == 2
    assert rows[0][1] == "EUR"
    assert rows[0][2] == "GBP"
    assert rows[1][2] == "USD"

    connection.close()


def test_upsert_gold_inserts_records(tmp_path):
    database_path = tmp_path / "test.db"
    connection = get_connection(database_path)

    create_tables(connection)

    records = [
        {
            "date": "2026-11-25",
            "base": "EUR",
            "quote": "USD",
            "rate": 1.1020,
            "previous_rate": 1.1050,
            "daily_change": -0.0030,
            "daily_change_pct": -0.2715,
        }
    ]

    upsert_gold(connection, records)

    rows = connection.execute("SELECT * FROM fx_gold").fetchall()

    assert len(rows) == 1
    assert rows[0][3] == 1.1020
    assert rows[0][4] == 1.1050
    assert rows[0][5] == -0.0030
    assert rows[0][6] == -0.2715

    connection.close()


def test_transaction_rolls_back_when_gold_fails(tmp_path, monkeypatch):
    connection = get_connection(tmp_path / "test.db")
    create_tables(connection)

    silver = pl.DataFrame(
        [
            {
                "date": "2026-11-25",
                "base": "EUR",
                "quote": "USD",
                "rate": 1.1020,
            }
        ]
    ).with_columns(pl.col("date").str.to_date())

    def fail_gold(connection, records):
        raise RuntimeError("Simulated Gold loading failure")

    monkeypatch.setattr(load, "upsert_gold", fail_gold)

    with pytest.raises(RuntimeError, match="Simulated Gold loading failure"):
        save_pipeline_data(connection, silver)

    silver_count = connection.execute("SELECT COUNT(*) FROM fx_silver").fetchone()[0]

    gold_count = connection.execute("SELECT COUNT(*) FROM fx_gold").fetchone()[0]

    assert silver_count == 0
    assert gold_count == 0

    connection.close()


def test_save_pipeline_data_is_idempotent(tmp_path):
    connection = get_connection(tmp_path / "test.db")
    create_tables(connection)

    silver = pl.DataFrame(
        [
            {
                "date": "2026-11-25",
                "base": "EUR",
                "quote": "USD",
                "rate": 1.1020,
            },
            {
                "date": "2026-11-25",
                "base": "EUR",
                "quote": "GBP",
                "rate": 0.8350,
            },
        ]
    ).with_columns(pl.col("date").str.to_date())

    # First load
    save_pipeline_data(connection, silver)

    # Second load using exactly the same data
    save_pipeline_data(connection, silver)

    silver_count = connection.execute("SELECT COUNT(*) FROM fx_silver").fetchone()[0]

    gold_count = connection.execute("SELECT COUNT(*) FROM fx_gold").fetchone()[0]

    assert silver_count == 2
    assert gold_count == 2

    connection.close()


def test_latest_date_returns_none_for_empty_database(tmp_path):
    database_path = tmp_path / "empty.db"

    result = load.latest_date(database_path)

    assert result is None
