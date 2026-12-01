"""load Silver and Gold data into the database."""

import sqlite3
from datetime import date
from pathlib import Path

import polars as pl

from banking_fx_data_pipeline.transform import build_features


def get_connection(database_path: str | Path) -> sqlite3.Connection:
    """Return a connection to the SQLite database at the given path."""
    return sqlite3.connect(database_path)


def latest_date(database_path: str | Path) -> date | None:
    """Return the newest date stored in the Silver table."""

    connection = get_connection(database_path)

    try:
        create_tables(connection)

        result = connection.execute("SELECT MAX(date) FROM fx_silver").fetchone()

        if result[0] is None:
            return None

        return date.fromisoformat(result[0])

    finally:
        connection.close()


def create_tables(connection: sqlite3.Connection) -> None:
    """Create the Silver and Gold tables if they don't exist in the SQLite database."""

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS fx_silver (
            date TEXT NOT NULL,
            base TEXT NOT NULL,
            quote TEXT NOT NULL,
            rate REAL NOT NULL,
            PRIMARY KEY (date, base, quote)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS fx_gold (
            date TEXT NOT NULL,
            base TEXT NOT NULL,
            quote TEXT NOT NULL,
            rate REAL NOT NULL,
            previous_rate REAL,
            daily_change REAL,
            daily_change_pct REAL,
            PRIMARY KEY (date, base, quote)
        )
        """
    )


def upsert_silver(
    connection: sqlite3.Connection,
    records: list[dict],
) -> None:
    """Insert or update Silver records in the SQLite database."""

    connection.executemany(
        """
        INSERT INTO fx_silver (date, base, quote, rate)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (date, base, quote)
        DO UPDATE SET
            rate = excluded.rate
        """,
        [(record["date"], record["base"], record["quote"], record["rate"]) for record in records],
    )


def upsert_gold(
    connection: sqlite3.Connection,
    records: list[dict],
) -> None:
    """Insert or update Gold records in the SQLite database."""

    connection.executemany(
        """
        INSERT INTO fx_gold (date, base, quote, rate, previous_rate, daily_change, daily_change_pct)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (date, base, quote)
        DO UPDATE SET
            rate = excluded.rate,
            previous_rate = excluded.previous_rate,
            daily_change = excluded.daily_change,
            daily_change_pct = excluded.daily_change_pct
        """,
        [
            (
                record["date"],
                record["base"],
                record["quote"],
                record["rate"],
                record.get("previous_rate"),
                record.get("daily_change"),
                record.get("daily_change_pct"),
            )
            for record in records
        ],
    )


def save_pipeline_data(
    connection: sqlite3.Connection,
    silver: pl.DataFrame,
) -> None:
    """Save Silver data and rebuild Gold from the complete stored history."""

    with connection:
        # Step 1: Convert incoming Silver data into records.
        silver_records = silver.with_columns(pl.col("date").cast(pl.String)).to_dicts()

        # Step 2: Save the incoming Silver records.
        upsert_silver(connection, silver_records)

        # Step 3: Identify the currency pairs in this incoming batch.
        pairs = silver.select("base", "quote").unique().iter_rows()

        # Step 4: Rebuild Gold for each affected currency pair.
        for base, quote in pairs:
            rows = connection.execute(
                """
                SELECT date, base, quote, rate
                FROM fx_silver
                WHERE base = ? AND quote = ?
                ORDER BY date
                """,
                (base, quote),
            ).fetchall()

            history = pl.DataFrame(
                rows,
                schema=["date", "base", "quote", "rate"],
                orient="row",
            ).with_columns(pl.col("date").str.to_date())

            gold = build_features(history)

            # Step 5: Convert Gold data into records and save it.
            gold_records = gold.with_columns(pl.col("date").cast(pl.String)).to_dicts()

            upsert_gold(connection, gold_records)
