"""Orchestrate the Banking FX Data Pipeline with Prefect."""

import argparse
from datetime import UTC, date, datetime, timedelta

import polars as pl
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret

from banking_fx_data_pipeline import config, extract, load, validate


def is_temporary(task, task_run, state) -> bool:
    """Retry only errors that might resolve on their own."""

    return isinstance(
        state.result(raise_on_failure=False),
        extract.TemporarySourceError,
    )


@task(
    retries=3,
    retry_delay_seconds=[5, 30, 60],
    retry_condition_fn=is_temporary,
)
def fetch(start: date, end: date) -> list[dict]:
    """Fetch exchange rates from the Frankfurter API."""

    return extract.fetch_rates(start, end)


@task
def keep_bronze(payload: list[dict]) -> None:
    """Save the original API response in the Bronze layer."""

    path = extract.save_bronze(payload, config.BRONZE_DIR)

    get_run_logger().info("Bronze copy saved to %s", path)


@task
def check(payload: list[dict]) -> pl.DataFrame:
    """Detect schema changes and validate the raw exchange-rate records."""

    logger = get_run_logger()

    extra_fields = validate.unexpected_fields(payload)

    if extra_fields:
        logger.warning(
            "Unexpected fields detected in FX API response: %s",
            extra_fields,
        )

    return validate.validate_rates(payload)


@task
def store(database: str, silver: pl.DataFrame) -> None:
    """Save Silver data and rebuild Gold features in the database."""

    connection = load.get_connection(database)

    try:
        load.create_tables(connection)
        load.save_pipeline_data(connection, silver)

    finally:
        connection.close()


@flow(name="banking-fx-pipeline", log_prints=True)
def banking_fx_pipeline(
    start: date | None = None,
    end: date | None = None,
    write_bronze: bool = True,
    database_secret: str | None = None,
) -> None:
    """Run the Banking FX pipeline with catch-up and backfill support."""

    database = Secret.load(database_secret).get() if database_secret else config.DATABASE

    # Step 1: Set the end date to yesterday if none was provided.
    end = end or datetime.now(UTC).date() - timedelta(days=1)

    # Step 2: Determine the start date using the watermark.
    if start is None:
        latest = load.latest_date(database)

        if latest is None:
            start = end - timedelta(days=config.FIRST_LOAD_DAYS)
        else:
            start = latest - timedelta(days=config.OVERLAP_DAYS)

    # Step 3: Check that the date range is valid.
    if start > end:
        raise ValueError(f"Start date {start} is after end date {end}.")

    logger = get_run_logger()
    logger.info("Loading FX rates from %s to %s.", start, end)

    # Step 4: Extract the exchange rates.
    payload = fetch(start, end)

    # Step 5: Preserve the original response in Bronze.
    if write_bronze:
        keep_bronze(payload)

    # Step 6: Validate the records.
    silver = check(payload)

    # Step 7: Save Silver and rebuild Gold.
    store(str(database), silver)

    logger.info(
        "Successfully processed %s Silver records.",
        silver.height,
    )


def main() -> None:
    """Run the pipeline once, backfill a date range, or serve on a schedule."""

    parser = argparse.ArgumentParser(description="Run the Banking FX Data Pipeline.")

    parser.add_argument(
        "--start",
        type=date.fromisoformat,
        help="First date to fetch, in YYYY-MM-DD format.",
    )

    parser.add_argument(
        "--end",
        type=date.fromisoformat,
        help="Last date to fetch, in YYYY-MM-DD format.",
    )

    parser.add_argument(
        "--serve",
        action="store_true",
        help="Run the pipeline on a daily schedule.",
    )

    args = parser.parse_args()

    if args.serve:
        banking_fx_pipeline.serve(
            name="daily",
            cron="0 9 * * 1-5",
            timezone="Africa/Accra",
        )
    else:
        banking_fx_pipeline(
            start=args.start,
            end=args.end,
        )
