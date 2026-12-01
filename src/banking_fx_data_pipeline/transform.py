"""Transform Silver FX data into Gold features."""

import polars as pl


def build_features(silver: pl.DataFrame) -> pl.DataFrame:
    """Calculate daily exchange-rate features from Silver data."""

    return (
        silver.sort(["base", "quote", "date"])
        .with_columns(pl.col("rate").shift(1).over(["base", "quote"]).alias("previous_rate"))
        .with_columns((pl.col("rate") - pl.col("previous_rate")).round(6).alias("daily_change"))
        .with_columns(
            (pl.col("daily_change") / pl.col("previous_rate") * 100)
            .round(4)
            .alias("daily_change_pct")
        )
    )
