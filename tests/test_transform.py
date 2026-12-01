import polars as pl

from banking_fx_data_pipeline.transform import build_features


def test_previous_rate_is_calculated_correctly():
    silver = pl.DataFrame(
        {
            "date": ["2026-11-23", "2026-11-24", "2026-11-25"],
            "base": ["EUR", "EUR", "EUR"],
            "quote": ["USD", "USD", "USD"],
            "rate": [1.1000, 1.1050, 1.1020],
        }
    ).with_columns(pl.col("date").str.to_date())

    gold = build_features(silver)

    assert gold["previous_rate"].to_list() == [
        None,
        1.1000,
        1.1050,
    ]

    assert gold["daily_change"].to_list() == [
        None,
        0.005,
        -0.003,
    ]

    assert gold["daily_change_pct"].to_list() == [
        None,
        0.4545,
        -0.2715,
    ]
