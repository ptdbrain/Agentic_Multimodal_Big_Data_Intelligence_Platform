"""Replays the price advice for shoppers on every past day, over several datasets at once, into its own schema.

advice_history   what the price advice said that day, and whether the price a week later proved it right

    python -m spark.analytics.shopping_insights --registry <registry.yml> --datasets sim-shopping,tiki

Source datasets are only read. Every output row keeps its dataset and source group.
"""

import argparse
from contextlib import closing
from datetime import datetime, timezone

import pandas as pd

HORIZON = 7  # days between the advice and the price that judges it
TOLERANCE = 0.02  # a price within 2% counts as unchanged
CALLS = {"good": "buy", "high": "wait", "too_cheap": "caution", "normal": "ok", "unknown": "unknown"}
SCHEMA = "shopping_insights"
KEYS = [("dataset_id", "TEXT"), ("source_group", "TEXT")]
TABLES = {
    "insight_runs": [*KEYS, ("generation", "TEXT"), ("computed_at", "TEXT"), ("products", "BIGINT"), ("reviews", "BIGINT"), ("prices", "BIGINT")],
    "advice_history": [
        *KEYS, ("product_id", "TEXT"), ("product_name", "TEXT"), ("category", "TEXT"), ("currency", "TEXT"), ("day", "TEXT"),
        ("price", "DOUBLE PRECISION"), ("usual", "DOUBLE PRECISION"), ("verdict", "TEXT"), ("reason", "TEXT"),
        ("later_day", "TEXT"), ("later_price", "DOUBLE PRECISION"), ("correct", "BIGINT"),
    ],
}  # fmt: skip


def replay(prices):
    """Price advice for each day of one product, using only prices up to that day, and the verdict of the week after."""
    from dashboard.advice import advise

    nothing = pd.DataFrame(columns=["rating", "review_date"])
    prices = prices.sort_values("date")
    days, amounts = pd.to_datetime(prices["date"]), prices["avg_price"]
    rows = []
    for today in days:
        known = prices.loc[days <= today]
        # `advise` lists the price first; reviews cannot foretell a price, so they take no part here
        result = advise(known, nothing, known["currency"].iloc[-1])
        price, verdict = result["price"], CALLS[result["price"]["status"]]
        if price["current"] is None:
            continue
        week = amounts.loc[
            (days > today + pd.Timedelta(days=HORIZON - 3)) & (days <= today + pd.Timedelta(days=HORIZON))
        ]
        later = float(week.iloc[-1]) if len(week) else None
        cheaper = None if later is None else later < price["current"] * (1 - TOLERANCE)
        rows.append(
            {
                "product_id": known["product_id"].iloc[-1],
                "day": f"{today:%Y-%m-%d}",
                "price": price["current"],
                "usual": price["usual"],
                "verdict": verdict,
                "reason": result["reasons"][0][1],
                "later_day": f"{days.loc[week.index[-1]]:%Y-%m-%d}" if len(week) else None,
                "later_price": later,
                "correct": None
                if cheaper is None or verdict not in ("buy", "wait")
                else float(cheaper == (verdict == "wait")),
            }
        )
    return pd.DataFrame(rows, columns=list(_REPLAYED))


_REPLAYED = {
    "product_id": "string", "day": "string", "price": "double", "usual": "double", "verdict": "string", "reason": "string",
    "later_day": "string", "later_price": "double", "correct": "double",
}  # fmt: skip


def advice_history(spark, prices):
    frame = prices.reindex(columns=["product_id", "date", "avg_price", "currency"]).dropna()
    frame = frame.assign(date=frame["date"].astype(str), avg_price=frame["avg_price"].astype(float))
    schema = ", ".join(f"{name} {kind}" for name, kind in _REPLAYED.items())
    return spark.createDataFrame(frame).groupBy("product_id").applyInPandas(replay, schema).toPandas()


def compute(spark, dataset_id, source_group, generation, products, reviews, prices):
    """All tables for one dataset."""
    known = products.drop_duplicates("product_id").set_index("product_id")
    names = known["product_name"].fillna(known.index.to_series()).to_dict()
    history = advice_history(spark, prices)
    history = history.assign(
        product_name=history["product_id"].map(names),
        category=history["product_id"].map(known["category"]) if "category" in known else None,
        currency=history["product_id"].map(prices.dropna(subset=["currency"]).groupby("product_id")["currency"].last()),
    )
    tables = {"advice_history": history}
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    counts = {"products": len(products), "reviews": len(reviews), "prices": len(prices)}
    tables["insight_runs"] = pd.DataFrame([{"generation": generation, "computed_at": now, **counts}])
    return {name: frame.assign(dataset_id=dataset_id, source_group=source_group) for name, frame in tables.items()}


def save(connection, tables, sqlite=False):
    """Replace every table in one transaction. `tables` is a list of `compute` results."""
    with closing(connection.cursor()) as cursor:
        if not sqlite:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        for name, columns in TABLES.items():
            target = name if sqlite else f"{SCHEMA}.{name}"
            cursor.execute(f"CREATE TABLE IF NOT EXISTS {target} ({', '.join(' '.join(column) for column in columns)})")
            cursor.execute(f"DELETE FROM {target}")
            wanted = [column for column, _ in columns]
            whole = {column for column, kind in columns if kind == "BIGINT"}
            for part in tables:
                frame = part[name].reindex(columns=wanted)
                rows = [
                    tuple(None if pd.isna(v) else int(v) if c in whole else v for c, v in zip(wanted, row))
                    for row in frame.itertuples(index=False)
                ]
                if sqlite:
                    cursor.executemany(f"INSERT INTO {target} VALUES ({', '.join('?' * len(wanted))})", rows)
                else:
                    from psycopg2.extras import execute_values

                    execute_values(
                        cursor, f"INSERT INTO {target} ({', '.join(wanted)}) VALUES %s", rows, page_size=2000
                    )
    connection.commit()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--registry", required=True)
    parser.add_argument("--datasets", required=True, help="comma-separated dataset ids")
    args = parser.parse_args()
    from dashboard.db_connector import DashboardDB
    from serving.registry import DatasetRegistry
    from serving.store import connect_dataset
    from spark.spark_session import SparkSessionFactory

    registry = DatasetRegistry.load(args.registry)
    chosen = [registry.datasets[name] for name in args.datasets.split(",")]
    spark = SparkSessionFactory.get_spark_session("shopping-insights")
    if spark is None:
        raise SystemExit("Spark is unavailable")
    results = []
    for binding in chosen:
        with closing(DashboardDB(binding=binding)) as db:
            products, reviews, prices = db.read_table("products"), db.read_table("reviews"), db.get_price_daily_stats()
            generation = db.read_table("serving_generation")["generation"].iloc[0]
        result = compute(spark, binding.id, binding.source_group, generation, products, reviews, prices)
        print(binding.id, {name: len(frame) for name, frame in result.items()}, flush=True)
        results.append(result)
    spark.stop()
    with closing(connect_dataset(chosen[0])) as connection:
        save(connection, results, sqlite=chosen[0].sqlite_path is not None)
    print("saved", flush=True)


if __name__ == "__main__":
    main()
