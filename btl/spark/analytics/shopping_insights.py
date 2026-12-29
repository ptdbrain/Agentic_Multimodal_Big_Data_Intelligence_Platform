"""Three precomputed answers for shoppers, over several datasets at once and written to their own schema.

advice_history   what the price advice said on every past day, and whether the price a week later proved it right
ring_*           groups of accounts that praise or attack the same products together with nearly the same words
review_parts     every praise or complaint in the reviews, for the question page

    python -m spark.analytics.shopping_insights --registry <registry.yml> --datasets sim-shopping,tiki

Source datasets are only read. Every output row keeps its dataset and source group.
"""

import argparse
import re
from contextlib import closing
from datetime import datetime, timezone

import pandas as pd

HORIZON = 7  # days between the advice and the price that judges it
TOLERANCE = 0.02  # a price within 2% counts as unchanged
MIN_WORDS, MIN_SHARED, MIN_ACCOUNTS, MAX_HOURS = 8, 3, 3, 48
MAX_DISTANCE = 0.6  # 1 - share of common word pairs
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
    "ring_links": [*KEYS, ("ring_id", "BIGINT"), ("a", "TEXT"), ("b", "TEXT"), ("products", "BIGINT"), ("similarity", "DOUBLE PRECISION")],
    "ring_reviews": [
        *KEYS, ("ring_id", "BIGINT"), ("user_id", "TEXT"), ("review_id", "TEXT"), ("product_id", "TEXT"), ("product_name", "TEXT"),
        ("rating", "DOUBLE PRECISION"), ("review_text", "TEXT"), ("review_date", "TEXT"),
    ],
    "ring_products": [
        *KEYS, ("ring_id", "BIGINT"), ("product_id", "TEXT"), ("product_name", "TEXT"), ("ring_reviews", "BIGINT"), ("reviews", "BIGINT"),
        ("stars", "DOUBLE PRECISION"), ("stars_without", "DOUBLE PRECISION"),
    ],
    "review_parts": [
        *KEYS, ("product_id", "TEXT"), ("review_id", "TEXT"), ("rating", "DOUBLE PRECISION"), ("day", "TEXT"), ("sentence", "TEXT"),
        ("part", "TEXT"), ("liked", "BIGINT"), ("aspects", "TEXT"), ("in_ring", "BIGINT"),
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


def account_links(spark, reviews):
    """Pairs of accounts that wrote nearly the same about at least MIN_SHARED products, each time within MAX_HOURS."""
    from pyspark.ml.feature import HashingTF, MinHashLSH
    from pyspark.sql import functions as F

    frame = reviews.assign(
        words=reviews["review_text"].fillna("").map(lambda text: re.findall(r"\w+", text.lower())),
        at=pd.to_datetime(reviews["review_date"], utc=True, errors="coerce", format="mixed"),
    ).dropna(subset=["user_id", "at"])
    frame = frame.loc[frame["words"].str.len() >= MIN_WORDS]
    # An account needs MIN_SHARED products to be linked at all, so the others never enter the similarity search
    busy = frame.groupby("user_id")["product_id"].transform("nunique") >= MIN_SHARED
    frame = frame.loc[busy]
    empty = pd.DataFrame(columns=["a", "b", "products", "similarity"])
    if frame.empty:
        return empty
    rows = [
        (review, user, product, at.timestamp(), [" ".join(pair) for pair in zip(words, words[1:])])
        for review, user, product, at, words in zip(
            frame["review_id"], frame["user_id"], frame["product_id"], frame["at"], frame["words"]
        )
    ]
    data = spark.createDataFrame(
        rows, "review_id string, user_id string, product_id string, at double, pairs array<string>"
    )
    hashed = HashingTF(inputCol="pairs", outputCol="features", numFeatures=1 << 18, binary=True).transform(data).cache()
    model = MinHashLSH(inputCol="features", outputCol="hashes", numHashTables=8, seed=20261230).fit(hashed)
    a, b = F.col("datasetA"), F.col("datasetB")
    found = (
        model.approxSimilarityJoin(hashed, hashed, MAX_DISTANCE, distCol="distance")
        .where(
            (a["user_id"] < b["user_id"])
            & (a["product_id"] == b["product_id"])
            & (F.abs(a["at"] - b["at"]) <= MAX_HOURS * 3600)
        )
        .groupBy(a["user_id"].alias("a"), b["user_id"].alias("b"))
        .agg(F.countDistinct(a["product_id"]).alias("products"), (1 - F.avg("distance")).alias("similarity"))
        .where(F.col("products") >= MIN_SHARED)
        .toPandas()
    )
    hashed.unpersist()
    return found if len(found) else empty


def components(links):
    """Account -> group number, largest group first. Groups under MIN_ACCOUNTS are left out."""
    # shortcut: joined in memory, move to GraphFrames when links no longer fit on one machine
    parent = {}

    def root(name):
        parent.setdefault(name, name)
        while parent[name] != name:
            parent[name] = name = parent[parent[name]]
        return name

    for a, b in zip(links["a"], links["b"]):
        parent[root(a)] = root(b)
    groups = {}
    for name in sorted(parent):
        groups.setdefault(root(name), []).append(name)
    kept = sorted((g for g in groups.values() if len(g) >= MIN_ACCOUNTS), key=lambda g: (-len(g), g))
    return {name: number for number, group in enumerate(kept, 1) for name in group}


def ring_tables(links, reviews, names):
    member = components(links)
    links = links.assign(ring_id=links["a"].map(member)).dropna(subset=["ring_id"])
    own = reviews.assign(
        ring_id=reviews["user_id"].map(member), rating=pd.to_numeric(reviews["rating"], errors="coerce")
    )
    mine = own.dropna(subset=["ring_id"])
    # What a member bought alone is not the group's work
    mine = mine.loc[mine.groupby(["ring_id", "product_id"])["user_id"].transform("nunique") >= 2]
    mine = mine.assign(product_name=mine["product_id"].map(names), review_date=mine["review_date"].astype(str))
    products = []
    for (ring, product), rows in mine.groupby(["ring_id", "product_id"]):
        everyone = own.loc[own["product_id"].eq(product)]
        others = everyone.loc[~everyone["review_id"].isin(mine["review_id"]), "rating"]
        products.append(
            {
                "ring_id": ring,
                "product_id": product,
                "product_name": names.get(product),
                "ring_reviews": len(rows),
                "reviews": len(everyone),
                "stars": everyone["rating"].mean(),
                "stars_without": others.mean() if len(others) else None,
            }
        )
    return {"ring_links": links, "ring_reviews": mine, "ring_products": pd.DataFrame(products)}


def split_reviews(spark, reviews):
    """One row per praise, complaint or neutral remark."""

    def split(batches):
        from dashboard.advice import aspects_in, review_parts

        for batch in batches:
            rows = [
                (
                    product,
                    review,
                    stars,
                    day,
                    sentence,
                    part,
                    None if liked is None else int(liked),
                    "|".join(aspects_in(part)),
                )
                for product, review, stars, day, text in batch.itertuples(index=False)
                for sentence, part, liked in review_parts(stars, text)
            ]
            frame = pd.DataFrame(
                rows, columns=["product_id", "review_id", "rating", "day", "sentence", "part", "liked", "aspects"]
            )
            yield frame.assign(liked=frame["liked"].astype("Int64"))

    frame = pd.DataFrame(
        {
            "product_id": reviews["product_id"],
            "review_id": reviews["review_id"],
            "rating": pd.to_numeric(reviews["rating"], errors="coerce"),
            "day": pd.to_datetime(reviews["review_date"], utc=True, errors="coerce", format="mixed").dt.strftime(
                "%Y-%m-%d"
            ),
            "text": reviews["review_text"].fillna("").astype(str),
        }
    ).dropna(subset=["rating", "day"])
    schema = "product_id string, review_id string, rating double, day string, sentence string, part string, liked long, aspects string"
    return spark.createDataFrame(frame).repartition(4).mapInPandas(split, schema).toPandas()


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
    tables = {"advice_history": history, **ring_tables(account_links(spark, reviews), reviews, names)}
    parts = split_reviews(spark, reviews)
    tables["review_parts"] = parts.assign(
        in_ring=parts["review_id"].isin(tables["ring_reviews"]["review_id"]).astype(int)
    )
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    counts = {"products": len(products), "reviews": len(reviews), "prices": len(prices)}
    tables["insight_runs"] = pd.DataFrame([{"generation": generation, "computed_at": now, **counts}])
    return {name: frame.assign(dataset_id=dataset_id, source_group=source_group) for name, frame in tables.items()}


def save(connection, tables, sqlite=False):
    """Replace every table in one transaction. `tables` is a list of `compute` results."""
    with closing(connection.cursor()) as cursor:
        if not sqlite:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        offset = 0  # group numbers stay unique across datasets
        for part in tables:
            for name in ("ring_links", "ring_reviews", "ring_products"):
                if len(part[name]):
                    part[name] = part[name].assign(ring_id=part[name]["ring_id"] + offset)
            offset = max([offset, *part["ring_reviews"].get("ring_id", pd.Series(dtype=float))])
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
