"""Deliver committed statistical alert transitions from dataset outboxes."""

import argparse
from contextlib import ExitStack, closing
import logging
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from serving.notifications import deliver_notifications
from serving.registry import DatasetRegistry


def resolve_price_bindings(registry: DatasetRegistry, spec: str | None) -> list:
    if not spec or not str(spec).strip():
        return []
    tokens = [item.strip() for item in str(spec).split(",") if item.strip()]
    if not tokens:
        return []
    if len(tokens) == 1 and tokens[0].lower() == "all":
        from scripts.run_scheduled_backup import environment

        selected = []
        for binding in registry.datasets.values():
            if binding.kind != "commerce" or binding.source_group not in {"marketplace", "simulation"}:
                continue
            if binding.sqlite_path is not None or not binding.environment_file:
                continue
            env = environment(binding.environment_file)
            if env.get("KAFKA_BOOTSTRAP_SERVERS") and env.get("KAFKA_TOPIC_PRICES"):
                selected.append(binding)
        if not selected:
            raise ValueError("No eligible PostgreSQL price-stream datasets configured")
        return selected
    if any(token.lower() == "all" for token in tokens):
        raise ValueError("Cannot combine 'all' with explicit dataset IDs")
    seen = []
    for token in tokens:
        if token not in seen:
            seen.append(token)
    return [registry.datasets[token] for token in seen]


def _normalize_price_sources(price_source) -> list:
    if price_source is None:
        return []
    if isinstance(price_source, tuple) and len(price_source) == 3 and not isinstance(price_source[0], (list, tuple)):
        return [price_source]
    return list(price_source)


def worker_loop(args, price_source=None):
    sources = _normalize_price_sources(price_source)
    while True:
        failed = False
        if sources:
            from scripts.run_price_alert_stream import consume_price_batch

            for entry in sources:
                outcomes = consume_price_batch(*entry, timeout_ms=200)
                if outcomes:
                    logging.info("Kafka price batch outcomes: %s", dict(outcomes))
        for binding in DatasetRegistry.load(args.registry).datasets.values():
            try:
                deliver_notifications(binding)
            except Exception as error:
                failed = True
                logging.error("Alert delivery for %s failed: %s", binding.id, type(error).__name__)
        if args.once:
            if failed:
                raise SystemExit(1)
            return
        time.sleep(5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry", type=Path, required=True)
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--price-dataset",
        default=os.environ.get("PRICE_ALERT_DATASET"),
        help="Dataset ID, comma-separated dataset IDs, or 'all' for Kafka price topics",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    registry = DatasetRegistry.load(args.registry)
    bindings = resolve_price_bindings(registry, args.price_dataset)
    if not bindings:
        worker_loop(args)
        return
    from scripts.run_price_alert_stream import open_price_source
    from serving.admission import writer_transaction
    from serving.price_stream import initialize_price_stream
    from serving.store import ServingStore, connect_dataset

    with ExitStack() as stack:
        sources = []
        for binding in bindings:
            consumer, source = open_price_source(binding)
            stack.enter_context(closing(consumer))
            connection = stack.enter_context(closing(connect_dataset(binding)))
            store = ServingStore(connection, binding.id, binding.source_group)
            with writer_transaction(connection):
                initialize_price_stream(store)
            sources.append((store, consumer, source))
        # A price-processing error ends the process. Restarting rejoins from the
        # last committed offsets without accidentally advancing a failed batch.
        worker_loop(args, sources)


if __name__ == "__main__":
    main()
