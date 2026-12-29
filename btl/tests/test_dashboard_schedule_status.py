"""Unit tests for collection schedule countdowns, DLQ funnel reconciliation, and keyword extraction."""

from datetime import datetime, timezone
import json
from pathlib import Path
import pandas as pd
import pytest

pytestmark = pytest.mark.unit


def test_cron_countdown_handles_same_day_and_midnight_rollover_in_ict():
    from dashboard.schedule_status import compute_next_cron_run, format_countdown_hms

    # 2026-12-29 01:30:00 UTC == 2026-12-29 08:30:00 Asia/Ho_Chi_Minh -> 09:00 ICT is 30m away
    now_morning = datetime(2026, 12, 29, 1, 30, 0, tzinfo=timezone.utc)
    nxt = compute_next_cron_run("0 9 * * *", "Asia/Ho_Chi_Minh", now_utc=now_morning)
    assert nxt is not None
    diff = int((nxt - now_morning).total_seconds())
    assert diff == 1800
    assert format_countdown_hms(diff) == "00:30:00"

    # 2026-12-29 14:15:45 UTC == 2026-12-29 21:15:45 ICT -> next 09:00 ICT is tomorrow (11h 44m 15s)
    now_evening = datetime(2026, 12, 29, 14, 15, 45, tzinfo=timezone.utc)
    nxt_tomorrow = compute_next_cron_run("0 9 * * *", "Asia/Ho_Chi_Minh", now_utc=now_evening)
    assert nxt_tomorrow is not None
    diff2 = int((nxt_tomorrow - now_evening).total_seconds())
    assert diff2 == 11 * 3600 + 44 * 60 + 15
    assert format_countdown_hms(diff2) == "11:44:15"
    assert format_countdown_hms(None) == "--:--:--"


def test_load_schedule_overview_separates_system_countdown_from_snapshot_dataset(tmp_path):
    from dashboard.schedule_status import load_schedule_overview

    captures_root = tmp_path / "captures"
    for job_id, records, cap_ts in [
        ("tiki", 74, "2026-12-16T02:05:00Z"),
        ("web", 40, "2026-12-16T03:05:00Z"),
    ]:
        run_dir = captures_root / job_id / "run_01"
        run_dir.mkdir(parents=True)
        (run_dir / "manifest.json").write_text(
            json.dumps(
                {
                    "job_id": job_id,
                    "namespace": f"docker-{job_id}",
                    "run_id": "run_01",
                    "state": "complete",
                    "started_at": cap_ts,
                    "captured_at": cap_ts,
                    "processed_at": cap_ts,
                    "input_records": records,
                }
            ),
            encoding="utf-8",
        )

    cfg_file = tmp_path / "source-jobs.yml"
    cfg_file.write_text(
        json.dumps(
            {
                "version": 1,
                "root": str(captures_root),
                "jobs": [
                    {
                        "id": "tiki",
                        "adapter": "tiki",
                        "source_group": "marketplace",
                        "namespace": "docker-tiki",
                        "owner": "airflow",
                        "schedule": "0 9 * * *",
                        "timezone": "Asia/Ho_Chi_Minh",
                        "minimum_records": 1,
                    },
                    {
                        "id": "web",
                        "adapter": "web",
                        "source_group": "web_content",
                        "namespace": "docker-web",
                        "owner": "airflow",
                        "schedule": "0 10 * * *",
                        "timezone": "Asia/Ho_Chi_Minh",
                        "minimum_records": 1,
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    # 02:30 UTC == 09:30 ICT -> tiki (09:00) passed today, so web (10:00 ICT) is next in 30m!
    now = datetime(2026, 12, 29, 2, 30, 0, tzinfo=timezone.utc)
    snap_view = load_schedule_overview(cfg_file, now_utc=now, active_dataset_id="sim-marketplace")
    assert snap_view["has_scheduler_config"] is True
    assert snap_view["system_next_job_id"] == "web"
    assert snap_view["system_countdown_hms"] == "00:30:00"
    assert snap_view["scheduler_paused"] is True  # 2026-12-16 -> >36h ago
    assert snap_view["active_dataset_mode"] == "snapshot"
    assert len(snap_view["jobs"]) == 2
    assert snap_view["jobs"][0]["completed_runs"] == 1

    tiki_view = load_schedule_overview(cfg_file, now_utc=now, active_dataset_id="tiki")
    assert tiki_view["active_dataset_mode"] == "scheduled"
    assert tiki_view["active_job"]["id"] == "tiki"

    missing_view = load_schedule_overview(tmp_path / "nonexistent.yml", now_utc=now, active_dataset_id="tiki")
    assert missing_view["has_scheduler_config"] is False
    assert missing_view["system_countdown_hms"] == "--:--:--"


def test_reconcile_pipeline_funnel_combines_lake_dlq_with_sql_and_falls_back_cleanly():
    from dashboard.schedule_status import reconcile_pipeline_funnel

    dq = pd.DataFrame(
        [
            {"dataset_name": "products", "records_received": 324, "records_valid": 324, "records_invalid": 0, "records_duplicate": 0, "dq_score": 100.0},
            {"dataset_name": "reviews", "records_received": 14520, "records_valid": 14520, "records_invalid": 0, "records_duplicate": 0, "dq_score": 100.0},
            {"dataset_name": "prices", "records_received": 9720, "records_valid": 9720, "records_invalid": 0, "records_duplicate": 0, "dq_score": 100.0},
        ]
    )

    class StubLake:
        def dead_letter_count(self):
            return 120

    res = reconcile_pipeline_funnel(
        dq, products_count=324, reviews_count=14520, gold_rows=17907, anomaly_count=639, lake=StubLake()
    )
    assert res["raw_received"] == 24684
    assert res["rejected_or_dlq"] == 120
    assert res["silver_valid"] == 24564
    assert res["gold_rows"] == 17907
    assert res["anomaly_count"] == 639
    assert res["avg_dq_score"] == 100.0

    # Pure SQLite fallback without lake
    no_lake = reconcile_pipeline_funnel(pd.DataFrame(), products_count=0, reviews_count=0, gold_rows=0, anomaly_count=0, lake=None)
    assert no_lake["raw_received"] == 0
    assert no_lake["rejected_or_dlq"] == 0
    assert no_lake["avg_dq_score"] is None


def test_reconcile_pipeline_funnel_counts_all_120_individual_dlq_json_objects():
    from dashboard.schedule_status import reconcile_pipeline_funnel

    dq = pd.DataFrame(
        [
            {"dataset_name": "products", "records_received": 324, "records_valid": 324, "records_invalid": 0, "records_duplicate": 0, "dq_score": 100.0},
            {"dataset_name": "reviews", "records_received": 14520, "records_valid": 14520, "records_invalid": 0, "records_duplicate": 0, "dq_score": 100.0},
            {"dataset_name": "prices", "records_received": 9720, "records_valid": 9720, "records_invalid": 0, "records_duplicate": 0, "dq_score": 100.0},
        ]
    )

    class OneRecordPerObjectLake:
        class binding:
            id = "sim-marketplace-120"

        def objects(self, prefix: str):
            assert prefix == "bronze/dead-letter/"
            for i in range(120):
                yield f"bronze/dead-letter/batch_{i:04d}.json", 128

        def read_bytes(self, key: str, max_bytes: int = 5 * 1024 * 1024) -> bytes:
            return b'[{"error_type": "SCHEMA_VALIDATION_ERROR"}]'

    res = reconcile_pipeline_funnel(
        dq, products_count=324, reviews_count=14520, gold_rows=17907, anomaly_count=639, lake=OneRecordPerObjectLake()
    )
    assert res["lake_dlq"] == 120
    assert res["rejected_or_dlq"] == 120
    assert res["raw_received"] == 24684


def test_extract_hot_keywords_filters_vietnamese_and_english_stopwords():
    from dashboard.schedule_status import extract_hot_keywords

    texts = [
        "Pin rất trâu, màn hình đẹp và sạc nhanh cực kỳ ổn định!",
        "Pin khỏe nhưng camera chụp đêm hơi nhiễu, sạc nhanh tốt.",
        "Màn hình sắc nét, pin dùng cả ngày không hết, giao hàng nhanh.",
    ]
    kws = dict(extract_hot_keywords(texts, top_n=8))
    assert "pin" in kws
    assert kws["pin"] >= 3
    assert "rất" not in kws
    assert "và" not in kws


def test_extract_hot_keywords_keeps_two_syllable_vietnamese_words_together():
    from dashboard.schedule_status import extract_hot_keywords

    texts = ["Rất hài lòng, pin khỏe", "Hài lòng về camera", "Camera chụp nét, hài lòng"]
    keywords = dict(extract_hot_keywords(texts))
    assert keywords["hài lòng"] == 3
    assert "hài" not in keywords and "lòng" not in keywords
    assert keywords["camera"] == 2
