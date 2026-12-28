"""TDD unit tests for Multivariate Machine Learning Anomaly Detection (Isolation Forest)."""

import numpy as np
import pandas as pd
import pytest

pytestmark = pytest.mark.unit


def test_isolation_forest_path_length_normalization_and_outlier_scoring():
    from analytics.anomaly.ml_anomaly import IsolationForestAnomalyDetector, average_path_length

    # Exact formula c(n) = 2*H(n-1) - 2*(n-1)/n from Liu, Ting & Zhou (ICDM 2008)
    assert average_path_length(1) == 0.0
    assert average_path_length(2) == 1.0
    assert average_path_length(256) > 9.0

    rng = np.random.default_rng(42)
    rows = []
    # 50 normal product-days across 5 products
    for p_idx in range(5):
        pid = f"prod_{p_idx}"
        for d_idx in range(1, 11):
            day = f"2026-12-{d_idx:02d}"
            rows.append(
                {
                    "product_id": pid,
                    "date": day,
                    "review_count": int(rng.integers(3, 8)),
                    "avg_rating": float(np.round(rng.uniform(4.2, 4.7), 2)),
                    "rating_std": 0.35,
                    "negative_ratio": float(np.round(rng.uniform(0.0, 0.12), 2)),
                    "avg_price": 20_000_000.0 + float(rng.uniform(-200_000, 200_000)),
                }
            )
    # Inject 1 extreme multivariate anomaly day (simultaneous rating collapse + review surge + price distortion)
    rows.append(
        {
            "product_id": "prod_0",
            "date": "2026-12-15",
            "review_count": 95,
            "avg_rating": 1.35,
            "rating_std": 0.85,
            "negative_ratio": 0.92,
            "avg_price": 7_500_000.0,
        }
    )
    df_daily = pd.DataFrame(rows)

    anomalies = IsolationForestAnomalyDetector.detect_multivariate_anomalies(
        df_daily,
        score_threshold=0.68,
        min_samples=25,
        n_estimators=100,
        seed=42,
        run_id="ml-run-01",
        data_quality_status="valid",
    )
    assert len(anomalies) >= 1
    top = max(anomalies, key=lambda item: item["score"])
    assert top["entity_id"] == "prod_0"
    assert top["anomaly_type"] == "ML_ISOLATION_FOREST"
    assert 0.68 <= top["score"] <= 1.0
    assert top["run_id"] == "ml-run-01"
    assert top["data_quality_status"] == "valid"
    assert top["baseline_method"] == "isolation_forest_multivariate"
    assert top["baseline_sample_unit"] == "product_days"
    assert top["baseline_sample_size"] == 51
    assert "Isolation Forest" in top["description"]

    # Deterministic event_id and score under fixed seed
    again = IsolationForestAnomalyDetector.detect_multivariate_anomalies(
        df_daily,
        score_threshold=0.68,
        min_samples=25,
        n_estimators=100,
        seed=42,
        run_id="ml-run-01",
        data_quality_status="valid",
    )
    assert [a["event_id"] for a in anomalies] == [a["event_id"] for a in again]
    assert [a["score"] for a in anomalies] == [a["score"] for a in again]

    # Fail-closed when DQ failed or sample size < min_samples
    assert (
        IsolationForestAnomalyDetector.detect_multivariate_anomalies(
            df_daily, data_quality_status="failed", min_samples=25
        )
        == []
    )
    assert (
        IsolationForestAnomalyDetector.detect_multivariate_anomalies(
            df_daily.head(10), data_quality_status="valid", min_samples=25
        )
        == []
    )
