"""Multivariate Machine Learning Anomaly Detector using Isolation Forest (Liu, Ting & Zhou, ICDM 2008).

Anomaly score formula:
    s(x, psi) = 2 ** (- E[h(x)] / c(psi))
where:
    E[h(x)] is the average path length of observation x across T randomized Isolation Trees,
    psi = min(max_samples, N) is the sub-sampling size per tree, and
    c(psi) = 2 * H(psi - 1) - 2 * (psi - 1) / psi is the average path length of an unsuccessful BST search.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import math
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd

from config.settings import settings


def average_path_length(n: int) -> float:
    """Exact average path length c(n) = 2 * H(n - 1) - 2 * (n - 1) / n for external BST nodes."""
    if n <= 1:
        return 0.0
    if n == 2:
        return 1.0
    harmonic = float(np.sum(1.0 / np.arange(1, n, dtype=np.float64)))
    return 2.0 * harmonic - (2.0 * (n - 1) / float(n))


@dataclass
class _ITreeNode:
    size: int
    feature: int = -1
    split: float = 0.0
    left: Optional["_ITreeNode"] = None
    right: Optional["_ITreeNode"] = None


def _build_itree(X: np.ndarray, depth: int, max_depth: int, rng: np.random.Generator) -> _ITreeNode:
    n_samples = X.shape[0]
    if depth >= max_depth or n_samples <= 1:
        return _ITreeNode(size=n_samples)
    mins = X.min(axis=0)
    maxs = X.max(axis=0)
    valid_features = np.flatnonzero(maxs > mins + 1e-12)
    if valid_features.size == 0:
        return _ITreeNode(size=n_samples)
    feat = int(rng.choice(valid_features))
    low = float(mins[feat])
    high = float(maxs[feat])
    split = float(rng.uniform(low, high))
    left_mask = X[:, feat] < split
    if not left_mask.any() or left_mask.all():
        return _ITreeNode(size=n_samples)
    return _ITreeNode(
        size=n_samples,
        feature=feat,
        split=split,
        left=_build_itree(X[left_mask], depth + 1, max_depth, rng),
        right=_build_itree(X[~left_mask], depth + 1, max_depth, rng),
    )


def _eval_itree_depths(node: _ITreeNode, X: np.ndarray, indices: np.ndarray, depth: int, out: np.ndarray) -> None:
    if indices.size == 0:
        return
    if node.left is None or node.right is None or node.feature < 0:
        out[indices] = float(depth) + average_path_length(node.size)
        return
    go_left = X[indices, node.feature] < node.split
    _eval_itree_depths(node.left, X, indices[go_left], depth + 1, out)
    _eval_itree_depths(node.right, X, indices[~go_left], depth + 1, out)


class IsolationForestAnomalyDetector:
    """Unsupervised multivariate anomaly detector over daily product behavior."""

    @staticmethod
    def _build_feature_frame(
        df_product_daily: pd.DataFrame,
        df_price_daily: Optional[pd.DataFrame] = None,
    ) -> pd.DataFrame:
        df = df_product_daily.copy()
        if df_price_daily is not None and not df_price_daily.empty:
            if {"product_id", "date", "avg_price"}.issubset(df_price_daily.columns):
                pr = df_price_daily[["product_id", "date", "avg_price"]].copy()
                pr["date"] = pr["date"].astype(str)
                df["date"] = df["date"].astype(str)
                if "avg_price" in df.columns:
                    df = df.merge(pr.rename(columns={"avg_price": "_mart_price"}), on=["product_id", "date"], how="left")
                    df["avg_price"] = pd.to_numeric(df["avg_price"], errors="coerce").fillna(
                        pd.to_numeric(df["_mart_price"], errors="coerce")
                    )
                    df.drop(columns=["_mart_price"], inplace=True)
                else:
                    df = df.merge(pr, on=["product_id", "date"], how="left")

        df["date"] = df["date"].astype(str)
        df["review_count"] = pd.to_numeric(df.get("review_count", 0), errors="coerce").fillna(0.0)
        df["avg_rating"] = pd.to_numeric(df.get("avg_rating", np.nan), errors="coerce")
        df = df.loc[df["avg_rating"].notna() & (df["review_count"] > 0)].sort_values(["product_id", "date"]).reset_index(drop=True)
        if df.empty:
            return df

        if "negative_ratio" in df.columns:
            neg = pd.to_numeric(df["negative_ratio"], errors="coerce").fillna(0.0)
            # Gold mart may store percentage 0..100 or ratio 0..1
            df["_neg_ratio"] = np.where(neg > 1.0, neg / 100.0, neg)
        elif "negative_count" in df.columns:
            neg_cnt = pd.to_numeric(df["negative_count"], errors="coerce").fillna(0.0)
            df["_neg_ratio"] = np.clip(neg_cnt / np.maximum(df["review_count"], 1.0), 0.0, 1.0)
        else:
            df["_neg_ratio"] = np.where(df["avg_rating"] <= 2.5, 0.75, 0.05)

        df["_rating_std"] = pd.to_numeric(df.get("rating_std", 0.0), errors="coerce").fillna(0.0)
        prod_med_rating = df.groupby("product_id")["avg_rating"].transform("median")
        df["_rating_drop"] = np.maximum(0.0, prod_med_rating - df["avg_rating"])
        df["_log_volume"] = np.log1p(df["review_count"])
        prod_med_vol = df.groupby("product_id")["review_count"].transform("median").clip(lower=1.0)
        df["_vol_ratio"] = df["review_count"] / prod_med_vol

        if "avg_price" in df.columns:
            prices = pd.to_numeric(df["avg_price"], errors="coerce")
            df["_price"] = prices
            prod_med_price = df.groupby("product_id")["_price"].transform("median")
            valid_p = prices.notna() & prod_med_price.notna() & (prod_med_price > 0)
            df["_price_dev"] = np.where(valid_p, np.abs(prices - prod_med_price) / prod_med_price, 0.0)
        else:
            df["_price_dev"] = 0.0

        return df

    @classmethod
    def detect_multivariate_anomalies(
        cls,
        df_product_daily: pd.DataFrame,
        df_price_daily: Optional[pd.DataFrame] = None,
        *,
        score_threshold: Optional[float] = None,
        min_samples: Optional[int] = None,
        n_estimators: Optional[int] = None,
        max_samples: int = 256,
        seed: int = 42,
        run_id: Optional[str] = None,
        data_quality_status: str = "unverified",
    ) -> List[Dict[str, Any]]:
        if data_quality_status not in {"valid", "unverified"}:
            return []
        if df_product_daily is None or df_product_daily.empty:
            return []
        if not {"product_id", "date"}.issubset(df_product_daily.columns):
            return []

        threshold = (
            float(score_threshold)
            if score_threshold is not None
            else float(settings.analytics.ml_anomaly_score_threshold)
        )
        min_rows = (
            int(min_samples)
            if min_samples is not None
            else int(settings.analytics.ml_anomaly_min_samples)
        )
        trees_count = (
            int(n_estimators)
            if n_estimators is not None
            else int(settings.analytics.ml_anomaly_n_estimators)
        )

        df = cls._build_feature_frame(df_product_daily, df_price_daily)
        n_total = len(df)
        if n_total < max(4, min_rows):
            return []

        feature_cols = ["avg_rating", "_rating_drop", "_log_volume", "_neg_ratio", "_price_dev"]
        raw_X = df[feature_cols].to_numpy(dtype=np.float64)
        # Robust median/IQR scaling across features
        med = np.median(raw_X, axis=0)
        q75 = np.percentile(raw_X, 75, axis=0)
        q25 = np.percentile(raw_X, 25, axis=0)
        scale = np.where((q75 - q25) > 1e-9, q75 - q25, np.where(np.std(raw_X, axis=0) > 1e-9, np.std(raw_X, axis=0), 1.0))
        X = (raw_X - med) / scale

        psi = min(int(max_samples), n_total)
        c_psi = average_path_length(psi)
        if c_psi <= 0.0:
            return []
        max_depth = max(1, int(math.ceil(math.log2(psi))))

        rng = np.random.default_rng(seed)
        all_indices = np.arange(n_total, dtype=np.int64)
        depth_sum = np.zeros(n_total, dtype=np.float64)

        for _ in range(trees_count):
            sub_idx = rng.choice(n_total, size=psi, replace=False) if psi < n_total else all_indices
            tree = _build_itree(X[sub_idx], 0, max_depth, rng)
            depths = np.zeros(n_total, dtype=np.float64)
            _eval_itree_depths(tree, X, all_indices, 0, depths)
            depth_sum += depths

        mean_depths = depth_sum / float(trees_count)
        scores = np.power(2.0, -mean_depths / c_psi)

        baseline_start = str(df["date"].min())
        baseline_end = str(df["date"].max())
        anomalies: List[Dict[str, Any]] = []

        for idx, score in enumerate(scores):
            s_val = float(score)
            if s_val < threshold:
                continue
            row = df.iloc[idx]
            has_risk_signal = (
                float(row["_rating_drop"]) >= 0.40
                or float(row["_neg_ratio"]) >= 0.35
                or float(row["_price_dev"]) >= 0.12
                or float(row["_vol_ratio"]) >= 3.0
            )
            if not has_risk_signal:
                continue

            pid = str(row["product_id"])
            day = str(row["date"])
            ts_str = f"{day}T00:00:00Z" if "T" not in day else day
            raw_key = f"PRODUCT|{pid}|ML_ISOLATION_FOREST|{ts_str}"
            event_id = f"anom_{hashlib.sha256(raw_key.encode('utf-8')).hexdigest()[:20]}"
            anomalies.append(
                {
                    "event_id": event_id,
                    "entity_type": "PRODUCT",
                    "entity_id": pid,
                    "anomaly_type": "ML_ISOLATION_FOREST",
                    "score": round(s_val, 4),
                    "timestamp": ts_str,
                    "run_id": run_id,
                    "data_quality_status": data_quality_status,
                    "baseline_sample_size": int(n_total),
                    "baseline_sample_unit": "product_days",
                    "baseline_method": "isolation_forest_multivariate",
                    "baseline_start": baseline_start,
                    "baseline_end": baseline_end,
                    "current_sample_size": int(row["review_count"]),
                    "description": (
                        f"Isolation Forest ML outlier (s={s_val:.3f}, E[h]={mean_depths[idx]:.2f}): "
                        f"rating={float(row['avg_rating']):.2f} (-{float(row['_rating_drop']):.2f}), "
                        f"reviews={int(row['review_count'])}, neg={float(row['_neg_ratio']):.0%}, "
                        f"price_dev={float(row['_price_dev']):.1%}"
                    ),
                }
            )

        return anomalies
