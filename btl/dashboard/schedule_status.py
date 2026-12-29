"""Collection schedule countdowns, Medallion + DLQ funnel accounting, and keyword extraction."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import yaml

_DLQ_CACHE: dict[tuple[str, int, int], int] = {}

_STOPWORDS = frozenset(
    {
        "và", "của", "là", "có", "rất", "được", "cho", "trong", "khi", "với", "nhưng",
        "các", "một", "này", "đã", "không", "cũng", "thì", "như", "từ", "đến", "trên",
        "dưới", "hơn", "nhất", "cực", "kỳ", "hơi", "quá", "lắm", "nên", "vẫn", "còn",
        "mình", "tôi", "bạn", "em", "anh", "shop", "sản", "phẩm", "hàng", "mua", "dùng",
        "thấy", "theo", "ngày", "lần", "cả", "hết", "tốt", "đẹp", "ổn", "ok", "oke",
        "the", "and", "for", "with", "this", "that", "very", "from", "have", "has",
        "was", "are", "but", "not", "all", "good", "great", "product", "use", "used",
    }
)

_COMPOUND_KEYWORDS = (
    "sạc nhanh",
    "màn hình",
    "chính hãng",
    "giao hàng",
    "chống ồn",
    "thời lượng pin",
    "nhiệt độ",
    "bảo hành",
    "âm thanh",
    "hiệu năng",
    "thiết kế",
    "giá tốt",
    "đóng gói",
    "chụp đêm",
)


def _parse_cron_field(token: str, min_val: int, max_val: int) -> set[int] | None:
    token = token.strip()
    if token == "*":
        return set(range(min_val, max_val + 1))
    values: set[int] = set()
    for part in token.split(","):
        part = part.strip()
        step = 1
        if "/" in part:
            base, step_s = part.split("/", 1)
            if not step_s.isdigit() or int(step_s) <= 0:
                return None
            step = int(step_s)
        else:
            base = part
        if base == "*":
            lo, hi = min_val, max_val
        elif "-" in base:
            a, b = base.split("-", 1)
            if not (a.isdigit() and b.isdigit()):
                return None
            lo, hi = int(a), int(b)
        elif base.isdigit():
            lo = hi = int(base)
        else:
            return None
        if lo < min_val or hi > max_val or lo > hi:
            return None
        values.update(range(lo, hi + 1, step))
    return values or None


def compute_next_cron_run(
    cron_expr: str, tz_name: str = "Asia/Ho_Chi_Minh", now_utc: datetime | None = None
) -> datetime | None:
    """Compute the next execution instant (in UTC) for a standard 5-field cron expression."""
    if not cron_expr or not isinstance(cron_expr, str):
        return None
    parts = cron_expr.strip().split()
    if len(parts) != 5:
        return None
    minutes = _parse_cron_field(parts[0], 0, 59)
    hours = _parse_cron_field(parts[1], 0, 23)
    doms = _parse_cron_field(parts[2], 1, 31)
    months = _parse_cron_field(parts[3], 1, 12)
    dows = _parse_cron_field(parts[4], 0, 7)
    if not (minutes and hours and doms and months and dows):
        return None
    if 7 in dows:
        dows.add(0)

    tz = ZoneInfo(tz_name)
    base_utc = now_utc or datetime.now(timezone.utc)
    if base_utc.tzinfo is None:
        base_utc = base_utc.replace(tzinfo=timezone.utc)
    local_now = base_utc.astimezone(tz)
    probe = local_now.replace(second=0, microsecond=0) + timedelta(minutes=1)

    for _ in range(366):
        if probe.month not in months or probe.day not in doms:
            probe = (probe + timedelta(days=1)).replace(hour=0, minute=0)
            continue
        cron_dow = (probe.weekday() + 1) % 7  # Python Monday=0 -> Cron Sunday=0, Monday=1..Saturday=6
        if cron_dow not in dows:
            probe = (probe + timedelta(days=1)).replace(hour=0, minute=0)
            continue
        valid_hours = sorted(h for h in hours if h >= probe.hour)
        matched = False
        for h in valid_hours:
            start_min = probe.minute if h == probe.hour else 0
            valid_mins = sorted(m for m in minutes if m >= start_min)
            if valid_mins:
                candidate = probe.replace(hour=h, minute=valid_mins[0], second=0, microsecond=0)
                return candidate.astimezone(timezone.utc)
        if not matched:
            probe = (probe + timedelta(days=1)).replace(hour=0, minute=0)
    return None


def describe_cron_vi(cron_expr: str, tz_name: str = "Asia/Ho_Chi_Minh") -> str:
    parts = (cron_expr or "").strip().split()
    tz_short = "ICT" if "Ho_Chi_Minh" in tz_name else tz_name
    if len(parts) == 5 and parts[0].isdigit() and parts[1].isdigit() and parts[2:] == ["*", "*", "*"]:
        return f"Hằng ngày lúc {int(parts[1]):02d}:{int(parts[0]):02d} ({tz_short})"
    if len(parts) == 5 and parts[0].isdigit() and parts[1].startswith("*/"):
        return f"Định kỳ mỗi {parts[1][2:]} giờ ({tz_short})"
    return f"Lịch Cron: {cron_expr} ({tz_short})"


def format_countdown_hms(seconds: int | float | None) -> str:
    if seconds is None:
        return "--:--:--"
    rem = max(0, int(round(seconds)))
    hrs, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    return f"{hrs:02d}:{mins:02d}:{secs:02d}"


def _parse_iso_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def load_schedule_overview(
    config_path: str | Path | None = None,
    *,
    now_utc: datetime | None = None,
    active_dataset_id: str | None = None,
) -> dict[str, Any]:
    """Read managed collection schedules + manifest histories and compute next-run countdowns."""
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    resolved_path = Path(config_path) if config_path else (
        Path(os.environ["SOURCE_JOBS_CONFIG"]) if os.environ.get("SOURCE_JOBS_CONFIG") else None
    )
    empty = {
        "has_scheduler_config": False,
        "jobs": [],
        "system_next_job_id": None,
        "system_next_run_utc": None,
        "system_next_epoch_ms": None,
        "system_remaining_seconds": None,
        "system_countdown_hms": "--:--:--",
        "system_schedule_label": "Nạp theo phiên (Snapshot)",
        "scheduler_paused": False,
        "total_completed_runs": 0,
        "total_manifest_records": 0,
        "active_dataset_mode": "snapshot",
        "active_job": None,
    }
    if resolved_path is None or not resolved_path.is_file():
        return empty

    try:
        raw_cfg = yaml.safe_load(resolved_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return empty
    if not isinstance(raw_cfg, dict) or not raw_cfg.get("jobs"):
        return empty

    captures_root = Path(str(raw_cfg.get("root", "")))
    jobs_out: list[dict[str, Any]] = []
    latest_capture_overall: datetime | None = None

    for job in raw_cfg["jobs"]:
        job_id = str(job.get("id", ""))
        tz_name = str(job.get("timezone", "Asia/Ho_Chi_Minh"))
        cron = str(job.get("schedule", ""))
        nxt_utc = compute_next_cron_run(cron, tz_name, now_utc=now)
        rem_sec = int((nxt_utc - now).total_seconds()) if nxt_utc else None

        manifests = []
        job_dir = captures_root / job_id
        if captures_root and job_dir.is_dir():
            for mf_path in sorted(job_dir.glob("*/manifest.json")):
                try:
                    manifests.append(json.loads(mf_path.read_text(encoding="utf-8")))
                except (OSError, ValueError):
                    continue
        manifests.sort(key=lambda m: (str(m.get("started_at") or ""), str(m.get("run_id") or "")))
        latest = manifests[-1] if manifests else {}

        cap_times = [dt for m in manifests if (dt := _parse_iso_ts(m.get("captured_at")))]
        proc_times = [dt for m in manifests if (dt := _parse_iso_ts(m.get("processed_at")))]
        last_cap = max(cap_times) if cap_times else None
        last_proc = max(proc_times) if proc_times else None
        if last_cap and (latest_capture_overall is None or last_cap > latest_capture_overall):
            latest_capture_overall = last_cap

        completed = sum(1 for m in manifests if m.get("state") == "complete")
        cum_records = sum(int(m.get("input_records") or 0) for m in manifests if isinstance(m.get("input_records"), int))

        jobs_out.append(
            {
                "id": job_id,
                "source_group": str(job.get("source_group", "")),
                "namespace": str(job.get("namespace", "")),
                "owner": str(job.get("owner", "airflow")),
                "schedule": cron,
                "timezone": tz_name,
                "schedule_vi": describe_cron_vi(cron, tz_name),
                "next_run_utc": nxt_utc.isoformat() if nxt_utc else None,
                "next_run_local": nxt_utc.astimezone(ZoneInfo(tz_name)).strftime("%H:%M · %d/%m") if nxt_utc else "—",
                "next_epoch_ms": int(nxt_utc.timestamp() * 1000) if nxt_utc else None,
                "remaining_seconds": rem_sec,
                "countdown_hms": format_countdown_hms(rem_sec),
                "total_runs": len(manifests),
                "completed_runs": completed,
                "latest_state": str(latest.get("state", "idle")),
                "latest_input_records": int(latest.get("input_records") or 0),
                "cumulative_input_records": cum_records,
                "last_captured_at": last_cap.isoformat() if last_cap else None,
                "last_processed_at": last_proc.isoformat() if last_proc else None,
            }
        )

    upcoming = [j for j in jobs_out if j["remaining_seconds"] is not None]
    soonest = min(upcoming, key=lambda j: j["remaining_seconds"]) if upcoming else None
    paused = bool(latest_capture_overall and (now - latest_capture_overall) > timedelta(hours=36))

    active_job = next((j for j in jobs_out if j["id"] == active_dataset_id), None)
    return {
        "has_scheduler_config": True,
        "jobs": jobs_out,
        "system_next_job_id": soonest["id"] if soonest else None,
        "system_next_run_utc": soonest["next_run_utc"] if soonest else None,
        "system_next_run_local": soonest["next_run_local"] if soonest else "—",
        "system_next_epoch_ms": soonest["next_epoch_ms"] if soonest else None,
        "system_remaining_seconds": soonest["remaining_seconds"] if soonest else None,
        "system_countdown_hms": soonest["countdown_hms"] if soonest else "--:--:--",
        "system_schedule_label": soonest["schedule_vi"] if soonest else "Hằng ngày",
        "scheduler_paused": paused,
        "total_completed_runs": sum(j["completed_runs"] for j in jobs_out),
        "total_manifest_records": sum(j["cumulative_input_records"] for j in jobs_out),
        "active_dataset_mode": "scheduled" if active_job is not None else "snapshot",
        "active_job": active_job,
    }


def _count_lake_dead_letters(lake: Any) -> int:
    if lake is None:
        return 0
    if hasattr(lake, "dead_letter_count"):
        try:
            return max(0, int(lake.dead_letter_count()))
        except Exception:
            return 0
    if not (hasattr(lake, "objects") and hasattr(lake, "read_bytes")):
        return 0
    try:
        objs = [(name, sz) for name, sz in lake.objects("bronze/dead-letter/") if name.endswith((".json", ".jsonl"))]
        if not objs:
            return 0
        binding_id = getattr(getattr(lake, "binding", None), "id", "default")
        cache_key = (str(binding_id), len(objs), sum(sz for _, sz in objs))
        if cache_key in _DLQ_CACHE:
            return _DLQ_CACHE[cache_key]
        total = 0
        for name, sz in objs[:5000]:
            if sz <= 0 or sz > 5 * 1024 * 1024:
                continue
            raw = lake.read_bytes(name, max_bytes=5 * 1024 * 1024).decode("utf-8", errors="replace").strip()
            if not raw:
                continue
            if raw.startswith("["):
                parsed = json.loads(raw)
                if isinstance(parsed, list):
                    total += len(parsed)
            else:
                total += sum(1 for line in raw.splitlines() if line.strip())
        _DLQ_CACHE[cache_key] = total
        return total
    except Exception:
        return 0


def reconcile_pipeline_funnel(
    quality_df: pd.DataFrame | None,
    *,
    products_count: int = 0,
    reviews_count: int = 0,
    gold_rows: int = 0,
    anomaly_count: int = 0,
    lake: Any = None,
) -> dict[str, Any]:
    """Reconcile end-to-end record accounting across Raw Input -> DLQ/Quarantine -> Silver -> Gold."""
    lake_dlq = _count_lake_dead_letters(lake)
    sql_received = 0
    sql_valid = 0
    sql_rejected = 0
    avg_dq: float | None = None

    if quality_df is not None and not quality_df.empty:
        df = quality_df.copy()
        if "dataset_name" in df.columns and "timestamp" in df.columns:
            df = df.sort_values("timestamp").groupby("dataset_name", as_index=False).last()
        elif "dataset_name" in df.columns:
            df = df.groupby("dataset_name", as_index=False).last()

        sql_received = int(pd.to_numeric(df.get("records_received", 0), errors="coerce").fillna(0).sum())
        sql_valid = int(pd.to_numeric(df.get("records_valid", 0), errors="coerce").fillna(0).sum())
        inv = int(pd.to_numeric(df.get("records_invalid", 0), errors="coerce").fillna(0).sum())
        dup = int(pd.to_numeric(df.get("records_duplicate", 0), errors="coerce").fillna(0).sum())
        sql_rejected = inv + dup
        scores = pd.to_numeric(df.get("dq_score"), errors="coerce").dropna()
        if not scores.empty:
            avg_dq = float(scores.mean())
    else:
        fallback_valid = max(0, int(products_count) + int(reviews_count))
        sql_received = fallback_valid
        sql_valid = fallback_valid

    total_rejected = lake_dlq + sql_rejected
    raw_received = sql_received + lake_dlq
    return {
        "raw_received": raw_received,
        "bronze_stored": sql_received,
        "rejected_or_dlq": total_rejected,
        "lake_dlq": lake_dlq,
        "silver_quarantine_or_dup": sql_rejected,
        "silver_valid": sql_valid,
        "gold_rows": max(0, int(gold_rows)),
        "anomaly_count": max(0, int(anomaly_count)),
        "avg_dq_score": avg_dq,
    }


def extract_hot_keywords(texts: Iterable[str], top_n: int = 10) -> list[tuple[str, int]]:
    """Extract high-signal Vietnamese & English product keywords from real reviews/articles."""
    # shortcut: only the 1500 most repeated texts are read, raise when reviews are mostly unique.
    distinct = Counter(t.lower() for t in texts if t and isinstance(t, str)).most_common(1500)
    counts: Counter[str] = Counter()
    pairs: Counter[tuple[str, str]] = Counter()
    for low, times in distinct:
        for phrase in _COMPOUND_KEYWORDS:
            if phrase in low:
                counts[phrase] += times
                low = low.replace(phrase, " . ")
        for clause in re.split(r"[^0-9a-zà-ỹ\s]+", low):
            words = clause.split()
            kept = [w if 3 <= len(w) <= 18 and w not in _STOPWORDS and not w.isdigit() else None for w in words]
            counts.update({w: kept.count(w) * times for w in set(kept) - {None}})
            for pair in zip(kept, kept[1:]):
                if None not in pair:
                    pairs[pair] += times
    # Vietnamese words often span two syllables: join them when they almost always appear together.
    for (first, second), together in pairs.most_common():
        if first in counts and second in counts and together >= 2 and together >= 0.8 * max(counts[first], counts[second]):
            counts[f"{first} {second}"] = together
            del counts[first], counts[second]
    return counts.most_common(top_n)
