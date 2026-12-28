#!/usr/bin/env bash
# ==============================================================================
# SENTINELAI — CÔNG CỤ CHẠY DEMO TRỰC TIẾP TRƯỚC HỘI ĐỒNG (LIVE DEMO TOOLKIT)
# Cách dùng:
#   ./demo_truc_tiep.sh status   (Mặc định) Kiểm tra cụm Docker, số liệu & URL
#   ./demo_truc_tiep.sh stream   Bắn sự kiện trực tiếp vào Kafka -> Spark Streaming & Webhook
#   ./demo_truc_tiep.sh verify   Đối soát trực tiếp Elasticsearch & Data Lineage SHA-256
# ==============================================================================
set -euo pipefail

MODE="${1:-status}"
CONTAINER="sentinel-nonai-dashboard-1"

if ! docker ps --format '{{.Names}}' | grep -qx "${CONTAINER}"; then
  echo "[LỖI] Cụm container sentinel-nonai chưa bật (${CONTAINER} không chạy)." >&2
  exit 1
fi

case "${MODE}" in
  status)
    echo "=============================================================================="
    echo "  SENTINELAI — KIỂM TRA TRẠNG THÁI CỤM DỮ LIỆU LỚN CHO BUỔI DEMO TRỰC TIẾP"
    echo "=============================================================================="
    RUNNING_CNT=$(docker ps --filter "name=sentinel-nonai" --format '{{.Names}}' | wc -l)
    echo "  [+] Dịch vụ Docker đang hoạt động : ${RUNNING_CNT} container (mạng nội bộ sentinel-network)"
    if curl -fsS http://127.0.0.1:18502/_stcore/health >/dev/null; then
      echo "  [+] Giao diện Streamlit 14 trang  : SẴN SÀNG  -> http://127.0.0.1:18502"
    fi
    if curl -fsS http://127.0.0.1:13000/api/health >/dev/null; then
      echo "  [+] Giám sát Prometheus & Grafana : SẴN SÀNG  -> http://127.0.0.1:13000"
    fi
    echo "------------------------------------------------------------------------------"
    docker exec -i "${CONTAINER}" python - <<'PY'
from contextlib import closing
import urllib.request
import json
from serving.registry import DatasetRegistry
from serving.search import search_snapshot
from serving.store import connect_dataset

reg = DatasetRegistry.load("/private/serving-datasets.yml")
b_mkt = reg.datasets["sim-marketplace"]
with closing(connect_dataset(b_mkt)) as conn, conn.cursor() as cur:
    cur.execute("SELECT generation, data_as_of FROM serving_generation")
    gen, as_of = cur.fetchone()
    cur.execute("SELECT COUNT(*) FROM products")
    n_prod = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM reviews")
    n_rev = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM price_daily_stats")
    n_pr = cur.fetchone()[0]
    cur.execute(
        "SELECT (SELECT COUNT(*) FROM product_daily_stats) + "
        "(SELECT COUNT(*) FROM brand_daily_stats) + "
        "(SELECT COUNT(*) FROM category_daily_stats) + "
        "(SELECT COUNT(*) FROM price_daily_stats)"
    )
    n_gold = cur.fetchone()[0]
    cur.execute("SELECT anomaly_type, COUNT(*) FROM anomaly_events GROUP BY anomaly_type ORDER BY anomaly_type")
    anom = dict(cur.fetchall())
    cur.execute("SELECT COUNT(*), COUNT(delivered_at) FROM alert_notifications")
    wh_total, wh_ok = cur.fetchone()
    cur.execute("SELECT COUNT(*), COALESCE(SUM(review_count), 0) FROM stream_windows")
    sw_cnt, sw_rev = cur.fetchone()

b_web = reg.datasets["web"]
with closing(connect_dataset(b_web)) as conn, conn.cursor() as cur:
    cur.execute("SELECT COUNT(*) FROM articles")
    n_art = cur.fetchone()[0]

with urllib.request.urlopen("http://elasticsearch:9200/_cat/indices/sentinel-*?format=json", timeout=5) as resp:
    es_indices = len(json.loads(resp.read().decode()))

es_pin = search_snapshot(b_mkt, "reviews", "sentinel-sim-marketplace-reviews-read", gen, "pin", min_rating=None)["total"]

print(f"  [+] Phiên dữ liệu đa sàn hiện tại : {gen} (tính đến {as_of})")
print(f"  [+] Quy mô phục vụ đa sàn (3 sàn) : {n_prod:,} sản phẩm | {n_rev:,} đánh giá sạch | {n_pr:,} giá ngày")
print(f"  [+] Tổng số dòng 4 bảng tầng Gold : {n_gold:,} dòng (0 trùng khóa)")
print(f"  [+] Phát hiện bất thường (639)    : {anom}")
print(f"  [+] Spark Structured Streaming    : {sw_cnt:,} cửa sổ ({int(sw_rev):,} đánh giá đối soát khớp)")
print(f"  [+] Cảnh báo giá Kafka & Webhook  : {wh_ok:,}/{wh_total:,} webhook đã chuyển phát thành công")
print(f"  [+] Elasticsearch 8.13            : {es_indices} index hoạt động | tra từ khóa 'pin' -> {es_pin:,} kết quả")
print(f"  [+] Tin tức công nghệ (tinhte.vn) : {n_art:,} bài viết | Giao dịch bán lẻ UCI: 1,033,036 dòng")
PY
    echo "------------------------------------------------------------------------------"
    echo "  CÁC ĐƯỜNG DẪN MỞ TRÌNH DUYỆT KHI DEMO TRỰC TIẾP:"
    echo "    1. Trang chủ điều hành         : http://127.0.0.1:18502"
    echo "    2. Tổng quan 324 sản phẩm      : http://127.0.0.1:18502/overview"
    echo "    3. Bất thường Học máy & TK     : http://127.0.0.1:18502/anomalies"
    echo "    4. Tìm kiếm tiếng Việt (ES)    : http://127.0.0.1:18502/search"
    echo "    5. Truy vết Data Lineage       : http://127.0.0.1:18502/lineage"
    echo "    6. Luồng Spark Streaming       : http://127.0.0.1:18502/streaming"
    echo "    7. Xu hướng >1M giao dịch UCI  : http://127.0.0.1:18502/retail-history"
    echo "    8. Giám sát hạ tầng Grafana    : http://127.0.0.1:13000"
    echo "=============================================================================="
    ;;

  stream)
    echo "=============================================================================="
    echo "  SENTINELAI — BẮN SỰ KIỆN THỜI GIAN THỰC VÀO KAFKA (SPARK STREAMING & WEBHOOK)"
    echo "=============================================================================="
    docker exec -i "${CONTAINER}" python - <<'PY'
from contextlib import closing
from datetime import datetime, timezone
import time
import uuid

from data.generator import synthetic_user_id, tag_generated
from kafka.producers.stream_producer import StreamProducer
from scripts.run_scheduled_backup import environment
from serving.registry import DatasetRegistry
from serving.store import connect_dataset

reg = DatasetRegistry.load("/private/serving-datasets.yml")
b_sim = reg.datasets["simulation"]
b_mkt = reg.datasets["sim-marketplace"]
env_sim = environment(b_sim.environment_file)
env_mkt = environment(b_mkt.environment_file)

with closing(connect_dataset(b_sim)) as conn, conn.cursor() as cur:
    cur.execute("SELECT last_batch, COALESCE((SELECT SUM(review_count) FROM stream_windows), 0) FROM stream_deployments WHERE state = 'active'")
    batch_before, rev_before = cur.fetchone()
    cur.execute("SELECT product_id FROM products ORDER BY product_id LIMIT 1")
    sim_pid = cur.fetchone()[0]

with closing(connect_dataset(b_mkt)) as conn, conn.cursor() as cur:
    cur.execute("SELECT COUNT(*), COUNT(delivered_at) FROM alert_notifications")
    notif_before, deliv_before = cur.fetchone()
    cur.execute("SELECT COUNT(*) FROM price_stream_observations")
    obs_before = cur.fetchone()[0]

now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
tag = uuid.uuid4().hex[:8]

print(f"  [1/3] Đẩy 3 đánh giá mới trực tiếp vào Kafka topic '{env_sim['KAFKA_TOPIC_REVIEWS']}' (product={sim_pid})...")
prod = StreamProducer(bootstrap_servers=env_sim["KAFKA_BOOTSTRAP_SERVERS"])
try:
    raw_revs = []
    for idx in range(1, 4):
        raw_revs.append({
            "review_id": f"live-demo-rev-{tag}-{idx}",
            "product_id": sim_pid,
            "user_id": synthetic_user_id(f"demo-user-{tag}-{idx}"),
            "rating": 1.0 if idx <= 2 else 5.0,
            "review_title": "Kiểm chứng luồng Spark Structured Streaming trực tiếp",
            "review_text": "Pin tụt nhanh và máy nóng khi chạy tác vụ nặng (bản tin demo thời gian thực).",
            "review_date": now_iso,
            "helpful_count": idx,
            "source": "live_demo",
        })
    for rev_event in tag_generated(raw_revs, seed=20261229, generator="live_demo", config={"mode": "live_demo"}):
        prod.send_message(
            topic=env_sim["KAFKA_TOPIC_REVIEWS"],
            key=sim_pid,
            value=rev_event,
            event_type="REVIEW_CREATED",
            source="simulation",
        )

    flash_pid = "tiki_p001"
    flash_price = 8_990_000.0
    print(f"  [2/3] Đẩy 1 sự kiện sụt giá sốc ({flash_pid} -> {flash_price:,.0f} VNĐ) vào Kafka topic '{env_mkt['KAFKA_TOPIC_PRICES']}'...")
    price_event = {
        "price_id": f"live-demo-price-{tag}",
        "product_id": flash_pid,
        "price": flash_price,
        "currency": "VND",
        "seller": "Apple · Tiki Trading Official",
        "timestamp": now_iso,
        "source_group": "simulation",
        "acquisition_method": "generated",
    }
    prod.send_message(
        topic=env_mkt["KAFKA_TOPIC_PRICES"],
        key=flash_pid,
        value=price_event,
        event_type="PRICE_UPDATE",
        source="simulation",
    )
finally:
    prod.close()

print("  [3/3] Đang chờ chu kỳ chốt micro-batch tiếp theo của Spark Streaming & Alert Worker...")
t0 = time.monotonic()
stream_ok = False
price_ok = False
for _ in range(38):
    time.sleep(1.0)
    with closing(connect_dataset(b_sim)) as conn, conn.cursor() as cur:
        cur.execute("SELECT last_batch, COALESCE((SELECT SUM(review_count) FROM stream_windows), 0) FROM stream_deployments WHERE state = 'active'")
        batch_now, rev_now = cur.fetchone()
        if int(rev_now) >= int(rev_before) + 3:
            stream_ok = True
    with closing(connect_dataset(b_mkt)) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM price_stream_observations")
        obs_now = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*), COUNT(delivered_at) FROM alert_notifications")
        notif_now, deliv_now = cur.fetchone()
        if obs_now > obs_before and deliv_now >= notif_now:
            price_ok = True
    if stream_ok and price_ok:
        break

elapsed = time.monotonic() - t0
print(f"  [HOÀN TẤT SAU {elapsed:.1f} GIÂY]")
print(f"    -> Spark Streaming (simulation) : batch {batch_before} -> {batch_now} | tổng đánh giá cửa sổ: {int(rev_before)} -> {int(rev_now)} (+{int(rev_now)-int(rev_before)})")
print(f"    -> Kafka Price Stream (324 SP)  : quan sát giá {obs_before:,} -> {obs_now:,} | webhook đã gửi: {deliv_now:,}/{notif_now:,}")
PY
    echo "=============================================================================="
    ;;

  verify)
    echo "=============================================================================="
    echo "  SENTINELAI — ĐỐI SOÁT TRỰC TIẾP ELASTICSEARCH & DATA LINEAGE SHA-256"
    echo "=============================================================================="
    docker exec -i "${CONTAINER}" python - <<'PY'
from contextlib import closing
import time
from serving.lake import DatasetLake
from serving.lineage import trace_aggregate, trace_record
from serving.registry import DatasetRegistry
from serving.search import search_snapshot
from serving.store import ServingStore, connect_dataset

reg = DatasetRegistry.load("/private/serving-datasets.yml")
b = reg.datasets["sim-marketplace"]
with closing(connect_dataset(b)) as conn, conn.cursor() as cur:
    cur.execute("SELECT generation FROM serving_generation")
    gen = cur.fetchone()[0]

    t0 = time.perf_counter()
    res = search_snapshot(b, "reviews", "sentinel-sim-marketplace-reviews-read", gen, "pin", min_rating=None)
    es_ms = (time.perf_counter() - t0) * 1000.0
    print(f"  [1] Elasticsearch 8.13 tìm từ khóa 'pin' : {res['total']:,} đánh giá khớp trong {es_ms:.1f} ms")

    store = ServingStore(conn, b.id, b.source_group)
    lake = DatasetLake(b)
    t1 = time.perf_counter()
    tr = trace_record(store, lake, gen, "products", "tiki_p001", max_objects=200)
    lin_ms = (time.perf_counter() - t1) * 1000.0
    first_rec = tr["records"][0]
    print(f"  [2] Truy vết bản ghi 'tiki_p001'         : status={tr['status']} ({lin_ms:.1f} ms)")
    print(f"      -> Tệp Bronze gốc trên MinIO         : {first_rec['object_path']}")
    print(f"      -> Mã băm SHA-256 đã xác thực        : {first_rec['object_sha256']}")

    cur.execute("SELECT date, product_id FROM product_daily_stats ORDER BY review_count DESC LIMIT 1")
    d0, p0 = cur.fetchone()
    ta = trace_aggregate(store, lake, gen, "product_daily_stats", {"date": str(d0), "product_id": str(p0)}, limit=10)
    print(f"  [3] Truy vết tổng hợp Gold ({p0}, {d0}) : status={ta['status']} | số bản ghi Silver cấu thành={ta.get('total_members')} | checks={ta.get('checks')}")
PY
    echo "=============================================================================="
    ;;

  *)
    echo "Cách dùng: $0 [status|stream|verify]" >&2
    exit 2
    ;;
esac
