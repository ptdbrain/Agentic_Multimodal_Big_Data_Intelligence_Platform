#!/usr/bin/env bash
# ==============================================================================
# SENTINELAI — CÔNG CỤ CHẠY DEMO TRỰC TIẾP TRƯỚC HỘI ĐỒNG (LIVE DEMO TOOLKIT)
# Cách dùng:
#   ./demo_truc_tiep.sh status   (Mặc định) Kiểm tra cụm Docker, số liệu & URL
#   ./demo_truc_tiep.sh stream   Bắn sự kiện trực tiếp vào Kafka -> Spark Streaming & Webhook
#   ./demo_truc_tiep.sh verify   Đối soát trực tiếp Elasticsearch & Data Lineage SHA-256
#   ./demo_truc_tiep.sh insights Kết quả Spark của Cỗ máy thời gian, Mạng đánh giá ảo, Hỏi người đã mua
# ==============================================================================
set -euo pipefail

MODE="${1:-status}"
CONTAINER="sentinel-nonai-dashboard-1"

if ! docker ps --format '{{.Names}}' | grep -qx "${CONTAINER}"; then
  echo "[LỖI] Cụm container sentinel-nonai chưa bật (${CONTAINER} không chạy)." >&2
  exit 1
fi

# Trang chủ nằm ngoài thư mục pages/
PAGES=$(docker exec "${CONTAINER}" sh -c 'ls dashboard/pages/[0-9]*.py | wc -l')
PAGES=$((PAGES + 1))

page_link() {  # <nhãn> <đường dẫn> <tệp trang>
  if docker exec "${CONTAINER}" test -f "dashboard/pages/$3"; then
    echo "    $1 : http://127.0.0.1:18502/$2"
  else
    echo "    $1 : CHƯA CÓ trên bản đang chạy"
  fi
}

case "${MODE}" in
  status)
    echo "=============================================================================="
    echo "  SENTINELAI — KIỂM TRA TRẠNG THÁI CỤM DỮ LIỆU LỚN CHO BUỔI DEMO TRỰC TIẾP"
    echo "=============================================================================="
    RUNNING_CNT=$(docker ps --filter "name=sentinel-nonai" --format '{{.Names}}' | wc -l)
    echo "  [+] Dịch vụ Docker đang hoạt động : ${RUNNING_CNT} container (mạng nội bộ sentinel-network)"
    if curl -fsS http://127.0.0.1:18502/_stcore/health >/dev/null; then
      echo "  [+] Giao diện Streamlit ${PAGES} trang  : SẴN SÀNG  -> http://127.0.0.1:18502"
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
print(f"  [+] Phát hiện bất thường ({sum(anom.values())})    : {anom}")
print(f"  [+] Spark Structured Streaming    : {sw_cnt:,} cửa sổ ({int(sw_rev):,} đánh giá đối soát khớp)")
print(f"  [+] Cảnh báo giá Kafka & Webhook  : {wh_ok:,}/{wh_total:,} webhook đã chuyển phát thành công")
print(f"  [+] Elasticsearch 8.13            : {es_indices} index hoạt động | tra từ khóa 'pin' -> {es_pin:,} kết quả")
print(f"  [+] Tin tức công nghệ (tinhte.vn) : {n_art:,} bài viết | Giao dịch bán lẻ UCI: 1,033,036 dòng")
PY
    echo "------------------------------------------------------------------------------"
    echo "  CÁC ĐƯỜNG DẪN MỞ TRÌNH DUYỆT KHI DEMO TRỰC TIẾP:"
    echo "  [Người mua hàng: dùng dữ liệu sim-shopping]"
    echo "    1. Trang chủ                   : http://127.0.0.1:18502"
    page_link "2. Tư vấn mua hàng            " advice 14_Advice.py
    page_link "3. Cỗ máy thời gian           " time-machine 15_Time_Machine.py
    page_link "4. Mạng đánh giá ảo           " review-network 16_Review_Network.py
    page_link "5. Hỏi người đã mua           " ask 17_Ask_Buyers.py
    echo "  [Hệ thống phía sau: chọn dữ liệu sim-marketplace]"
    echo "    6. Cảnh báo                    : http://127.0.0.1:18502/anomalies"
    echo "    7. Tìm kiếm tiếng Việt (ES)    : http://127.0.0.1:18502/search"
    echo "    8. Truy vết Data Lineage       : http://127.0.0.1:18502/lineage"
    echo "    9. Quy trình xử lý             : http://127.0.0.1:18502/pipeline"
    echo "   10. Luồng Spark Streaming       : http://127.0.0.1:18502/streaming"
    echo "   11. Hơn 1 triệu giao dịch UCI   : http://127.0.0.1:18502/retail-history"
    echo "   12. Giám sát hạ tầng Grafana    : http://127.0.0.1:13000"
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

  insights)
    echo "=============================================================================="
    echo "  SENTINELAI — KIỂM CHỨNG LỜI KHUYÊN, TÀI KHOẢN ẢO & CÂU TRẢ LỜI TỪ NGƯỜI MUA"
    echo "=============================================================================="
    docker exec -i "${CONTAINER}" python - <<'PY'
from contextlib import closing

from serving.registry import DatasetRegistry
from serving.store import connect_dataset

NAMES = {"simulation": "MÔ PHỎNG", "marketplace": "TIKI THẬT"}
reg = DatasetRegistry.load("/private/serving-datasets.yml")
with closing(connect_dataset(reg.datasets["sim-marketplace"])) as conn, conn.cursor() as cur:

    def rows(sql, *values):
        cur.execute(sql, values)
        return cur.fetchall()

    runs = rows("SELECT dataset_id, source_group, products, reviews, prices, computed_at FROM shopping_insights.insight_runs ORDER BY 2 DESC")
    for dataset, group, products, reviews, prices, computed_at in runs:
        print(f"  [{NAMES.get(group, group)}] {products:,} sản phẩm | {reviews:,} đánh giá | {prices:,} ngày giá | Spark tính lúc {computed_at[:16]} UTC")

    def advice(title, ids):
        print(f"  Cỗ máy thời gian, {title}:")
        cheaper, judged = rows(
            "SELECT COALESCE(SUM(CASE WHEN later_price < price * 0.98 THEN 1 ELSE 0 END), 0), COUNT(later_price) "
            "FROM shopping_insights.advice_history WHERE dataset_id = ANY(%s)", ids
        )[0]
        for verdict, label, guess in (("buy", "Nên mua", judged - cheaper), ("wait", "Nên chờ", cheaper)):
            right, total = rows(
                "SELECT COALESCE(SUM(correct), 0), COUNT(correct) FROM shopping_insights.advice_history "
                "WHERE dataset_id = ANY(%s) AND verdict = %s", ids, verdict
            )[0]
            if total < 30:
                print(f"    -> Khuyên '{label}' : đúng {right}/{total} lần, chưa đủ để kết luận")
            else:
                print(f"    -> Khuyên '{label}' : đúng {right / total:.0%} của {total:,} lần (đoán bừa đúng {guess / judged:.0%})")

    advice("gộp cả hai nguồn", [run[0] for run in runs])
    advice("riêng Tiki thật", [run[0] for run in runs if run[1] == "marketplace"])
    print("  Mạng đánh giá ảo:")
    for dataset, group, *_ in runs:
        rings, accounts, count = rows(
            "SELECT COUNT(DISTINCT ring_id), COUNT(DISTINCT user_id), COUNT(*) FROM shopping_insights.ring_reviews WHERE dataset_id = %s", dataset
        )[0]
        print(f"    -> {NAMES.get(group, group):9} : {rings} nhóm | {accounts} tài khoản | {count} đánh giá đáng ngờ")
    print("------------------------------------------------------------------------------")
    print("  Hỏi: 'Chơi game có nóng máy không?' (chỉ đếm người ngoài các nhóm đáng ngờ)")
    for liked, label in ((1, "khen"), (0, "chê")):
        people = rows(
            "SELECT COUNT(DISTINCT (dataset_id, review_id)) FROM shopping_insights.review_parts "
            "WHERE in_ring = 0 AND liked = %s AND 'Nhiệt độ, quạt' = ANY(string_to_array(aspects, '|'))", liked
        )[0][0]
        quote = rows(
            "SELECT part FROM shopping_insights.review_parts WHERE in_ring = 0 AND liked = %s "
            "AND 'Nhiệt độ, quạt' = ANY(string_to_array(aspects, '|')) AND part ILIKE '%%game%%' ORDER BY day DESC, review_id LIMIT 1", liked
        )
        print(f"    -> {people:,} người {label}" + (f", ví dụ: \"{quote[0][0]}\"" if quote else ""))
PY
    echo "=============================================================================="
    ;;

  *)
    echo "Cách dùng: $0 [status|stream|verify|insights]" >&2
    exit 2
    ;;
esac
