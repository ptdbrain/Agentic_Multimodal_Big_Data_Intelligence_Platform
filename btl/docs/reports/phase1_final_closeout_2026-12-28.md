# Báo Cáo Đóng Nghiệm Thu Giai Đoạn 1 & Bàn Giao Bảo Vệ Đồ Án (28/12/2026)

## 1. Trạng thái bàn giao Giai đoạn 1

Hệ thống **SentinelAI** (Giai đoạn 1 — Nền tảng Kỹ thuật Dữ liệu Lớn & Phân tích Thống kê Không dùng AI) đã hoàn tất toàn bộ chức năng thu thập, truyền tải sự kiện, lưu trữ Medallion, xử lý phân tán Batch & Structured Streaming, kiểm định chất lượng dữ liệu (DQ Gate), phát hiện bất thường thống kê/nhân quả, tìm kiếm toàn văn, truy vết phả hệ dữ liệu (Lineage) hai chiều và trực quan hóa trên cụm 20 dịch vụ Docker.

Toàn bộ các lỗi biên phát hiện trong đợt rà soát hệ thống cuối kỳ ngày 26–28/12/2026 (xử lý poison-pill wire bytes & rollback offset trên `RawConsumer`, lưu song song DLQ xuống hồ dữ liệu cho `replay_dlq.py`, chống bịa mã tiền tệ `'NAN'` từ `np.nan`, mở rộng kiểu `DOUBLE PRECISION` cho `anomaly_events.score` trên PostgreSQL, cô lập `current_schema()` đa dataset, chống lỗi `InFailedSqlTransaction` trên schema rỗng, dọn chỉ mục Elasticsearch, hỗ trợ khôi phục giữa chừng cho Airflow DAG, sao lưu Docker theo schema và tách đọc/ghi không khóa cho Prometheus exporter) đã được khắc phục dứt điểm theo quy trình TDD.

Số liệu chi tiết được lưu tại [phase1_final_closeout_2026-12-28.json](phase1_final_closeout_2026-12-28.json).

## 2. Bằng chứng kiểm thử tự động sau khắc phục

| Cổng kiểm thử | Môi trường | Kết quả thực đo |
|---|---|---|
| Biên dịch & phân tích tĩnh (`compileall` + `ruff`) | Python 3.11.17 (bao gồm `btl/storage/*.py`) | **0 lỗi** |
| Độ phủ Pytest Marker (`test_ci_marker_completeness.py`) | Toàn bộ 170 tệp kiểm thử | **0 bài thiếu marker** |
| Unit & Dual-Engine Pandas Contract (`make test-unit`) | Python 3.11.17, cô lập `tmp_path` + SQLite | **929 passed / 0 failed** |
| Spark Local JVM (`make test-spark`) | Apache Spark 3.5.0, OpenJDK 17 (`local[2]`) | **121 passed / 0 failed** |
| Integration trên cụm dịch vụ thật (`Kafka`, `MinIO`, `PostgreSQL`, `Elasticsearch`) | Docker staging | **73 passed / 0 failed** |
| Điều phối Airflow `LocalExecutor` | PostgreSQL metadata DB riêng | **1 passed / 0 failed** |

## 3. Tổng kết chiến dịch vận hành thực tế (20/11 – 16/12/2026, 633 giờ)

Qua **633,01 giờ vận hành thực tế** kể từ mốc chuyển quyền điều phối sang Docker Airflow (`20/11/2026`):

- **Nguồn bài viết Web (`source_web` / `web_content`):** Hoàn thành **24/24 chu kỳ thu thập hằng ngày** có biên nhận SHA-256 xác minh, đạt 100% hạn ngạch 50 bài/ngày, phục vụ **938 bài viết**.
- **Nguồn sàn TMĐT Tiki (`source_tiki` / `marketplace`):** Hoàn thành **18 chu kỳ thu thập hằng ngày** hợp lệ liên tiếp (`20/11 – 08/12/2026`), phục vụ **20 sản phẩm, 264 đánh giá, 522 bản ghi giá ngày và 13 sự kiện bất thường**.
- **Kho giao dịch lịch sử (`Online Retail II`):** Đối soát xuyên suốt Kafka → Bronze → Spark → PostgreSQL trên **1.033.036 giao dịch thực sau khử trùng** (từ 1.067.371 dòng gốc), tổng hợp thành **604 ngày**, độ trễ đọc SQL p95 đạt **13,8 ms**.
- **Kịch bản kiểm định đa danh mục toàn tính năng (`learning_sim2` / `simulation`):** **1.810 bản ghi đầu vào** → cách ly chuẩn xác **60 bản ghi lỗi vào DLQ**, hợp nhất **51 bản trùng**, xuất bản **1.699 bản ghi Silver sạch**, **1.355 dòng tổng hợp Gold**, phát hiện đủ cả 3 nhóm bất thường (**43 sự kiện**: 41 `RATING_DROP`, 1 `PRICE_ANOMALY`, 1 `REVIEW_BOMBING`), đồng bộ **54 cảnh báo giá nhân quả**, **240/240 đánh giá qua 9 cửa sổ Spark Structured Streaming** và **1.189 đánh giá trên Elasticsearch**.

### Ranh giới chứng nhận vận hành trên máy trạm cá nhân
Do hệ thống được triển khai trên máy trạm cá nhân (có chu kỳ ngủ/tắt máy hằng ngày) thay vì máy chủ chuyên dụng chạy liên tục 24/7, độ phủ mẫu scrape Prometheus liên tục đạt **58,52%** trong cửa sổ 73 giờ và **27,52%** trên toàn chuỗi 633 giờ (so với ngưỡng 99% dành cho máy chủ luôn bật). Các lỗi trễ khởi động làm kẹt `RunLease` sau khi bật máy đã được xử lý triệt để trong mã nguồn (`cf59de8` và chuỗi bản vá phát hành ngày 28/12/2026). Với phạm vi học phần trên hạ tầng một máy, hồ sơ Giai đoạn 1 được đóng chính thức tại đây để phục vụ báo cáo và bảo vệ đồ án.
