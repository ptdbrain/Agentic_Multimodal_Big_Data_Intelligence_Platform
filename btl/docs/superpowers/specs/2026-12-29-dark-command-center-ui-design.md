# Thiết kế Giao diện Dark Command Center & Hệ thống Biểu đồ Đa chiều cho SentinelAI

- **Ngày:** 2026-12-29
- **Phạm vi:** Nền tảng giao diện Streamlit 14 trang (`btl/dashboard/`, `btl/.streamlit/config.toml`, `btl/tests/test_dashboard_*.py`)
- **Tham chiếu thiết kế:** Ảnh mẫu *Dark-Mode E-Com Data Engine Command Center* do người dùng cung cấp

---

## 1. Mục đích & Lý do thiết kế (Intent & Why)

Người dùng cần nâng cấp giao diện Web của hệ thống SentinelAI (`http://127.0.0.1:18502`) sang phong cách **Dark Command Center** chuyên nghiệp, đồng nhất và giàu thông tin vận hành thực tế để phục vụ cả người quản lý hệ thống lẫn buổi chạy Demo trực tiếp:
1. **Nhìn thấy ngay tiến độ thu thập & lịch trình:** Thời gian đếm ngược tới đợt thu dữ liệu tiếp theo, chu kỳ lập lịch của từng nguồn (`tiki`, `web`, `simulation`), trạng thái bộ lập lịch và tổng lượng dữ liệu đã thu được chi tiết ở từng nguồn, từng tầng (`Bronze`, `Silver`, `Gold`, `DLQ/Quarantine`).
2. **Bố cục phân vùng rõ ràng theo từng khối chức năng:** Thanh trạng thái hệ thống trên đỉnh → 4 thẻ chỉ số nghiệp vụ phát sáng → Biểu đồ xu hướng đa sàn đặt cạnh Tiến trình Pipeline 5 bước → Bảng cảnh báo bất thường gắn nhãn sàn/mức độ đặt cạnh Cơ cấu xu hướng ngành hàng & từ khóa nổi bật.
3. **Đa dạng hóa hệ thống biểu đồ trực quan:** Bổ sung các loại biểu đồ chuyên sâu phù hợp bản chất dữ liệu lớn (Spline Area đa sàn, Funnel chuyển đổi dữ liệu qua các tầng Medallion, Treemap phân cấp Ngành hàng – Thương hiệu, Scatter/Bubble đa chiều cho Học máy `Isolation Forest`, Stacked Timeline / Heatmap mật độ bất thường, Box Plot phân phối giá theo sàn/ngành hàng, Horizontal Progress Bars).

---

## 2. Mục tiêu, Phi mục tiêu & Điều tuyệt đối tránh (Goals, Non-Goals & Anti-Goals)

### Mục tiêu (Goals)
- Chuyển toàn bộ giao diện Streamlit (14 trang) sang hệ màu **Dark Command Center** (`#0b111e` nền chính, `#0d1526` sidebar, `#131c2e` / `#162033` bề mặt thẻ, bảng màu nhấn `cyan #06b6d4`, `emerald #10b981`, `coral #ef4444`, `violet #8b5cf6`, `amber #f59e0b`).
- Khi mở hệ thống trên cụm Docker (`http://127.0.0.1:18502`), **mặc định hiển thị phạm vi Toàn bộ (`DASHBOARD_DATA_SCOPE=all`)** (ưu tiên chọn sẵn tập đa sàn `sim-marketplace` 324 sản phẩm kết hợp `web` 938 bài viết công nghệ và bảng kiểm kê toàn bộ các kho dữ liệu bao gồm `tiki` thu trực tiếp & `Online Retail II` >1 triệu giao dịch), đồng thời vẫn giữ mặc định `"real"` trong mã nguồn khi biến môi trường không đặt để tương thích 100% với các bài unit test hiện có.
- Hiển thị chính xác **lịch thu thập định kỳ & đồng hồ đếm ngược (`HH:MM:SS`)** từ cấu hình thật `SOURCE_JOBS_CONFIG` (`/private/source-jobs.yml`) và nhật ký các đợt chạy `manifest.json` ngay ở cuối Sidebar, thanh trạng thái đỉnh trang và trang **Luồng dữ liệu** (`pages/2_Pipeline.py`).
- Tái cấu trúc **Trang chủ** (`dashboard/views/home.py`) theo đúng bố cục 3 tầng của thiết kế tham khảo, sử dụng 100% số liệu thật từ kho dữ liệu đang kết nối.
- Bổ sung các loại biểu đồ đa dạng, tương tác mượt mà trên `1_Overview.py`, `2_Pipeline.py`, `3_Products.py`, `5_Trends.py`, `6_Anomalies.py`, `7_Data_Quality.py`.
- Bảo toàn 100% toàn bộ 14 đường dẫn URL (`/home`, `/overview`, `/anomalies`, `/search`, `/lineage`, `/pipeline`, `/streaming`, v.v.) và giữ xanh toàn bộ bộ kiểm thử tự động hiện có (`test_dashboard_smoke.py`, `test_dashboard_contract.py`, `test_dashboard_experience.py`, `test_dataset_dashboard.py`).

### Phi mục tiêu (Non-Goals)
- Không thay đổi kiến trúc backend (`Kafka`, `Spark`, `PostgreSQL`, `Elasticsearch`) hoặc thêm thư viện JavaScript/frontend ngoài hệ sinh thái Python/Streamlit + Plotly đang cài sẵn trong image `sentinel-application:local`.
- Không biến Dashboard chỉ đọc (`REPEATABLE READ`) thành công cụ ghi/sửa cơ sở dữ liệu hay kích hoạt tiến trình thu thập trái quyền bảo mật của container `dashboard`.

### Điều tuyệt đối tránh (Anti-Goals)
- **Tuyệt đối không bịa số liệu cứng (hardcoded fake numbers):** Không hiển thị các con số giả từ ảnh mockup như `"14.8M"`, `"TikTok Shop"`, `"52 MB/s"` hay tự suy diễn `"100%"` khi kho trống. Khi kho rỗng, phải giữ chuẩn `"Chưa có dữ liệu"` đúng hợp đồng trung thực dữ liệu của dự án.
- **Tuyệt đối không làm hỏng font vector Material Symbols trên Sidebar:** Không dùng selector `* { font-family: inherit }` đè lên `[data-testid="stIconMaterial"]`.
- **Tuyệt đối không tự gộp chung các đơn vị tiền tệ khác nhau** (ví dụ `VND` và `GBP`/`USD`) trên cùng một trục giá trị mà không tách facet theo `currency`.

---

## 3. Ràng buộc kỹ thuật & Hợp đồng kiểm thử hiện có (Constraints)

1. **Hợp đồng kiểm thử `AppTest` bắt buộc giữ nguyên:**
   - `dashboard/app.py` (`render_home`): Khi DB rỗng phải có chuỗi `"Chưa có dữ liệu"`; khi `data_quality_metrics` có `dq_score = 90.0` phải hiển thị `"90.0%"` (không nhân 100 lần thành `"9000.0%"`).
   - Sidebar giữ nguyên các `key` điều khiển: `dashboard_data_scope`, `serving_commerce`, `serving_articles`, nút `"Làm mới dữ liệu"`.
   - Các trang con giữ nguyên `key` và `label` của bộ lọc đang được test tự động kiểm tra:
     - `3_Products.py`: `Tìm sản phẩm` (`key="catalog_query"`), `Xóa bộ lọc` (`key="catalog_reset"`), bảng đầu tiên chứa `product_id`, `review_count`, `avg_rating`.
     - `4_Reviews.py`: `key="reviews_query"`, `key="reviews_stars"`, nút `"Xóa bộ lọc"`.
     - `5_Trends.py`: cảnh báo `"Chưa đủ độ bao phủ theo ngày"`, bảng chứa cột `missing_days`.
     - `6_Anomalies.py`: cảnh báo info `"Chưa có đánh giá thống kê"` khi `causal` rỗng; bảng nhật ký chi tiết chứa đầy đủ `run_id`, `baseline_sample_unit`, `baseline_sample_size`, `current_sample_size`.
     - `8_Web_Content.py`: `"Chưa có bài viết"` khi trống; `10_Streaming.py`: `"Chưa có generation"` khi trống; `11_Search.py`: `"Chỉ mục chưa sẵn sàng"` khi trống; `12_Lineage.py`: giữ nguyên `Loại bản ghi`, `Mã bản ghi chính xác`, `Kiểm tra bằng chứng`, `Kiểu truy vết`.
2. **Môi trường vận hành:**
   - Python 3.11, Streamlit + Plotly (`plotly.express`, `plotly.graph_objects`), `zoneinfo.ZoneInfo` chuẩn của Python (không cần cài thêm thư viện ngoài `requirements.txt`).
   - Ruff line-length `120`, 0 lỗi `compileall` và `ruff check`.

---

## 4. Các phương án đã cân nhắc & Lý do lựa chọn (Approaches)

1. **Phương án 1 (Đã được người dùng chọn) — Đồng bộ Dark Command Center trên toàn bộ 14 trang + Bổ sung module lịch thu thập & hệ biểu đồ đa chiều:**
   - Cập nhật đồng bộ `.streamlit/config.toml` (`base = "dark"`), `dashboard/assets/theme.css`, bộ helper giao diện trong `dashboard/ui.py`, module tính lịch thu thập `dashboard/schedule_status.py`, tái thiết kế toàn diện `dashboard/views/home.py` và nâng cấp biểu đồ/layout trên các trang con (`1_Overview.py`, `2_Pipeline.py`, `3_Products.py`, `5_Trends.py`, `6_Anomalies.py`, `7_Data_Quality.py`).
   - *Ưu điểm:* Giao diện liền mạch 100% giữa mọi trang, đáp ứng trọn vẹn cả thẩm mỹ ảnh tham khảo lẫn chiều sâu phân tích Big Data khi thuyết trình và demo.
2. **Phương án 2 (Loại bỏ) — Chỉ làm nền tối cho riêng Trang chủ, giữ 13 trang con nền sáng:**
   - Gây đứt gãy thị giác khi chuyển trang và không đáp ứng yêu cầu mở rộng biểu đồ, chi tiết từng phần của người dùng.

---

## 5. Thiết kế chi tiết các thành phần (Detailed Component & Page Design)

### 5.1. Module Lịch trình, Đếm ngược & Đối soát Sản lượng (`dashboard/schedule_status.py`)
Module thuần Python (dễ kiểm thử độc lập bằng Unit Test) đọc cấu hình từ `SOURCE_JOBS_CONFIG` (nếu có), thư mục `manifest.json` và biên nhận chất lượng trên Data Lake:
- **Tách bạch `system_schedule` (lịch hệ thống toàn cục) và `dataset_schedule` (chế độ nạp của tập đang chọn) *(Quyết định kỹ thuật 1)*:**
  - `system_schedule`: Tính chính xác thời điểm chạy kế tiếp `next_run_at` gần nhất trong toàn bộ các job định kỳ (`tiki 09:00`, `web 10:00`, `simulation 11:00` theo múi giờ `Asia/Ho_Chi_Minh`), trả về `remaining_seconds`, chuỗi `HH:MM:SS`, tên nguồn sắp quét và mốc `next_epoch_ms`. Hiển thị xuyên suốt trên **Thanh trạng thái đỉnh trang** và **Widget cuối Sidebar** để người vận hành luôn thấy lịch quét kế tiếp của toàn hệ thống.
  - `dataset_schedule`: Trả về chi tiết lịch trình của tập dữ liệu đang chọn (nếu là `tiki`, `web`, `simulation` thì hiện khung giờ cron & tổng số chu kỳ đã hoàn tất `24/24`; nếu là tập thực nghiệm `sim-marketplace` hoặc `Online Retail II` thì ghi rõ `"Nạp theo phiên · Lịch cụm kế tiếp: HH:MM:SS"` để không gán nhầm lịch cron).
- **Tổng hợp nhật ký thực thi từ `manifest.json` & Trạng thái bộ lập lịch:**
  - Với mỗi nguồn (`tiki`, `web`, `simulation`), trích xuất: tổng số đợt đã chạy (`total_runs`), số đợt hoàn tất (`completed_runs`), thời điểm thu gần nhất (`last_captured_at`), thời điểm xử lý gần nhất (`last_processed_at`), số bản ghi đợt gần nhất (`latest_input_records`), tổng bản ghi tích lũy (`cumulative_input_records`), và trạng thái (`complete`, `partial`, `failed`, `idle`).
  - Nếu lần thu gần nhất đã quá `36 giờ`, gắn nhãn rõ `"Bộ lập lịch tạm dừng · Mốc lịch kế: HH:MM"` bên cạnh đồng hồ đếm ngược.
- **Đối soát trọn vẹn bản ghi lỗi từ Kafka DLQ + Spark Silver *(Quyết định kỹ thuật 2)*:**
  - Hàm `reconcile_pipeline_funnel(db, lake)` kết hợp số liệu `data_quality_metrics` trong SQL với tệp biên nhận thu nhận trên Data Lake (`bronze/dead-letter`, `source_quality/*.json` hoặc `runs/*/stages/collect_and_publish.json`) có cache ngắn hạn để phản ánh chính xác toàn trình (ví dụ trên tập 324 SP: **`24.684 đầu vào thô → 120 bản lỗi tách vào DLQ → 24.564 bản sạch Silver → 17.907 dòng tổng hợp Gold`**). Khi chạy unit test SQLite không gắn Data Lake, tự động fallback mượt về số liệu từ bảng `data_quality_metrics`.
- **Đồng hồ đếm ngược `HH:MM:SS` chạy trực tiếp từng giây trên trình duyệt *(Quyết định kỹ thuật 3)*:**
  - Render chuỗi `HH:MM:SS` kèm thuộc tính `data-countdown-target="<epoch_ms>"` qua `st.markdown` (đảm bảo `AppTest` đọc được đầy đủ văn bản tĩnh), kết hợp một đoạn JavaScript siêu nhẹ qua `streamlit.components.v1.html(..., height=0)` cập nhật trực tiếp các phần tử đếm ngược trên DOM mỗi giây mà **không gây rerun phía máy chủ Streamlit**.

### 5.2. Hệ thống giao diện chung (`btl/.streamlit/config.toml`, `theme.css`, `dashboard/ui.py`)
- **`.streamlit/config.toml`:** `base = "dark"`, `primaryColor = "#06B6D4"`, `backgroundColor = "#0B111E"`, `secondaryBackgroundColor = "#131C2E"`, `textColor = "#E2E8F0"`.
- **Thanh trạng thái đỉnh trang (Top Command Bar trong `ui.setup_page`):**
  - Dải pill trực quan phía trên tiêu đề trang:
    - `● Hệ thống: Hoạt động ổn định` (xanh ngọc khi kết nối kho thành công)
    - `Phạm vi: <Dữ liệu thật / Dữ liệu giả lập / ...>`
    - `Đợt thu tiếp theo: <HH:MM:SS hoặc Theo phiên>`
    - `Chuẩn giờ UTC · Giữ nguyên nguồn gốc`
- **Widget cuối Sidebar (`ui.sidebar`):**
  - Khung thẻ tối ở dưới cùng thanh điều hướng (giống góc dưới trái ảnh mẫu):
    - **Dung lượng Data Lake & Kho:** hiển thị dung lượng thực đang lưu (tính từ `get_datalake_metrics()` hoặc tổng số bản ghi phục vụ) kèm thanh tiến trình gradient `cyan → emerald`.
    - **Đợt quét tiếp theo:** hiển thị đồng hồ đếm ngược `HH:MM:SS` tới job gần nhất (`tiki 09:00`, `web 10:00`, `simulation 11:00`) kèm tên nguồn sắp chạy.
- **4 Tông thẻ Hero KPI phát sáng (`ui.hero_card` & nâng cấp `ui.metric_html`):**
  - `tone-cyan` (`#06b6d4` viền & nền gradient xanh dương sẫm): dùng cho **Thu thập & Sản lượng**.
  - `tone-emerald` (`#10b981` viền & nền gradient xanh lục sẫm): dùng cho **Lưu trữ & Chất lượng dữ liệu sạch**.
  - `tone-rose` (`#ef4444` viền & nền gradient đỏ sẫm): dùng cho **Phát hiện Bất thường & Cảnh báo**.
  - `tone-violet` / `tone-teal` (`#8b5cf6` / `#14b8a6` kèm inline SVG sparkline): dùng cho **Xu hướng & Học máy**.
- **Theme biểu đồ Plotly tối (`ui.chart`):**
  - Chuyển sang `template="plotly_dark"` tùy biến: nền trong suốt `rgba(0,0,0,0)` hòa vào thẻ `#131c2e`, lưới ngang mảnh `#1e293b`, chữ trục `#94a3b8`, tiêu đề `#f1f5f9`, bảng màu phát sáng `["#06b6d4", "#f97316", "#8b5cf6", "#10b981", "#f43f5e", "#eab308"]`, tooltip tối sắc nét.

### 5.3. Thiết kế chi tiết Trang chủ Command Center (`dashboard/views/home.py`)
Bố cục 4 khu vực rõ ràng đúng tinh thần ảnh mẫu:
1. **Thanh công cụ điều hành nhanh (Header Action Bar):**
   - Bên trái: Tiêu đề `HỆ THỐNG THU THẬP & PHÂN TÍCH DỮ LIỆU TMĐT` + mô tả ngắn.
   - Bên phải: Bộ chọn nhanh khung thời gian quan sát (`7 ngày`, `14 ngày`, `30 ngày`, `Toàn bộ` — lọc trực tiếp chuỗi thời gian hiển thị trên biểu đồ xu hướng) + các nút điều hướng nhanh tới `Luồng dữ liệu & Lịch thu`, `Tìm kiếm ES`, `Truy vết Lineage` và `Xuất CSV`.
2. **Hàng 1 — 4 Thẻ Hero KPI phát sáng (chi tiết từng phần dữ liệu đã thu):**
   - **Thẻ 1 (`THU THẬP & ĐỒNG BỘ` — Cyan):** Giá trị chính = Tổng sản phẩm đang giám sát (ví dụ `324 Sản phẩm`), dòng phụ 1 = chi tiết số sàn/nguồn đang hoạt động & tổng lượt đánh giá + bản ghi giá đã thu (`14.520 đánh giá · 9.720 bản ghi giá · 938 bài báo`), dòng phụ 2 = chu kỳ thu & đếm ngược đợt kế tiếp.
   - **Thẻ 2 (`LƯU TRỮ & LÀM SẠCH` — Emerald):** Giá trị chính = Điểm chất lượng dữ liệu (`100.0%` hoặc `"Chưa có dữ liệu"` khi kho rỗng), dòng phụ 1 = dung lượng Data Lake 3 tầng (`Bronze / Silver / Gold`) & tổng tệp lưu trữ, dòng phụ 2 = số bản ghi hợp lệ vs số bản ghi lỗi/trùng đã lọc tách sang `DLQ/Quarantine`.
   - **Thẻ 3 (`PHÁT HIỆN BẤT THƯỜNG` — Coral Red):** Giá trị chính = Tổng cảnh báo bất thường (`639 Cảnh báo`), dòng phụ 1 = tách rõ **`41 Học máy IF`** · `326 Sụt điểm` · `270 Giá` · `2 Dồn dập`, dòng phụ 2 = trạng thái cảnh báo luồng Kafka & webhook.
   - **Thẻ 4 (`XU HƯỚNG & ĐIỂM ĐÁNH GIÁ` — Teal + SVG Sparkline):** Giá trị chính = Điểm sao trung bình toàn sàn (`4.36 ★` hoặc biến động kỳ gần nhất), dòng phụ 1 = Ngành hàng dẫn đầu sản lượng đánh giá, dòng phụ 2 = tổng mẫu điểm hợp lệ & số thương hiệu theo dõi, kèm đường sparkline SVG mượt ở góc phải.
3. **Hàng 2 — Tỷ lệ `[1.85 : 1]` (Biểu đồ đa sàn & Tiến trình Pipeline 5 bước):**
   - **Khối trái (`BIỂU ĐỒ XU HƯỚNG HOẠT ĐỘNG CÁC SÀN TMĐT`):**
     - Khi dữ liệu có nhiều sàn/nguồn (`TIKI`, `SHOPEE`, `LAZADA` qua `subcategory` hoặc `source_name` nối với `product_daily_stats`), vẽ biểu đồ **Multi-Platform Smooth Spline Area (`line_shape="spline"`)** với 3 đường cong màu nổi bật (`Shopee` cam `#f97316`, `Lazada` tím `#8b5cf6`, `Tiki` xanh cyan `#06b6d4`) kèm vùng tô mờ dưới đường và đường vạch dọc ngày đỉnh điểm. Hỗ trợ chuyển tab ngay trong thẻ giữa: **(a) Lưu lượng đánh giá theo sàn** và **(b) Biến động mức giá trung bình theo sàn**.
   - **Khối phải (`TIẾN TRÌNH THU THẬP & XỬ LÝ PIPELINE`):**
     - Component Stepper dọc 5 bước có icon trạng thái phát sáng (`✓` xanh lục hoàn tất / `●` xanh dương hoạt động) và huy hiệu số liệu thực bên phải:
       - **Bước 1: Thu thập dữ liệu thô (Bronze)** — Tổng bản ghi tiếp nhận (`records_received`) & số tệp Bronze.
       - **Bước 2: Khử trùng & Cách ly lỗi (DLQ)** — Số bản ghi trùng + không hợp lệ đã tách riêng (`records_duplicate + records_invalid`).
       - **Bước 3: Chuẩn hóa & Làm sạch (Silver)** — Số bản ghi hợp lệ (`records_valid`) & tỷ lệ `DQ Score %`.
       - **Bước 4: Quét Bất thường Học máy & Thống kê** — Số tín hiệu từ `Isolation Forest` & 3 bộ quy tắc thống kê.
       - **Bước 5: Phục vụ Data Warehouse & Tìm kiếm** — Số dòng bảng tổng hợp ngày tầng Gold & trạng thái biên nhận `Data Lineage`.
4. **Hàng 3 — Tỷ lệ `[1.85 : 1]` (Bảng cảnh báo bất thường & Thanh xu hướng ngành hàng / từ khóa):**
   - **Khối trái (`DANH SÁCH CẢNH BÁO BẤT THƯỜNG MỚI NHẤT`):**
     - Hiển thị danh sách cảnh báo nổi bật nhất (ưu tiên điểm số cao / mới nhất) dưới dạng bảng giao diện tối sạch đẹp với huy hiệu màu cho từng sàn (`Shopee`, `Lazada`, `Tiki`), tên sản phẩm, loại bất thường dịch rõ nghĩa tiếng Việt, huy hiệu mức độ (`Nghiêm trọng`, `Học máy IF`, `Cảnh báo`) và nút mở trang chi tiết `/anomalies`.
   - **Khối phải (`XU HƯỚNG NGÀNH HÀNG & TỪ KHÓA NỔI BẬT`):**
     - Phần trên: Thanh tiến trình ngang phát sáng (`glowing progress bars`) cho Top 4–5 ngành hàng dẫn đầu về lượng tương tác/đánh giá kèm tỷ trọng `%`.
     - Phần dưới: Các thẻ tag từ khóa nổi bật trích xuất thực tế từ tần suất xuất hiện trong tiêu đề/nội dung đánh giá & bài viết công nghệ đang phục vụ (ví dụ: `pin`, `màn hình`, `sạc nhanh`, `camera`, `chính hãng`, `ấm nóng`...), bấm hoặc tra tiếp được trên `/search`.
4. **Hàng 4 — Kiểm kê Toàn bộ Dữ liệu Hệ thống (System-Wide Data Inventory):**
   - Dải thẻ tổng hợp sản lượng đã thu của **toàn bộ các kho dữ liệu đang đăng ký trên cụm** (324 sản phẩm đa sàn `sim-marketplace`, 20 sản phẩm `tiki` thu trực tiếp qua 24 chu kỳ, 938 bài viết công nghệ `tinhte.vn`, và 1.033.036 giao dịch bán lẻ `Online Retail II`) kèm trạng thái tươi mới & nút chuyển nhanh.

### 5.4. Mở rộng hệ biểu đồ & bố cục trên các trang chuyên sâu
1. **Trang `Luồng dữ liệu & Lịch thu thập` (`pages/2_Pipeline.py`):**
   - **Khu vực 1 — Trung tâm Lịch trình Thu thập Tự động:** Thẻ đếm ngược tới đợt quét tiếp theo (`HH:MM:SS`) + bảng trạng thái chi tiết từng nguồn lập lịch (`tiki 09:00`, `web 10:00`, `simulation 11:00`: số chu kỳ hoàn thành `24/24`, thời điểm thu cuối, số bản ghi thu được, trạng thái scheduler).
   - **Khu vực 2 — Chi tiết sản lượng từng phần & Biểu đồ Phễu (`Plotly Funnel`):** Biểu đồ phễu trực quan hóa sự chuyển đổi số lượng bản ghi từ `Tổng tiếp nhận đầu vào` → `Hợp lệ qua chuẩn hóa Silver` → `Bản ghi đánh giá & giá phục vụ` → `Dòng tổng hợp tầng Gold` (kèm nhánh tách riêng `DLQ / Quarantine`), đặt cạnh biểu đồ **Donut + Bar** phân bổ dung lượng byte & số tệp của 3 tầng `Bronze / Silver / Gold`.
   - **Khu vực 3 — Báo cáo chất lượng từng bảng & Mẫu bản ghi tầng Bronze.**
2. **Trang `Tổng quan phân tích` (`pages/1_Overview.py`):**
   - Giữ 4 thẻ KPI chuẩn + bổ sung bố cục 2 hàng biểu đồ đa dạng:
     - Hàng trên: **Spline Area + Đường trung bình trượt 7 ngày** (bên trái) và **Donut cơ cấu ngành hàng** (bên phải).
     - Hàng dưới: **Biểu đồ Treemap phân cấp (`Ngành hàng → Thương hiệu`)** thể hiện đồng thời quy mô đánh giá (diện tích ô) và chất lượng điểm sao trung bình (màu sắc ô), đặt cạnh **Biểu đồ cột ngang Top thương hiệu**.
3. **Trang `Theo dõi bất thường` (`pages/6_Anomalies.py`):**
   - Giữ 5 thẻ KPI + toàn bộ bảng kiểm tra nhân quả & bộ lọc `events_query` / `events_types` đúng hợp đồng test.
   - Bổ sung thêm hàng biểu đồ chuyên sâu cho Học máy & Thống kê:
     - **Biểu đồ Scatter/Bubble đa chiều:** Trục hoành = Ngày/Thời điểm phát hiện, Trục tung = Cường độ bất thường chuẩn hóa (`|score|`), Màu sắc = Phương pháp (`ML_ISOLATION_FOREST`, `PRICE_ANOMALY`, `RATING_DROP`, `REVIEW_BOMBING`), Kích thước điểm = Cỡ mẫu quan sát (`current_sample_size`) — giúp nhìn thấy ngay thời điểm cả 4 mô hình cùng hội tụ!
     - **Biểu đồ Heatmap / Stacked Bar mật độ bất thường theo ngày & phương pháp** đặt cạnh Top sản phẩm rủi ro cao.
4. **Trang `Sản phẩm` (`pages/3_Products.py`) & `Chất lượng dữ liệu` (`pages/7_Data_Quality.py`):**
   - Trên `3_Products.py` (tab *So sánh giá & đánh giá*): Bổ sung thêm **Biểu đồ Box Plot phân phối khoảng giá theo Ngành hàng / Nguồn sàn** (tách riêng từng `currency` để không trộn đơn vị tiền tệ) bên cạnh biểu đồ Scatter `Giá vs Điểm sao`.
   - Trên `7_Data_Quality.py`: Bổ sung **Biểu đồ thanh ngang tỷ lệ đạt chuẩn của từng quy tắc kiểm định (`rule_evaluations`)** giúp nhìn trực quan ngay quy tắc nào đạt 100%, quy tắc nào có bản ghi vi phạm.

---

## 6. Những quyết định chi tiết để lại cho bước lập kế hoạch & cài đặt (Left to Builder)

- Tinh chỉnh độ mờ `rgba(...)` của hiệu ứng đổ bóng thẻ (`box-shadow`) và kích thước padding responsive cho màn hình laptop 13–16 inch (`1366px – 1920px`).
- Danh sách từ dừng tiếng Việt/Anh cơ bản (*stop-words*) khoảng 40–60 từ phổ biến (`"và"`, `"của"`, `"là"`, `"có"`, `"rất"`, `"the"`, `"and"`...) khi thống kê Top từ khóa nổi bật từ đánh giá thực tế trên Trang chủ để các tag từ khóa luôn mang ý nghĩa sản phẩm rõ nét.
- Cập nhật lại ảnh chụp giao diện mới vào Slide 13 của `SentinelAI_Slide_BaoCao_29-12-2026.pptx` và `Hình 5.1, 5.2` của `SentinelAI_BaoCaoHeThong_ChiTiet_29-12-2026.docx` sau khi triển khai xong để báo cáo và slide khớp 100% với giao diện mới trên máy!
