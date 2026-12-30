# KỊCH BẢN THUYẾT TRÌNH CHI TIẾT & BỘ CÂU HỎI PHẢN BIỆN CHUYÊN SÂU — DỰ ÁN SENTINELAI
**Học phần:** Lưu trữ và xử lý dữ liệu lớn — Đại học Bách khoa Hà Nội  
**Bộ slide tương ứng:** `SentinelAI_Slide_BaoCao_30-12-2026.pptx` (19 trang tinh gọn, phông chữ Arial chuẩn trình chiếu)  
**Thời lượng thuyết trình chuẩn:** 16 – 17 phút (+ 10 – 15 phút hỏi đáp phản biện)  
**Nhóm thực hiện:** Phan Trọng Đạt · Phạm Triều Cường · Đinh Tiến Mạnh  

---

## PHẦN I. KỊCH BẢN THUYẾT TRÌNH CHI TIẾT TỪNG SLIDE (SLIDE 1 → SLIDE 19)

> **Gợi ý phân vai thuyết trình mượt mà cho nhóm 3 thành viên (hoặc 1 người nói xuyên suốt):**
> - **Thành viên 1 (Slide 1 → Slide 6 — khoảng 4,5 phút):** Đặt vấn đề thực tế, thách thức dữ liệu thô & hệ quả nghiệp vụ, quy mô dữ liệu đa sàn (>100 sản phẩm/sàn), 5 năng lực cốt lõi và hồ sơ đo tải 3V thực nghiệm trên cụm Docker.
> - **Thành viên 2 (Slide 7 → Slide 12 — khoảng 6,5 phút):** Quy trình 4 bước end-to-end, kiến trúc tổng thể Medallion + Streaming, vai trò & cách vận hành từng công nghệ, chi tiết xử lý Batch 24.684 bản ghi, xử lý luồng thời gian thực & 4 chốt chặn bảo vệ dữ liệu, công thức toán học của 3 phương pháp thống kê và mô hình Học máy `Isolation Forest`.
> - **Thành viên 3 (Slide 13 → Slide 19 — khoảng 5 phút):** Giới thiệu giao diện 18 trang, ba chức năng dành cho người mua (Cỗ máy thời gian, Mạng đánh giá ảo, Hỏi người đã mua), hai ví dụ phân tích, kết quả kiểm thử và hướng mở rộng.

---

### Slide 1 — Trang bìa (~30 giây)
- **Thao tác:** Mở slide đầu tiên, đứng hướng về hội đồng.
- **Lời thoại:**
  > "Em xin kính chào cô và các bạn. Hôm nay nhóm chúng em gồm Phan Trọng Đạt, Phạm Triều Cường và Đinh Tiến Mạnh xin phép được trình bày báo cáo đồ án học phần Lưu trữ và xử lý dữ liệu lớn với đề tài: **SentinelAI — Nền tảng dữ liệu lớn giám sát biến động giá và phân tích đánh giá sản phẩm trên sàn thương mại điện tử**."

---

### Slide 2 — Bài toán thực tế: biến động giá ảo và nhiễu đánh giá đa sàn (~1 phút)
- **Thao tác:** Chỉ tay vào đường biểu đồ đỏ tăng vọt lên `46,99` rồi tụt về `39,99`, sau đó lướt qua 3 thẻ số liệu bên phải (`36,4%`, `+6,7 triệu`, `65 lượt/giờ`).
- **Lời thoại:**
  > "Xuất phát điểm của đề tài đến từ một thực trạng rất phổ biến khi mua sắm trực tuyến tại Việt Nam hiện nay: giá bán và đánh giá sản phẩm trên các sàn thương mại điện tử biến động cực kỳ nhanh nhưng người mua gần như không thể tự kiểm chứng bằng mắt thường.
  >
  > Biểu đồ bên trái là **giá thật nhóm thu từ Tiki**: một mẫu iPhone 18 Pro Max giữ quanh **40,25 triệu**, ngày 05/12 nhảy lên **46,99 triệu** rồi ngày 08/12 về **39,99 triệu**, tức tăng **6,7 triệu đồng** chỉ trong vài ngày. Ai chỉ nhìn giá đúng ngày 08/12 dễ tưởng mình vừa được giảm rất sâu.
  >
  > Để thử hệ thống ở quy mô lớn hơn, nhóm tạo thêm **bộ dữ liệu mô phỏng 324 sản phẩm trên 3 sàn**, trong đó **118 trên 324 sản phẩm (36,4%)** có giá cao nhất vượt giá thấp nhất từ 15% trở lên. Nhóm luôn ghi rõ số nào là thật, số nào là mô phỏng.
  >
  > Không chỉ về giá, báo cáo Global Insights 2025 của DoubleVerify cho biết **48%** người tiêu dùng Việt Nam xem đánh giá trực tuyến trước khi mua, nhưng các nhận xét này rất dễ bị làm nhiễu bởi các đợt đánh giá 1 sao dồn dập (**review bombing**, trong bộ mô phỏng là **65 lượt chỉ trong 1 giờ**) hoặc chất lượng lô hàng sụt giảm đột ngột."

---

### Slide 3 — Thách thức từ dữ liệu thương mại điện tử và 4 câu hỏi bài toán (~45 giây)
- **Thao tác:** Quét dọc bảng thực trạng dữ liệu thô & hệ quả nếu giám sát thủ công, sau đó chốt ở khung đỏ 4 câu hỏi nghiệp vụ dưới đáy.
- **Lời thoại:**
  > "Tại sao người mua hay nhà quản lý không thể theo dõi thủ công hoặc dùng các bảng tính thông thường? Bảng trên Slide 3 chỉ rõ thực trạng dữ liệu thô ngoài thị trường và hệ quả trực tiếp nếu thiếu nền tảng xử lý tự động:
  > - Về **Khối lượng (Volume)**: hàng trăm sản phẩm trên nhiều sàn liên tục sinh ra lịch sử giá và hàng vạn nhận xét mỗi ngày; thiếu lịch sử đối chiếu dài hạn khiến người mua rất dễ bị đánh lừa bởi chiêu nâng giá niêm yết rồi 'giảm giá ảo'.
  > - Về **Tốc độ (Velocity)**: giá flash-sale nhảy liên tục theo phiên và các đợt đánh giá 1 sao có thể ập đến trong vòng 1 giờ; nếu chỉ xem báo cáo tổng hợp cuối kỳ thì doanh nghiệp không kịp phát hiện sự cố lô hàng lỗi hay tấn công đánh giá xấu.
  > - Về **Đa dạng (Variety)**: dữ liệu nằm phân tán giữa các sàn TMĐT, bài viết đánh giá công nghệ và bảng giao dịch nên không thể kết hợp đồng thời biến động giá, nội dung nhận xét và xu hướng mùa vụ.
  > - Về **Độ tin cậy (Veracity)**: nhiều sản phẩm mới chưa có điểm sao, bản ghi bị gửi trùng hoặc chứa thông tin cá nhân (PII), làm sai lệch nghiêm trọng điểm trung bình nếu không lọc sạch.
  >
  > Từ đó, bài toán đặt ra 4 câu hỏi nghiệp vụ cốt lõi cần hệ thống tự động giải đáp ở khung dưới cùng: Giá bán có bị đẩy ảo/sụt bất thường không? Điểm đánh giá có tụt đột ngột không? Có đánh giá dồn dập theo giờ không? Và tổ hợp giá cùng đánh giá có bất thường đa chiều theo Học máy không?"

---

### Slide 4 — Nguồn dữ liệu đa dạng quy mô lớn (~50 giây)
- **Thao tác:** Chỉ vào cột "Quy mô ghi nhận" ở cả 4 hàng dữ liệu và hộp thách thức kỹ thuật bên dưới.
- **Lời thoại:**
  > "Để kiểm chứng trọn vẹn hệ thống, nhóm tích hợp 4 nhóm nguồn dữ liệu quy mô lớn:
  > - Một là **Danh mục & lịch sử giá trên 3 sàn Tiki, Shopee, Lazada** gồm **20 sản phẩm Tiki thật** và bộ mô phỏng **324 sản phẩm** (**108 sản phẩm/sàn**) trải đều trên 6 ngành hàng, 15 thương hiệu điện tử — cùng **9.720 bản ghi biến động giá theo ngày**.
  > - Hai là **Luồng đánh giá người dùng đa sàn** qua Kafka: **264 đánh giá Tiki thật** và **14.640 lượt mô phỏng**, trong đó hệ thống tự động phát hiện, cách ly đúng **120 bản ghi lỗi** và giữ lại **14.520 đánh giá sạch**.
  > - Ba là **Tin tức & bài viết đánh giá công nghệ** thu thập tự động từ `tinhte.vn` tuân thủ nghiêm ngặt `robots.txt`, đạt **938 bài viết** qua 24/24 chu kỳ lịch.
  > - Bốn là **Kho giao dịch bán lẻ lịch sử Online Retail II từ UCI** với **1.067.371 dòng gốc**, sau chuẩn hóa và khử trùng còn **1.033.036 giao dịch sạch** trong 604 ngày để kiểm chứng hiệu năng xử lý hàng triệu bản ghi."

---

### Slide 5 — Mục tiêu và 5 năng lực cốt lõi của nền tảng SentinelAI (~45 giây)
- **Thao tác:** Chỉ lần lượt 3 thẻ hàng trên (`01`, `02`, `03`) và 2 thẻ rộng hàng dưới (`04`, `05`).
- **Lời thoại:**
  > "Từ đó, nền tảng SentinelAI được triển khai hoàn chỉnh với 5 năng lực cốt lõi:
  > - **01 — Thu thập đa nguồn tự động:** đồng bộ 324 sản phẩm 3 sàn, giá, đánh giá và tin công nghệ theo lịch, tuân thủ `robots.txt` và ẩn danh người dùng ngay từ đầu vào.
  > - **02 — Xử lý phân tầng Medallion & kiểm soát chất lượng:** vận hành Data Lake 3 tầng Bronze – Silver – Gold trên Kafka, MinIO và Spark, tự động dừng cập nhật nếu chất lượng dữ liệu dưới ngưỡng 90%.
  > - **03 — Học máy & thống kê phát hiện bất thường:** kết hợp mô hình Học máy không giám sát đa chiều **Isolation Forest** với bộ quy tắc Z-Score, IQR và cửa sổ trượt.
  > - **04 — Tìm kiếm toàn văn & Data Lineage SHA-256:** tìm kiếm tiếng Việt tốc độ cao trên Elasticsearch 8.13 và truy vết nguồn gốc dữ liệu hai chiều từ mọi số liệu trên giao diện về đúng tệp gốc ở tầng Bronze.
  > - **05 — Cảnh báo giá Kafka tức thời & Giao diện 18 trang:** phát hiện sụt giá ngay trên luồng sự kiện kèm gửi webhook tự động và trực quan hóa trên Dashboard 18 trang, có tư vấn nên mua hay nên chờ."

---

### Slide 6 — Đo kiểm năng lực xử lý 3V thực tế bên trong cụm SentinelAI (~1 phút)
- **Thao tác:** Chỉ theo chiều ngang từng làn `01 (Volume)` → `02 (Velocity)` → `03 (Variety)` từ con số định lượng bên trái sang cơ chế vận hành ở giữa và kết quả đo tải Docker bên phải.
- **Lời thoại:**
  > "Để chứng minh hệ thống thực sự giải quyết được quy mô và tốc độ Big Data trên một cụm 20 container giới hạn dưới 16 GiB RAM, nhóm đã thực hiện các bài đo tải thực nghiệm trên cả 3 chiều 3V:
  > - **Làn 01 — Tải lưu trữ & quét lô (Volume — hơn 1,06 triệu bản ghi):** Hệ thống nén cột Parquet Snappy trên MinIO Data Lake tách theo 9 bucket độc lập và chia partition quét song song trên cụm Spark 2 Worker. Kết quả benchmark Batch ở cả 3 mốc 10 nghìn, 100 nghìn và **1 triệu đánh giá** đạt **0 lần tràn bộ nhớ (0 OOM)** với đỉnh RAM toàn cụm **10,76 GiB**, đối soát khớp 100% hơn 1,03 triệu giao dịch UCI và tốc độ truy vấn kho PostgreSQL đạt **p95 = 13,8 mili-giây**.
  > - **Làn 02 — Tốc độ xử lý luồng (Velocity — 500 bản ghi/giây, cửa sổ ~4 giây):** Kafka KRaft chia phân vùng theo `product_id` kết hợp Spark Streaming chốt cửa sổ 1 phút với Watermark 10 phút. Kết quả đo tải Streaming ở các mức 50, 200 và 500 sự kiện/giây duy trì thông lượng ổn định **479–500 bản/giây** ở mức RAM 7,76 GiB, đối soát khớp 14.520/14.520 đánh giá luồng và gửi thành công **1.513/1.513 webhook** cảnh báo giá.
  > - **Làn 03 — Hợp nhất đa cấu trúc (Variety — 5 định dạng đồng bộ sang 12 schema SQL & 13 index ES):** Hệ thống quy đổi thống nhất JSON 3 sàn, HTML/JSON-LD từ 938 bài báo, CSV, JSONL và Parquet về cùng chuẩn UTC, tách chính xác 120 bản ghi sai miền vào DLQ và phục vụ tìm kiếm tiếng Việt tức thời."

---

### Slide 7 — Quy trình xử lý dữ liệu end-to-end 4 bước & Data Quality Gate (~45 giây)
- **Thao tác:** Chỉ theo chiều mũi tên `1 → 2 → 3 → 4` và nhấn mạnh thanh "Kiểm soát chất lượng dữ liệu tự động" màu đỏ bên dưới.
- **Lời thoại:**
  > *(Chuyển sang phần Kiến trúc & Xử lý)*
  > "Về luồng đi tổng quát, mọi dữ liệu trong SentinelAI đi qua 4 bước khép kín: **Bước 1 Thu thập & ẩn danh PII** → **Bước 2 Truyền qua hàng đợi Kafka và lưu nguyên bản vào tầng Bronze trên MinIO Data Lake** → **Bước 3 Làm sạch lên tầng Silver, tổng hợp tầng Gold trên Apache Spark, rồi tìm bất thường bằng thống kê và Isolation Forest** → **Bước 4 Xuất bản đồng bộ sang PostgreSQL, Elasticsearch và phục vụ trên Streamlit**.
  >
  > Điểm chốt an toàn quan trọng nhất nằm giữa Bước 2 và Bước 3 là **cơ chế kiểm soát chất lượng dữ liệu tự động (Data Quality Gate)**: nếu tỷ lệ bản ghi hợp lệ dưới **90%** hoặc tỷ lệ đánh giá trùng lặp vượt quá **5%**, pipeline lập tức dừng an toàn để bảo vệ dữ liệu đang phục vụ trên Dashboard."

---

### Slide 8 — Kiến trúc tổng thể Medallion + Streaming (~1 phút 15 giây)
- **Thao tác:** Chỉ từ cột nguồn bên trái → khối đỏ `Apache Kafka` → tách làm 2 nhánh: nhánh cam nét đứt lên `Spark Structured Streaming` và nhánh xám vào `MinIO (Bronze → Silver → Gold)` + `Spark Batch` → sang `PostgreSQL` → ra `Streamlit` & `Elasticsearch`, cuối cùng chỉ xuống thanh điều phối `Airflow / Prometheus / Docker 20 dịch vụ`.
- **Lời thoại:**
  > "Đây là sơ đồ kiến trúc chi tiết của toàn bộ 20 dịch vụ container. Các nguồn dữ liệu không bao giờ ghi thẳng vào cơ sở dữ liệu phục vụ mà đi qua **Apache Kafka** để tách rời hoàn toàn tốc độ thu thập khỏi tốc độ xử lý.
  >
  > Từ Kafka, dữ liệu chia làm hai nhánh bổ trợ cho nhau (kết hợp xử lý Batch và Streaming):
  > - **Nhánh thời gian thực (đường nét đứt màu cam phía trên):** `Spark Structured Streaming` đọc trực tiếp từ Kafka với cửa sổ 1 phút và Watermark 10 phút, đẩy thẳng kết quả nóng sang PostgreSQL.
  > - **Nhánh xử lý sâu theo lô (ở giữa):** dữ liệu thô lưu bền vững vào tầng **Bronze** trên **MinIO Data Lake**, sau đó `Apache Spark Batch` chuẩn hóa lên tầng **Silver**, kiểm tra Data Quality Gate, tổng hợp các bảng chỉ số ngày ở tầng **Gold** và chạy mô hình Học máy + thống kê.
  >
  > Toàn bộ kết quả sạch được xuất bản trong một giao dịch ACID sang **PostgreSQL 16**, đồng bộ chỉ mục tìm kiếm sang **Elasticsearch 8.13**, hiển thị trên **Streamlit**, được lập lịch tự động bởi **Apache Airflow** và giám sát sức khỏe liên tục qua **27 luật cảnh báo Prometheus & Grafana**.
  >
  > **Vì sao chia ba tầng?** Vì khi sửa cách làm sạch, nhóm chỉ cần chạy lại từ bản gốc ở Bronze mà không phải thu thập lại. Vì sao cần cả hai nhánh? Vì cảnh báo giá cần có trong vài giây, còn thống kê theo ngày cần đủ và đúng."

---

### Slide 9 — Các công nghệ sử dụng: vai trò và cách vận hành thực tế (~1 phút 15 giây)
- **Thao tác:** Bảng trên slide đã ghi cách vận hành, nên chỉ vào từng dòng và nói **vì sao chọn**.
- **Lời thoại:**
  > "Slide 9 trả lời câu hỏi: vì sao nhóm chọn từng công nghệ.
  > - **Kafka** vì nhiều chương trình cần đọc cùng một luồng dữ liệu, và khi lỗi thì đọc lại được. Hàng đợi thông thường đọc xong là xóa.
  > - **MinIO** vì lưu được tệp lớn, dùng chuẩn S3 nên sau này chuyển lên đám mây không phải viết lại, và nhẹ hơn HDFS khi chạy trên một máy.
  > - **Spark** vì một công cụ làm được cả xử lý theo lô lẫn theo luồng, và thêm máy là chạy được dữ liệu lớn hơn.
  > - **PostgreSQL** vì cập nhật nhiều bảng trong một giao dịch: hoặc xong hết, hoặc giữ nguyên bản cũ.
  > - **Elasticsearch** vì tìm chữ trong hàng vạn đánh giá rất nhanh, gõ không dấu vẫn ra.
  > - **Airflow** vì chạy đúng lịch, nhớ từng bước, hỏng ở đâu chạy tiếp từ đó.
  > - **Streamlit** vì viết giao diện bằng Python, cùng ngôn ngữ với phần xử lý, nên làm nhanh.
  > - **Prometheus và Grafana** vì tự đo, tự báo khi có dịch vụ hỏng, không cần người ngồi canh."

---

### Slide 10 — Xử lý Batch 324 sản phẩm: 24.684 đầu vào → 24.564 bản sạch (~1 phút)
- **Thao tác:** Chỉ dãy 5 hộp số liệu từ trái sang phải (`24.684 → 24.564 → 24.564 → 17.907 → 639`) và 4 hộp quy trình biến đổi bên dưới.
- **Lời thoại:**
  > "Đi sâu vào thực nghiệm xử lý Batch trên bộ dữ liệu 324 sản phẩm đa sàn:
  > Từ **24.684 bản ghi đầu vào** (gồm 324 sản phẩm, 14.640 đánh giá và 9.720 mức giá), ngay tại bước tiêu thụ Kafka hệ thống phát hiện và tách chính xác **120 bản ghi đánh giá sai miền giá trị** sang Dead-Letter Queue (DLQ) và lưu đồng thời xuống MinIO. **24.564 bản ghi hợp lệ** đi vào tầng Bronze và được Spark biến đổi lên tầng Silver qua 4 bước chặt chẽ ở nửa dưới slide:
  > 1. **Trích xuất JSON & chuẩn hóa định dạng:** đọc payload từ JSON Bronze, chuyển các kiểu chuỗi giá khác nhau về số thực, đổi mọi mốc giờ về chuẩn UTC và đưa giá trị khuyết `NaN`/rỗng về `null`, đồng thời vẫn giữ nguyên giá trị gốc tại các cột `*_raw`.
  > 2. **Kiểm tra miền giá trị & cô lập lỗi:** kiểm tra điểm sao thuộc đoạn `[1; 5]`, giá bán dương, đủ khóa thực thể và nhãn nguồn gốc.
  > 3. **Khử trùng trong lô & xuyên lịch sử:** dùng hàm cửa sổ Spark `row_number()` sắp xếp theo thời điểm nhận `ingested_at` giảm dần trên khóa chính để loại bản trùng trong lô rồi hợp nhất với Silver cũ.
  > 4. **Kiểm tra chất lượng (DQ) & tổng hợp Gold:** khi cả 3 bảng đạt chất lượng **100%**, Spark tổng hợp **17.907 dòng Gold theo ngày** (0 trùng khóa) và phát hiện **639 sự kiện bất thường**.
  >
  > **Vì sao Silver và Gold lưu Parquet?** Vì Parquet lưu theo cột: Spark cần cột nào chỉ đọc cột đó, nên nhanh và gọn hơn JSON. Bản lỗi được tách riêng chứ không xóa, để còn biết sai ở đâu mà sửa."

---

### Slide 11 — Xử lý luồng tức thời và 4 chốt chặn bảo vệ dữ liệu an toàn (~1 phút)
- **Thao tác:** Chỉ biểu đồ cột cửa sổ thời gian bên trái, sau đó trình bày rõ ràng 4 chốt chặn `01` → `04` bên phải.
- **Lời thoại:**
  > "Song song với luồng Batch, luồng xử lý thời gian thực giúp hệ thống phản ứng ngay trong ngày: gom nhóm khớp đủ **14.520 trên 14.520 đánh giá hợp lệ** đưa lên kho chỉ sau khoảng **4 giây** kể từ khi đóng cửa sổ; đồng thời kiểm tra trực tiếp **9.721 mức giá** ngay khi nhà bán đổi giá để bắn thông báo tự động, chấp nhận tin đến trễ tối đa 10 phút nhờ cơ chế Watermark.
  >
  > Để hệ thống chạy dài ngày mà **không bao giờ mất tin, cũng không bao giờ tính trùng tin**, nhóm thiết kế 4 chốt chặn an toàn:
  > - **Chốt 01 — Gắn mã vân tay duy nhất cho mỗi bản tin:** mã sự kiện được băm SHA-256 trực tiếp từ nội dung nên mạng có gửi lặp lại nhiều lần thì hệ thống vẫn nhận ra và chỉ tính một lần.
  > - **Chốt 02 — Cất giữ xong xuôi mới báo đã nhận:** chỉ đánh dấu đã đọc trên Kafka sau khi tệp đã nằm an toàn trong MinIO; nếu mất kết nối giữa chừng sẽ tự đọc lại từ đúng chỗ dừng.
  > - **Chốt 03 — Tính xong ở vùng nháp rồi mới hiển thị:** luôn ghi và kiểm định chất lượng ở thư mục tạm trước khi hoán đổi đồng bộ, nên người dùng không bao giờ nhìn thấy bảng dữ liệu đang tính dở.
  > - **Chốt 04 — Mỗi thời điểm chỉ một luồng cập nhật kho:** dùng khóa lượt ghi độc quyền để hai tiến trình không ghi đè lên nhau; nếu lượt mới gặp lỗi, dữ liệu sạch của phiên trước vẫn được bảo toàn.
  >
  > **Vì sao chỉ chờ tin trễ 10 phút?** Chờ càng lâu thì càng ít mất tin trễ, nhưng càng tốn bộ nhớ. 10 phút là mức nhóm chọn để cân bằng hai điều đó."

---

### Slide 12 — Phát hiện bất thường bằng Thống kê & Học máy kèm công thức (~1 phút 15 giây)
- **Thao tác:** Chỉ lần lượt 3 thẻ dọc phía trên (`RATING_DROP`, `PRICE_ANOMALY`, `REVIEW_BOMBING`) rồi nhấn mạnh thẻ rộng **Học máy đa chiều Isolation Forest** ở phía dưới.
- **Lời thoại:**
  > "Trên nền dữ liệu sạch đó, Slide 12 trình bày công thức toán học của cả **4 phương pháp phát hiện bất thường** đang vận hành:
  > - **Thứ nhất — Sụt giảm điểm đánh giá (`RATING_DROP`, 326 sự kiện):** lấy trung bình điểm 7 ngày liền trước trừ đi trung bình ngày hiện tại $\Delta R = R_{7d} - R_t$. Kích hoạt khi tụt từ **0,5 sao trở lên** trên tối thiểu **3 đánh giá/ngày**. Ví dụ MacBook Pro 14 M3 trên Lazada tụt từ 4,50 xuống 1,46 sao ($\Delta R = 3,04$).
  > - **Thứ hai — Biến động giá bất thường (`PRICE_ANOMALY`, 270 sự kiện Gold & 1.513 cảnh báo luồng):** dùng công thức **Z-score loại trừ điểm đang xét** $Z = (P_t - \mu_{nền}) / \sigma_{nền}$ kết hợp khoảng tứ phân vị $\text{IQR} = Q_3 - Q_1$. Việc loại trừ điểm $P_t$ khỏi trung bình nền giúp một cú sốc giá cực đoan không tự làm loãng ngưỡng phát hiện. Kích hoạt khi $|Z| \ge 3,0$ hoặc nằm ngoài $[Q_1 - 1,5\cdot\text{IQR};\; Q_3 + 1,5\cdot\text{IQR}]$.
  > - **Thứ ba — Đánh giá dồn dập theo giờ (`REVIEW_BOMBING`, 2 đợt tấn công):** tính $Z_{1h} = (N_{1h} - \mu_{24h}) / \sigma_{24h}$, kích hoạt khi lưu lượng vượt $\mu_{24h} + 3\sigma$, có từ 5 đánh giá trở lên và điểm trung bình giờ $\le 2,5$ sao — bắt chính xác 2 đợt tấn công 65 đánh giá xấu/giờ.
  > - **Thứ tư — Học máy không giám sát đa chiều `Isolation Forest` (`ML_ISOLATION_FOREST`, phát hiện 41 sự kiện):** các quy tắc đơn lẻ chỉ nhìn từng chiều riêng rẽ, còn Isolation Forest xét đồng thời véctơ **5 đặc trưng ngày** $x = [\ln(1+n_t),\; R_t,\; \text{tỷ lệ chê},\; \text{mức tụt sao},\; \text{độ lệch giá}]$ qua **100 cây phân tách ngẫu nhiên Isolation Trees** (cỡ mẫu $\psi \le 256$). Điểm bất thường được tính chuẩn theo công thức $s(x, \psi) = 2^{-E[h(x)] / c(\psi)}$, trong đó $E[h(x)]$ là độ sâu đường đi trung bình để phân tách điểm $x$ và $c(\psi)$ là độ sâu chuẩn hóa của cây nhị phân. Điểm càng bất thường trên nhiều chiều thì càng bị tách rất sớm gần gốc cây ($E[h]$ rất nhỏ $\rightarrow s \ge 0,72$), ví dụ Galaxy S24 Ultra đạt $s = 0,793$ khi vừa sụt giá 82% vừa bị chê 98%.
  >
  > **Vì sao cần cả hai loại?** Công thức thống kê nói rõ được lý do cảnh báo, còn Isolation Forest nhìn nhiều dấu hiệu cùng lúc và không cần dữ liệu gán nhãn, thứ mà nhóm không có."

---

### Slide 13 — Giao diện 18 trang: mở lên là biết nên mua hay nên chờ (~1 phút)
- **Thao tác:** *(Chuyển sang phần Demo & Đánh giá)* Chỉ 2 màn hình lớn hàng trên (`01 Trang chủ`, `02 Tư vấn mua hàng`), rồi lướt 4 màn hình hàng dưới (`03` → `06`).
- **Lời thoại:**
  > "Phần demo bắt đầu từ câu hỏi của người mua: sản phẩm này nên mua ngay hay nên chờ?
  > - **Màn hình 01 là Trang chủ:** chia sẵn ba nhóm Đáng mua lúc này, Nên chờ giá xuống và Dấu hiệu đáng ngờ. Mỗi dòng đều có lý do đi kèm.
  > - **Màn hình 02 là trang Tư vấn mua hàng:** chọn một sản phẩm, hệ thống trả lời Nên mua, Có thể mua, Nên chờ hoặc Nên cẩn thận, kèm lịch sử giá, so sánh nơi bán và điều người mua khen chê.
  > - **Bốn màn hình hàng dưới** là phần nền phía sau: **03 — Cảnh báo** với **639 sự kiện**; **04 — Tìm kiếm** từ khóa `'pin'` ra **2.233 đánh giá**; **05 — Truy vết dữ liệu** tìm về đúng tệp gốc ở tầng Bronze; **06 — Quy trình xử lý** với số bản ghi qua từng bước.
  >
  > Các màn hình này dùng dữ liệu mô phỏng và trên trang luôn có nhãn ghi rõ điều đó."

---

### Slide 14 — Cỗ máy thời gian: lời khuyên có đúng không? (~40 giây)
- **Thao tác:** Chỉ ba bước ở bên phải, sau đó chỉ ô `Nên chờ` và ô `Khuyên đúng` trên ảnh.
- **Lời thoại:**
  > "**Cỗ máy thời gian** giúp người dùng kiểm tra xem lời khuyên của hệ thống có đáng tin không. Người dùng chọn một sản phẩm và một ngày đã qua. Hệ thống chỉ xem giá đến ngày đó, đưa ra lời khuyên, rồi so với giá những ngày sau.
  >
  > Trong ví dụ, ngày 26/10 hệ thống khuyên **Nên chờ**. Bảy ngày sau giá giảm 31%, nên lời khuyên này đúng. Đây là sản phẩm mô phỏng, và trang web hiện cả những lần khuyên sai.
  >
  > **Vì sao dùng quy tắc thay vì học máy?** Vì người mua cần biết lý do, và quy tắc so với giá thường ngày thì ai cũng hiểu được."
- **Nếu hội đồng hỏi tỷ lệ khuyên đúng hoặc cách chấm:** xem Câu 42 và Câu 43.

---

### Slide 15 — Mạng đánh giá ảo và Hỏi người đã mua (~45 giây)
- **Thao tác:** Chỉ ảnh mạng tài khoản bên trái, sau đó chỉ ô câu hỏi và thanh khen chê ở ảnh bên phải.
- **Lời thoại:**
  > "**Mạng đánh giá ảo** tìm những nhóm tài khoản nghi cùng nhau viết đánh giá ảo. Nếu nhiều tài khoản viết gần giống nhau trên nhiều sản phẩm, hệ thống xếp họ vào một nhóm đáng ngờ. Mỗi cụm trên hình là một nhóm như vậy, trong dữ liệu mô phỏng.
  >
  > **Hỏi người đã mua** thì trả lời câu hỏi bằng chính lời người mua. Ví dụ hỏi 'Chơi game có nóng máy không?', hệ thống đếm bao nhiêu người khen, bao nhiêu người chê và trích nguyên văn câu họ viết. Không ai nhắc tới thì hệ thống báo là chưa có.
  >
  > **Vì sao dùng MinHash LSH?** Vì so từng cặp đánh giá cần khoảng 130 triệu phép so, còn cách này chỉ so những cặp có khả năng giống nhau."
- **Nếu hội đồng hỏi thuật toán hoặc kết quả kiểm chứng:** xem Câu 44 và Câu 45.

---

### Slide 16 — Hai ví dụ phân tích: cảnh báo đa sàn & xu hướng mùa vụ (~1 phút 15 giây)
- **Thao tác:** Chỉ khung bên trái (`Ví dụ 01 — Galaxy S24 Ultra`) với 2 cột đỏ ngày `21/12` và 4 thẻ hội tụ cảnh báo bên dưới; sau đó chuyển sang khung bên phải (`Ví dụ 02 — >1 triệu giao dịch Online Retail II`) chỉ hai đỉnh đỏ `1,42` và `1,46` triệu GBP tháng 11.
- **Lời thoại:**
  > "Từ hệ thống trên, Slide 16 tổng hợp hai ví dụ phân tích ở hai quy mô thời gian — phát hiện sự cố tức thời và phân tích xu hướng dài hạn:
  > - **Ví dụ 01 (bên trái) là một kịch bản mô phỏng trên sản phẩm Galaxy S24 Ultra (`shopee_p003`):** Vào 14:00 ngày 21/12, lượng đánh giá trong ngày vọt lên 66 lượt (trong đó có **65 đánh giá 1–2 sao dồn dập trong 1 giờ**), kéo điểm trung bình ngày từ nền 4,22 sao rớt xuống **1,39 sao**, đồng thời giá bán giảm sâu 82% từ 28,15 triệu xuống 5,07 triệu đồng. Ngay lập tức cả 4 phương pháp cùng hội tụ chính xác: `REVIEW_BOMBING` bắt đợt tấn công 65 lượt/giờ, `PRICE_ANOMALY` báo $Z = -17,46$ kèm bắn webhook, `RATING_DROP` báo tụt 2,83 sao, và **Học máy `Isolation Forest`** chấm điểm rủi ro đa chiều cao nhất toàn sàn $s = 0,793$ (tách sớm ngay độ sâu $E[h] = 3,43$).
  > - **Ví dụ 02 (bên phải) là phân tích quy luật mùa vụ dài hạn trên 1.033.036 giao dịch bán lẻ Online Retail II xuyên 604 ngày:** Biểu đồ doanh thu tháng cho thấy quy luật lặp lại rất rõ ở cả hai năm 2010 và 2011 — nhu cầu bắt đầu tăng từ tháng 9 và đạt đỉnh vào **tháng 11** (**1,42 và 1,46 triệu GBP**, gấp đôi các tháng thường). Kết quả này giúp doanh nghiệp chủ động kế hoạch tồn kho sớm từ quý III, còn với người mua, nhóm khuyên đối chiếu lịch sử giá nền 30 ngày trước cao điểm sale cuối năm."

---

### Slide 17 — Tổng hợp kết quả đạt được và định hướng mở rộng hệ thống (~1 phút)
- **Thao tác:** Quét bảng 3 nhóm kết quả đạt toàn diện phía trên, sau đó nhấn mạnh 3 hộp tổng kết bên dưới (`1.172` bài test, hiệu năng cụm `20 dịch vụ / 0 OOM` và khả năng mở rộng ngang).
- **Lời thoại:**
  > "Tổng kết lại toàn bộ đồ án trên Slide 17, hệ thống SentinelAI đã hoàn thành toàn diện cả 3 nhóm mục tiêu đề ra:
  > 1. **Thu thập đa nguồn & bảo mật PII:** xử lý trọn vẹn 20 sản phẩm Tiki thật cùng bộ mô phỏng 324 sản phẩm trên 3 sàn (14.520 đánh giá, 9.720 mức giá), 938 bài viết công nghệ qua 24/24 chu kỳ lịch và hơn 1,03 triệu giao dịch bán lẻ, ẩn danh PII 4 lớp.
  > 2. **Data Lake Medallion, Streaming & Data Lineage:** đối soát khớp 100% dữ liệu qua Kafka – MinIO – Spark – PostgreSQL với tốc độ đọc SQL p95 = 13,8 ms, tự động tách 120 bản ghi lỗi sang DLQ và truy vết SHA-256 hai chiều.
  > 3. **Học máy, tìm kiếm & giao diện 18 trang:** phát hiện 639 bất thường bằng `Isolation Forest` cùng 3 phương pháp thống kê, gửi thành công 1.513/1.513 cảnh báo giá luồng, tìm kiếm tiếng Việt tức thời trên Elasticsearch và trực quan hóa trên 18 trang, có tư vấn mua hàng, tự chấm điểm lời khuyên, tìm tài khoản ảo và hỏi đáp từ đánh giá.
  >
  > Toàn bộ hệ thống được bảo chứng bởi **1.172 bài kiểm thử tự động đều đạt** (973 Unit, 123 Spark, 75 Docker và 1 Airflow, chạy ngày 30/12 trên GitHub Actions), vận hành ổn định 20 container không tràn bộ nhớ ở lô 1 triệu dòng, và đã thiết kế tách rời tính toán Spark khỏi lưu trữ MinIO S3 để sẵn sàng mở rộng ngang lên cụm đa máy chủ 24/7, bổ sung khớp nối sản phẩm liên sàn và đặc trưng mùa vụ dài hạn cho mô hình Học máy."

---

### Slide 18 & Slide 19 — Phân công công việc & Lời cảm ơn (~20 giây)
- **Thao tác:** Lướt nhanh bảng phân công công việc đồng đều của 3 thành viên ở Slide 18 rồi chuyển sang Slide 19 kết thúc.
- **Lời thoại:**
  > "Slide 18 là bảng phân công các mảng kỹ thuật của 3 thành viên trong nhóm. Toàn bộ cụm 20 dịch vụ và giao diện trực tuyến 18 trang hiện cũng đang chạy sẵn sàng trên máy để demo trực tiếp. Nhóm chúng em xin chân thành cảm ơn cô và các bạn đã lắng nghe, rất mong nhận được các câu hỏi và góp ý của hội đồng ạ!"

---

## KỊCH BẢN DEMO TRỰC TIẾP TRÊN HỆ THỐNG (4 – 5 PHÚT)

### Chuẩn bị trước khi vào phòng
- Chạy `./demo_truc_tiep.sh status`: mọi dòng phải báo sẵn sàng, và mục 1 đến 5 phải có đường dẫn. Trang nào ghi CHƯA CÓ nghĩa là máy đang chạy bản web cũ.
- Mở sẵn trang chủ `http://127.0.0.1:18502` và một cửa sổ dòng lệnh. Số cảnh báo và số index có thể lớn hơn trên slide một chút, vì slide chốt số ngày 29/12 còn hệ thống vẫn chạy tiếp.

### Bước 1 — Người mua mở trang chủ (~30 giây)
- **Thao tác:** Chỉ ba danh sách Đáng mua lúc này, Nên chờ giá xuống, Dấu hiệu đáng ngờ, rồi bấm vào một sản phẩm.
- **Lời nói:** "Người mua không cần đọc biểu đồ. Trang chủ nói ngay món nào nên mua, món nào nên chờ, và vì sao."

### Bước 2 — Tư vấn mua hàng (~40 giây)
- **Thao tác:** Chọn "Tai nghe Marshall Major V Chính hãng (Bản Nâng cấp Pro)", nơi bán Tiki. Chỉ lời khuyên, các lý do, lịch sử giá và dòng báo có nhóm tài khoản đáng ngờ.
- **Lời nói:** "Sản phẩm này được 4,62 sao. Hệ thống cảnh báo có một nhóm tài khoản cùng khen; bỏ nhóm đó ra thì chỉ còn 4,40 sao."

### Bước 3 — Mạng đánh giá ảo (~40 giây)
- **Thao tác:** Bấm đường dẫn trong cảnh báo để sang trang Mạng đánh giá ảo. Chỉ các câu gần giống hệt nhau.
- **Lời nói:** "14 tài khoản này cùng khen 5 sản phẩm, câu chữ giống nhau 76%, đăng trong cùng một ngày. Đây là nhóm chúng em cài sẵn trong dữ liệu mô phỏng để thử thuật toán."

### Bước 4 — Cỗ máy thời gian (~50 giây)
- **Thao tác:** Mở trang Cỗ máy thời gian, chọn một dòng ở mục Khuyên đúng, rồi một dòng ở mục Khuyên sai.
- **Lời nói:** "Hệ thống quay về ngày này, chỉ được nhìn phần nét liền. Phần nét đứt là chuyện xảy ra sau đó. Chúng em để cả những lần khuyên sai."

### Bước 5 — Hỏi người đã mua (~30 giây)
- **Thao tác:** Bấm câu gợi ý "Chơi game có nóng máy không?". Có thể mời hội đồng đặt một câu khác.
- **Lời nói:** "1.363 người khen, 423 người chê, và đây là nguyên văn lời họ viết."

### Bước 6 — Chứng minh phần xử lý phía sau (~1 phút)
- **Thao tác:** Chạy `./demo_truc_tiep.sh insights` để thấy kết quả Spark đã tính, rồi `./demo_truc_tiep.sh verify` để tìm "pin" và truy vết về đúng tệp gốc trên MinIO kèm mã SHA-256.
- **Lời nói:** "Phần tính nặng do Spark làm sẵn, và số liệu trong kho truy ngược được về tệp dữ liệu gốc."

### Nếu còn thời gian hoặc được hỏi về dữ liệu tức thời
- Chạy `./demo_truc_tiep.sh stream`: gửi 3 đánh giá và 1 mức giá giảm sâu vào Kafka, chờ khoảng nửa phút để thấy Spark Streaming và webhook cập nhật. Lệnh này thêm dữ liệu mô phỏng thật sự vào hệ thống, nên chỉ chạy khi cần.
- Muốn mở đúng số liệu trên slide 10 đến 13: vào mục Nguồn dữ liệu ở cuối thanh bên trái, chọn "Mô phỏng Tiki, Shopee, Lazada". Trang Xử lý trực tuyến cần nguồn "Mô phỏng cơ bản".

---

## TRA NHANH: VÌ SAO CHỌN KỸ THUẬT NÀY?

> Mỗi mục có hai ý để trả lời trong khoảng 15 giây: **vì sao chọn** và **đánh đổi**. Nêu luôn cái giá phải trả thì câu trả lời đáng tin hơn. Cần nói sâu hơn thì xem câu ghi trong ngoặc.

### Nền tảng

- **Kafka, thay vì ghi thẳng vào cơ sở dữ liệu hoặc dùng RabbitMQ (Câu 1, 24)**
  - Vì sao chọn: nhận dữ liệu dồn dập mà không làm nghẽn kho; phần ghi Bronze và phần xử lý tức thời cùng đọc một luồng mà không giành tin của nhau; giữ tin lại nên đọc lại được khi lỗi.
  - Đánh đổi: thêm một dịch vụ phải vận hành. Hiện chỉ có một broker nên chưa chịu được hỏng máy.
- **Kafka chế độ KRaft**
  - Vì sao chọn: bỏ được ZooKeeper, bớt một dịch vụ và bớt RAM.
  - Đánh đổi: trên một máy, broker kiêm luôn vai trò điều khiển; cụm lớn nên tách riêng.
- **MinIO, thay vì HDFS (Câu 2)**
  - Vì sao chọn: dùng chuẩn S3, tách nơi lưu khỏi nơi tính, không cần dựng NameNode và DataNode.
  - Đánh đổi: đổi tên thư mục không tức thời như ổ đĩa thường, nên nhóm phải ghi qua thư mục nháp rồi mới đưa ra dùng (Câu 28).
- **Ba tầng Bronze, Silver, Gold (Câu 2, 21)**
  - Vì sao chọn: giữ bản gốc để chạy lại; bản sạch và bản tổng hợp tách riêng nên dễ tìm chỗ sai.
  - Đánh đổi: cùng một dữ liệu được lưu nhiều lần, tốn thêm ổ đĩa.
- **Parquet nén Snappy, thay vì CSV hoặc JSON (Câu 23)**
  - Vì sao chọn: chỉ đọc cột cần dùng, có kiểu dữ liệu rõ ràng, nén và giải nén nhanh.
  - Đánh đổi: không mở xem trực tiếp bằng trình soạn thảo. Snappy nén ít hơn gzip nhưng đọc nhanh hơn.
- **Spark, thay vì chỉ dùng Pandas (Câu 37, 40)**
  - Vì sao chọn: chia việc cho nhiều máy và dùng chung cho cả lô lẫn luồng. Nhóm đã chạy thử đến 1 triệu đánh giá.
  - Đánh đổi: với 324 sản phẩm thì Pandas cũng đủ và khởi động nhanh hơn. Nhóm chọn Spark cho lúc dữ liệu lớn lên.
- **Spark Structured Streaming, thay vì Flink (Câu 3)**
  - Vì sao chọn: dùng lại kiến thức và cụm Spark đang có; độ trễ vài giây là đủ cho bài toán này.
  - Đánh đổi: Flink có thể phản ứng nhanh hơn, nhưng phải nuôi thêm một cụm riêng.
- **PostgreSQL, thay vì MongoDB hoặc Cassandra (Câu 1, 8)**
  - Vì sao chọn: bảng Gold đã gọn, có quan hệ rõ, và cần cập nhật nhiều bảng trong một giao dịch.
  - Đánh đổi: không hợp để chứa hàng triệu bản ghi thô; phần đó để MinIO giữ.
- **Elasticsearch, thay vì LIKE trong SQL (Câu 22)**
  - Vì sao chọn: tra ngược từ chữ ra đánh giá nên không phải quét cả bảng; bỏ dấu tiếng Việt nên gõ không dấu vẫn tìm được.
  - Đánh đổi: tốn RAM và phải đồng bộ từ PostgreSQL. Chưa tách từ ghép tiếng Việt.
- **Airflow, thay vì cron (Câu 16)**
  - Vì sao chọn: biết bước nào xong, bước nào lỗi, và chạy tiếp từ bước lỗi. Dùng LocalExecutor vì chỉ có một máy.
  - Đánh đổi: nặng hơn cron. Muốn chia việc ra nhiều máy thì phải đổi sang CeleryExecutor hoặc KubernetesExecutor.
- **Docker Compose, thay vì Kubernetes (Câu 18)**
  - Vì sao chọn: một tệp cấu hình dựng được cả cụm trên một máy, đúng quy mô đồ án.
  - Đánh đổi: không tự chuyển dịch vụ sang máy khác khi hỏng.
- **Streamlit, thay vì React**
  - Vì sao chọn: viết hoàn toàn bằng Python, nhóm tập trung được vào phần dữ liệu.
  - Đánh đổi: khó tùy biến giao diện sâu và không hợp khi có rất nhiều người dùng cùng lúc.

### Bảo vệ dữ liệu

- **Mã SHA-256 cho mỗi bản tin, thay vì mã ngẫu nhiên (Câu 6)**
  - Vì sao chọn: cùng nội dung luôn ra cùng mã, nên gửi lại bao nhiêu lần cũng nhận ra bản trùng.
  - Đánh đổi: nội dung đổi một ký tự là ra mã khác, nên vẫn phải khử trùng thêm theo khóa chính.
- **Nhận ít nhất một lần, kèm ghi chống trùng (Câu 6)**
  - Vì sao chọn: ghi xong mới báo đã đọc thì không mất tin; ghi trùng thì được lọc bỏ. Giao dịch của Kafka không bao được cả MinIO và PostgreSQL.
  - Đánh đổi: phải tự viết phần chống trùng ở nơi ghi.
- **Watermark 10 phút (Câu 7)**
  - Vì sao chọn: cho tin đến trễ được tính vào, mà vẫn xóa được dữ liệu cũ khỏi bộ nhớ.
  - Đánh đổi: tin trễ hơn 10 phút có thể không vào kết quả tức thời; nhánh xử lý theo lô sẽ tính lại đủ.
- **Chốt chất lượng 90% hợp lệ và 5% trùng (Câu 25)**
  - Vì sao chọn: thà hiện dữ liệu cũ mà đúng còn hơn dữ liệu mới mà sai.
  - Đánh đổi: hai ngưỡng do nhóm đặt và chỉnh được trong cấu hình; đặt quá chặt thì hay phải dừng.
- **Khóa Advisory Lock và mức đọc REPEATABLE READ (Câu 8, 38)**
  - Vì sao chọn: khóa để hai chương trình không ghi đè nhau; mức đọc này để mọi số trên một trang thuộc cùng một phiên bản.
  - Đánh đổi: lượt ghi sau phải chờ hoặc dừng, và người xem thấy số mới sau khi tải lại trang.
- **Hàng đợi search_jobs và đổi alias (Câu 14)**
  - Vì sao chọn: dựng xong chỉ mục mới, kiểm tra khớp rồi mới chuyển sang, nên tìm kiếm không bị gián đoạn.
  - Đánh đổi: có lúc phải chứa cả chỉ mục cũ lẫn mới, và kết quả tìm kiếm cập nhật chậm hơn kho một chút.

### Phát hiện bất thường và hỗ trợ người mua

- **Z-score loại trừ điểm đang xét (Câu 13)**
  - Vì sao chọn: nếu tính cả giá đột biến vào trung bình thì chính nó làm mờ cảnh báo.
  - Đánh đổi: cần đủ số ngày giá trước đó; sản phẩm mới thì chưa kết luận được.
- **IQR đi kèm Z-score (Câu 13)**
  - Vì sao chọn: tứ phân vị ít bị vài đợt khuyến mãi cũ kéo lệch, nên bù cho chỗ yếu của Z-score.
  - Đánh đổi: nhạy hơn nên có thể báo nhiều hơn.
- **Isolation Forest, thay vì Random Forest hoặc mạng nơ-ron (Câu 11, 12)**
  - Vì sao chọn: không cần nhãn, tính nhẹ, và nhìn được 5 dấu hiệu cùng lúc.
  - Đánh đổi: không có nhãn nên chưa đo được độ chính xác ngoài thực tế; ngưỡng 0,72 do nhóm chọn.
- **Tự viết Isolation Forest bằng NumPy (Câu 35)**
  - Vì sao chọn: bảng tổng hợp ngày chỉ có 7.557 dòng, một tiến trình là đủ, và nhóm giải thích được từng bước.
  - Đánh đổi: phần này không chạy phân tán. Dữ liệu lớn hơn nhiều thì cần chuyển sang bản chạy trên Spark.
- **MinHash LSH, thay vì so từng cặp (Câu 44)**
  - Vì sao chọn: tránh khoảng 130 triệu phép so, và Spark có sẵn.
  - Đánh đổi: là phép tính gần đúng; kẻ gian viết mỗi câu một kiểu thì có thể bỏ sót.
- **Quy tắc so với trung vị 30 ngày để tư vấn (Câu 41)**
  - Vì sao chọn: trung vị không bị vài ngày giá lạ kéo lệch, và luôn nêu được lý do cho người mua.
  - Đánh đổi: không dự báo được giá tương lai, nên nhóm làm Cỗ máy thời gian để kiểm tra lại lời khuyên.
- **Đếm và trích nguyên văn, thay vì dùng mô hình ngôn ngữ (Câu 45)**
  - Vì sao chọn: không bịa câu trả lời, và người xem kiểm tra được từng câu trích.
  - Đánh đổi: chỉ hiểu những chủ đề và từ khóa đã khai báo.

---

## PHẦN II. BỘ 46 CÂU HỎI & TRẢ LỜI PHẢN BIỆN CHUYÊN SÂU (TỪ CƠ BẢN ĐẾN NÂNG CAO VỀ XỬ LÝ HỆ THỐNG)

### Nhóm A — Kiến trúc Big Data, 3V & Lý do lựa chọn công nghệ

#### Câu 1: Tại sao nhóm phải dựng cả Kafka + MinIO + Spark + PostgreSQL + Elasticsearch (20 container) mà không cho Crawler ghi thẳng vào PostgreSQL rồi truy vấn luôn?
- **Trả lời cốt lõi (ngắn gọn, đúng bản chất Big Data):**
  1. **Chống nghẽn cổ chai & tách rời tốc độ (Decoupling Velocity):** Khi thu thập đồng thời nhiều sàn hoặc khi có đợt bùng phát hàng trăm sự kiện/giây, nếu ghi thẳng vào PostgreSQL sẽ gây khóa bảng (lock contention) và nếu DB bảo trì thì dữ liệu thu được sẽ bị mất. **Kafka** đóng vai trò bộ đệm phân tán chịu tải 479–500 bản/giây và cho phép đọc lại (replay) bất cứ lúc nào.
  2. **Lưu trữ nguyên bản giá rẻ & xử lý hàng triệu dòng (Volume & Reproducibility):** PostgreSQL không phù hợp để lưu hàng triệu JSON/HTML thô và chạy quét toàn bảng tính toán lại lịch sử nhiều lần. **MinIO (Data Lake)** lưu dữ liệu phân tầng **Bronze (JSON gốc bất biến) – Silver/Gold (Parquet nén cột Snappy)**, còn **Apache Spark** đọc song song theo cột và tính toán phân tán không làm ảnh hưởng tới người dùng đang xem Dashboard.
  3. **Chuyên biệt hóa tầng phục vụ (Polyglot Persistence):** **PostgreSQL 16** mạnh về giao dịch ACID trên các bảng chỉ số tổng hợp ngày (độ trễ đọc p95 = 13,8 ms), trong khi **Elasticsearch 8.13** dùng chỉ mục đảo (Inverted Index) giúp tìm kiếm từ khóa tiếng Việt như `"pin"` trên 14.520 đánh giá trong vài đến vài chục mili-giây mà không cần `LIKE '%pin%'` quét toàn bảng SQL.

#### Câu 2: Kiến trúc Medallion (Bronze – Silver – Gold) trong hệ thống khác nhau cụ thể ở điểm nào? Tại sao Bronze lưu JSON còn Silver và Gold lại lưu Parquet?
- **Trả lời cốt lõi:**
  - **Tầng Bronze (Dữ liệu thô bất biến — JSON phân vùng theo `year/month/day/hour`):** Lưu nguyên vẹn bản tin sự kiện từ Kafka (`event_id` SHA-256, `ingested_at`, `payload` gốc). Dùng JSON vì dữ liệu đầu vào bán cấu trúc, có thể thay đổi trường theo sàn; nếu sau này sửa logic làm sạch, ta luôn có thể chạy lại từ Bronze mà không mất thông tin gốc.
  - **Tầng Silver (Dữ liệu sạch chuẩn hóa — Parquet nén Snappy):** Đã trích xuất `payload`, ép kiểu chuẩn (số thực, giờ UTC, chuẩn hóa `NaN` về `null`), tách bản sai miền sang vùng `quarantine` và khử trùng theo khóa chính, nhưng vẫn giữ các cột `price_raw`, `rating_raw` để kiểm toán. Dùng **Parquet** vì đây là định dạng lưu trữ hướng cột (columnar), có schema chặt chẽ, nén tốt (tốc độ quét cột trên Spark nhanh gấp nhiều lần JSON nhờ predicate pushdown & column pruning).
  - **Tầng Gold (Dữ liệu nghiệp vụ & Học máy — Parquet + xuất bản PostgreSQL):** Tổng hợp sẵn theo mức ngày (`product_daily_stats`, `brand_daily_stats`, `category_daily_stats`, `price_daily_stats` — tổng 17.907 dòng trên tập 324 SP) và bảng `anomaly_events` (639 sự kiện) để Dashboard đọc tức thời không phải tính `GROUP BY` lại trên hàng vạn dòng đánh giá mỗi lần mở trang.

#### Câu 3: Hệ thống chạy cả Spark Batch và Spark Structured Streaming thì hai luồng này phân công nhiệm vụ thế nào, có ghi đè lên nhau không?
- **Trả lời cốt lõi:**
  - Hai luồng **ghi vào các bảng phục vụ tách biệt hoàn toàn** và bổ trợ cho nhau:
    - **Luồng Streaming (`SparkStreamingJob` + `alert-worker`):** Phục vụ nhu cầu **phản ứng tức thời (độ trễ ~4 giây)** — ghi mật độ đánh giá theo cửa sổ thời gian vào bảng `stream_windows`, `stream_batches` và ghi cảnh báo sụt giá Kafka tức thời vào `price_stream_observations`, `serving_alerts` kèm bắn webhook ngay lập tức.
    - **Luồng Batch (`SparkBatchETLJob` + `SparkGoldBuilder`):** Phục vụ nhu cầu **độ chính xác toàn cục & chiều sâu lịch sử** — khử trùng xuyên toàn bộ lịch sử Silver, kiểm tra chất lượng dữ liệu (DQ ≥ 90%), tổng hợp 4 bảng mart ngày, chạy mô hình Học máy đa chiều `Isolation Forest` và lưu metadata truy vết Data Lineage hai chiều.

#### Câu 4: Nhóm đã kiểm chứng khả năng chịu tải Big Data thực tế đến quy mô nào? Tài nguyên RAM tiêu thụ bao nhiêu, có bị tràn bộ nhớ (OOM) không?
- **Trả lời cốt lõi:**
  - Hệ thống đã đo kiểm thực tế trên cụm Docker đầy đủ với 3 bằng chứng định lượng:
    1. **Dữ liệu thật >1 triệu dòng:** Nạp toàn bộ **1.067.371 dòng** giao dịch Online Retail II (UCI), khử trùng chính xác 34.335 dòng trùng và đối soát **1.033.036 giao dịch hợp lệ** khớp 100% số dòng và tổng tiền xuyên suốt Kafka → Bronze → Spark → PostgreSQL; truy vấn tổng hợp 604 ngày đạt p50 = **10,4 ms**, p95 = **13,8 ms**.
    2. **Benchmark tải Batch 1 triệu đánh giá:** Hoàn thành trọn vẹn các mức 10.000, 100.000 và **1.000.000 bản ghi đánh giá** trên cụm container giới hạn tài nguyên với đỉnh RAM toàn cụm **10,76 GiB** và **0 lần bị OOM**.
    3. **Benchmark tải Streaming 500 bản ghi/giây:** Chạy ổn định ở các mức 50, 200 và **500 sự kiện/giây** qua Kafka & Spark Structured Streaming (337.289 bản ghi ACK khớp 100% với PostgreSQL ở đỉnh RAM 7,76 GiB).

---

### Nhóm B — Kafka, Spark Structured Streaming & Đảm bảo độ tin cậy dữ liệu

#### Câu 5: Nếu trên Kafka xuất hiện một bản tin bị hỏng byte (không phải UTF-8/JSON hợp lệ — "poison pill") hoặc điểm đánh giá = 9.5 sao thì hệ thống xử lý thế nào?
- **Trả lời cốt lõi:**
  - Hệ thống phòng thủ ở **2 tầng**:
    1. **Tại Kafka `RawConsumer`:** Nhóm tắt giải mã tự động trong vòng `poll()` của thư viện Kafka và tự giải mã từng bản ghi độc lập trong hàm `_decode_wire_record()`. Nhờ vậy, một bản tin hỏng byte hoặc sai quy tắc JSON Schema (ví dụ 120 bản ghi có `rating = -1` hoặc `9.5` trong thực nghiệm 324 sản phẩm) **không làm văng ngoại lệ sập cả lô `poll()`**, mà được gói nguyên trạng kèm topic, partition, offset và mã lỗi đẩy sang **Dead-Letter Queue (DLQ)**. Bản ghi DLQ được lưu đồng thời trên cả topic Kafka `dead-letter` lẫn thư mục `bronze/dead-letter` trên MinIO Data Lake để có thể sửa và phát lại bằng `replay_dlq.py`.
    2. **Tại `SparkStreamingJob`:** Cấu trúc schema đọc JSON từ Kafka giữ toàn bộ trường payload ở dạng `StringType` trước, thực hiện ép kiểu (`parse & cast`) rồi mới kiểm định (`validate_review_stream`) để tách dòng lỗi sang luồng `quarantine_path` riêng mà không làm gãy truy vấn streaming đang chạy 24/7.

#### Câu 6: Làm sao hệ thống đảm bảo không mất dữ liệu (At-least-once) và không tính trùng dữ liệu (Idempotency / Exactly-once về mặt kết quả)?
- **Trả lời cốt lõi:**
  - **Không mất dữ liệu:** Producer gửi Kafka với `acks=all` (broker ghi bền vững mới xác nhận). Consumer tắt `enable_auto_commit=False` và **chỉ `commit()` offset sau khi đã ghi thành công cả tệp Bronze lẫn DLQ xuống MinIO**; nếu ghi MinIO lỗi, consumer tự động `seek()` lùi về đúng offset đầu lô để đọc lại.
  - **Không tính trùng dữ liệu khi đọc lại:**
    - Mỗi sự kiện có `event_id` tạo cố định theo nội dung bằng **SHA-256 trên `(nguồn, loại sự kiện, nội dung)`**.
    - Ở luồng Batch Silver: Spark khử trùng theo khóa thực thể bằng hàm cửa sổ `row_number() OVER (PARTITION BY source_group, primary_key ORDER BY ingested_at DESC)`.
    - Ở luồng Streaming: Spark dùng `dropDuplicatesWithinWatermark(["source_group", "review_id"])` và hàm `foreachBatch` thực hiện **ghi chống trùng lặp (idempotent upsert)** theo `(window_start, window_end, product_id)` kèm lưu checkpoint trên MinIO S3.

#### Câu 7: Cơ chế Watermark 10 phút trong Spark Structured Streaming có tác dụng gì? Tại sao không khử trùng toàn cục vô hạn trên luồng Streaming?
- **Trả lời cốt lõi:**
  - Nếu giữ toàn bộ khóa `review_id` và trạng thái các cửa sổ cũ trong RAM vô hạn để chờ dữ liệu trễ, bộ nhớ trạng thái (state store) của Spark Streaming sẽ phình to liên tục và chắc chắn gây tràn RAM (OOM) sau vài ngày chạy.
  - Khi khai báo `withWatermark("event_time", "10 minutes")`, Spark theo dõi mốc thời gian sự kiện lớn nhất đã thấy $T_{\max}$ và đặt ngưỡng watermark là $T_{\max} - 10\text{ phút}$:
    - Bản ghi đến trễ $\le 10$ phút vẫn được gộp đúng vào cửa sổ giờ sự kiện của nó và khử trùng bình thường.
    - Các cửa sổ đã cũ hơn ngưỡng watermark được Spark **chốt kết quả và giải phóng khỏi bộ nhớ trạng thái**, giúp RAM của container `streaming` luôn phẳng và giới hạn dưới 2 GiB dù chạy liên tục hàng trăm giờ.

#### Câu 8: Khi Spark đang ghi lại bảng Silver/Gold hoặc đang đồng bộ sang PostgreSQL mà người dùng mở Dashboard đúng giây đó thì có bị đọc phải dữ liệu rỗng hoặc dữ liệu dở dang không?
- **Trả lời cốt lõi:**
  - **Tuyệt đối không**, nhờ 3 cơ chế cập nhật đồng bộ không gây gián đoạn:
    1. **Trên MinIO (`SafeParquetIO.publish_parquet_atomic`):** Spark ghi toàn bộ dữ liệu mới vào thư mục nháp `__staging_<uid>`, đếm kiểm tra khớp đúng số dòng kỳ vọng rồi mới hoán đổi sang thư mục đích dưới khóa đường dẫn.
    2. **Khi xuất bản sang PostgreSQL (`export_gold.py`):** Việc cập nhật cả 4 bảng mart ngày, danh mục sản phẩm/đánh giá, bảng bất thường và mã phiên `serving_generation` diễn ra **trọn gói trong duy nhất 1 giao dịch ACID (`with wh.transaction():`)** kết hợp khóa phân tán PostgreSQL Advisory Lock 64-bit (`pg_advisory_xact_lock`). Nếu bất kỳ bảng nào lỗi, toàn bộ giao dịch tự `ROLLBACK`, phiên sạch trước đó giữ nguyên 100%.
    3. **Khi Dashboard đọc dữ liệu:** Mọi trang Streamlit đều mở kết nối chỉ đọc ở mức cô lập **`REPEATABLE READ`**, đảm bảo mọi truy vấn trên cùng một trang luôn nhìn thấy cùng một ảnh chụp dữ liệu nhất quán.

---

### Nhóm C — Chất lượng dữ liệu, Quản lý thời gian sự kiện & Data Lineage

#### Câu 9: Việc tách biệt `event_time` với `ingested_at` và nguyên tắc xử lý giá trị khuyết (`NULL` thay vì `0`) trong báo cáo giải quyết lỗi gì?
- **Trả lời cốt lõi:**
  - **Tách biệt thời gian sự kiện và thời gian thu nhận:** Hệ thống phân biệt rõ 2 mốc thời gian: (1) **Thời gian sự kiện thực tế trên sàn** (`review_date` / `timestamp` — lúc khách viết đánh giá hoặc lúc sàn niêm yết giá) và (2) **Thời gian hệ thống thu nhận** (`ingested_at`). Nếu bản ghi bị hỏng hoặc thiếu giờ sự kiện thực tế, hệ thống giữ trường giờ sự kiện là `NULL` (`time_available = false`) chứ **tuyệt đối không lấy giờ máy chủ hiện tại gán bừa vào**, vì làm thế sẽ tạo ra một "đợt bùng phát đánh giá giả" vào đúng ngày chạy crawler!
  - **Xử lý chuẩn giá trị khuyết:** Sản phẩm mới trên sàn chưa có lượt đánh giá nào thì `rating = NULL` chứ không gán bằng `0` (vì gán bằng `0` sẽ kéo tụt trung bình thương hiệu và kích hoạt nhầm cảnh báo tụt điểm sao!). Tương tự, mọi giá trị `NaN`/`pd.NA`/`NaT` đều được chuẩn hóa đồng nhất về `null`.

#### Câu 10: Truy vết nguồn gốc dữ liệu hai chiều (Bidirectional Data Lineage) bằng SHA-256 được cài đặt như thế nào?
- **Trả lời cốt lõi:**
  - Mỗi lần xuất bản một phiên dữ liệu (`generation`, ví dụ `sim-mkt-324-20261229`), mô-đun `serving/lineage.py` ghi metadata đối soát vào bảng `publication_lineage`, lưu danh sách các tệp Parquet Silver/Gold và các lô JSON Bronze kèm kích thước byte và **mã băm SHA-256 của từng tệp**.
  - **Chiều truy vết bản ghi (`trace_record`):** Từ 1 dòng sản phẩm/đánh giá trên PostgreSQL (ví dụ `tiki_p001`), hệ thống kiểm tra checksum tệp Parquet Silver của phiên đó, tìm đúng bản ghi hợp lệ sau khử trùng (`verified_winner`) và lần ngược theo `event_id` về đúng tệp JSON ở tầng Bronze trên MinIO Data Lake.
  - **Chiều truy vết số liệu tổng hợp (`trace_aggregate`):** Từ 1 con số thống kê ngày ở tầng Gold (ví dụ điểm trung bình của 1 sản phẩm trong ngày 28/12 trên `product_daily_stats`), hệ thống đối chiếu lại toàn bộ các bản ghi Silver chi tiết có cùng `(product_id, date)` và tính kiểm chứng lại xem số lượng và giá trị có khớp tuyệt đối không (`verified_aggregate`).

---

### Nhóm D — Học máy `Isolation Forest`, Thống kê bất thường & Tìm kiếm Elasticsearch

#### Câu 11: Tại sao nhóm đã có 3 bộ phát hiện thống kê (Z-score, IQR, cửa sổ trượt) rồi lại tích hợp thêm Học máy `Isolation Forest`? Tại sao chọn `Isolation Forest` mà không chọn mô hình học có giám sát (như Random Forest / XGBoost)?
- **Trả lời cốt lõi:**
  1. **Tại sao chọn học không giám sát (`Isolation Forest`):** Trong bài toán giám sát sàn thương mại điện tử thực tế, dữ liệu thu về hàng ngày **không có nhãn sẵn** đâu là bất thường thật, và các kiểu bất thường mới xuất hiện rất hiếm, đa dạng. `Isolation Forest` là thuật toán học máy **không giám sát (unsupervised)** chuyên biệt cho phát hiện ngoại lai, không cần tập nhãn huấn luyện trước và có độ phức tạp tuyến tính rất nhẹ $O(T \cdot \psi \log \psi)$.
  2. **Giá trị bổ sung vượt trội so với quy tắc thống kê đơn biến:** Z-score giá hay ngưỡng tụt 0,5 sao chỉ kiểm tra **từng chiều độc lập**. Có những trường hợp mỗi chiều biến động ở mức cận ngưỡng (giá lệch vừa phải, lượng đánh giá tăng vừa phải, tỷ lệ chê tăng đồng thời), quy tắc đơn biến riêng lẻ có thể bỏ lọt hoặc không đánh giá được mức độ nghiêm trọng tổng hợp. `Isolation Forest` xét **tổ hợp đa chiều 5 đặc trưng cùng lúc**, bắt chính xác **41 sự kiện bất thường đa chiều** trên tập 324 sản phẩm, trong khi các quy tắc thống kê giữ vai trò giải thích rạch ròi từng ngưỡng nghiệp vụ cụ thể.

#### Câu 12: Hãy giải thích rõ 5 đặc trưng đầu vào và ý nghĩa công thức toán học $s(x, \psi) = 2^{-E[h(x)] / c(\psi)}$ của `Isolation Forest` trong mã nguồn của nhóm?
- **Trả lời cốt lõi:**
  - **Véctơ 5 đặc trưng ngày cho mỗi cặp `(sản phẩm, ngày)`:**
    1. $\ln(1+n_t)$: Logarit của số lượng đánh giá trong ngày;
    2. $R_t$: Điểm sao trung bình trong ngày;
    3. $\text{neg\_ratio}_t$: Tỷ lệ đánh giá tiêu cực trong ngày;
    4. Mức tụt sao: Điểm ngày thấp hơn trung vị của chính sản phẩm đó bao nhiêu (cao hơn thì tính là 0);
    5. $\text{price\_dev}_t$: Độ lệch tương đối của giá bán trong ngày so với mức giá nền của sản phẩm.
    *(Năm đặc trưng được chuẩn hóa bằng cách trừ trung vị rồi chia cho khoảng tứ phân vị IQR trước khi đưa vào 100 cây phân tách Isolation Trees).*
  - **Nguyên lý & công thức (theo bài báo gốc Liu, Ting & Zhou — ICDM 2008):**
    - Mỗi cây phân tách (*Isolation Tree*) lấy mẫu ngẫu nhiên $\psi = \min(256, N)$ điểm, ở mỗi nút chọn ngẫu nhiên 1 trong 5 đặc trưng và 1 ngưỡng chia ngẫu nhiên giữa `[min, max]` của đặc trưng đó cho tới khi điểm $x$ nằm riêng một nút lá (hoặc chạm chiều cao tối đa $\lceil \log_2 \psi \rceil$).
    - Điểm bất thường nằm tách biệt ở rìa không gian 5 chiều nên chỉ cần **rất ít phép chia đã bị tách riêng** $\Rightarrow$ độ sâu đường đi trung bình qua 100 cây $E[h(x)]$ **rất nhỏ**.
    - $c(\psi) = 2 H(\psi - 1) - \frac{2(\psi - 1)}{\psi}$ (với $H(k) \approx \ln k + 0,5772$) là độ dài đường đi trung bình kỳ vọng của một cây tìm kiếm nhị phân cỡ $\psi$, dùng để chuẩn hóa điểm số về miền $(0, 1]$:
      - Khi $E[h(x)] \to 0$ (tách riêng ngay sát gốc): $s(x, \psi) \to 2^0 = \mathbf{1,0}$ (chắc chắn bất thường — nhóm đặt ngưỡng cảnh báo $s \ge 0,72$, thực tế `shopee_p003` đạt $s = 0,793$ với $E[h] = 3,43$).
      - Khi $E[h(x)] \approx c(\psi)$ (điểm bình thường nằm lẫn trong đám đông): $s(x, \psi) \approx 2^{-1} = \mathbf{0,5}$.

#### Câu 13: Tại sao khi tính Z-score giá bán, nhóm phải tính "loại trừ điểm đang xét" (leave-one-out) và ở luồng cảnh báo giá Kafka lại kết hợp cả Z-score lẫn IQR trên cửa sổ trượt quá khứ?
- **Trả lời cốt lõi:**
  - **Tại sao dùng Leave-one-out ($\mu_{(-t)}, \sigma_{(-t)}$):** Nếu một sản phẩm có 15 ngày giá 30 triệu và 1 ngày tăng vọt lên 72 triệu (hoặc rớt xuống 5 triệu), nếu gộp cả điểm cực đoan đó vào tính $\sigma$ thì độ lệch chuẩn $\sigma$ sẽ bị kéo lên rất lớn, làm $|Z|$ bị thu nhỏ lại dưới 3,0! Loại điểm $P_t$ ra khỏi mẫu nền giúp $\mu_{(-t)}$ và $\sigma_{(-t)}$ phản ánh đúng mức giá bình thường ($Z = +78,25$ hoặc $-17,46$).
  - **Tại sao kết hợp IQR & chỉ dùng cửa sổ quá khứ:** Trên luồng thời gian thực `price_stream`, hệ thống **chỉ dùng các ngày quan sát đã khép kín trong quá khứ** (tuyệt đối không dùng dữ liệu tương lai — chống *lookahead bias*). Khi lịch sử giá có vài đợt khuyến mãi trước đó làm $\sigma$ lớn, tứ phân vị $\text{IQR} = Q_3 - Q_1$ ít bị ảnh hưởng bởi nhiễu hơn trung bình cộng nên bắt bổ sung rất tốt các cú sụt giá tức thời.

#### Câu 14: Hệ thống đồng bộ dữ liệu sang Elasticsearch như thế nào để khi cập nhật phiên mới người dùng đang tìm kiếm không bị lỗi và không bị rác index cũ?
- **Trả lời cốt lõi:**
  - Nhóm sử dụng mẫu **Transactional Outbox + Chuyển đổi Index Alias**:
    1. Trong cùng giao dịch SQL xuất bản tầng Gold, PostgreSQL ghi thêm nhiệm vụ vào bảng `search_jobs`.
    2. Tiến trình `search-worker` đọc `search_jobs`, đọc snapshot SQL `REPEATABLE READ`, tạo một **index mới** gắn mã UUID riêng (ví dụ `sentinel-sim-marketplace-reviews-dff2165...`), nạp toàn bộ 14.520 tài liệu vào và **đối soát khớp cả tổng số lượng lẫn mã băm SHA-256 nội dung qua `_mget`**.
    3. Khi khớp 100%, worker gọi API `_aliases` của Elasticsearch để **chuyển Index Alias đọc** `sentinel-sim-marketplace-reviews-read` từ index cũ sang index mới trong 1 bước duy nhất (zero-downtime).
    4. Ngay sau đó, hàm `_prune_retired_indices()` tự động quét và xóa toàn bộ các index cũ không còn gắn alias đọc, giữ cụm Elasticsearch luôn gọn nhẹ ở đúng **13 index đang hoạt động**.

---

### Nhóm E — Bảo mật PII, Điều phối khôi phục & Vận hành thực tế

#### Câu 15: Dữ liệu đánh giá khách hàng từ sàn TMĐT có tên và mã người dùng (PII), nhóm xử lý bảo mật ra sao?
- **Trả lời cốt lõi:**
  - Áp dụng **4 lớp bảo vệ PII liên hoàn**:
    1. Trình thu thập hằng ngày xóa trực tiếp mã người đánh giá thành `anon_redacted` ngay lúc thu (`remove_user_id=True`).
    2. Với các luồng cần thống kê theo định danh ẩn danh, mã người dùng được băm một chiều bằng **`HMAC-SHA256`** với khóa bí mật `PII_HASH_KEY` dài tối thiểu 32 ký tự lưu ở thư mục riêng `/private` quyền `0600` (thiếu khóa thì dừng an toàn chứ không bao giờ dùng khóa mặc định).
    3. Trước khi lưu tệp bằng chứng HTTP gốc xuống đĩa, bộ lọc `redact_evidence` tự động che tên, mã và ảnh đại diện người dùng thành `[redacted]`.
    4. Tầng Spark xóa trắng mọi định danh thô nếu lọt xuống để khóa bí mật không bao giờ phải truyền sang các Spark worker phân tán.

#### Câu 16: Nếu đang chạy pipeline giữa chừng (ví dụ xong Silver nhưng lỗi khi đang ghi Gold) thì Airflow và hệ thống khôi phục xử lý thế nào?
- **Trả lời cốt lõi:**
  - Mỗi lượt chạy đăng ký một khóa độc quyền trong bảng `pipeline_run_lease` và ghi dấu vết từng bước đã hoàn thành có xác minh vào `manifest.json`.
  - Nếu gãy ở bước Gold, khóa `pipeline_run_lease` **được giữ lại có chủ đích (fail-closed)** để ngăn lượt chạy ngày hôm sau đè lên trạng thái dở dang, trong khi Dashboard vẫn tiếp tục phục vụ phiên sạch trước đó bình thường.
  - Người vận hành dùng công cụ hai bước `recover_pipeline.py plan-recovery` (sinh kế hoạch kèm mã băm SHA-256) và `recover_pipeline.py resume` (hoặc `abort`, hỗ trợ cả `--retired-host` khi nâng cấp container Airflow) để chạy tiếp từ đúng chặng bị gãy mà không phải thu thập hay chạy lại Silver từ đầu.

#### Câu 17: Tại sao hệ thống giám sát Prometheus cần tách riêng nguồn chạy theo lịch (scheduled) và nguồn dữ liệu tĩnh (static dataset)?
- **Trả lời cốt lõi:**
  - Trong hệ thống có hai loại dataset: các nguồn chạy lịch tự động hằng ngày qua Airflow (cần cảnh báo ngay nếu quá hạn 36 giờ không có dữ liệu mới) và các dataset tĩnh dùng để phân tích sâu hoặc đối chiếu mốc (như `Online Retail II`, `sim-marketplace`). Exporter `serving_exporter.py` xuất chỉ số `sentinel_dataset_scheduled` (`1` hoặc `0`) để 27 luật cảnh báo Prometheus giám sát chặt SLA của nguồn hằng ngày mà không phát sinh cảnh báo giả (*alert fatigue*) trên các tập dữ liệu tĩnh.
  - **Nếu hội đồng hỏi vì sao Airflow đang dừng và có cảnh báo đang bật:** Đợt thu thập theo lịch diễn ra từ 20/11 đến 16/12/2026, đủ dữ liệu thì nhóm dừng Airflow; 19 dịch vụ còn lại vẫn chạy. Các cảnh báo nguồn quá hạn đang bật là đúng thiết kế, vì nguồn đã ngừng cập nhật thật.

#### Câu 18: Nếu mở rộng hệ thống này lên môi trường doanh nghiệp giám sát 100.000 sản phẩm 24/7 trên nhiều sàn thì kiến trúc hiện tại có đáp ứng được không, cần nâng cấp những gì?
- **Trả lời cốt lõi:**
  - **Kiến trúc cốt lõi giữ nguyên 100%** vì ngay từ đầu nhóm đã thiết kế chuẩn phân tán: Kafka đã chia phân vùng theo `product_id`, Spark tính toán không trạng thái (stateless) tách rời khỏi Object Storage chuẩn S3 (MinIO Data Lake), và cấu hình dataset quản lý tập trung qua `DatasetRegistry`.
  - **Khi lên 100.000 sản phẩm chỉ cần mở rộng cấu hình triển khai:**
    1. Chuyển từ Docker Compose 1 máy lên cụm nhiều máy chủ (Kubernetes / cụm máy chủ hoạt động 24/7): tăng số Kafka broker lên 3 node (nhân bản `RF=3`), tăng số `spark-worker` ngang theo tải và dùng MinIO phân tán nhiều ổ đĩa hoặc AWS S3.
    2. Bổ sung tầng liên kết mã sản phẩm giữa các sàn (*Cross-Platform Entity Resolution*) để tự động nhóm cùng một mẫu điện thoại đang bán trên cả Tiki, Shopee, Lazada vào chung một định danh chuẩn khi so sánh chênh lệch giá.

---

### Nhóm F — Giải thích trực diện bản chất dữ liệu, luồng xử lý và giám sát hệ thống (9 câu hỏi trọng tâm khi bảo vệ)

#### Câu 19: Dữ liệu của nhóm đa dạng như thế nào mà khẳng định hệ thống giải quyết bài toán Variety?
- **Trả lời cốt lõi:**
  - Tính đa dạng (**Variety**) trong SentinelAI không chỉ nằm ở tên đuôi tệp mà thể hiện ở **3 tầng khác biệt thực tế** khiến một trình đọc cố định hay một bảng SQL đơn lẻ không thể nạp thẳng được:
    1. **Đa dạng cấu trúc và định dạng vật lý (5 kiểu đầu vào):**
       - **Dữ liệu bán cấu trúc (JSON / JSONL lồng nhau):** Hồ sơ sản phẩm, biến động giá theo phiên và luồng đánh giá người dùng từ 3 sàn TMĐT (`Tiki`, `Shopee`, `Lazada`) với các trường tùy chọn khác nhau giữa từng ngành hàng.
       - **Dữ liệu phi cấu trúc (HTML & JSON-LD trang web):** **938 bài viết công nghệ** thu thập từ `tinhte.vn`, trong đó nội dung nằm lẫn trong cây thẻ HTML DOM cần bóc tách tiêu đề, văn bản thân bài dài, tác giả, liên kết gốc và ngày xuất bản.
       - **Dữ liệu có cấu trúc dạng bảng (CSV & Parquet):** Tập giao dịch bán lẻ lịch sử **Online Retail II** (**1.067.371 dòng gốc**) gồm mã hóa đơn, mã hàng, số lượng, đơn giá và mã quốc gia.
    2. **Đa dạng quy ước biểu diễn, đơn vị tiền tệ và múi giờ (Semantic Variety):**
       - Ngay cùng một khái niệm *"giá bán"*, dữ liệu thô xuất hiện dưới nhiều dạng: số nguyên `25990000`, chuỗi tiếng Việt dùng dấu chấm ngăn cách hàng nghìn `"19.990.000 VNĐ"`, chuỗi quốc tế đảo dấu phẩy/chấm `"$1,299.99"` hoặc `"1.299,50 €"`, và đơn vị tiền tệ khác nhau (`VND` trên sàn Việt Nam, `GBP` trên tập giao dịch UCI — hệ thống bắt buộc gắn cột `currency` và tuyệt đối không cộng gộp sai hai đơn vị tiền tệ).
       - Cùng khái niệm *"thời gian sự kiện"*, các nguồn trả về cả chuỗi ISO-8601 có lệch múi giờ (`+07:00`), Unix timestamp tính bằng giây (`1727000000`) hoặc mili-giây (`1727000000000`), định dạng `dd/MM/yyyy HH:mm:ss` hoặc khuyết giờ quan sát. Tên thương hiệu cũng viết không đồng nhất (`"mi"`, `"Xiaomi"`, `"samsung electronics"`).
    3. **Đa dạng mô hình truy vấn khai thác:** Hệ thống phải phục vụ đồng thời cả tính toán số học/Học máy trên chuỗi thời gian (giá, điểm sao, sản lượng) lẫn truy vấn ngôn ngữ tự nhiên tiếng Việt trên văn bản tự do (nhận xét sản phẩm, bài báo công nghệ).

#### Câu 20: Dữ liệu trong hệ thống được thu thập thế nào, lấy ở đâu — thu liên tục tự động hay tải tệp có sẵn về?
- **Trả lời cốt lõi (trình bày minh bạch đúng 3 cơ chế thực tế đang chạy trong hệ thống):**
  - Hệ thống kết hợp **cả 3 phương thức thu nhận dữ liệu** tương ứng với mục đích thực tế của từng nguồn, và gắn nhãn nguồn gốc (`source_group`, `acquisition_method`) rạch ròi ngay từ đầu vào để người dùng có thể lọc riêng trên thanh bên của Dashboard:
    1. **Thu thập tự động định kỳ trực tiếp từ Internet theo lịch Cron hằng ngày (Scheduled Live Crawling qua Airflow):**
       - **Sàn Tiki (`tiki.vn`):** Trình thu thập gọi HTTP tới API sản phẩm và đánh giá công khai của Tiki theo lịch **09:00 sáng hằng ngày**, tuân thủ nghiêm `robots.txt`, giới hạn tần suất (`rate-limit`) và tự dừng an toàn nếu gặp mã chặn `403/429` (đã thu thực tế qua 18 chu kỳ lịch với 20 sản phẩm theo dõi thật, 264 đánh giá, 522 mức giá ngày).
       - **Trang tin công nghệ (`tinhte.vn`):** Trình thu thập HTML chạy định kỳ lúc **10:00 sáng hằng ngày** tuân thủ `robots.txt`, đã tích lũy **938 bài viết công nghệ thật** qua 24/24 chu kỳ hoàn tất.
    2. **Tải tập dữ liệu chuẩn quốc tế và đưa xuyên qua toàn bộ pipeline để kiểm chứng tải lớn (Benchmark Archive Replay):**
       - Tập **Online Retail II** (**1.067.371 dòng giao dịch bán lẻ thực tế** tại Anh trong 604 ngày) được tải từ kho dữ liệu học thuật **UCI Machine Learning Repository** (`archive.ics.uci.edu/dataset/502`). Điểm quan trọng là nhóm **không nạp tắt file có sẵn vào giao diện**, mà đẩy toàn bộ hơn 1,06 triệu dòng đi qua đầy đủ Kafka → MinIO Bronze → Spark làm sạch, khử 34.335 dòng trùng → xuất **1.033.036 dòng sạch** sang PostgreSQL để kiểm chứng hiệu năng xử lý hàng triệu bản ghi.
    3. **Luồng phát sự kiện mô phỏng đa sàn & Streaming liên tục 24/7 (`sim-marketplace` & `simulation`):**
       - Do Shopee và Lazada áp dụng cơ chế khóa chống bot và CAPTCHA động (việc cố tình bẻ khóa là vi phạm quy tắc thu thập dữ liệu), để kiểm chứng trọn vẹn bài toán giám sát đa sàn quy mô **324 sản phẩm** (**108 sản phẩm/sàn × 3 sàn Tiki, Shopee, Lazada**, 14.640 đánh giá chứa 120 bản ghi lỗi và các tình huống nâng giá ảo/review bombing) cùng **luồng sự kiện bắn liên tục theo giây vào Kafka** cho Spark Structured Streaming chạy trực tiếp, nhóm xây dựng trình phát sự kiện gắn nhãn rõ `source_group = "simulation"`, `acquisition_method = "generated"`.

#### Câu 21: Hệ thống phân tầng dữ liệu như thế nào? Ý nghĩa cụ thể của từng tầng là gì?
- **Trả lời cốt lõi:**
  - Trên MinIO Data Lake, mỗi bộ dữ liệu có bucket riêng và được tổ chức theo **kiến trúc Medallion 3 tầng (Bronze – Silver – Gold)** cộng với **tầng Phục vụ (Serving Layer)**:
    1. **Tầng Bronze (Dữ liệu thô nguyên bản, bất biến — định dạng JSON):**
       - Lưu nguyên vẹn mọi bản tin hợp lệ tiêu thụ từ Kafka theo đường dẫn phân vùng thời gian `bronze/<topic>/year=.../month=.../day=.../hour=.../batch_*.json`, đóng gói theo cấu trúc JSON chuẩn gồm mã băm `event_id` (SHA-256), mốc thu nhận `ingested_at` và `payload` gốc (các bản tin hỏng cấu trúc ngay từ đầu vào được tách riêng sang `bronze/dead-letter/`).
       - **Vai trò:** Là "kho bằng chứng gốc" chỉ ghi thêm chứ không bao giờ sửa đè; nếu cần đổi logic làm sạch hay sửa lỗi code, hệ thống có thể chạy tính lại từ Bronze bất cứ lúc nào mà không mất dữ liệu đã thu.
    2. **Tầng Silver (Dữ liệu sạch, đồng nhất kiểu và đã khử trùng — định dạng Parquet nén Snappy):**
       - Spark Batch bóc tách `payload`, chuẩn hóa giá bán về số thực `double`, quy đổi mọi mốc giờ về **UTC**, chuẩn hóa giá trị khuyết về `null` (nhưng vẫn giữ các cột `price_raw`, `rating_raw` để đối chiếu kiểm toán), cô lập các dòng sai miền giá trị (điểm sao ngoài `[1; 5]`, giá $\le 0$) sang `silver/quarantine/`, và dùng hàm cửa sổ `row_number()` khử sạch bản ghi trùng khóa chính trong lô lẫn xuyên lịch sử.
    3. **Tầng Gold (Dữ liệu tổng hợp chỉ số nghiệp vụ & Học máy — định dạng Parquet nén Snappy):**
       - Chỉ được phép tạo khi tầng Silver vượt qua chốt kiểm định chất lượng (**Data Quality Gate $\ge 90\%$**). Spark tính sẵn **4 bảng mart theo ngày** (`product_daily_stats`, `brand_daily_stats`, `category_daily_stats`, `price_daily_stats` — tổng **17.907 dòng** trên tập 324 sản phẩm). Từ các bảng này, hệ thống chạy **3 bộ phát hiện thống kê và Isolation Forest (viết bằng NumPy)** để sinh bảng `anomaly_events` (**639 sự kiện**).
    4. **Tầng Phục vụ (Serving Layer — PostgreSQL 16 & Elasticsearch 8.13):**
       - Các bảng Gold và danh mục sạch được xuất bản đồng bộ trọn gói trong 1 giao dịch ACID sang PostgreSQL (phục vụ biểu đồ, KPI, Data Lineage với độ trễ p95 = **13,8 ms**) và lập chỉ mục sang Elasticsearch (phục vụ tìm kiếm văn bản tiếng Việt).

#### Câu 22: "Tìm kiếm toàn văn" (Full-Text Search) tức là sao? Nó khác gì câu lệnh `WHERE LIKE '%từ_khóa%'` trong SQL thông thường?
- **Trả lời cốt lõi:**
  - Nếu tìm từ khóa `"pin"` bằng SQL `WHERE review_text LIKE '%pin%'`: cơ sở dữ liệu quan hệ phải **quét tuần tự từng dòng từ đầu đến cuối bảng (Full Table Scan)**, so khớp chuỗi ký tự cứng nhắc (gõ không dấu `"sac nhanh"` không ra `"sạc nhanh"`), và **không biết xếp hạng mức độ liên quan** (một bài đánh giá nhắc chữ `"pin"` 5 lần cũng bị xếp ngang một câu chỉ lướt qua 1 lần). Khi dữ liệu lên hàng triệu văn bản sẽ gây nghẽn nặng.
  - **Tìm kiếm toàn văn (Full-Text Search) trên Elasticsearch 8.13** giải quyết triệt để bằng cấu trúc **Chỉ mục đảo (Inverted Index)** — giống hệt trang tra cứu thuật ngữ ở cuối sách:
    1. **Tách từ và chuẩn hóa ngôn ngữ lúc nạp (`sentinel_text` analyzer):** Mỗi câu nhận xét hay bài báo được tách thành các từ đơn (*tokens*), đưa hết về chữ thường (`lowercase`) và chuẩn hóa dấu tiếng Việt (`asciifolding`).
    2. **Lập bảng tra ngược `Từ khóa → Danh sách mã tài liệu`:** Thay vì lưu *"Đánh giá #1 chứa những chữ gì"*, Elasticsearch lập bảng *"Từ `pin` nằm ở các đánh giá `[#1, #8, #19, ...]`"*. Khi người dùng gõ `"pin"` trên trang `/search`, Elasticsearch nhảy thẳng tới mục từ `"pin"` lấy ra đúng **2.233 kết quả trong ~38 ms** mà không cần quét qua 14.520 dòng.
    3. **Tìm đồng thời nhiều trường (`multi_match`) & Chấm điểm độ liên quan (BM25):** Truy vấn quét cùng lúc trên cả tên sản phẩm, tiêu đề đánh giá, nội dung nhận xét và thân bài báo, tự động chấm điểm ưu tiên các văn bản khớp sát nghĩa nhất và hỗ trợ phân trang sâu tốc độ cao bằng con trỏ `search_after`.

#### Câu 23: Tại sao ở tầng Silver và Gold lại lưu định dạng Parquet nén cột mà không lưu CSV hay JSON luôn cho đơn giản?
- **Trả lời cốt lõi:**
  - JSON phù hợp ở tầng Bronze để giữ nguyên bản cấu trúc động, nhưng từ tầng Silver/Gold trở đi dùng **Parquet lưu trữ hướng cột (Columnar Storage) nén Snappy** mang lại **4 lợi thế vượt trội cho Big Data**:
    1. **Chỉ đọc đúng cột cần tính toán (Column Pruning — giảm 80–90% lượng đọc đĩa):** CSV và JSON lưu dữ liệu **theo từng hàng ngang**, nên dù Spark chỉ cần tính điểm sao trung bình `AVG(rating)` theo ngày, máy vẫn phải đọc toàn bộ cột văn bản `review_text` rất nặng của mọi dòng lên bộ nhớ. Parquet xếp dữ liệu **theo từng cột dọc tách rời**, nên Spark chỉ đọc đúng 2 cột `review_date` và `rating`, bỏ qua hoàn toàn 18 cột còn lại.
    2. **Nén dung lượng cực tốt nhờ dữ liệu cùng cột đồng nhất:** Các giá trị nằm cạnh nhau trong cùng một cột có cùng kiểu và lặp lại rất nhiều (ví dụ cột `currency` lặp chữ `"VND"`, cột `brand` chỉ có 15 thương hiệu, cột `rating` chỉ từ `1` đến `5`). Parquet áp dụng mã hóa từ điển (*Dictionary Encoding*) và *Run-Length Encoding* kèm nén **Snappy** tốc độ giải nén rất nhanh. Thực tế đo trên Data Lake của hệ thống: tầng **Bronze JSON chiếm tới 80,5% tổng dung lượng**, trong khi cả hai tầng **Silver + Gold Parquet cộng lại chỉ chiếm chưa tới 20% dung lượng**!
    3. **Bỏ qua nhanh các khối dữ liệu không thỏa điều kiện lọc (Predicate Pushdown):** Phần đầu/cuối mỗi khối (*Row Group*) của tệp Parquet lưu sẵn giá trị `min`, `max` của từng cột. Khi lọc dữ liệu 7 ngày gần nhất, khối nào có `max(date)` cũ hơn mốc lọc sẽ bị Spark **bỏ qua ngay lập tức mà không cần đọc hay giải nén**.
    4. **Gắn cứng kiểu dữ liệu nhị phân ngay trong tệp (Self-describing Schema):** Giữ chính xác kiểu `double`, `int64`, `timestamp UTC`, không tốn CPU đoán kiểu hay lỗi ép kiểu chuỗi như CSV.

#### Câu 24: "Đệm sự kiện qua Kafka" nghĩa là như thế nào và giải quyết vấn đề gì?
- **Trả lời cốt lõi:**
  - Trong thực tế thương mại điện tử, **nhịp độ dữ liệu sinh ra ở đầu vào và tốc độ xử lý ở đầu ra không bao giờ bằng nhau**: lúc cao điểm Flash Sale, tấn công *review bombing* hoặc nạp lô lớn, đầu vào có thể bắn lên **500 bản ghi/giây**, trong khi phía sau Spark đang bận tính toán Học máy hoặc PostgreSQL đang cập nhật giao dịch. Nếu nối trực tiếp `Trình thu thập → Spark / Database`, bên nhận quá tải sẽ làm treo kết nối và rơi mất dữ liệu ngay.
  - **Đệm sự kiện qua Apache Kafka** là đặt một **tầng nhật ký lưu đĩa bền vững, tốc độ cao (Durable Commit Log)** đứng làm vùng đệm giảm xóc ở giữa:
    1. **Đầu thu thập (Producer) ghi nối đuôi cực nhanh rồi giải phóng ngay:** Các tiến trình thu thập chỉ việc đóng gói bản ghi thành bản tin JSON chuẩn và đẩy nối đuôi vào các phân vùng (chia theo `product_id`) trên Kafka (`acks=all`). Kafka ghi tuần tự xuống đĩa với thông lượng hàng trăm đến hàng nghìn bản ghi/giây mà không bắt trình thu thập phải đợi Spark làm sạch xong.
    2. **Giữ hộ dữ liệu an toàn theo thứ tự vị trí `offset`:** Toàn bộ sự kiện nằm an toàn trên đĩa của Kafka theo thứ tự `offset = 0, 1, 2, ...` kể cả khi container Spark hay Database phía sau tạm dừng bảo trì hoặc khởi động lại.
    3. **Đầu xử lý (Consumer) kéo dữ liệu theo đúng sức chịu tải của mình:** Spark và tiến trình nạp Bronze chủ động kéo (`poll`) từng lô vừa sức ra xử lý; khi nào ghi xuống MinIO Data Lake thành công 100% mới báo lại cho Kafka lưu vị trí `offset` đã đọc (`commit`). Nhờ bộ đệm này, hệ thống chịu được các cú sốc lưu lượng đột biến mà **không mất tin và không nghẽn cổ chai**.

#### Câu 25: Ngưỡng bảo vệ tầng phục vụ (Data Quality Gate) hoạt động cụ thể thế nào? Khi gặp lỗi và "dừng ngay" xong thì hệ thống làm gì tiếp theo?
- **Trả lời cốt lõi:**
  - **1. Cơ chế chặn bảo vệ tự động (`SparkDataQualityEvaluator.check_dq_gate`):**
    Sau khi Spark chuẩn hóa xong tầng Silver và **trước khi** xây tầng Gold/xuất bản sang PostgreSQL, **Data Quality Gate** kiểm tra 3 ngưỡng bắt buộc: **tỷ lệ bản ghi hợp lệ `dq_score >= 90%`**, **tỷ lệ trùng lặp trong lô `<= 5%`** và **tỷ lệ thiếu trường bắt buộc `<= 10%`**. Nếu vi phạm (ví dụ trang nguồn đổi giao diện làm 30% sản phẩm bị khuyết giá, `dq_score` còn 70%), hệ thống lập tức ném `DataQualityGateError` để **dừng ngay bước ghi Gold và bước cập nhật kho phục vụ**.
  - **2. Bốn việc diễn ra ngay sau khi pipeline dừng (hệ thống không bị "chết đứng" mà vận hành theo quy trình Fail-Closed an toàn):**
    - **Thứ nhất — Giao diện người dùng vẫn hoạt động bình thường 100%:** Nhờ cơ chế quản lý phiên `serving_generation`, PostgreSQL, Elasticsearch và 18 trang Streamlit **vẫn tiếp tục phục vụ phiên dữ liệu sạch liền trước đó**; người dùng không bao giờ bị gián đoạn hay nhìn thấy dữ liệu rác/rỗng trên Dashboard.
    - **Thứ hai — Cô lập toàn bộ dữ liệu lỗi kèm lý do để chẩn đoán:** Các bản ghi hỏng đã được tách riêng vào `silver/quarantine/` (gắn cột `quarantine_reason` chỉ rõ lỗi sai miền giá, sai sao hay thiếu khóa) và `bronze/dead-letter/`, đồng thời bảng `pipeline_run_lease` giữ khóa trạng thái lỗi để ngăn lượt chạy tự động kế tiếp ghi đè mù quáng lên sự cố chưa xử lý.
    - **Thứ ba — Bắn cảnh báo vận hành tức thời qua Prometheus & Alertmanager:** Exporter `operations_exporter.py` và `metrics_exporter.py` ghi nhận lượt chạy dừng lỗi / điểm `dq_score < 90%`, kích hoạt luật cảnh báo Prometheus gửi thông báo qua Alertmanager tới đội vận hành.
    - **Thứ tư — Sửa lỗi, phát lại bản ghi cách ly và chạy tiếp từ đúng điểm dừng (Replay & Resume):** Người vận hành kiểm tra mẫu lỗi trong vùng `quarantine`, cập nhật quy tắc bóc tách (nếu sàn đổi cấu trúc API) hoặc chạy `scripts/replay_dlq.py` để sửa và nạp lại dữ liệu bị cách ly, sau đó dùng công cụ khôi phục `scripts/recover_pipeline.py plan-recovery` → `recover_pipeline.py resume` để mở khóa an toàn và chạy tiếp pipeline từ đúng chặng bị dừng mà không phải thu thập lại từ đầu.

#### Câu 26: Hệ thống phân biệt và điều phối như thế nào để cùng một nguồn dữ liệu đi qua được cả 2 luồng song song (Batch theo lô và Streaming thời gian thực) mà không tranh mất tin hay ghi đè nhau?
- **Trả lời cốt lõi:**
  - Hệ thống giải quyết trọn vẹn ở **cả đầu vào (Kafka)** lẫn **đầu ra (PostgreSQL)**:
    1. **Ở đầu vào Kafka — Dùng cơ chế Đa nhóm tiêu thụ độc lập (`Consumer Group` riêng trên cùng Topic):**
       - Khác với hàng đợi truyền thống đọc xong là xóa bản tin, Kafka lưu bản tin trên đĩa như một cuốn nhật ký chung.
       - Khi một bản tin đánh giá hay mức giá vừa đẩy vào topic trên Kafka, **hai luồng đăng ký đọc bằng hai định danh nhóm (`group.id` / checkpoint) hoàn toàn độc lập**:
         - **Nhánh Batch (`RawConsumer`)** dùng `KAFKA_GROUP_ID` riêng để gom toàn bộ bản tin lưu xuống MinIO tầng `bronze/`, phục vụ Spark Batch chạy làm sạch sâu và Học máy.
         - **Nhánh Streaming (`SparkStreamingJob` và tiến trình luồng giá)** dùng con trỏ `offset` riêng lưu trong thư mục `checkpoint_location` của Streaming để đọc ngay lập tức từng bản tin vừa tới trong cửa sổ trượt.
       - Vì Kafka quản lý vị trí `offset` đã đọc **tách riêng cho từng Consumer Group**, cả nhánh Batch lẫn nhánh Streaming đều nhận đủ **100% cùng một luồng sự kiện** mà không bao giờ lấy mất bản tin của nhau.
    2. **Ở đầu ra PostgreSQL & Giao diện — Phân tách hoàn toàn các bảng phục vụ (Disjoint Tables):**
       - Hai nhánh ghi kết quả vào **hai nhóm bảng hoàn toàn tách biệt**:
         - **Nhánh Streaming** chỉ ghi vào các bảng tốc độ cao: `stream_windows`, `stream_batches`, `stream_quarantine` (hiển thị tại trang `/streaming`) và `price_stream_observations`, `serving_alerts` (bắn webhook cảnh báo giá tức thời).
         - **Nhánh Batch** chỉ xuất bản vào các bảng chuẩn xác toàn cục: `products`, `reviews`, 4 bảng `*_daily_stats`, `anomaly_events` (Học máy `Isolation Forest` + thống kê ngày) và `publication_lineage`.
       - Nhờ vậy, nhánh Streaming mang lại tốc độ phản ứng **~4 giây**, còn nhánh Batch đảm bảo độ chuẩn xác lịch sử 100% mà không bao giờ xung đột khóa ghi.

#### Câu 27: Prometheus hoạt động theo nguyên lý nào và được triển khai giám sát hệ thống SentinelAI cụ thể ra sao?
- **Trả lời cốt lõi:**
  - Prometheus vận hành khép kín theo **mô hình chủ động kéo chỉ số (HTTP Pull-based Time-Series Monitoring)** qua **4 bước cụ thể** trong cụm Docker của nhóm:
    1. **Bước 1 — Thu thập và phơi bày chỉ số qua 4 dịch vụ Exporter chỉ đọc (`read_only = True`):**
       Thay vì can thiệp làm chậm luồng ghi chính, nhóm tách 4 container exporter nhẹ mở giao diện HTTP `/metrics` trả về các thước đo dạng chuỗi thời gian có gắn nhãn (`metric_name{dataset="..."} value`):
       - `metrics:8000` (`metrics_exporter.py`): điểm chất lượng `dq_score`, quy mô sản phẩm, đánh giá, số lượng từng loại bất thường.
       - `dependencies:8001` (`services_exporter.py`): kiểm tra kết nối thực tế và độ trễ tới PostgreSQL, Kafka, MinIO, Elasticsearch, Spark Master và Dashboard.
       - `operations:8002` (`operations_exporter.py`): dung lượng đĩa khả dụng, tiến độ các lịch Cron trong `source-jobs.yml` và trạng thái khóa `pipeline_run_lease`.
       - `datasets:8003` (`serving_exporter.py`): độ mới phiên dữ liệu `serving_generation`, cờ phân biệt nguồn chạy lịch hằng ngày `sentinel_dataset_scheduled`, hàng đợi lập chỉ mục `search_jobs` và hàng đợi gửi cảnh báo `alert_notifications`.
    2. **Bước 2 — Chủ động kéo dữ liệu định kỳ mỗi 15 giây (`scrape_interval: 15s`) vào kho TSDB:**
       Cứ đúng **15 giây/lần**, máy chủ Prometheus chủ động gọi HTTP `GET /metrics` tới cả 4 exporter và lưu chuỗi số đo theo mốc thời gian vào cơ sở dữ liệu nén nội bộ (**Time-Series Database — TSDB**). Cơ chế **Pull** có ưu điểm vượt trội so với Push ở chỗ: nếu một dịch vụ bị treo cứng hoặc sập container không thể gửi tin đi, chính lượt kéo thất bại của Prometheus sẽ lập tức ghi `up == 0` và phát hiện sự cố ngay!
    3. **Bước 3 — Tự động đối chiếu 27 luật cảnh báo bằng PromQL mỗi 15 giây (`evaluation_interval: 15s`):**
       Prometheus chạy định kỳ 20 biểu thức kiểm tra trong `alerts.yml` và `datasets-alerts.yml` (kiểm tra dịch vụ sập, điểm DQ tụt dưới ngưỡng, nguồn thu hằng ngày trễ quá SLA 36 giờ, lỗi gửi webhook, đầy ổ đĩa...). Khi một điều kiện vi phạm liên tục vượt khoảng thời gian xác nhận `for:` (giúp lọc bỏ nhiễu chập chờn tức thời), luật chuyển từ trạng thái `Pending` sang **`Firing`**.
    4. **Bước 4 — Bắn cảnh báo qua Alertmanager & Trực quan hóa trên Grafana:**
       Các cảnh báo `Firing` được đẩy sang **Alertmanager (`alertmanager:9093`)** để gom nhóm theo mức độ nghiêm trọng, chống gửi trùng lặp và bắn thông báo HTTP Webhook về đầu thu cảnh báo; đồng thời **Grafana (`http://127.0.0.1:13000`)** truy vấn trực tiếp TSDB của Prometheus bằng ngôn ngữ **PromQL** để hiển thị biểu đồ giám sát toàn bộ 20 dịch vụ theo thời gian thực.

---

### Nhóm G — Câu hỏi khó chuyên sâu về Cơ chế Xử lý Dữ liệu lớn, Lưu trữ S3 & Streaming nâng cao

#### Câu 28: Trên Object Storage chuẩn S3 (MinIO), thao tác đổi tên thư mục không phải là nguyên tử như ổ đĩa POSIX. Tại sao dùng `df.write.mode("overwrite").parquet(...)` mặc định của Spark rất nguy hiểm, và mô-đun `SafeParquetIO` của nhóm đã xử lý thế nào?
- **Trả lời cốt lõi:**
  - **Bản chất rủi ro trên S3/MinIO:** Trên hệ thống lưu trữ đối tượng S3, không có khái niệm thư mục vật lý mà chỉ có tiền tố đường dẫn (`key prefix`), nên việc đổi tên hay ghi đè một thư mục Parquet gồm nhiều tệp `part-*.parquet` thực chất là chuỗi lệnh xóa tệp cũ và chép từng tệp mới. Nếu dùng `mode("overwrite")` mặc định của Spark mà job bị rớt mạng giữa chừng — hoặc nguy hiểm hơn là MinIO nghẽn mạng tạm thời lúc Spark đang đọc bảng Silver cũ để hợp nhất — Spark có thể xóa trắng bảng đích hiện có hoặc ghi đè bằng một tập dữ liệu cụt một nửa.
  - **Cách hệ thống xử lý trong `spark/storage_safe.py` (`SafeParquetIO`):**
    1. **Phân biệt rạch ròi "bảng chưa từng tồn tại" với "lỗi kết nối/đọc S3" (`read_parquet_safely`):** Trước khi đọc bảng Silver cũ, hệ thống gọi trực tiếp Hadoop FileSystem (`fs.exists(p)`) và kiểm tra mở tệp thực tế (`df.rdd.isEmpty()`). Nếu bảng đã tồn tại nhưng đọc bị lỗi mạng hay hỏng schema, pipeline **dừng khẩn cấp ngay lập tức** chứ tuyệt đối không coi đó là bảng mới để khởi tạo đè làm mất lịch sử.
    2. **Quy trình xuất bản 4 bước có bản sao lưu đối soát dòng và tự động khôi phục (`publish_parquet_atomic`):**
       - *Bước 1:* Ghi toàn bộ dữ liệu mới vào thư mục nháp `<target>__staging_<uid>`.
       - *Bước 2:* Đọc ngược lại thư mục nháp để đếm xác nhận `actual_staged_count == expected_count` (sai lệch dù 1 dòng sẽ hủy thư mục nháp ngay, không chạm vào bảng đích).
       - *Bước 3:* Nếu bảng đích đã có dữ liệu, sao chép nguyên vẹn sang `<target>__backup_<uid>` (chế độ không xóa gốc) và đếm kiểm chứng bản sao lưu khớp 100% số dòng (`backup_verified = True`), sau đó mới xóa bảng đích cũ và đưa `staging` vào vị trí `target`.
       - *Bước 4 (Tự động Rollback khi gặp sự cố):* Nếu quá trình chuyển `staging → target` gặp lỗi mạng giữa chừng, khối khôi phục tự động xóa phần ghi dở ở `target` và đưa bản `__backup_<uid>` trở lại nguyên trạng; trường hợp xấu nhất cả mạng S3 đứt hẳn trong lúc khôi phục thì hệ thống giữ nguyên không xóa thư mục `__backup_<uid>` và ném `ParquetPublishError(recovery_required=True)` kèm đường dẫn đầy đủ để không bao giờ mất dữ liệu.

#### Câu 29: Khi chuẩn hóa giá bán đa nguồn trong `EntityNormalizer`, làm sao hệ thống phân biệt chính xác `"19.990.000 VNĐ"`, `"$1,299.99"`, `"1.299,50 €"` và `"25.5"` mà không vô tình sửa sai các chuỗi hỏng như `"12-34"` hay `"1,2,3"` thành con số sai? Nếu dữ liệu bị trộn lẫn cả `VND` và `USD` thì sao?
- **Trả lời cốt lõi:**
  - Đây là bẫy làm sai lệch số liệu rất phổ biến nếu chỉ dùng lệnh xóa ký tự không phải chữ số (`re.sub(r"\D", "", s)` sẽ biến `"12-34"` thành `1234` và biến `"19.99"` thành `1999`). Trong `spark/etl/normalizer.py` và `SparkGoldBuilder`, nhóm xử lý qua **3 lớp kiểm soát chặt**:
    1. **Kiểm tra ngữ pháp số tiền bằng biểu thức chính quy trước khi ép kiểu (`PRICE_TEXT_PATTERN`):** Chuỗi đầu vào bắt buộc phải khớp hoàn toàn ngữ pháp số tiền hợp lệ. Mọi chuỗi sai ngữ pháp (`"12-34"`, `"1,2,3"`, `"1e"`, `"++10"`, `"Infinity"`) đều bị từ chối chuẩn hóa (giữ giá trị số là `NULL`, ghi mã lỗi vào `normalization_errors`, giữ nguyên bằng chứng gốc ở cột `price_raw` và chuyển sang `quarantine`).
    2. **Giải thuật phân giải dấu chấm (`.`) và dấu phẩy (`,`) theo 3 ngữ cảnh quốc tế:**
       - *Xuất hiện cả `.` và `,`:* Dấu nào đứng ở vị trí sau cùng (`rfind`) là dấu ngăn cách phần thập phân (`"$1,299.99"` có dấu chấm đứng sau → `1299.99`; `"1.299,50 €"` có dấu phẩy đứng sau → `1299.5`).
       - *Chỉ xuất hiện dấu `,`:* Nếu có đúng 1 dấu phẩy và theo sau là 1–2 chữ số (`"1299,50"`) thì hiểu là dấu thập phân; nếu phân nhóm 3 chữ số (`"1,000,000"`) thì hiểu là phân tách hàng nghìn.
       - *Chỉ xuất hiện dấu `.`:* Nếu có nhiều dấu chấm (`"19.990.000"`) hoặc nhóm đúng 3 chữ số kiểu tiền Việt (`"25.000"` với phần trước $\le 3$ chữ số) thì bỏ dấu phân tách hàng nghìn; còn lại (`"25.5"`, `"19.99"`) giữ nguyên là số thập phân.
    3. **Cấm cộng gộp khác đơn vị tiền tệ (`require_single_currency`):** Trước khi tính trung bình hay độ lệch chuẩn giá ở tầng Gold, hàm `require_single_currency()` kiểm tra tính đồng nhất của cột `currency`; nếu một tập sản phẩm bị trộn lẫn hai đơn vị tiền tệ (ví dụ lẫn `VND` với `USD` hoặc thiếu mã tiền tệ), Spark chủ động báo lỗi chặn tổng hợp thay vì tính ra một mức "giá trung bình" vô nghĩa về mặt kinh tế.

#### Câu 30: Khi thu thập lặp lại nhiều ngày, cùng một `review_id` hoặc một bài báo `article_id` có thể xuất hiện lại nhiều lần. Hệ thống phân biệt thế nào giữa "bản ghi bị gửi trùng", "bài viết được tác giả cập nhật nội dung mới" và trường hợp hai bản ghi trùng giờ thu nhận?
- **Trả lời cốt lõi:**
  - Hệ thống xử lý khác nhau tùy theo bản chất thực thể trong `SparkBatchETLJob` và `spark/batch/article_etl.py`:
    1. **Khử trùng 2 cấp tách biệt trên Sản phẩm, Đánh giá và Giá (`intra-batch` vs `cross-batch`):**
       - Dùng hàm cửa sổ phân tán `Window.partitionBy("source_group", primary_key).orderBy(F.col("ingested_at").desc(), ...)` kèm tiêu chí sắp xếp phụ cố định để mọi Spark worker luôn chọn cùng một bản ghi chiến thắng (`verified_winner`).
       - Đặc biệt, hệ thống **tách riêng 2 bộ đếm**: `intra_batch_duplicate_count` (trùng ngay bên trong cùng 1 lô gửi — dùng để chấm điểm phạt trong ngưỡng $\le 5\%$ của Data Quality Gate) và `cross_batch_duplicate_count` (bản ghi đã từng có ở bảng Silver của những ngày trước — được hợp nhất cập nhật bình thường mà không phạt nhầm điểm chất lượng của đợt crawl hằng ngày).
    2. **Phân biệt bản trùng và phiên bản chỉnh sửa bài viết trên Web (`article_etl.py`):**
       - Mỗi bài báo trên `tinhte.vn` được tính mã băm nội dung `content_sha256`.
       - Nếu cùng `article_id` và **cùng `content_sha256`** $\rightarrow$ là bản thu lặp lại (`records_duplicate`), chỉ giữ 1 bản.
       - Nếu cùng `article_id`, **khác `content_sha256`** và có mốc thời gian thu thập mới hơn rõ ràng $\rightarrow$ xác định biên tập viên đã cập nhật bài viết (`records_superseded`), lưu toàn bộ lịch sử vào bảng `article_versions` và đưa bản mới nhất lên bảng `articles`.
       - Nếu cùng `article_id`, **khác `content_sha256`** nhưng lại có **cùng mốc thời gian** (không thể kết luận bản nào mới hơn) $\rightarrow$ hệ thống không chọn bừa mà gắn mã lỗi `AMBIGUOUS_ARTICLE_VERSION` và tách sang `quarantine` để đảm bảo tính trung thực.

#### Câu 31: Trong Spark Structured Streaming, khi dùng cửa sổ trượt (ví dụ cửa sổ 5 phút trượt mỗi 1 phút), một đánh giá sẽ xuất hiện trong 5 cửa sổ liên tiếp. Hệ thống làm thế nào để không đếm trùng bản tin lỗi mạng, và nếu đang ghi PostgreSQL trong `foreachBatch` mà đứt kết nối giữa chừng thì xử lý sao?
- **Trả lời cốt lõi:**
  - **1. Vị trí đặt bước khử trùng có trạng thái (`dropDuplicatesWithinWatermark`):**
    Trong `SparkStreamingJob`, phép khử trùng theo khóa chính `(source_group, review_id)` được đặt **ngay sau `withWatermark("event_time", "10 minutes")` và đứng TRƯỚC phép chia cửa sổ `groupBy(F.window(...))`**. Nhờ thứ tự này, nếu mạng gửi lặp một `review_id` 3 lần thì 2 bản lặp bị loại bỏ ngay ở tầng sự kiện gốc; sau đó bản duy nhất hợp lệ mới được chiếu vào các khung cửa sổ. Khi cần đối soát tổng sản lượng không giao nhau trên Dashboard, hệ thống dùng cửa sổ lật (*Tumbling Window 1 phút*) giúp tổng lượt đánh giá trên luồng khớp tuyệt đối **14.520 / 14.520** với luồng Batch.
  - **2. Cơ chế chống nhân đôi số liệu khi `foreachBatch` thử lại sau lỗi SQL:**
    Trong Spark Structured Streaming, trạng thái offset của micro-batch thứ `batch_id` chỉ được chốt vào thư mục `checkpointLocation` trên MinIO sau khi hàm `foreachBatch` kết thúc không lỗi. Nếu đang ghi vào PostgreSQL ở `batch_id = 42` mà DB ngắt kết nối, khi chạy lại Spark sẽ phát lại đúng `batch_id = 42`. Sink SQL của nhóm gói cả lệnh ghi dữ liệu cửa sổ `stream_windows` lẫn lệnh ghi dấu tiến độ `stream_batches` vào **chung một giao dịch ACID** với câu lệnh `UPSERT` trên khóa chính `(dataset_id, generation, window_start, window_end, product_id)`, đảm bảo **ghi chống trùng lặp (idempotent)**: phát lại cùng một `batch_id` bao nhiêu lần cũng không bao giờ cộng dồn sai số đếm.

#### Câu 32: Khi xử lý tập dữ liệu thực >1 triệu dòng `Online Retail II` (UCI), có những bẫy dữ liệu nghiệp vụ nào bên trong 1.067.371 dòng gốc và hệ thống đã xử lý ra sao để không làm sai lệch biểu đồ mùa vụ?
- **Trả lời cốt lõi:**
  - Khi đưa `Online Retail II` đi qua pipeline (`archive_online_retail_ii.py` & `serving/retail.py`), có **3 bẫy dữ liệu thực tế** rất dễ làm sai kết quả nếu chỉ tính `SUM(Quantity * Price)` đơn giản:
    1. **Chồng lấp dữ liệu giữa hai niên khóa (34.335 dòng trùng vật lý):** Bộ dữ liệu gốc của UCI ghép từ 2 sổ giao dịch `2009–2010` và `2010–2011` có phần giao nhau vào tháng 12/2010. Pipeline khử trùng chính xác **34.335 dòng lặp**, giữ lại đúng **1.033.036 dòng giao dịch duy nhất**.
    2. **Hóa đơn hoàn trả / hủy đơn (`Invoice` bắt đầu bằng chữ `'C'` và `Quantity < 0` — 19.104 dòng):** Trong nghiệp vụ bán lẻ, đơn khách trả hàng có số lượng âm. Nếu bộ làm sạch ngây thơ lọc bỏ mọi dòng `Quantity < 0` coi như dữ liệu lỗi thì doanh thu sẽ bị thổi phồng ảo; ngược lại nếu không tách riêng thì số lượng đơn mua hàng bị sai. Hệ thống nhận diện chuẩn quy ước mã hóa đơn `'C...'`, giữ đầy đủ để đối soát **doanh thu ròng (Net Revenue)** chính xác (đỉnh tháng 11 đạt **1,42 và 1,46 triệu GBP**), đồng thời bóc tách riêng chỉ số **19.104 dòng hoàn hủy** hiển thị minh bạch trên trang `/retail-history`.
    3. **Khuyết mã khách hàng ở giao dịch vãng lai (~22% dòng thiếu `Customer ID`):** Hệ thống giữ `customer_id = NULL` thay vì xóa cả dòng hóa đơn, nhờ đó không làm thất thoát hơn 200.000 dòng doanh thu thực của cửa hàng, đồng thời bảo toàn đúng đơn vị tiền tệ `GBP`.

#### Câu 33: Trên luồng cảnh báo giá thời gian thực (`serving/price_stream.py`), hệ thống làm thế nào để chống rò rỉ dữ liệu tương lai (*Lookahead Bias*), chống bắn nhầm cảnh báo khi nạp lại dữ liệu cũ, và đảm bảo gửi Webhook không bị mất hay gửi đúp?
- **Trả lời cốt lõi:**
  - Luồng cảnh báo giá tức thời được thiết kế chặt chẽ qua **3 chốt kỹ thuật**:
    1. **Chặn lệch đồng hồ tương lai và lọc bản tin lịch sử (`MAX_CLOCK_SKEW` & `ALERT_MAX_AGE`):**
       - Nếu bản tin giá có thời điểm `observed_at` đi trước đồng hồ kiểm tra quá **2 phút** $\rightarrow$ từ chối đánh giá, gắn trạng thái `future_timestamp`.
       - Nếu bản tin cũ hơn **1 giờ** so với thời điểm hiện tại hoặc mang nhãn `acquisition_method = "snapshot_replay"` $\rightarrow$ hệ thống vẫn ghi nhận vào bảng lịch sử giá `price_stream_observations` để làm dày đường nền, nhưng gắn kết quả `historical_observation` và **không sinh cảnh báo làm phiền người vận hành**.
    2. **Đường nền thống kê chỉ dựa trên dữ liệu quá khứ đã đóng (Strict Causal Baseline):**
       Khi chấm điểm Z-score và IQR cho một mức giá mới vào ngày $d$, câu truy vấn SQL chỉ lấy lịch sử giá của đúng bộ khóa `(dataset_id, product_id, seller, currency)` trong các ngày đã khép kín **nhỏ hơn hẳn ngày $d$** (`observed_at >= d - price_days AND observed_at < d`). Tuyệt đối không lấy dữ liệu của ngày tương lai và không trộn giá của nhà bán khác vào cùng một đường nền.
    3. **Gửi Webhook qua mẫu `Transactional Outbox` kèm khóa `Idempotency-Key` (`serving/notifications.py`):**
       Consumer đọc Kafka không gọi HTTP ra ngoài trực tiếp (tránh treo luồng Kafka khi đầu nhận webhook chập chờn) mà ghi bản tin cảnh báo vào bảng `alert_notifications` trong cùng giao dịch SQL lưu trạng thái offset `(partition_id, kafka_offset, payload_sha256)`. Tiến trình `alert-worker` độc lập quét các cảnh báo chưa gửi (`attempts < 5`), gửi `POST` kèm header `Idempotency-Key: <notification_id>` để đầu nhận chống trùng lặp và đánh dấu `delivered_at` ngay khi thành công (thực tế đạt **1.519 / 1.519 webhook** thành công).

#### Câu 34: Khi chạy các đợt Batch ngày hôm sau làm bảng Silver và Gold trên MinIO được cập nhật sang dữ liệu mới, tại sao chức năng `Truy vết dữ liệu (Data Lineage)` vẫn đối soát khớp được mã băm SHA-256 của phiên đang phục vụ mà không bị lỗi lệch tệp?
- **Trả lời cốt lõi:**
  - Nhóm giải quyết bài toán này trong `serving/lineage.py` và `serving/lake.py` bằng **2 cơ chế bảo toàn bằng chứng**:
    1. **Đóng băng bản chụp bất biến theo từng phiên xuất bản (`serving_snapshots/<run_hash>/`):**
       Ngay trước khi xuất bản một phiên `generation` sang PostgreSQL, hàm `_archive_reference()` sao chép toàn bộ các tệp Parquet Silver và Gold tham gia tạo nên phiên đó sang khu vực bất biến riêng `silver/serving_snapshots/<sha256(run_id)>/...` và `gold/serving_snapshots/<sha256(run_id)>/...`, kiểm tra lại kích thước byte + mã SHA-256 khớp tuyệt đối rồi mới ghi biên lai vào bảng `publication_lineage` (đồng thời kế thừa lũy tiến danh sách tệp Bronze bất biến qua `_inherit_bronze`). Vì vậy, các job Spark ngày hôm sau có ghi bảng `silver/reviews` mới cũng không bao giờ chạm vào bản chụp của phiên đã đóng dấu!
    2. **Xác thực luồng byte chống đánh tráo tệp ngay lúc đọc (`DatasetLake.verified_file`):**
       Khi người dùng bấm *"Kiểm tra bằng chứng"*, hệ thống không đọc trực tiếp tệp trên mạng đưa lên giao diện ngay, mà tải luồng byte từ MinIO vào một tệp tạm riêng tư (`TemporaryFile`), vừa tải từng khối 1 MB vừa tính lại SHA-256 và kiểm soát cứng dung lượng byte. Chỉ khi đọc hết tệp mà **cả số byte lẫn mã SHA-256 trùng khớp 100%** với biên lai trong SQL thì hệ thống mới tua về đầu tệp (`seek(0)`) để đối soát bản ghi — nếu tệp trên MinIO bị ai đó sửa dù chỉ 1 byte, hệ thống lập tức hủy đọc và từ chối hiển thị dữ liệu chưa xác thực.

---

### Nhóm H — Câu hỏi khó về Thuật toán Học máy, Thống kê mẫu nhỏ & Đồng bộ Phân tán

#### Câu 35: Trong mã nguồn Học máy `Isolation Forest` (`analytics/anomaly/ml_anomaly.py`), tại sao nhóm không dùng chuẩn hóa `StandardScaler (Mean / Std)` thông thường mà phải dùng `Median / IQR` kết hợp `log1p`, và làm sao tránh việc mô hình báo nhầm một ngày "sản phẩm bán đắt hàng, toàn khen 5 sao" là bất thường?
- **Trả lời cốt lõi:**
  - Trong `ml_anomaly.py`, nhóm phải xử lý **3 đặc thù thực tế của dữ liệu thương mại điện tử** để mô hình Học máy chạy chính xác:
    1. **Chống méo thang đo do phân phối đuôi dài bằng `log1p` và `Median / IQR` theo từng sản phẩm:**
       Sản lượng đánh giá trên sàn TMĐT tuân theo phân phối lệch phải rất mạnh (ngày thường 1–3 lượt, ngày chiến dịch vọt lên hàng chục lượt; sản phẩm hot gấp hàng chục lần sản phẩm ngách). Nếu dùng `Mean` và `Std` toàn cục, chính các điểm cực đoan sẽ kéo độ lệch chuẩn phình to và làm lu mờ bất thường ở các sản phẩm quy mô vừa. Do đó, nhóm lấy `_log_volume = ln(1 + review_count)`, tính độ sụt sao và độ lệch giá so với **trung vị lịch sử của riêng chính sản phẩm đó** (`groupby("product_id").transform("median")`), sau đó co giãn 5 đặc trưng bằng `(X - median) / (Q75 - Q25)` để ngoại lai không thể làm hỏng bộ chuẩn hóa.
    2. **Hiệu chỉnh chính xác độ sâu nút lá chưa phân tách hết và cố định tính tái lập:**
       Khi một nhánh cây chạm ngưỡng chiều cao tối đa $\lceil \log_2 \psi \rceil = 8$ (với $\psi = 256$) mà nút lá vẫn còn $m > 1$ điểm dữ liệu, thuật toán cộng bù chính xác độ dài đường đi kỳ vọng của cây nhị phân $c(m) = 2H(m-1) - \frac{2(m-1)}{m}$ vào độ sâu thực nghiệm, kết hợp bộ sinh số ngẫu nhiên độc lập `np.random.default_rng(seed=42)` trên 100 cây để kết quả chấm điểm tái lập nhất quán 100% giữa các lần chạy kiểm toán.
    3. **Chốt lọc định hướng rủi ro (`has_risk_signal`) để loại bỏ "ngoại lai tích cực":**
       Về mặt toán học, `Isolation Forest` cô lập mọi điểm nằm xa đám đông ở **cả hai đầu tốt và xấu** — một ngày sản phẩm bán rất chạy, nhận toàn đánh giá 5 sao và giá giữ nguyên cũng nằm tách biệt khỏi cụm ngày thường nên có điểm $s(x, \psi)$ cao! Để hệ thống chỉ báo động các sự cố cần can thiệp, sau ngưỡng $s(x, \psi) \ge 0,72$, thuật toán kiểm tra thêm điều kiện định hướng rủi ro (`_rating_drop >= 0.40` sao, hoặc tỷ lệ chê `_neg_ratio >= 35%`, hoặc biến động giá `_price_dev >= 12%`, hoặc lưu lượng đột biến `_vol_ratio >= 3.0`), giúp loại bỏ triệt để báo động giả trên các ngày tăng trưởng tích cực.

#### Câu 36: Với bài toán thiên lệch cỡ mẫu nhỏ (*Small-Sample Bias*) — ví dụ một sản phẩm mới chỉ có đúng 1 đánh giá 5 sao so với sản phẩm chủ lực có 400 đánh giá trung bình 4,8 sao — tầng Gold tính xếp hạng, độ lệch chuẩn và kiểm định bất thường như thế nào?
- **Trả lời cốt lõi:**
  - Hệ thống kiểm soát chặt cỡ mẫu ở cả **3 khâu tính toán** trong `SparkGoldBuilder` và các bộ phát hiện:
    1. **Lưu tường minh cỡ mẫu hợp lệ (`rating_sample_size`) và điểm trung bình có trọng số (`weighted_avg_rating`):** Tầng Gold không chỉ xuất `avg_rating` mà luôn đi kèm `rating_sample_size` và `weighted_avg_rating` để bảng xếp hạng thương hiệu/ngành hàng không bị thống trị ảo bởi các mặt hàng mới chỉ có 1–2 lượt chấm 5 sao.
    2. **Quy ước toán học chặt chẽ khi cỡ mẫu $n = 1$:** Độ lệch chuẩn mẫu (`stddev_samp`, mẫu số $n - 1$) tại ngày chỉ có đúng 1 đánh giá là không xác định về mặt thống kê — hệ thống giữ chính xác `rating_std = NULL` (khác hoàn toàn với `rating_std = 0.0` khi có từ 2 đánh giá trở lên cùng cho một mức điểm!). Đồng thời mọi phép làm tròn giá và điểm sao trên cả Spark lẫn Pandas đều thống nhất chuẩn `ROUND_HALF_UP`.
    3. **Ngưỡng cỡ mẫu tối thiểu trước khi phát cảnh báo bất thường:** Bộ phát hiện tụt điểm `RATING_DROP` yêu cầu ngày đang xét phải có ít nhất $n_t \ge 3$ đánh giá, bộ `REVIEW_BOMBING` yêu cầu $N_{1h} \ge 5$ đánh giá/giờ, và `Isolation Forest` yêu cầu tập quan sát đủ `min_samples` mới kích hoạt nhằm triệt tiêu nhiễu ngẫu nhiên khi mẫu quá ít.

#### Câu 37: Hệ thống có cả mã nguồn xử lý phân tán trên PySpark JVM lẫn mã nguồn xử lý Python/Pandas cho chế độ kiểm thử nhanh. Làm thế nào nhóm đảm bảo hai nhánh mã nguồn này không cho ra hai kết quả khác nhau ở các trường hợp biên?
- **Trả lời cốt lõi:**
  - Nhóm áp dụng phương pháp **Kiểm thử đối chứng hai động cơ độc lập (Differential / Dual-Engine Contract Testing)** ngay trong bộ kiểm thử tự động (`test_normalization_contract.py`, `test_gold_engine_contract.py`, `test_required_schema_validation.py`, `test_statistical_sample_contract.py`):
    - Cùng một tập dữ liệu kiểm thử chứa đầy đủ các ca biên hóc búa nhất (chuỗi giá `"+Infinity"`, số âm `"-10"`, định dạng châu Âu `"1.299,50 €"`, mốc thời gian lệch múi giờ qua nửa đêm, sản phẩm chỉ có giá danh mục không có lịch sử giá ngày, sản phẩm thiếu hoàn toàn giá, lô dữ liệu rỗng) được tham số hóa chạy qua **cả engine Pandas (`unit`) lẫn engine Apache Spark 3.5 JVM thật (`spark`)**.
    - Bài test ép so khớp từng cột, từng chữ số làm tròn, từng trạng thái `NULL` và từng danh sách mã lỗi `normalization_errors` giữa hai engine. Bất kỳ sự khác biệt nhỏ nào về hành vi ép kiểu giữa Python và Spark SQL đều bị phát hiện và sửa ngay từ khâu phát triển.

#### Câu 38: Trong cụm 20 container đang chạy đồng thời cả Airflow DAG, Spark Streaming, `search-worker`, `alert-worker` và công cụ sao lưu `backup`, hệ thống đồng bộ hóa truy cập như thế nào để không xảy ra tranh chấp ghi (Race Condition) hay khóa chết (Deadlock)?
- **Trả lời cốt lõi:**
  - Hệ thống không dùng khóa toàn cục thô bạo (vì sẽ làm treo người dùng đọc Dashboard), mà thiết kế **kiến trúc khóa phân cấp 3 tầng theo đúng phạm vi tài nguyên**:
    1. **Khóa phân tán 64-bit trên PostgreSQL (`PostgreSQL Advisory Locks` trong `serving/ownership.py` & `database/warehouse.py`):**
       Mỗi tiến trình băm tên tài nguyên của riêng mình thành khóa 64-bit độc lập: giao dịch xuất bản kho khóa trên `dataset_id`, tiến trình lập chỉ mục Elasticsearch khóa trên `dataset_id + "-search"`, tiến trình bắn webhook khóa trên `dataset_id + "-notifications"`. Nhờ tách không gian khóa, `search-worker` và `alert-worker` chạy song song hoàn toàn không cản trở nhau, trong khi hai tiến trình cùng loại không bao giờ ghi đè lên nhau (và nếu một tiến trình sập bất ngờ, PostgreSQL tự động thu hồi khóa phiên đó ngay khi đứt kết nối TCP, chống kẹt khóa vĩnh viễn).
    2. **Bảng `pipeline_run_lease` cho vòng đời pipeline nhiều chặng:**
       Vì một lượt chạy Airflow trải qua nhiều tiến trình ngắn hạn kế tiếp nhau (thu thập → Kafka → Spark Silver → Spark Gold → xuất bản SQL), bảng `pipeline_run_lease` lưu quyền sở hữu bền vững kèm `host`, `pid` để bảo vệ xuyên suốt cả DAG.
    3. **Cô lập đọc không khóa (`REPEATABLE READ` Read-Only Sessions):**
       Toàn bộ 18 trang Streamlit và 4 exporter giám sát đều mở giao dịch `readonly=True, isolation_level="REPEATABLE READ"`. Nhờ cơ chế đa phiên bản **MVCC** của PostgreSQL, người đọc không bao giờ chặn người ghi và người ghi cũng không bao giờ chặn người đọc.

#### Câu 39: Một đánh giá được người mua tại Việt Nam đăng lúc `01:30 sáng ngày 29/12 (giờ GMT+7)` sẽ được hệ thống xếp vào thống kê của ngày nào ở tầng Gold? Tại sao bắt buộc phải khóa cứng múi giờ trong Spark Session?
- **Trả lời cốt lõi:**
  - Bản ghi đó sẽ được quy đổi chính xác về mốc thời gian tuyệt đối **`2026-12-28T18:30:00Z`** và xếp vào thống kê ngày **`2026-12-28` theo chuẩn UTC**.
  - **Lý do kỹ thuật bắt buộc phải khóa `spark.sql.session.timeZone = "UTC"` trong `SparkSessionFactory`:**
    Nếu không khóa cứng cấu hình này, khi Spark thực hiện hàm cắt ngày `F.to_date(timestamp)`, JVM sẽ lấy múi giờ mặc định của hệ điều hành trên từng máy chạy worker (ví dụ máy cá nhân đặt `Asia/Ho_Chi_Minh` cắt ra ngày `29/12`, còn container Linux trên đám mây đặt `UTC` lại cắt ra ngày `28/12`). Điều đó làm mất tính nhất quán kết quả trên hệ thống phân tán và làm gãy đối soát Data Lineage! Việc quy chuẩn 100% các phép cắt cửa sổ ngày/giờ về **UTC** ngay từ Silver/Spark JVM đảm bảo mọi con số thống kê và mã băm đối soát khớp nhau tuyệt đối trên bất kỳ máy chủ nào.

#### Câu 40: Việc chạy đồng thời 20 container (gồm cả các dịch vụ ngốn RAM nặng như Spark Master + 2 Worker, Elasticsearch, Kafka, PostgreSQL, MinIO, Airflow, Prometheus, Grafana, Streamlit) trên một máy đơn lẻ dưới 16 GiB RAM thường rất dễ tràn bộ nhớ. Nhóm đã tối ưu kiến trúc và mã nguồn như thế nào để chạy lô 1 triệu bản ghi vẫn đạt `0 OOM`?
- **Trả lời cốt lõi:**
  - Để toàn cụm chạy ổn định ở đỉnh RAM chỉ **10,76 GiB** khi quét 1 triệu dòng (và **7,76 GiB** ở luồng Streaming 500 bản/giây), nhóm tối ưu đồng bộ ở cả **tầng hạ tầng container** lẫn **tầng giải thuật đọc/ghi dữ liệu**:
    1. **Loại bỏ thành phần dư thừa & chia ngân sách tài nguyên cứng (`mem_limit` & phân chia Spark Cores):**
       - Vận hành **Apache Kafka ở chế độ KRaft**, loại bỏ hoàn toàn cụm ZooKeeper truyền thống (tiết kiệm ngay gần 1 GiB RAM).
       - Cấp phát trần `mem_limit` rõ ràng cho từng container trong `docker-compose.yml` và chia tách tài nguyên tính toán trên cụm 2 Spark Worker (tổng 4 cores): giới hạn `SparkStreamingJob` dùng đúng 2 cores (`spark.cores.max=2`) trên 1 executor, luôn chừa sẵn 2 cores ở worker còn lại để các job `SparkBatchETL` của Airflow vào chạy ngay mà không bị treo chờ tài nguyên (*starvation*) hay dồn RAM vào một tiến trình.
    2. **Xử lý cuốn chiếu theo luồng (Streaming Generators & Server-Side Cursors) thay vì nạp toàn bộ vào bộ nhớ Python:**
       - Khi đọc và xác thực tệp JSON lớn ở tầng Bronze (`serving/lake.py` — `bronze_records`), hệ thống dùng bộ giải mã JSON cuốn chiếu từng khối **64 KB** và kiểm tra SHA-256 theo luồng khối **1 MB** thay vì `json.loads()` cả tệp lớn vào RAM.
       - Khi `search-worker` nạp hàng vạn tài liệu từ PostgreSQL sang Elasticsearch (`serving/search.py`), worker mở **con trỏ phía máy chủ (`named server-side cursor`)** kéo từng lô `page_size = 1.000` bản ghi gửi `/_bulk`, giúp container `search-worker` chạy mượt chỉ với giới hạn `512 MB` RAM.
       - Mọi phép tổng hợp nặng trên >1 triệu giao dịch bán lẻ đều đẩy xuống tầng lưu trữ cột Parquet của Spark và truy vấn chỉ số đã gom sẵn trên PostgreSQL, tuyệt đối không dùng `toPandas()` kéo bảng triệu dòng về bộ nhớ driver.

---

### Nhóm I — Tư vấn mua hàng, Cỗ máy thời gian, Mạng đánh giá ảo & Hỏi người đã mua

#### Câu 41: Hệ thống dựa vào đâu để nói "Nên mua" hay "Nên chờ"?
- **Trả lời cốt lõi:**
  - Hệ thống so giá hiện tại với **giá thường ngày** của chính sản phẩm đó (trung vị giá 30 ngày gần nhất). Thấp hơn từ 5% thì nghiêng về Nên mua, cao hơn từ 5% thì Nên chờ, rẻ hơn trên 40% thì Nên cẩn thận vì có thể là hàng giả hoặc niêm yết sai.
  - Sau đó xem thêm đánh giá: điểm trung bình thấp hoặc nhiều lời chê thì hạ lời khuyên xuống Nên cẩn thận.
  - Đây là quy tắc rõ ràng, không phải mô hình học máy, nên trang web luôn nêu được lý do. Sản phẩm có quá ít ngày giá thì hệ thống trả lời chưa đủ dữ liệu.

#### Câu 42: Cỗ máy thời gian có bị "nhìn trước tương lai" không? Chấm đúng sai thế nào?
- **Trả lời cốt lõi:**
  - Không. Với mỗi ngày, hàm `replay()` chỉ đưa vào các giá **đến hết ngày đó**. Có bài kiểm thử giữ nguyên quá khứ, thay đổi tương lai và xác nhận lời khuyên không đổi.
  - Lấy giá gần nhất trong khoảng 5 đến 7 ngày sau. **Nên mua** đúng khi giá sau đó không rẻ hơn quá 2%. **Nên chờ** đúng khi giá sau đó rẻ hơn trên 2%.
  - Con số luôn đứng cạnh mức **đoán bừa**, tức tỷ lệ đúng nếu ngày nào cũng nói câu đó: 84% so với 71%, và 52% so với 29%.

#### Câu 43: Tỷ lệ 84% có chứng minh hệ thống đúng ngoài thực tế không?
- **Trả lời cốt lõi:**
  - **Chưa.** Gần như toàn bộ lần chấm là trên giá mô phỏng do nhóm tạo ra, nên con số chỉ chứng minh cách tính chạy đúng và tốt hơn đoán bừa trên bộ dữ liệu đó.
  - Dữ liệu Tiki thật có 20 sản phẩm trong 27 ngày và giá ít thay đổi, chỉ chấm được 10 lần: Nên mua đúng 1/1, Nên chờ đúng 0/9. Trang web hiện riêng kết quả này. Muốn kết luận cần thu giá thật trong nhiều tháng.

#### Câu 44: Tìm tài khoản ảo bằng cách nào? Vì sao dùng MinHash LSH?
- **Trả lời cốt lõi:**
  - So từng cặp trong 16.159 đánh giá cần khoảng 130 triệu phép so. **MinHash LSH** của Spark gom các văn bản gần giống vào cùng nhóm băm, nên chỉ phải so các cặp có khả năng giống nhau.
  - Mỗi đánh giá từ 8 từ trở lên được tách thành các cặp từ liền nhau. Hai tài khoản được nối khi viết gần giống nhau trên cùng sản phẩm, cách nhau không quá 48 giờ, ở ít nhất 3 sản phẩm. Các tài khoản nối với nhau tạo thành nhóm từ 3 người trở lên.
  - Nhóm cài sẵn 50 tài khoản ảo trong dữ liệu mô phỏng: tìm lại đủ 50, không bắt nhầm. Kẻ gian viết mỗi câu một kiểu thì cách này có thể bỏ sót, nên trang web chỉ nói là **đáng ngờ**, không kết luận gian lận.

#### Câu 45: Trang Hỏi người đã mua có dùng ChatGPT hay mô hình ngôn ngữ không?
- **Trả lời cốt lõi:**
  - Không. Spark tách sẵn mỗi đánh giá thành từng ý khen hoặc chê và gắn chủ đề như pin, camera, nhiệt độ, giao hàng. Khi có câu hỏi, hệ thống tìm chủ đề hoặc từ khóa, **đếm số người** và **trích nguyên văn**.
  - Không ai nhắc tới thì trang trả lời "Chưa ai nhắc tới điều này". Đánh giá của nhóm tài khoản đáng ngờ bị loại trước khi đếm.
  - Giới hạn: danh sách chủ đề và từ chuyển ý được viết tay, nên câu mỉa mai hoặc cách nói lạ có thể bị hiểu sai.

#### Câu 46: Gộp dữ liệu thật và mô phỏng như vậy có làm sai kết quả không?
- **Trả lời cốt lõi:**
  - Hai nguồn vẫn nằm ở schema và bucket riêng, không trộn trong kho gốc. Chỉ bảng kết quả của ba chức năng mới (schema `shopping_insights`) đặt chung, và **mỗi dòng đều giữ nhãn nguồn**.
  - Người xem bấm một nút để chỉ xem dữ liệu thật hoặc chỉ xem mô phỏng, và tên sản phẩm nào cũng có chữ Thật hoặc Mô phỏng bên cạnh.
