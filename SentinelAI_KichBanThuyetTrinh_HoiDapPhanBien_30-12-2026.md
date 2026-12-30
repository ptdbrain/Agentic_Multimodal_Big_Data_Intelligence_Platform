# KỊCH BẢN THUYẾT TRÌNH CHI TIẾT & BỘ CÂU HỎI PHẢN BIỆN CHUYÊN SÂU — DỰ ÁN SENTINELAI
**Học phần:** Lưu trữ và xử lý dữ liệu lớn — Đại học Bách khoa Hà Nội  
**Bộ slide tương ứng:** `SentinelAI_Slide_BaoCao_30-12-2026.pptx` (19 trang tinh gọn, phông chữ Arial chuẩn trình chiếu)  
**Thời lượng thuyết trình chuẩn:** 15 – 16 phút (+ 10 – 15 phút hỏi đáp phản biện)  
**Nhóm thực hiện:** Phan Trọng Đạt · Phạm Triều Cường · Đinh Tiến Mạnh  

---

## PHẦN I. KỊCH BẢN THUYẾT TRÌNH CHI TIẾT TỪNG SLIDE (SLIDE 1 → SLIDE 19)

> **Gợi ý phân vai cho nhóm 3 thành viên (hoặc 1 người nói xuyên suốt):**
> - **Thành viên 1 (Slide 1 → Slide 6 — khoảng 4 phút):** bài toán, khó khăn của dữ liệu thô, nguồn dữ liệu, mục tiêu và 4 bước xử lý.
> - **Thành viên 2 (Slide 7 → Slide 13 — khoảng 8 phút):** kiến trúc, lý do chọn từng công nghệ, kỹ thuật xử lý dữ liệu lớn, xử lý theo lô, dữ liệu lỗi, xử lý theo luồng và phát hiện bất thường.
> - **Thành viên 3 (Slide 14 → Slide 19 — khoảng 4 phút):** giao diện, Cỗ máy thời gian, một ví dụ phân tích, kết quả và hướng mở rộng.
>
> **Cách nói về mỗi kỹ thuật:** luôn theo ba ý — **dùng thế nào, vì sao chọn, xử lý thực tế ra sao**. Chỉ nêu con số khi được hỏi; số liệu chi tiết nằm ở phần hỏi đáp phía sau.

---

### Slide 1 — Trang bìa (~30 giây)
- **Thao tác:** Mở slide đầu tiên, đứng hướng về hội đồng.
- **Lời thoại:**
  > "Em xin kính chào cô và các bạn. Hôm nay nhóm chúng em gồm Phan Trọng Đạt, Phạm Triều Cường và Đinh Tiến Mạnh xin phép được trình bày báo cáo đồ án học phần Lưu trữ và xử lý dữ liệu lớn với đề tài: **SentinelAI — Nền tảng dữ liệu lớn giám sát biến động giá và phân tích đánh giá sản phẩm trên sàn thương mại điện tử**."

---

### Slide 2 — Bài toán thực tế: biến động giá ảo và nhiễu đánh giá đa sàn (~45 giây)
- **Thao tác:** Chỉ đường giá tăng vọt rồi tụt xuống trên biểu đồ, sau đó lướt qua 3 thẻ bên phải.
- **Lời thoại:**
  > "Khi mua hàng trực tuyến, giá và đánh giá thay đổi rất nhanh, người mua khó tự kiểm chứng.
  >
  > Biểu đồ bên trái là **giá thật nhóm thu từ Tiki** của một mẫu iPhone. Giá đang ổn định thì tăng thêm 6,7 triệu, vài ngày sau lại hạ xuống. Ai chỉ nhìn giá đúng ngày hạ sẽ tưởng mình vừa được giảm rất sâu.
  >
  > Đánh giá cũng vậy: chỉ cần một đợt đánh giá 1 sao dồn dập trong thời gian ngắn là điểm trung bình đã bị kéo lệch."

---

### Slide 3 — Thách thức từ dữ liệu thương mại điện tử và 4 câu hỏi bài toán (~45 giây)
- **Thao tác:** Quét dọc cột đầu của bảng, sau đó chốt ở khung đỏ 4 câu hỏi dưới đáy.
- **Lời thoại:**
  > "Vì sao đây là bài toán dữ liệu lớn? Vì có đủ bốn khó khăn:
  > - **Khối lượng:** giá và đánh giá của rất nhiều sản phẩm được cộng dồn mỗi ngày, và phải giữ lịch sử thì mới so sánh được.
  > - **Tốc độ:** giá đổi trong ngày, đợt đánh giá xấu có thể đến chỉ trong một giờ.
  > - **Đa dạng:** mỗi nguồn một định dạng, có JSON, có trang web, có tệp bảng.
  > - **Độ tin cậy:** dữ liệu thiếu, trùng, sai và có thể chứa thông tin cá nhân.
  >
  > Từ đó nhóm đặt ra 4 câu hỏi mà hệ thống phải tự trả lời: giá có bất thường không, điểm có tụt đột ngột không, đánh giá có dồn dập không, và nhiều dấu hiệu có cùng bất thường một lúc không."

---

### Slide 4 — Nguồn dữ liệu đa dạng (~40 giây)
- **Thao tác:** Chỉ lần lượt 3 hàng dữ liệu, sau đó chỉ hộp thách thức kỹ thuật bên dưới.
- **Lời thoại:**
  > "Nhóm dùng ba nhóm nguồn: danh mục và giá sản phẩm, đánh giá của người mua, và bài viết công nghệ từ `tinhte.vn`.
  >
  > Dữ liệu **Tiki là thật**. Shopee và Lazada chặn thu thập tự động, nên phần đó là **dữ liệu mô phỏng** và luôn được ghi nhãn rõ ràng.
  >
  > Khi thu thập, chương trình kiểm tra `robots.txt`, gọi chậm có giãn cách, và tự dừng khi bị trang web chặn."

---

### Slide 5 — Mục tiêu và 5 năng lực cốt lõi của nền tảng SentinelAI (~35 giây)
- **Thao tác:** Chỉ lần lượt 3 thẻ hàng trên (`01`, `02`, `03`) và 2 thẻ hàng dưới (`04`, `05`).
- **Lời thoại:**
  > "Hệ thống có 5 năng lực chính:
  > - **01 — Thu thập** từ nhiều nguồn, ẩn danh người dùng ngay từ đầu.
  > - **02 — Lưu và xử lý theo ba tầng** Bronze, Silver, Gold bằng Kafka, MinIO và Spark.
  > - **03 — Phát hiện bất thường** bằng thống kê kết hợp học máy.
  > - **04 — Tìm kiếm tiếng Việt** và truy ngược mọi số liệu về tệp gốc.
  > - **05 — Cảnh báo giá tức thời** và giao diện tư vấn nên mua hay nên chờ."

---

### Slide 6 — Quy trình xử lý end-to-end 4 bước & Data Quality Gate (~45 giây)
- **Thao tác:** Chỉ theo chiều mũi tên `1 → 2 → 3 → 4`, rồi nhấn mạnh thanh "Kiểm soát chất lượng" bên dưới.
- **Lời thoại:**
  > *(Chuyển sang phần Kiến trúc & Xử lý)*
  > "Dữ liệu đi qua 4 bước. **Một, thu thập** và ẩn danh. **Hai, đưa vào Kafka** rồi lưu nguyên bản trên MinIO. **Ba, Spark làm sạch**, khử trùng, tổng hợp theo ngày rồi tìm bất thường. **Bốn, đưa sang PostgreSQL và Elasticsearch** để giao diện hiển thị.
  >
  > Trước khi công bố có một **chốt kiểm tra chất lượng**. Nếu quá nhiều dữ liệu sai hoặc trùng thì hệ thống dừng lại và giữ nguyên bản sạch của lần trước. Nhóm chọn cách này vì thà hiện số cũ mà đúng còn hơn số mới mà sai."

---

### Slide 7 — Kiến trúc tổng thể Medallion + Streaming (~1 phút)
- **Thao tác:** Chỉ từ cột nguồn bên trái → khối đỏ `Apache Kafka` → nhánh cam nét đứt lên `Spark Structured Streaming` → nhánh đen qua `MinIO` và `Spark Batch` → `PostgreSQL` → `Streamlit` và `Elasticsearch`.
- **Lời thoại:**
  > "Mọi dữ liệu đều đi qua **Kafka** trước, nên phần thu thập nhanh hay chậm không ảnh hưởng đến phần xử lý.
  >
  > Từ Kafka chia làm hai nhánh:
  > - **Nhánh tức thời, màu cam:** Spark Structured Streaming đọc thẳng từ Kafka, gom đánh giá theo từng phút và đưa ngay sang PostgreSQL.
  > - **Nhánh theo lô, ở giữa:** dữ liệu gốc lưu ở tầng **Bronze**, Spark làm sạch lên **Silver**, rồi tổng hợp theo ngày ở **Gold**.
  >
  > **Vì sao chia ba tầng?** Vì khi đổi cách làm sạch, nhóm chỉ cần chạy lại từ bản gốc ở Bronze mà không phải thu thập lại. **Vì sao cần cả hai nhánh?** Vì cảnh báo cần nhanh, còn thống kê theo ngày cần đủ và đúng.
  >
  > Các bước trong nhánh theo lô được **Airflow** gọi chạy theo lịch."

---

### Slide 8 — Các công nghệ: dùng thế nào, vì sao chọn (~1 phút 15 giây)
- **Thao tác:** Chỉ từng dòng, nói cột **vì sao chọn** là chính.
- **Lời thoại:**
  > "Slide này trả lời hai câu hỏi: dùng để làm gì, và vì sao chọn.
  > - **Kafka** nhận dữ liệu và giữ lại trên đĩa, nên nhiều chương trình cùng đọc được và khi lỗi thì đọc lại.
  > - **MinIO** lưu tệp lớn theo chuẩn S3, sau này chuyển lên đám mây không phải viết lại, và nhẹ hơn HDFS khi chạy trên một máy.
  > - **Spark Batch** làm sạch và tổng hợp, chia việc cho nhiều worker nên thêm máy là chạy được dữ liệu lớn hơn.
  > - **Spark Structured Streaming** xử lý tức thời, dùng lại chính cụm Spark đó nên không phải nuôi thêm một hệ thống như Flink.
  > - **PostgreSQL** cập nhật nhiều bảng trong một giao dịch: hoặc xong hết, hoặc giữ nguyên bản cũ.
  > - **Elasticsearch** tìm chữ trong đánh giá rất nhanh, gõ không dấu vẫn ra.
  > - **Airflow** chỉ làm một việc là gọi các bước chạy đúng lịch, đúng thứ tự. **Streamlit** làm giao diện bằng Python."

---

### Slide 9 — Kỹ thuật xử lý dữ liệu lớn theo 3V (~1 phút 15 giây)
- **Thao tác:** Đi theo từng hàng ngang `01 → 02 → 03`: tên kỹ thuật, cách dùng, rồi lý do và thực tế.
- **Lời thoại:**
  > "Nhóm giải quyết ba đặc trưng chính của dữ liệu lớn như sau:
  > - **Khối lượng — Parquet và Spark.** Bản gốc lưu JSON, bản sạch lưu Parquet là định dạng theo cột: cần cột nào chỉ đọc cột đó, nên nhanh và gọn hơn. Spark chia dữ liệu thành nhiều phần để các worker cùng tính. Nhóm đã chạy trọn đường ống với một triệu đánh giá tự sinh mà không tràn bộ nhớ.
  > - **Tốc độ — Kafka và Spark Streaming.** Kafka chia luồng theo mã sản phẩm, nhờ vậy các tin của cùng một sản phẩm luôn đúng thứ tự. Khi dữ liệu đến dồn dập, Kafka giữ lại để phần xử lý đọc dần. Kết quả lên kho sau vài giây.
  > - **Đa dạng — chuẩn hóa về một dạng chung.** Dữ liệu từ JSON, trang web hay tệp CSV đều được đưa về một cấu trúc thống nhất, rồi Spark đổi giá về số, đổi giờ về UTC. Giá trị gốc vẫn được giữ bên cạnh để đối chiếu.
  >
  > Tất cả chạy bằng Docker trên một laptop, tức là **giả lập một cụm nhiều máy**."

---

### Slide 10 — Xử lý theo lô bằng Spark: từ dữ liệu thô đến bảng tổng hợp (~1 phút 15 giây)
- **Thao tác:** Lướt dãy 5 hộp từ trái sang phải, rồi nói kỹ 4 thẻ bên dưới.
- **Lời thoại:**
  > "Đây là phần xử lý chính. Spark làm 4 bước:
  > 1. **Đổi về cùng một chuẩn.** Giá có chỗ viết '19.990.000 VNĐ', có chỗ viết '$1,299.99'. Spark đổi tất cả về số, đổi giờ về UTC, ô trống để là `null` chứ không điền số 0.
  > 2. **Tách bản lỗi.** Mỗi dòng được kiểm tra riêng. Dòng sai bị tách sang vùng cách ly kèm lý do, các dòng khác vẫn chạy tiếp.
  > 3. **Khử trùng.** Mỗi ngày thu lại một lần nên cùng một đánh giá xuất hiện nhiều lần. Spark dùng hàm cửa sổ `row_number()` để xếp các bản cùng mã theo giờ nhận và chỉ giữ bản mới nhất, sau đó so tiếp với dữ liệu Silver đã có.
  > 4. **Kiểm tra rồi mới công bố.** Số bản đi vào phải bằng số bản lỗi cộng bản trùng cộng bản mới, thiếu một bản là dừng. Kết quả được ghi vào thư mục nháp, đếm lại đủ rồi mới đưa ra dùng.
  >
  > Sau đó Spark tính sẵn bốn bảng theo ngày: sản phẩm, thương hiệu, ngành hàng và giá. **Vì sao tính sẵn?** Để mỗi lần mở web không phải cộng lại từ đầu."

---

### Slide 11 — Dữ liệu lỗi: phát hiện ở đâu, xử lý thế nào? (~1 phút)
- **Thao tác:** Chỉ dải trên cùng nói cách mô phỏng, lướt cột "Loại lỗi" và "Cách xử lý" trong bảng, rồi dừng ở ba thẻ bên dưới.
- **Lời thoại:**
  > "Slide này trả lời câu hỏi: dữ liệu lỗi thì hệ thống làm gì?
  >
  > Dữ liệu mô phỏng được sinh bằng chương trình, và nhóm **cố ý cài sẵn lỗi**. Vì biết trước đã cài bao nhiêu lỗi, nhóm so được kết quả với đáp án.
  >
  > Lỗi bị chặn ở hai nơi. **Khi đọc Kafka**, tin hỏng hoặc sai quy tắc, ví dụ 9,5 sao, được tách sang Dead-Letter Queue. **Khi Spark làm sạch**, dòng có ngày giờ không đọc được bị tách sang vùng cách ly, bản trùng bị loại, còn giá viết nhiều kiểu được đổi về số.
  >
  > Kết quả: toàn bộ **120 bản lỗi cài sẵn** đều được tách đúng. Với **Tiki thật**, vấn đề chính là thu lặp mỗi ngày: nhận 5.592 lượt đánh giá, lọc trùng còn 264.
  >
  > **Vì sao tách lỗi ra chứ không xóa?** Vì còn giữ bản gốc và lý do lỗi thì mới sửa và nạp lại được."

---

### Slide 12 — Xử lý luồng tức thời và 4 chốt chặn bảo vệ dữ liệu (~1 phút)
- **Thao tác:** Chỉ biểu đồ cột bên trái để giải thích "gom theo phút", sau đó nói 4 chốt chặn `01` → `04` bên phải.
- **Lời thoại:**
  > "Song song với xử lý theo lô, Spark Streaming đọc thẳng từ Kafka và **gom đánh giá theo từng phút**, như ba cột trên biểu đồ. Mỗi lần giá đổi, hệ thống cũng so ngay với lịch sử giá để báo khi giảm sốc.
  >
  > Tin có thể đến muộn do mạng, nên Spark chờ thêm tối đa 10 phút, gọi là **watermark**. **Vì sao chỉ 10 phút?** Chờ càng lâu thì càng tốn bộ nhớ, mà tin nào trễ hơn thì nhánh theo lô vẫn tính lại đủ.
  >
  > Để không mất và không tính trùng, nhóm dùng 4 chốt chặn:
  > - **Mã SHA-256 cho mỗi bản tin:** cùng nội dung thì cùng mã, gửi lại nhiều lần vẫn nhận ra.
  > - **Cất xong mới báo đã nhận:** chỉ báo Kafka 'đã đọc' sau khi tệp nằm an toàn trên MinIO, mất kết nối thì đọc lại từ chỗ dừng.
  > - **Tính ở vùng nháp trước:** người dùng không bao giờ thấy số đang tính dở.
  > - **Khóa ghi:** mỗi lúc chỉ một chương trình được cập nhật kho."

---

### Slide 13 — Phát hiện bất thường bằng Thống kê & Học máy (~1 phút 15 giây)
- **Thao tác:** Chỉ lần lượt 3 thẻ phía trên, nói ý nghĩa trước rồi mới chỉ công thức, sau đó chuyển xuống thẻ **Isolation Forest**.
- **Lời thoại:**
  > "Từ dữ liệu sạch, hệ thống tìm bất thường bằng 4 phương pháp:
  > - **Sụt điểm đánh giá:** lấy điểm trung bình 7 ngày trước trừ đi điểm hôm nay. So với chính sản phẩm đó, nên sản phẩm vốn điểm thấp không bị báo nhầm.
  > - **Biến động giá:** dùng Z-score, tức là giá hôm nay lệch bao nhiêu lần so với mức dao động thường ngày. Nhóm **loại ngày đang xét khỏi trung bình**, vì nếu tính cả nó thì giá sốc sẽ tự che chính mình. IQR được thêm vào vì ít bị vài đợt khuyến mãi cũ kéo lệch.
  > - **Đánh giá dồn dập:** đếm theo từng giờ, vì đợt tấn công rất ngắn, xem theo ngày sẽ bị pha loãng.
  > - **Isolation Forest:** nhìn cùng lúc 5 dấu hiệu của một ngày. Thuật toán chia dữ liệu bằng các cây ngẫu nhiên; điểm nào khác thường thì bị tách ra sớm.
  >
  > **Vì sao cần cả hai loại?** Thống kê nói rõ được lý do cảnh báo. Isolation Forest nhìn được nhiều dấu hiệu cùng lúc và không cần dữ liệu gán nhãn, thứ mà nhóm không có."

---

### Slide 14 — Giao diện: mở lên là biết nên mua hay nên chờ (~45 giây)
- **Thao tác:** *(Chuyển sang phần Demo & Đánh giá)* Chỉ 2 màn hình lớn hàng trên, rồi lướt 4 màn hình hàng dưới.
- **Lời thoại:**
  > "Phần demo bắt đầu từ câu hỏi của người mua: sản phẩm này nên mua ngay hay nên chờ?
  > - **Trang chủ** chia sẵn ba nhóm: Đáng mua lúc này, Nên chờ giá xuống và Dấu hiệu đáng ngờ.
  > - **Tư vấn mua hàng** cho lời khuyên kèm lý do, lịch sử giá và so sánh nơi bán.
  > - **Bốn màn hình hàng dưới** là phần nền phía sau: cảnh báo, tìm kiếm tiếng Việt, truy vết về tệp gốc và quy trình xử lý.
  >
  > Các màn hình này dùng dữ liệu mô phỏng và trên trang luôn có nhãn ghi rõ điều đó."

---

### Slide 15 — Cỗ máy thời gian: lời khuyên có đúng không? (~40 giây)
- **Thao tác:** Chỉ ba bước ở bên phải, sau đó chỉ ô `Nên chờ` và ô `Khuyên đúng` trên ảnh.
- **Lời thoại:**
  > "**Cỗ máy thời gian** giúp người dùng kiểm tra xem lời khuyên của hệ thống có đáng tin không. Người dùng chọn một sản phẩm và một ngày đã qua. Hệ thống chỉ xem giá đến ngày đó, đưa ra lời khuyên, rồi so với giá những ngày sau.
  >
  > Trong ví dụ, ngày 26/10 hệ thống khuyên **Nên chờ**. Bảy ngày sau giá giảm 31%, nên lời khuyên này đúng. Đây là sản phẩm mô phỏng, và trang web hiện cả những lần khuyên sai.
  >
  > **Vì sao dùng quy tắc thay vì học máy?** Vì người mua cần biết lý do, và quy tắc so với giá thường ngày thì ai cũng hiểu được."
- **Nếu hội đồng hỏi tỷ lệ khuyên đúng hoặc cách chấm:** xem Câu 40 và Câu 41.

---

### Slide 16 — Ví dụ phân tích: bốn dấu hiệu cùng chỉ vào một ngày (~45 giây)
- **Thao tác:** Chỉ ba cột đỏ cùng ngày `21/12` trên ba biểu đồ, rồi chỉ 4 thẻ cảnh báo bên dưới.
- **Lời thoại:**
  > "Đây là một kịch bản mô phỏng để thấy các phương pháp phối hợp với nhau.
  >
  > Trong cùng ngày 21/12, số đánh giá vọt lên, điểm trung bình rớt mạnh và giá bán giảm sâu, rồi hôm sau trở lại như cũ. Mỗi phương pháp thống kê bắt được một dấu hiệu, còn Isolation Forest thấy cả ba cùng lệch một lúc nên chấm ngày này bất thường nhất.
  >
  > Với người mua, bài học là: thấy giá rẻ bất thường thì xem lịch sử giá và đánh giá gần đây trước khi đặt hàng."

---

### Slide 17 — Kết quả đạt được, giới hạn và hướng mở rộng (~1 phút)
- **Thao tác:** Quét bảng 3 mục tiêu phía trên, sau đó nói 3 hộp bên dưới theo thứ tự: đã kiểm chứng, giới hạn, hướng phát triển.
- **Lời thoại:**
  > "Tổng kết lại, nhóm đã hoàn thành ba mục tiêu: thu thập đa nguồn có bảo vệ thông tin cá nhân; lưu trữ và xử lý dữ liệu lớn theo lô lẫn theo luồng; phát hiện bất thường và đưa ra lời khuyên cho người mua.
  >
  > Nhóm kiểm chứng bằng cách viết kiểm thử tự động cho từng bước, và so kết quả của Spark với một bản đối chứng viết bằng Pandas.
  >
  > Nhóm cũng nói rõ **giới hạn**: hệ thống mới chạy trên một laptop, chưa thử trên nhiều máy thật; dữ liệu Tiki thật còn ít nên phần lớn kết quả dựa trên dữ liệu mô phỏng.
  >
  > Hướng tiếp theo là thu giá thật trong nhiều tháng, tự ghép cùng một mẫu sản phẩm giữa các sàn, và thêm yếu tố mùa vụ cho mô hình."

---

### Slide 18 & Slide 19 — Phân công công việc & Lời cảm ơn (~20 giây)
- **Thao tác:** Lướt nhanh bảng phân công ở Slide 18 rồi chuyển sang Slide 19 kết thúc.
- **Lời thoại:**
  > "Slide 18 là phân công công việc của 3 thành viên. Hệ thống đang chạy sẵn trên máy để demo trực tiếp. Nhóm chúng em xin chân thành cảm ơn cô và các bạn đã lắng nghe, rất mong nhận được các câu hỏi và góp ý ạ!"

---

## KỊCH BẢN DEMO TRỰC TIẾP TRÊN HỆ THỐNG (4 – 5 PHÚT)

### Chuẩn bị trước khi vào phòng
- Chạy `./demo_truc_tiep.sh status`: mọi dòng phải báo sẵn sàng, và mục 1 đến 3 phải có đường dẫn. Trang nào ghi CHƯA CÓ nghĩa là máy đang chạy bản web cũ.
- Mở sẵn trang chủ `http://127.0.0.1:18502` và một cửa sổ dòng lệnh. Số liệu trên web có thể lớn hơn trong tài liệu một chút, vì hệ thống vẫn chạy tiếp.

### Bước 1 — Người mua mở trang chủ (~30 giây)
- **Thao tác:** Chỉ ba danh sách Đáng mua lúc này, Nên chờ giá xuống, Dấu hiệu đáng ngờ, rồi bấm vào một sản phẩm.
- **Lời nói:** "Người mua không cần đọc biểu đồ. Trang chủ nói ngay món nào nên mua, món nào nên chờ, và vì sao."

### Bước 2 — Tư vấn mua hàng (~40 giây)
- **Thao tác:** Chọn "Tai nghe Apple AirPods Pro 2 USB-C (Bản Tiêu chuẩn)", nơi bán Tiki. Chỉ lời khuyên, các lý do, lịch sử giá và bảng so sánh nơi bán.
- **Lời nói:** "Giá đang rẻ hơn 20% so với thường ngày và người mua chấm 4,5 sao, nên hệ thống khuyên Nên mua. Lời khuyên nào cũng có lý do đi kèm."

### Bước 3 — Cỗ máy thời gian (~40 giây)
- **Thao tác:** Mở trang Cỗ máy thời gian, chọn một dòng ở mục Khuyên đúng, rồi một dòng ở mục Khuyên sai.
- **Lời nói:** "Hệ thống quay về ngày này, chỉ được nhìn phần nét liền. Phần nét đứt là chuyện xảy ra sau đó. Chúng em để cả những lần khuyên sai."

### Bước 4 — Dữ liệu lỗi đi đâu? (~1 phút)
- **Thao tác:** Vào mục Nguồn dữ liệu, chọn "Mô phỏng Tiki, Shopee, Lazada". Mở Quản trị → Quy trình xử lý, chỉ năm bước và nhánh "Đã tách riêng: 120".
- **Lời nói:** "24.684 bản ghi đi vào, 24.564 bản dùng được. 120 bản sai số sao bị tách riêng ngay khi đọc Kafka, không bị xóa, nên vẫn sửa và nạp lại được."

### Bước 5 — Truy ngược về dữ liệu gốc (~1 phút)
- **Thao tác:** Chạy `./demo_truc_tiep.sh verify` để tìm "pin" và truy vết về đúng tệp gốc trên MinIO kèm mã SHA-256. Muốn xem kết quả Spark của Cỗ máy thời gian thì chạy thêm `./demo_truc_tiep.sh insights`.
- **Lời nói:** "Số liệu trong kho truy ngược được về tệp dữ liệu gốc, và mã SHA-256 cho biết tệp có bị sửa hay không."

### Nếu còn thời gian hoặc được hỏi về dữ liệu tức thời
- Chạy `./demo_truc_tiep.sh stream`: gửi 3 đánh giá và 1 mức giá giảm sâu vào Kafka, chờ khoảng nửa phút để thấy Spark Streaming và webhook cập nhật. Lệnh này thêm dữ liệu mô phỏng thật sự vào hệ thống, nên chỉ chạy khi cần.
- Muốn mở đúng dữ liệu dùng cho slide 14 và 16: vào mục Nguồn dữ liệu ở cuối thanh bên trái, chọn "Mô phỏng Tiki, Shopee, Lazada". Trang Xử lý trực tuyến cần nguồn "Mô phỏng cơ bản".

---

## TRẢ LỜI NHANH 3 CÂU GIẢNG VIÊN ĐÃ HỎI

### 1. Dữ liệu mô phỏng thế nào, thực nghiệm ra sao, lỗi có nhiều không, xử lý thế nào?
- **Mô phỏng thế nào:** nhóm viết chương trình sinh sản phẩm, giá và đánh giá theo ngày, dùng số khởi tạo (seed) cố định nên chạy lại ra đúng dữ liệu đó. Trong đó cài sẵn bản lỗi, bản trùng và vài đợt giá, đánh giá bất thường. Dữ liệu này luôn có nhãn "Mô phỏng".
- **Thực nghiệm thế nào:** cho dữ liệu chạy qua đúng đường Kafka → MinIO → Spark → PostgreSQL rồi so với đáp án đã biết. Theo lô: 10.000, 100.000 và 1 triệu đánh giá, mỗi mốc 3 lần. Theo luồng: 50, 200 và 500 sự kiện mỗi giây.
- **Lỗi có nhiều không:** bộ 324 sản phẩm có 120 bản lỗi trên 24.684 bản (0,5%). Bộ đo tải cài nhiều hơn: 5% lỗi và 3% trùng.
- **Xử lý thế nào:** tách bản lỗi ra chỗ riêng kèm lý do, không xóa, rồi so số lượng. Kết quả tách đúng 120/120; lô 1 triệu tách 50.000 bản lỗi, bỏ 30.000 bản trùng, giữ đúng 920.000.
- **Nói thẳng giới hạn:** lỗi mô phỏng là lỗi nhóm nghĩ ra, dữ liệu ngoài đời có thể có kiểu lỗi khác.

### 2. Hệ thống thiết kế trên thiết bị nào, mấy thiết bị?
- **Một thiết bị:** một laptop AMD Ryzen 7 8845HS, 16 luồng, 30 GB RAM.
- Trên máy đó, nhóm dùng Docker, mỗi dịch vụ chạy trong một container riêng. Spark có 1 master và 2 worker, Kafka có 1 broker. Đây là **giả lập một cụm trên một máy**, chưa phải nhiều máy thật.
- Vì các dịch vụ nói chuyện qua mạng nên có thể đưa sang nhiều máy, nhưng phải cấu hình lại và nhóm chưa thử trên nhiều máy thật.

### 3. Dữ liệu có dạng gì, có lỗi gì, phát hiện và sửa thế nào?
- **Dạng dữ liệu:** Tiki trả về JSON; bài viết tinhte.vn là HTML; hệ thống nạp thêm được tệp CSV, JSONL, Parquet. Bản gốc lưu JSON, bản sạch lưu Parquet.
- **Điểm sao sai (−1 hoặc 9,5 sao), giá âm, thiếu mã:** bị phát hiện khi đọc Kafka, nhờ so với quy tắc của từng loại dữ liệu → tách sang Dead-Letter Queue.
- **Tin hỏng, không đọc được:** bị phát hiện khi giải mã từng tin → tách sang Dead-Letter Queue, các tin khác vẫn chạy tiếp.
- **Ngày giờ không đọc được, giá bằng 0:** Spark kiểm tra từng dòng → tách sang vùng cách ly kèm lý do.
- **Bản trùng do thu lặp mỗi ngày:** Spark so theo mã → giữ một bản. Với Tiki thật, 5.592 lượt đánh giá còn 264.
- **Giá, ngày giờ viết nhiều kiểu:** Spark đổi giá về số, đổi giờ về UTC và vẫn giữ giá trị gốc để đối chiếu.
- **Thiếu giá trị, ví dụ 9 trên 20 sản phẩm Tiki chưa có điểm sao:** để trống, không điền số 0, vì 0 sẽ làm sai trung bình.
- **Sửa thế nào:** đổi định dạng thì hệ thống tự làm. Giá trị sai thì hệ thống **không tự đoán**; người vận hành sửa rồi nạp lại bằng `scripts/replay_dlq.py`. Nếu dưới 90% dữ liệu hợp lệ hoặc trên 5% bị trùng trong một lô thì hệ thống dừng, web vẫn dùng dữ liệu sạch của lần trước.

---

## TRA NHANH: VÌ SAO CHỌN KỸ THUẬT NÀY?

> Mỗi mục có hai ý để trả lời trong khoảng 15 giây: **vì sao chọn** và **đánh đổi**. Nêu luôn cái giá phải trả thì câu trả lời đáng tin hơn. Cần nói sâu hơn thì xem câu ghi trong ngoặc.

### Nền tảng

- **Kafka, thay vì ghi thẳng vào cơ sở dữ liệu hoặc dùng RabbitMQ (Câu 1, 23)**
  - Vì sao chọn: nhận dữ liệu dồn dập mà không làm nghẽn kho; phần ghi Bronze và phần xử lý tức thời cùng đọc một luồng mà không giành tin của nhau; giữ tin lại nên đọc lại được khi lỗi.
  - Đánh đổi: thêm một dịch vụ phải vận hành. Hiện chỉ có một broker nên chưa chịu được hỏng máy.
- **Kafka chế độ KRaft**
  - Vì sao chọn: bỏ được ZooKeeper, bớt một dịch vụ và bớt RAM.
  - Đánh đổi: trên một máy, broker kiêm luôn vai trò điều khiển; cụm lớn nên tách riêng.
- **MinIO, thay vì HDFS (Câu 2)**
  - Vì sao chọn: dùng chuẩn S3, tách nơi lưu khỏi nơi tính, không cần dựng NameNode và DataNode.
  - Đánh đổi: đổi tên thư mục không tức thời như ổ đĩa thường, nên nhóm phải ghi qua thư mục nháp rồi mới đưa ra dùng (Câu 26).
- **Ba tầng Bronze, Silver, Gold (Câu 2, 20)**
  - Vì sao chọn: giữ bản gốc để chạy lại; bản sạch và bản tổng hợp tách riêng nên dễ tìm chỗ sai.
  - Đánh đổi: cùng một dữ liệu được lưu nhiều lần, tốn thêm ổ đĩa.
- **Parquet nén Snappy, thay vì CSV hoặc JSON (Câu 22)**
  - Vì sao chọn: chỉ đọc cột cần dùng, có kiểu dữ liệu rõ ràng, nén và giải nén nhanh.
  - Đánh đổi: không mở xem trực tiếp bằng trình soạn thảo. Snappy nén ít hơn gzip nhưng đọc nhanh hơn.
- **Spark, thay vì chỉ dùng Pandas (Câu 35, 38)**
  - Vì sao chọn: chia việc cho nhiều máy và dùng chung cho cả lô lẫn luồng. Nhóm đã chạy thử đến 1 triệu đánh giá tự sinh.
  - Đánh đổi: với 324 sản phẩm thì Pandas cũng đủ và khởi động nhanh hơn. Nhóm chọn Spark cho lúc dữ liệu lớn lên.
- **Spark Structured Streaming, thay vì Flink (Câu 3)**
  - Vì sao chọn: dùng lại kiến thức và cụm Spark đang có; độ trễ vài giây là đủ cho bài toán này.
  - Đánh đổi: Flink có thể phản ứng nhanh hơn, nhưng phải nuôi thêm một cụm riêng.
- **PostgreSQL, thay vì MongoDB hoặc Cassandra (Câu 1, 8)**
  - Vì sao chọn: bảng Gold đã gọn, có quan hệ rõ, và cần cập nhật nhiều bảng trong một giao dịch.
  - Đánh đổi: không hợp để chứa hàng triệu bản ghi thô; phần đó để MinIO giữ.
- **Elasticsearch, thay vì LIKE trong SQL (Câu 21)**
  - Vì sao chọn: tra ngược từ chữ ra đánh giá nên không phải quét cả bảng; bỏ dấu tiếng Việt nên gõ không dấu vẫn tìm được.
  - Đánh đổi: tốn RAM và phải đồng bộ từ PostgreSQL. Chưa tách từ ghép tiếng Việt.
- **Airflow, thay vì cron (Câu 16)**
  - Dùng thế nào: gọi lần lượt các bước thu thập, Spark, kiểm tra và công bố theo lịch mỗi ngày. Airflow chỉ gọi chạy, không tự xử lý dữ liệu.
  - Vì sao chọn: biết bước nào xong, bước nào lỗi; cron thì không biết.
  - Nếu được hỏi vì sao đang dừng: đợt thu theo lịch kéo dài từ 20/11 đến 16/12/2026, thu xong thì nhóm dừng Airflow, các dịch vụ còn lại vẫn chạy.
- **Docker Compose, thay vì Kubernetes (Câu 17)**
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
- **Chốt chất lượng 90% hợp lệ và 5% trùng (Câu 24)**
  - Vì sao chọn: thà hiện dữ liệu cũ mà đúng còn hơn dữ liệu mới mà sai.
  - Đánh đổi: hai ngưỡng do nhóm đặt và chỉnh được trong cấu hình; đặt quá chặt thì hay phải dừng.
- **Khóa Advisory Lock và mức đọc REPEATABLE READ (Câu 8, 36)**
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
- **Tự viết Isolation Forest bằng NumPy (Câu 33)**
  - Vì sao chọn: bảng tổng hợp ngày chỉ có 7.557 dòng, một tiến trình là đủ, và nhóm giải thích được từng bước.
  - Đánh đổi: phần này không chạy phân tán. Dữ liệu lớn hơn nhiều thì cần chuyển sang bản chạy trên Spark.
- **Quy tắc so với trung vị 30 ngày để tư vấn (Câu 39)**
  - Vì sao chọn: trung vị không bị vài ngày giá lạ kéo lệch, và luôn nêu được lý do cho người mua.
  - Đánh đổi: không dự báo được giá tương lai, nên nhóm làm Cỗ máy thời gian để kiểm tra lại lời khuyên.

---

## PHẦN II. BỘ 42 CÂU HỎI & TRẢ LỜI PHẢN BIỆN CHUYÊN SÂU (TỪ CƠ BẢN ĐẾN NÂNG CAO VỀ XỬ LÝ HỆ THỐNG)

### Nhóm A — Kiến trúc Big Data, 3V & Lý do lựa chọn công nghệ

#### Câu 1: Tại sao nhóm phải dựng cả Kafka + MinIO + Spark + PostgreSQL + Elasticsearch mà không cho Crawler ghi thẳng vào PostgreSQL rồi truy vấn luôn?
- **Trả lời cốt lõi (ngắn gọn, đúng bản chất Big Data):**
  1. **Chống nghẽn cổ chai & tách rời tốc độ (Decoupling Velocity):** Khi thu thập đồng thời nhiều sàn hoặc khi có đợt bùng phát hàng trăm sự kiện/giây, nếu ghi thẳng vào PostgreSQL sẽ gây khóa bảng (lock contention) và nếu DB bảo trì thì dữ liệu thu được sẽ bị mất. **Kafka** đóng vai trò bộ đệm phân tán chịu tải 479–500 bản/giây và cho phép đọc lại (replay) bất cứ lúc nào.
  2. **Lưu trữ nguyên bản giá rẻ & xử lý hàng triệu dòng (Volume & Reproducibility):** PostgreSQL không phù hợp để lưu hàng triệu JSON/HTML thô và chạy quét toàn bảng tính toán lại lịch sử nhiều lần. **MinIO (Data Lake)** lưu dữ liệu phân tầng **Bronze (JSON gốc bất biến) – Silver/Gold (Parquet nén cột Snappy)**, còn **Apache Spark** đọc song song theo cột và tính toán phân tán không làm ảnh hưởng tới người dùng đang xem Dashboard.
  3. **Chuyên biệt hóa tầng phục vụ (Polyglot Persistence):** **PostgreSQL 16** mạnh về giao dịch ACID trên các bảng chỉ số tổng hợp ngày, trong khi **Elasticsearch 8.13** dùng chỉ mục đảo (Inverted Index) giúp tìm kiếm từ khóa tiếng Việt như `"pin"` trên 14.520 đánh giá trong vài đến vài chục mili-giây mà không cần `LIKE '%pin%'` quét toàn bảng SQL.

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
  - Hệ thống đã đo kiểm thực tế trên cụm Docker đầy đủ với 2 bài đo tải, dùng dữ liệu tự sinh:
    1. **Đo tải Batch đến 1 triệu đánh giá:** Các mức 10.000, 100.000 và **1.000.000 đánh giá** đều chạy đạt 3/3 lần trên cụm container giới hạn tài nguyên. Mốc 1 triệu mất khoảng **19,5 phút** mỗi lần và lưu đúng **920.000 đánh giá sạch** (đã loại 3% trùng, 5% lỗi cài sẵn), đỉnh RAM toàn cụm **10,76 GiB**, **0 lần bị OOM**.
    2. **Đo tải Streaming 500 bản ghi/giây:** Chạy ổn định ở các mức 50, 200 và **500 sự kiện/giây** qua Kafka & Spark Structured Streaming (337.289 bản ghi ACK khớp 100% với PostgreSQL ở đỉnh RAM 7,76 GiB).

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

#### Câu 16: Nếu đang chạy pipeline giữa chừng (ví dụ xong Silver nhưng lỗi khi đang ghi Gold) thì hệ thống khôi phục thế nào?
- **Trả lời cốt lõi:**
  - Mỗi lượt chạy đăng ký một khóa độc quyền trong bảng `pipeline_run_lease` và ghi dấu vết từng bước đã hoàn thành có xác minh vào `manifest.json`.
  - Nếu gãy ở bước Gold, khóa `pipeline_run_lease` **được giữ lại có chủ đích (fail-closed)** để ngăn lượt chạy ngày hôm sau đè lên trạng thái dở dang, trong khi Dashboard vẫn tiếp tục phục vụ phiên sạch trước đó bình thường.
  - Người vận hành dùng công cụ hai bước `recover_pipeline.py plan-recovery` (sinh kế hoạch kèm mã băm SHA-256) và `recover_pipeline.py resume` (hoặc `abort`) để chạy tiếp từ đúng chặng bị gãy mà không phải thu thập hay chạy lại Silver từ đầu.

#### Câu 17: Nếu mở rộng hệ thống này lên môi trường doanh nghiệp giám sát 100.000 sản phẩm 24/7 trên nhiều sàn thì kiến trúc hiện tại có đáp ứng được không, cần nâng cấp những gì?
- **Trả lời cốt lõi:**
  - **Kiến trúc cốt lõi giữ nguyên 100%** vì ngay từ đầu nhóm đã thiết kế chuẩn phân tán: Kafka đã chia phân vùng theo `product_id`, Spark tính toán không trạng thái (stateless) tách rời khỏi Object Storage chuẩn S3 (MinIO Data Lake), và cấu hình dataset quản lý tập trung qua `DatasetRegistry`.
  - **Khi lên 100.000 sản phẩm chỉ cần mở rộng cấu hình triển khai:**
    1. Chuyển từ Docker Compose 1 máy lên cụm nhiều máy chủ (Kubernetes / cụm máy chủ hoạt động 24/7): tăng số Kafka broker lên 3 node (nhân bản `RF=3`), tăng số `spark-worker` ngang theo tải và dùng MinIO phân tán nhiều ổ đĩa hoặc AWS S3.
    2. Bổ sung tầng liên kết mã sản phẩm giữa các sàn (*Cross-Platform Entity Resolution*) để tự động nhóm cùng một mẫu điện thoại đang bán trên cả Tiki, Shopee, Lazada vào chung một định danh chuẩn khi so sánh chênh lệch giá.

---

### Nhóm F — Giải thích trực diện bản chất dữ liệu, luồng xử lý (8 câu hỏi trọng tâm khi bảo vệ)

#### Câu 18: Dữ liệu của nhóm đa dạng như thế nào mà khẳng định hệ thống giải quyết bài toán Variety?
- **Trả lời cốt lõi:**
  - Tính đa dạng (**Variety**) trong SentinelAI không chỉ nằm ở tên đuôi tệp mà thể hiện ở **3 tầng khác biệt thực tế** khiến một trình đọc cố định hay một bảng SQL đơn lẻ không thể nạp thẳng được:
    1. **Đa dạng cấu trúc và định dạng vật lý (5 kiểu đầu vào):**
       - **Dữ liệu bán cấu trúc (JSON / JSONL lồng nhau):** Hồ sơ sản phẩm, biến động giá theo phiên và luồng đánh giá người dùng từ 3 sàn TMĐT (`Tiki`, `Shopee`, `Lazada`) với các trường tùy chọn khác nhau giữa từng ngành hàng.
       - **Dữ liệu phi cấu trúc (HTML & JSON-LD trang web):** **938 bài viết công nghệ** thu thập từ `tinhte.vn`, trong đó nội dung nằm lẫn trong cây thẻ HTML DOM cần bóc tách tiêu đề, văn bản thân bài dài, tác giả, liên kết gốc và ngày xuất bản.
       - **Dữ liệu có cấu trúc dạng bảng (CSV & Parquet):** Bộ nạp tệp đọc được cả hai định dạng này để đưa dữ liệu có sẵn vào hệ thống. Nguồn chạy theo lịch hiện nay là JSON và HTML.
    2. **Đa dạng quy ước biểu diễn, đơn vị tiền tệ và múi giờ (Semantic Variety):**
       - Ngay cùng một khái niệm *"giá bán"*, dữ liệu thô xuất hiện dưới nhiều dạng: số nguyên `25990000`, chuỗi tiếng Việt dùng dấu chấm ngăn cách hàng nghìn `"19.990.000 VNĐ"`, chuỗi quốc tế đảo dấu phẩy/chấm `"$1,299.99"` hoặc `"1.299,50 €"`, và có thể khác đơn vị tiền tệ (hệ thống bắt buộc gắn cột `currency` và không cộng gộp hai đơn vị tiền khác nhau).
       - Cùng khái niệm *"thời gian sự kiện"*, các nguồn trả về cả chuỗi ISO-8601 có lệch múi giờ (`+07:00`), Unix timestamp tính bằng giây (`1727000000`) hoặc mili-giây (`1727000000000`), định dạng `dd/MM/yyyy HH:mm:ss` hoặc khuyết giờ quan sát. Tên thương hiệu cũng viết không đồng nhất (`"mi"`, `"Xiaomi"`, `"samsung electronics"`).
    3. **Đa dạng mô hình truy vấn khai thác:** Hệ thống phải phục vụ đồng thời cả tính toán số học/Học máy trên chuỗi thời gian (giá, điểm sao, sản lượng) lẫn truy vấn ngôn ngữ tự nhiên tiếng Việt trên văn bản tự do (nhận xét sản phẩm, bài báo công nghệ).

#### Câu 19: Dữ liệu trong hệ thống được thu thập thế nào, lấy ở đâu — thu liên tục tự động hay tải tệp có sẵn về?
- **Trả lời cốt lõi (trình bày minh bạch đúng 2 cơ chế thực tế đang chạy trong hệ thống):**
  - Hệ thống kết hợp **2 phương thức thu nhận dữ liệu** tương ứng với mục đích thực tế của từng nguồn, và gắn nhãn nguồn gốc (`source_group`, `acquisition_method`) rạch ròi ngay từ đầu vào để người dùng có thể lọc riêng trên thanh bên của Dashboard:
    1. **Thu thập tự động định kỳ trực tiếp từ Internet theo lịch Cron hằng ngày (Scheduled Live Crawling):**
       - **Sàn Tiki (`tiki.vn`):** Trình thu thập gọi HTTP tới API sản phẩm và đánh giá công khai của Tiki theo lịch **09:00 sáng hằng ngày**, tuân thủ nghiêm `robots.txt`, giới hạn tần suất (`rate-limit`) và tự dừng an toàn nếu gặp mã chặn `403/429` (đã thu thực tế qua 18 chu kỳ lịch với 20 sản phẩm theo dõi thật, 264 đánh giá, 522 mức giá ngày).
       - **Trang tin công nghệ (`tinhte.vn`):** Trình thu thập HTML chạy định kỳ lúc **10:00 sáng hằng ngày** tuân thủ `robots.txt`, đã tích lũy **938 bài viết công nghệ thật** qua 24/24 chu kỳ hoàn tất.
    2. **Luồng phát sự kiện mô phỏng đa sàn & Streaming liên tục 24/7 (`sim-marketplace` & `simulation`):**
       - Do Shopee và Lazada áp dụng cơ chế khóa chống bot và CAPTCHA động (việc cố tình bẻ khóa là vi phạm quy tắc thu thập dữ liệu), để kiểm chứng trọn vẹn bài toán giám sát đa sàn quy mô **324 sản phẩm** (**108 sản phẩm/sàn × 3 sàn Tiki, Shopee, Lazada**, 14.640 đánh giá chứa 120 bản ghi lỗi và các tình huống nâng giá ảo/review bombing) cùng **luồng sự kiện bắn liên tục theo giây vào Kafka** cho Spark Structured Streaming chạy trực tiếp, nhóm xây dựng trình phát sự kiện gắn nhãn rõ `source_group = "simulation"`, `acquisition_method = "generated"`.

#### Câu 20: Hệ thống phân tầng dữ liệu như thế nào? Ý nghĩa cụ thể của từng tầng là gì?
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
       - Các bảng Gold và danh mục sạch được xuất bản đồng bộ trọn gói trong 1 giao dịch ACID sang PostgreSQL (phục vụ biểu đồ, KPI, Data Lineage) và lập chỉ mục sang Elasticsearch (phục vụ tìm kiếm văn bản tiếng Việt).

#### Câu 21: "Tìm kiếm toàn văn" (Full-Text Search) tức là sao? Nó khác gì câu lệnh `WHERE LIKE '%từ_khóa%'` trong SQL thông thường?
- **Trả lời cốt lõi:**
  - Nếu tìm từ khóa `"pin"` bằng SQL `WHERE review_text LIKE '%pin%'`: cơ sở dữ liệu quan hệ phải **quét tuần tự từng dòng từ đầu đến cuối bảng (Full Table Scan)**, so khớp chuỗi ký tự cứng nhắc (gõ không dấu `"sac nhanh"` không ra `"sạc nhanh"`), và **không biết xếp hạng mức độ liên quan** (một bài đánh giá nhắc chữ `"pin"` 5 lần cũng bị xếp ngang một câu chỉ lướt qua 1 lần). Khi dữ liệu lên hàng triệu văn bản sẽ gây nghẽn nặng.
  - **Tìm kiếm toàn văn (Full-Text Search) trên Elasticsearch 8.13** giải quyết triệt để bằng cấu trúc **Chỉ mục đảo (Inverted Index)** — giống hệt trang tra cứu thuật ngữ ở cuối sách:
    1. **Tách từ và chuẩn hóa ngôn ngữ lúc nạp (`sentinel_text` analyzer):** Mỗi câu nhận xét hay bài báo được tách thành các từ đơn (*tokens*), đưa hết về chữ thường (`lowercase`) và chuẩn hóa dấu tiếng Việt (`asciifolding`).
    2. **Lập bảng tra ngược `Từ khóa → Danh sách mã tài liệu`:** Thay vì lưu *"Đánh giá #1 chứa những chữ gì"*, Elasticsearch lập bảng *"Từ `pin` nằm ở các đánh giá `[#1, #8, #19, ...]`"*. Khi người dùng gõ `"pin"` trên trang `/search`, Elasticsearch nhảy thẳng tới mục từ `"pin"` lấy ra đúng **2.233 kết quả trong ~38 ms** mà không cần quét qua 14.520 dòng.
    3. **Tìm đồng thời nhiều trường (`multi_match`) & Chấm điểm độ liên quan (BM25):** Truy vấn quét cùng lúc trên cả tên sản phẩm, tiêu đề đánh giá, nội dung nhận xét và thân bài báo, tự động chấm điểm ưu tiên các văn bản khớp sát nghĩa nhất và hỗ trợ phân trang sâu tốc độ cao bằng con trỏ `search_after`.

#### Câu 22: Tại sao ở tầng Silver và Gold lại lưu định dạng Parquet nén cột mà không lưu CSV hay JSON luôn cho đơn giản?
- **Trả lời cốt lõi:**
  - JSON phù hợp ở tầng Bronze để giữ nguyên bản cấu trúc động, nhưng từ tầng Silver/Gold trở đi dùng **Parquet lưu trữ hướng cột (Columnar Storage) nén Snappy** mang lại **4 lợi thế vượt trội cho Big Data**:
    1. **Chỉ đọc đúng cột cần tính toán (Column Pruning — giảm 80–90% lượng đọc đĩa):** CSV và JSON lưu dữ liệu **theo từng hàng ngang**, nên dù Spark chỉ cần tính điểm sao trung bình `AVG(rating)` theo ngày, máy vẫn phải đọc toàn bộ cột văn bản `review_text` rất nặng của mọi dòng lên bộ nhớ. Parquet xếp dữ liệu **theo từng cột dọc tách rời**, nên Spark chỉ đọc đúng 2 cột `review_date` và `rating`, bỏ qua hoàn toàn 18 cột còn lại.
    2. **Nén dung lượng cực tốt nhờ dữ liệu cùng cột đồng nhất:** Các giá trị nằm cạnh nhau trong cùng một cột có cùng kiểu và lặp lại rất nhiều (ví dụ cột `currency` lặp chữ `"VND"`, cột `brand` chỉ có 15 thương hiệu, cột `rating` chỉ từ `1` đến `5`). Parquet áp dụng mã hóa từ điển (*Dictionary Encoding*) và *Run-Length Encoding* kèm nén **Snappy** tốc độ giải nén rất nhanh. Thực tế đo trên Data Lake của hệ thống: tầng **Bronze JSON chiếm tới 80,5% tổng dung lượng**, trong khi cả hai tầng **Silver + Gold Parquet cộng lại chỉ chiếm chưa tới 20% dung lượng**!
    3. **Bỏ qua nhanh các khối dữ liệu không thỏa điều kiện lọc (Predicate Pushdown):** Phần đầu/cuối mỗi khối (*Row Group*) của tệp Parquet lưu sẵn giá trị `min`, `max` của từng cột. Khi lọc dữ liệu 7 ngày gần nhất, khối nào có `max(date)` cũ hơn mốc lọc sẽ bị Spark **bỏ qua ngay lập tức mà không cần đọc hay giải nén**.
    4. **Gắn cứng kiểu dữ liệu nhị phân ngay trong tệp (Self-describing Schema):** Giữ chính xác kiểu `double`, `int64`, `timestamp UTC`, không tốn CPU đoán kiểu hay lỗi ép kiểu chuỗi như CSV.

#### Câu 23: "Đệm sự kiện qua Kafka" nghĩa là như thế nào và giải quyết vấn đề gì?
- **Trả lời cốt lõi:**
  - Trong thực tế thương mại điện tử, **nhịp độ dữ liệu sinh ra ở đầu vào và tốc độ xử lý ở đầu ra không bao giờ bằng nhau**: lúc cao điểm Flash Sale, tấn công *review bombing* hoặc nạp lô lớn, đầu vào có thể bắn lên **500 bản ghi/giây**, trong khi phía sau Spark đang bận tính toán Học máy hoặc PostgreSQL đang cập nhật giao dịch. Nếu nối trực tiếp `Trình thu thập → Spark / Database`, bên nhận quá tải sẽ làm treo kết nối và rơi mất dữ liệu ngay.
  - **Đệm sự kiện qua Apache Kafka** là đặt một **tầng nhật ký lưu đĩa bền vững, tốc độ cao (Durable Commit Log)** đứng làm vùng đệm giảm xóc ở giữa:
    1. **Đầu thu thập (Producer) ghi nối đuôi cực nhanh rồi giải phóng ngay:** Các tiến trình thu thập chỉ việc đóng gói bản ghi thành bản tin JSON chuẩn và đẩy nối đuôi vào các phân vùng (chia theo `product_id`) trên Kafka (`acks=all`). Kafka ghi tuần tự xuống đĩa với thông lượng hàng trăm đến hàng nghìn bản ghi/giây mà không bắt trình thu thập phải đợi Spark làm sạch xong.
    2. **Giữ hộ dữ liệu an toàn theo thứ tự vị trí `offset`:** Toàn bộ sự kiện nằm an toàn trên đĩa của Kafka theo thứ tự `offset = 0, 1, 2, ...` kể cả khi container Spark hay Database phía sau tạm dừng bảo trì hoặc khởi động lại.
    3. **Đầu xử lý (Consumer) kéo dữ liệu theo đúng sức chịu tải của mình:** Spark và tiến trình nạp Bronze chủ động kéo (`poll`) từng lô vừa sức ra xử lý; khi nào ghi xuống MinIO Data Lake thành công 100% mới báo lại cho Kafka lưu vị trí `offset` đã đọc (`commit`). Nhờ bộ đệm này, hệ thống chịu được các cú sốc lưu lượng đột biến mà **không mất tin và không nghẽn cổ chai**.

#### Câu 24: Ngưỡng bảo vệ tầng phục vụ (Data Quality Gate) hoạt động cụ thể thế nào? Khi gặp lỗi và "dừng ngay" xong thì hệ thống làm gì tiếp theo?
- **Trả lời cốt lõi:**
  - **1. Cơ chế chặn bảo vệ tự động (`SparkDataQualityEvaluator.check_dq_gate`):**
    Sau khi Spark chuẩn hóa xong tầng Silver và **trước khi** xây tầng Gold/xuất bản sang PostgreSQL, **Data Quality Gate** kiểm tra 3 ngưỡng bắt buộc: **tỷ lệ bản ghi hợp lệ `dq_score >= 90%`**, **tỷ lệ trùng lặp trong lô `<= 5%`** và **tỷ lệ thiếu trường bắt buộc `<= 10%`**. Nếu vi phạm (ví dụ trang nguồn đổi giao diện làm 30% sản phẩm bị khuyết giá, `dq_score` còn 70%), hệ thống lập tức ném `DataQualityGateError` để **dừng ngay bước ghi Gold và bước cập nhật kho phục vụ**.
  - **2. Bốn việc diễn ra ngay sau khi pipeline dừng (hệ thống không bị "chết đứng" mà vận hành theo quy trình Fail-Closed an toàn):**
    - **Thứ nhất — Giao diện người dùng vẫn hoạt động bình thường 100%:** Nhờ cơ chế quản lý phiên `serving_generation`, PostgreSQL, Elasticsearch và 15 trang Streamlit **vẫn tiếp tục phục vụ phiên dữ liệu sạch liền trước đó**; người dùng không bao giờ bị gián đoạn hay nhìn thấy dữ liệu rác/rỗng trên Dashboard.
    - **Thứ hai — Cô lập toàn bộ dữ liệu lỗi kèm lý do để chẩn đoán:** Các bản ghi hỏng đã được tách riêng vào `silver/quarantine/` (gắn cột `quarantine_reason` chỉ rõ lỗi sai miền giá, sai sao hay thiếu khóa) và `bronze/dead-letter/`, đồng thời bảng `pipeline_run_lease` giữ khóa trạng thái lỗi để ngăn lượt chạy tự động kế tiếp ghi đè mù quáng lên sự cố chưa xử lý.
    - **Thứ ba — Ghi lại lý do dừng:** lượt chạy được đánh dấu lỗi kèm điểm chất lượng đo được, nên người vận hành biết dừng ở bước nào và vì sao.
    - **Thứ tư — Sửa lỗi, phát lại bản ghi cách ly và chạy tiếp từ đúng điểm dừng (Replay & Resume):** Người vận hành kiểm tra mẫu lỗi trong vùng `quarantine`, cập nhật quy tắc bóc tách (nếu sàn đổi cấu trúc API) hoặc chạy `scripts/replay_dlq.py` để sửa và nạp lại dữ liệu bị cách ly, sau đó dùng công cụ khôi phục `scripts/recover_pipeline.py plan-recovery` → `recover_pipeline.py resume` để mở khóa an toàn và chạy tiếp pipeline từ đúng chặng bị dừng mà không phải thu thập lại từ đầu.

#### Câu 25: Hệ thống phân biệt và điều phối như thế nào để cùng một nguồn dữ liệu đi qua được cả 2 luồng song song (Batch theo lô và Streaming thời gian thực) mà không tranh mất tin hay ghi đè nhau?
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

---

### Nhóm G — Câu hỏi khó chuyên sâu về Cơ chế Xử lý Dữ liệu lớn, Lưu trữ S3 & Streaming nâng cao

#### Câu 26: Trên Object Storage chuẩn S3 (MinIO), thao tác đổi tên thư mục không phải là nguyên tử như ổ đĩa POSIX. Tại sao dùng `df.write.mode("overwrite").parquet(...)` mặc định của Spark rất nguy hiểm, và mô-đun `SafeParquetIO` của nhóm đã xử lý thế nào?
- **Trả lời cốt lõi:**
  - **Bản chất rủi ro trên S3/MinIO:** Trên hệ thống lưu trữ đối tượng S3, không có khái niệm thư mục vật lý mà chỉ có tiền tố đường dẫn (`key prefix`), nên việc đổi tên hay ghi đè một thư mục Parquet gồm nhiều tệp `part-*.parquet` thực chất là chuỗi lệnh xóa tệp cũ và chép từng tệp mới. Nếu dùng `mode("overwrite")` mặc định của Spark mà job bị rớt mạng giữa chừng — hoặc nguy hiểm hơn là MinIO nghẽn mạng tạm thời lúc Spark đang đọc bảng Silver cũ để hợp nhất — Spark có thể xóa trắng bảng đích hiện có hoặc ghi đè bằng một tập dữ liệu cụt một nửa.
  - **Cách hệ thống xử lý trong `spark/storage_safe.py` (`SafeParquetIO`):**
    1. **Phân biệt rạch ròi "bảng chưa từng tồn tại" với "lỗi kết nối/đọc S3" (`read_parquet_safely`):** Trước khi đọc bảng Silver cũ, hệ thống gọi trực tiếp Hadoop FileSystem (`fs.exists(p)`) và kiểm tra mở tệp thực tế (`df.rdd.isEmpty()`). Nếu bảng đã tồn tại nhưng đọc bị lỗi mạng hay hỏng schema, pipeline **dừng khẩn cấp ngay lập tức** chứ tuyệt đối không coi đó là bảng mới để khởi tạo đè làm mất lịch sử.
    2. **Quy trình xuất bản 4 bước có bản sao lưu đối soát dòng và tự động khôi phục (`publish_parquet_atomic`):**
       - *Bước 1:* Ghi toàn bộ dữ liệu mới vào thư mục nháp `<target>__staging_<uid>`.
       - *Bước 2:* Đọc ngược lại thư mục nháp để đếm xác nhận `actual_staged_count == expected_count` (sai lệch dù 1 dòng sẽ hủy thư mục nháp ngay, không chạm vào bảng đích).
       - *Bước 3:* Nếu bảng đích đã có dữ liệu, sao chép nguyên vẹn sang `<target>__backup_<uid>` (chế độ không xóa gốc) và đếm kiểm chứng bản sao lưu khớp 100% số dòng (`backup_verified = True`), sau đó mới xóa bảng đích cũ và đưa `staging` vào vị trí `target`.
       - *Bước 4 (Tự động Rollback khi gặp sự cố):* Nếu quá trình chuyển `staging → target` gặp lỗi mạng giữa chừng, khối khôi phục tự động xóa phần ghi dở ở `target` và đưa bản `__backup_<uid>` trở lại nguyên trạng; trường hợp xấu nhất cả mạng S3 đứt hẳn trong lúc khôi phục thì hệ thống giữ nguyên không xóa thư mục `__backup_<uid>` và ném `ParquetPublishError(recovery_required=True)` kèm đường dẫn đầy đủ để không bao giờ mất dữ liệu.

#### Câu 27: Khi chuẩn hóa giá bán đa nguồn trong `EntityNormalizer`, làm sao hệ thống phân biệt chính xác `"19.990.000 VNĐ"`, `"$1,299.99"`, `"1.299,50 €"` và `"25.5"` mà không vô tình sửa sai các chuỗi hỏng như `"12-34"` hay `"1,2,3"` thành con số sai? Nếu dữ liệu bị trộn lẫn cả `VND` và `USD` thì sao?
- **Trả lời cốt lõi:**
  - Đây là bẫy làm sai lệch số liệu rất phổ biến nếu chỉ dùng lệnh xóa ký tự không phải chữ số (`re.sub(r"\D", "", s)` sẽ biến `"12-34"` thành `1234` và biến `"19.99"` thành `1999`). Trong `spark/etl/normalizer.py` và `SparkGoldBuilder`, nhóm xử lý qua **3 lớp kiểm soát chặt**:
    1. **Kiểm tra ngữ pháp số tiền bằng biểu thức chính quy trước khi ép kiểu (`PRICE_TEXT_PATTERN`):** Chuỗi đầu vào bắt buộc phải khớp hoàn toàn ngữ pháp số tiền hợp lệ. Mọi chuỗi sai ngữ pháp (`"12-34"`, `"1,2,3"`, `"1e"`, `"++10"`, `"Infinity"`) đều bị từ chối chuẩn hóa (giữ giá trị số là `NULL`, ghi mã lỗi vào `normalization_errors`, giữ nguyên bằng chứng gốc ở cột `price_raw` và chuyển sang `quarantine`).
    2. **Giải thuật phân giải dấu chấm (`.`) và dấu phẩy (`,`) theo 3 ngữ cảnh quốc tế:**
       - *Xuất hiện cả `.` và `,`:* Dấu nào đứng ở vị trí sau cùng (`rfind`) là dấu ngăn cách phần thập phân (`"$1,299.99"` có dấu chấm đứng sau → `1299.99`; `"1.299,50 €"` có dấu phẩy đứng sau → `1299.5`).
       - *Chỉ xuất hiện dấu `,`:* Nếu có đúng 1 dấu phẩy và theo sau là 1–2 chữ số (`"1299,50"`) thì hiểu là dấu thập phân; nếu phân nhóm 3 chữ số (`"1,000,000"`) thì hiểu là phân tách hàng nghìn.
       - *Chỉ xuất hiện dấu `.`:* Nếu có nhiều dấu chấm (`"19.990.000"`) hoặc nhóm đúng 3 chữ số kiểu tiền Việt (`"25.000"` với phần trước $\le 3$ chữ số) thì bỏ dấu phân tách hàng nghìn; còn lại (`"25.5"`, `"19.99"`) giữ nguyên là số thập phân.
    3. **Cấm cộng gộp khác đơn vị tiền tệ (`require_single_currency`):** Trước khi tính trung bình hay độ lệch chuẩn giá ở tầng Gold, hàm `require_single_currency()` kiểm tra tính đồng nhất của cột `currency`; nếu một tập sản phẩm bị trộn lẫn hai đơn vị tiền tệ (ví dụ lẫn `VND` với `USD` hoặc thiếu mã tiền tệ), Spark chủ động báo lỗi chặn tổng hợp thay vì tính ra một mức "giá trung bình" vô nghĩa về mặt kinh tế.

#### Câu 28: Khi thu thập lặp lại nhiều ngày, cùng một `review_id` hoặc một bài báo `article_id` có thể xuất hiện lại nhiều lần. Hệ thống phân biệt thế nào giữa "bản ghi bị gửi trùng", "bài viết được tác giả cập nhật nội dung mới" và trường hợp hai bản ghi trùng giờ thu nhận?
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

#### Câu 29: Trong Spark Structured Streaming, khi dùng cửa sổ trượt (ví dụ cửa sổ 5 phút trượt mỗi 1 phút), một đánh giá sẽ xuất hiện trong 5 cửa sổ liên tiếp. Hệ thống làm thế nào để không đếm trùng bản tin lỗi mạng, và nếu đang ghi PostgreSQL trong `foreachBatch` mà đứt kết nối giữa chừng thì xử lý sao?
- **Trả lời cốt lõi:**
  - **1. Vị trí đặt bước khử trùng có trạng thái (`dropDuplicatesWithinWatermark`):**
    Trong `SparkStreamingJob`, phép khử trùng theo khóa chính `(source_group, review_id)` được đặt **ngay sau `withWatermark("event_time", "10 minutes")` và đứng TRƯỚC phép chia cửa sổ `groupBy(F.window(...))`**. Nhờ thứ tự này, nếu mạng gửi lặp một `review_id` 3 lần thì 2 bản lặp bị loại bỏ ngay ở tầng sự kiện gốc; sau đó bản duy nhất hợp lệ mới được chiếu vào các khung cửa sổ. Khi cần đối soát tổng sản lượng không giao nhau trên Dashboard, hệ thống dùng cửa sổ lật (*Tumbling Window 1 phút*) giúp tổng lượt đánh giá trên luồng khớp tuyệt đối **14.520 / 14.520** với luồng Batch.
  - **2. Cơ chế chống nhân đôi số liệu khi `foreachBatch` thử lại sau lỗi SQL:**
    Trong Spark Structured Streaming, trạng thái offset của micro-batch thứ `batch_id` chỉ được chốt vào thư mục `checkpointLocation` trên MinIO sau khi hàm `foreachBatch` kết thúc không lỗi. Nếu đang ghi vào PostgreSQL ở `batch_id = 42` mà DB ngắt kết nối, khi chạy lại Spark sẽ phát lại đúng `batch_id = 42`. Sink SQL của nhóm gói cả lệnh ghi dữ liệu cửa sổ `stream_windows` lẫn lệnh ghi dấu tiến độ `stream_batches` vào **chung một giao dịch ACID** với câu lệnh `UPSERT` trên khóa chính `(dataset_id, generation, window_start, window_end, product_id)`, đảm bảo **ghi chống trùng lặp (idempotent)**: phát lại cùng một `batch_id` bao nhiêu lần cũng không bao giờ cộng dồn sai số đếm.

#### Câu 30: Dữ liệu thật của nhóm chỉ khoảng 1.700 bản ghi, vậy dựa vào đâu để nói hệ thống xử lý được dữ liệu lớn?
- **Trả lời cốt lõi:**
  - Đúng là dữ liệu thật còn ít: 20 sản phẩm, 264 đánh giá, 522 mức giá từ Tiki và 938 bài viết từ `tinhte.vn`. Nhóm thu chậm và ít để tuân thủ `robots.txt` và giới hạn truy cập, còn Shopee và Lazada chặn thu tự động nên nhóm không cố vượt qua.
  - Vì vậy nhóm tách hai việc:
    1. **Dữ liệu thật** dùng để chứng minh hệ thống thu, làm sạch và hiển thị đúng dữ liệu ngoài đời.
    2. **Dữ liệu tự sinh** dùng để đo tải: 1 triệu đánh giá mỗi lượt theo lô và 500 sự kiện mỗi giây theo luồng (xem Câu 4).
  - Dữ liệu đo tải đi qua đúng đường ống Kafka → MinIO → Spark → PostgreSQL như dữ liệu thật, và nhóm cài sẵn 3% bản trùng, 5% bản lỗi để kiểm tra hệ thống có lọc đúng không.
  - **Giới hạn cần nói thẳng:** kết quả này chứng minh năng lực xử lý trên một máy, chưa chứng minh hệ thống đã vận hành với hàng triệu bản ghi thật mỗi ngày.

#### Câu 31: Trên luồng cảnh báo giá thời gian thực (`serving/price_stream.py`), hệ thống làm thế nào để chống rò rỉ dữ liệu tương lai (*Lookahead Bias*), chống bắn nhầm cảnh báo khi nạp lại dữ liệu cũ, và đảm bảo gửi Webhook không bị mất hay gửi đúp?
- **Trả lời cốt lõi:**
  - Luồng cảnh báo giá tức thời được thiết kế chặt chẽ qua **3 chốt kỹ thuật**:
    1. **Chặn lệch đồng hồ tương lai và lọc bản tin lịch sử (`MAX_CLOCK_SKEW` & `ALERT_MAX_AGE`):**
       - Nếu bản tin giá có thời điểm `observed_at` đi trước đồng hồ kiểm tra quá **2 phút** $\rightarrow$ từ chối đánh giá, gắn trạng thái `future_timestamp`.
       - Nếu bản tin cũ hơn **1 giờ** so với thời điểm hiện tại hoặc mang nhãn `acquisition_method = "snapshot_replay"` $\rightarrow$ hệ thống vẫn ghi nhận vào bảng lịch sử giá `price_stream_observations` để làm dày đường nền, nhưng gắn kết quả `historical_observation` và **không sinh cảnh báo làm phiền người vận hành**.
    2. **Đường nền thống kê chỉ dựa trên dữ liệu quá khứ đã đóng (Strict Causal Baseline):**
       Khi chấm điểm Z-score và IQR cho một mức giá mới vào ngày $d$, câu truy vấn SQL chỉ lấy lịch sử giá của đúng bộ khóa `(dataset_id, product_id, seller, currency)` trong các ngày đã khép kín **nhỏ hơn hẳn ngày $d$** (`observed_at >= d - price_days AND observed_at < d`). Tuyệt đối không lấy dữ liệu của ngày tương lai và không trộn giá của nhà bán khác vào cùng một đường nền.
    3. **Gửi Webhook qua mẫu `Transactional Outbox` kèm khóa `Idempotency-Key` (`serving/notifications.py`):**
       Consumer đọc Kafka không gọi HTTP ra ngoài trực tiếp (tránh treo luồng Kafka khi đầu nhận webhook chập chờn) mà ghi bản tin cảnh báo vào bảng `alert_notifications` trong cùng giao dịch SQL lưu trạng thái offset `(partition_id, kafka_offset, payload_sha256)`. Tiến trình `alert-worker` độc lập quét các cảnh báo chưa gửi (`attempts < 5`), gửi `POST` kèm header `Idempotency-Key: <notification_id>` để đầu nhận chống trùng lặp và đánh dấu `delivered_at` ngay khi thành công (thực tế đạt **1.519 / 1.519 webhook** thành công).

#### Câu 32: Khi chạy các đợt Batch ngày hôm sau làm bảng Silver và Gold trên MinIO được cập nhật sang dữ liệu mới, tại sao chức năng `Truy vết dữ liệu (Data Lineage)` vẫn đối soát khớp được mã băm SHA-256 của phiên đang phục vụ mà không bị lỗi lệch tệp?
- **Trả lời cốt lõi:**
  - Nhóm giải quyết bài toán này trong `serving/lineage.py` và `serving/lake.py` bằng **2 cơ chế bảo toàn bằng chứng**:
    1. **Đóng băng bản chụp bất biến theo từng phiên xuất bản (`serving_snapshots/<run_hash>/`):**
       Ngay trước khi xuất bản một phiên `generation` sang PostgreSQL, hàm `_archive_reference()` sao chép toàn bộ các tệp Parquet Silver và Gold tham gia tạo nên phiên đó sang khu vực bất biến riêng `silver/serving_snapshots/<sha256(run_id)>/...` và `gold/serving_snapshots/<sha256(run_id)>/...`, kiểm tra lại kích thước byte + mã SHA-256 khớp tuyệt đối rồi mới ghi biên lai vào bảng `publication_lineage` (đồng thời kế thừa lũy tiến danh sách tệp Bronze bất biến qua `_inherit_bronze`). Vì vậy, các job Spark ngày hôm sau có ghi bảng `silver/reviews` mới cũng không bao giờ chạm vào bản chụp của phiên đã đóng dấu!
    2. **Xác thực luồng byte chống đánh tráo tệp ngay lúc đọc (`DatasetLake.verified_file`):**
       Khi người dùng bấm *"Kiểm tra bằng chứng"*, hệ thống không đọc trực tiếp tệp trên mạng đưa lên giao diện ngay, mà tải luồng byte từ MinIO vào một tệp tạm riêng tư (`TemporaryFile`), vừa tải từng khối 1 MB vừa tính lại SHA-256 và kiểm soát cứng dung lượng byte. Chỉ khi đọc hết tệp mà **cả số byte lẫn mã SHA-256 trùng khớp 100%** với biên lai trong SQL thì hệ thống mới tua về đầu tệp (`seek(0)`) để đối soát bản ghi — nếu tệp trên MinIO bị ai đó sửa dù chỉ 1 byte, hệ thống lập tức hủy đọc và từ chối hiển thị dữ liệu chưa xác thực.

---

### Nhóm H — Câu hỏi khó về Thuật toán Học máy, Thống kê mẫu nhỏ & Đồng bộ Phân tán

#### Câu 33: Trong mã nguồn Học máy `Isolation Forest` (`analytics/anomaly/ml_anomaly.py`), tại sao nhóm không dùng chuẩn hóa `StandardScaler (Mean / Std)` thông thường mà phải dùng `Median / IQR` kết hợp `log1p`, và làm sao tránh việc mô hình báo nhầm một ngày "sản phẩm bán đắt hàng, toàn khen 5 sao" là bất thường?
- **Trả lời cốt lõi:**
  - Trong `ml_anomaly.py`, nhóm phải xử lý **3 đặc thù thực tế của dữ liệu thương mại điện tử** để mô hình Học máy chạy chính xác:
    1. **Chống méo thang đo do phân phối đuôi dài bằng `log1p` và `Median / IQR` theo từng sản phẩm:**
       Sản lượng đánh giá trên sàn TMĐT tuân theo phân phối lệch phải rất mạnh (ngày thường 1–3 lượt, ngày chiến dịch vọt lên hàng chục lượt; sản phẩm hot gấp hàng chục lần sản phẩm ngách). Nếu dùng `Mean` và `Std` toàn cục, chính các điểm cực đoan sẽ kéo độ lệch chuẩn phình to và làm lu mờ bất thường ở các sản phẩm quy mô vừa. Do đó, nhóm lấy `_log_volume = ln(1 + review_count)`, tính độ sụt sao và độ lệch giá so với **trung vị lịch sử của riêng chính sản phẩm đó** (`groupby("product_id").transform("median")`), sau đó co giãn 5 đặc trưng bằng `(X - median) / (Q75 - Q25)` để ngoại lai không thể làm hỏng bộ chuẩn hóa.
    2. **Hiệu chỉnh chính xác độ sâu nút lá chưa phân tách hết và cố định tính tái lập:**
       Khi một nhánh cây chạm ngưỡng chiều cao tối đa $\lceil \log_2 \psi \rceil = 8$ (với $\psi = 256$) mà nút lá vẫn còn $m > 1$ điểm dữ liệu, thuật toán cộng bù chính xác độ dài đường đi kỳ vọng của cây nhị phân $c(m) = 2H(m-1) - \frac{2(m-1)}{m}$ vào độ sâu thực nghiệm, kết hợp bộ sinh số ngẫu nhiên độc lập `np.random.default_rng(seed=42)` trên 100 cây để kết quả chấm điểm tái lập nhất quán 100% giữa các lần chạy kiểm toán.
    3. **Chốt lọc định hướng rủi ro (`has_risk_signal`) để loại bỏ "ngoại lai tích cực":**
       Về mặt toán học, `Isolation Forest` cô lập mọi điểm nằm xa đám đông ở **cả hai đầu tốt và xấu** — một ngày sản phẩm bán rất chạy, nhận toàn đánh giá 5 sao và giá giữ nguyên cũng nằm tách biệt khỏi cụm ngày thường nên có điểm $s(x, \psi)$ cao! Để hệ thống chỉ báo động các sự cố cần can thiệp, sau ngưỡng $s(x, \psi) \ge 0,72$, thuật toán kiểm tra thêm điều kiện định hướng rủi ro (`_rating_drop >= 0.40` sao, hoặc tỷ lệ chê `_neg_ratio >= 35%`, hoặc biến động giá `_price_dev >= 12%`, hoặc lưu lượng đột biến `_vol_ratio >= 3.0`), giúp loại bỏ triệt để báo động giả trên các ngày tăng trưởng tích cực.

#### Câu 34: Với bài toán thiên lệch cỡ mẫu nhỏ (*Small-Sample Bias*) — ví dụ một sản phẩm mới chỉ có đúng 1 đánh giá 5 sao so với sản phẩm chủ lực có 400 đánh giá trung bình 4,8 sao — tầng Gold tính xếp hạng, độ lệch chuẩn và kiểm định bất thường như thế nào?
- **Trả lời cốt lõi:**
  - Hệ thống kiểm soát chặt cỡ mẫu ở cả **3 khâu tính toán** trong `SparkGoldBuilder` và các bộ phát hiện:
    1. **Lưu tường minh cỡ mẫu hợp lệ (`rating_sample_size`) và điểm trung bình có trọng số (`weighted_avg_rating`):** Tầng Gold không chỉ xuất `avg_rating` mà luôn đi kèm `rating_sample_size` và `weighted_avg_rating` để bảng xếp hạng thương hiệu/ngành hàng không bị thống trị ảo bởi các mặt hàng mới chỉ có 1–2 lượt chấm 5 sao.
    2. **Quy ước toán học chặt chẽ khi cỡ mẫu $n = 1$:** Độ lệch chuẩn mẫu (`stddev_samp`, mẫu số $n - 1$) tại ngày chỉ có đúng 1 đánh giá là không xác định về mặt thống kê — hệ thống giữ chính xác `rating_std = NULL` (khác hoàn toàn với `rating_std = 0.0` khi có từ 2 đánh giá trở lên cùng cho một mức điểm!). Đồng thời mọi phép làm tròn giá và điểm sao trên cả Spark lẫn Pandas đều thống nhất chuẩn `ROUND_HALF_UP`.
    3. **Ngưỡng cỡ mẫu tối thiểu trước khi phát cảnh báo bất thường:** Bộ phát hiện tụt điểm `RATING_DROP` yêu cầu ngày đang xét phải có ít nhất $n_t \ge 3$ đánh giá, bộ `REVIEW_BOMBING` yêu cầu $N_{1h} \ge 5$ đánh giá/giờ, và `Isolation Forest` yêu cầu tập quan sát đủ `min_samples` mới kích hoạt nhằm triệt tiêu nhiễu ngẫu nhiên khi mẫu quá ít.

#### Câu 35: Hệ thống có cả mã nguồn xử lý phân tán trên PySpark JVM lẫn mã nguồn xử lý Python/Pandas cho chế độ kiểm thử nhanh. Làm thế nào nhóm đảm bảo hai nhánh mã nguồn này không cho ra hai kết quả khác nhau ở các trường hợp biên?
- **Trả lời cốt lõi:**
  - Nhóm áp dụng phương pháp **Kiểm thử đối chứng hai động cơ độc lập (Differential / Dual-Engine Contract Testing)** ngay trong bộ kiểm thử tự động (`test_normalization_contract.py`, `test_gold_engine_contract.py`, `test_required_schema_validation.py`, `test_statistical_sample_contract.py`):
    - Cùng một tập dữ liệu kiểm thử chứa đầy đủ các ca biên hóc búa nhất (chuỗi giá `"+Infinity"`, số âm `"-10"`, định dạng châu Âu `"1.299,50 €"`, mốc thời gian lệch múi giờ qua nửa đêm, sản phẩm chỉ có giá danh mục không có lịch sử giá ngày, sản phẩm thiếu hoàn toàn giá, lô dữ liệu rỗng) được tham số hóa chạy qua **cả engine Pandas (`unit`) lẫn engine Apache Spark 3.5 JVM thật (`spark`)**.
    - Bài test ép so khớp từng cột, từng chữ số làm tròn, từng trạng thái `NULL` và từng danh sách mã lỗi `normalization_errors` giữa hai engine. Bất kỳ sự khác biệt nhỏ nào về hành vi ép kiểu giữa Python và Spark SQL đều bị phát hiện và sửa ngay từ khâu phát triển.

#### Câu 36: Khi chạy đồng thời cả pipeline theo lô, Spark Streaming, `search-worker`, `alert-worker` và công cụ sao lưu `backup`, hệ thống đồng bộ hóa truy cập như thế nào để không xảy ra tranh chấp ghi (Race Condition) hay khóa chết (Deadlock)?
- **Trả lời cốt lõi:**
  - Hệ thống không dùng khóa toàn cục thô bạo (vì sẽ làm treo người dùng đọc Dashboard), mà thiết kế **kiến trúc khóa phân cấp 3 tầng theo đúng phạm vi tài nguyên**:
    1. **Khóa phân tán 64-bit trên PostgreSQL (`PostgreSQL Advisory Locks` trong `serving/ownership.py` & `database/warehouse.py`):**
       Mỗi tiến trình băm tên tài nguyên của riêng mình thành khóa 64-bit độc lập: giao dịch xuất bản kho khóa trên `dataset_id`, tiến trình lập chỉ mục Elasticsearch khóa trên `dataset_id + "-search"`, tiến trình bắn webhook khóa trên `dataset_id + "-notifications"`. Nhờ tách không gian khóa, `search-worker` và `alert-worker` chạy song song hoàn toàn không cản trở nhau, trong khi hai tiến trình cùng loại không bao giờ ghi đè lên nhau (và nếu một tiến trình sập bất ngờ, PostgreSQL tự động thu hồi khóa phiên đó ngay khi đứt kết nối TCP, chống kẹt khóa vĩnh viễn).
    2. **Bảng `pipeline_run_lease` cho vòng đời pipeline nhiều chặng:**
       Vì một lượt chạy trải qua nhiều tiến trình ngắn hạn kế tiếp nhau (thu thập → Kafka → Spark Silver → Spark Gold → xuất bản SQL), bảng `pipeline_run_lease` lưu quyền sở hữu bền vững kèm `host`, `pid` để bảo vệ xuyên suốt cả lượt chạy.
    3. **Cô lập đọc không khóa (`REPEATABLE READ` Read-Only Sessions):**
       Toàn bộ 15 trang Streamlit đều mở giao dịch `readonly=True, isolation_level="REPEATABLE READ"`. Nhờ cơ chế đa phiên bản **MVCC** của PostgreSQL, người đọc không bao giờ chặn người ghi và người ghi cũng không bao giờ chặn người đọc.

#### Câu 37: Một đánh giá được người mua tại Việt Nam đăng lúc `01:30 sáng ngày 29/12 (giờ GMT+7)` sẽ được hệ thống xếp vào thống kê của ngày nào ở tầng Gold? Tại sao bắt buộc phải khóa cứng múi giờ trong Spark Session?
- **Trả lời cốt lõi:**
  - Bản ghi đó sẽ được quy đổi chính xác về mốc thời gian tuyệt đối **`2026-12-28T18:30:00Z`** và xếp vào thống kê ngày **`2026-12-28` theo chuẩn UTC**.
  - **Lý do kỹ thuật bắt buộc phải khóa `spark.sql.session.timeZone = "UTC"` trong `SparkSessionFactory`:**
    Nếu không khóa cứng cấu hình này, khi Spark thực hiện hàm cắt ngày `F.to_date(timestamp)`, JVM sẽ lấy múi giờ mặc định của hệ điều hành trên từng máy chạy worker (ví dụ máy cá nhân đặt `Asia/Ho_Chi_Minh` cắt ra ngày `29/12`, còn container Linux trên đám mây đặt `UTC` lại cắt ra ngày `28/12`). Điều đó làm mất tính nhất quán kết quả trên hệ thống phân tán và làm gãy đối soát Data Lineage! Việc quy chuẩn 100% các phép cắt cửa sổ ngày/giờ về **UTC** ngay từ Silver/Spark JVM đảm bảo mọi con số thống kê và mã băm đối soát khớp nhau tuyệt đối trên bất kỳ máy chủ nào.

#### Câu 38: Việc chạy đồng thời Spark (1 master, 2 worker), Elasticsearch, Kafka, PostgreSQL và MinIO trên một máy đơn lẻ dưới 16 GiB RAM thường rất dễ tràn bộ nhớ. Nhóm đã tối ưu kiến trúc và mã nguồn như thế nào để chạy lô 1 triệu bản ghi vẫn đạt `0 OOM`?
- **Trả lời cốt lõi:**
  - Để toàn cụm chạy ổn định ở đỉnh RAM chỉ **10,76 GiB** khi quét 1 triệu dòng (và **7,76 GiB** ở luồng Streaming 500 bản/giây), nhóm tối ưu đồng bộ ở cả **tầng hạ tầng container** lẫn **tầng giải thuật đọc/ghi dữ liệu**:
    1. **Loại bỏ thành phần dư thừa & chia ngân sách tài nguyên cứng (`mem_limit` & phân chia Spark Cores):**
       - Vận hành **Apache Kafka ở chế độ KRaft**, loại bỏ hoàn toàn cụm ZooKeeper truyền thống (tiết kiệm ngay gần 1 GiB RAM).
       - Cấp phát trần `mem_limit` rõ ràng cho từng container trong `docker-compose.yml` và chia tách tài nguyên tính toán trên cụm 2 Spark Worker (tổng 4 cores): giới hạn `SparkStreamingJob` dùng đúng 2 cores (`spark.cores.max=2`) trên 1 executor, luôn chừa sẵn 2 cores ở worker còn lại để các job `SparkBatchETL` vào chạy ngay mà không bị treo chờ tài nguyên (*starvation*) hay dồn RAM vào một tiến trình.
    2. **Xử lý cuốn chiếu theo luồng (Streaming Generators & Server-Side Cursors) thay vì nạp toàn bộ vào bộ nhớ Python:**
       - Khi đọc và xác thực tệp JSON lớn ở tầng Bronze (`serving/lake.py` — `bronze_records`), hệ thống dùng bộ giải mã JSON cuốn chiếu từng khối **64 KB** và kiểm tra SHA-256 theo luồng khối **1 MB** thay vì `json.loads()` cả tệp lớn vào RAM.
       - Khi `search-worker` nạp hàng vạn tài liệu từ PostgreSQL sang Elasticsearch (`serving/search.py`), worker mở **con trỏ phía máy chủ (`named server-side cursor`)** kéo từng lô `page_size = 1.000` bản ghi gửi `/_bulk`, giúp container `search-worker` chạy mượt chỉ với giới hạn `512 MB` RAM.
       - Các phép tổng hợp nặng đều đẩy xuống tầng lưu trữ cột Parquet của Spark và truy vấn chỉ số đã gom sẵn trên PostgreSQL, tuyệt đối không dùng `toPandas()` kéo bảng triệu dòng về bộ nhớ driver.

---

### Nhóm I — Tư vấn mua hàng & Cỗ máy thời gian

#### Câu 39: Hệ thống dựa vào đâu để nói "Nên mua" hay "Nên chờ"?
- **Trả lời cốt lõi:**
  - Hệ thống so giá hiện tại với **giá thường ngày** của chính sản phẩm đó (trung vị giá 30 ngày gần nhất). Thấp hơn từ 5% thì nghiêng về Nên mua, cao hơn từ 5% thì Nên chờ, rẻ hơn trên 40% thì Nên cẩn thận vì có thể là hàng giả hoặc niêm yết sai.
  - Sau đó xem thêm đánh giá: điểm trung bình thấp hoặc nhiều lời chê thì hạ lời khuyên xuống Nên cẩn thận.
  - Đây là quy tắc rõ ràng, không phải mô hình học máy, nên trang web luôn nêu được lý do. Sản phẩm có quá ít ngày giá thì hệ thống trả lời chưa đủ dữ liệu.

#### Câu 40: Cỗ máy thời gian có bị "nhìn trước tương lai" không? Chấm đúng sai thế nào?
- **Trả lời cốt lõi:**
  - Không. Với mỗi ngày, hàm `replay()` chỉ đưa vào các giá **đến hết ngày đó**. Có bài kiểm thử giữ nguyên quá khứ, thay đổi tương lai và xác nhận lời khuyên không đổi.
  - Lấy giá gần nhất trong khoảng 5 đến 7 ngày sau. **Nên mua** đúng khi giá sau đó không rẻ hơn quá 2%. **Nên chờ** đúng khi giá sau đó rẻ hơn trên 2%.
  - Con số luôn đứng cạnh mức **đoán bừa**, tức tỷ lệ đúng nếu ngày nào cũng nói câu đó: 84% so với 71%, và 52% so với 29%.

#### Câu 41: Tỷ lệ 84% có chứng minh hệ thống đúng ngoài thực tế không?
- **Trả lời cốt lõi:**
  - **Chưa.** Gần như toàn bộ lần chấm là trên giá mô phỏng do nhóm tạo ra, nên con số chỉ chứng minh cách tính chạy đúng và tốt hơn đoán bừa trên bộ dữ liệu đó.
  - Dữ liệu Tiki thật có 20 sản phẩm trong 27 ngày và giá ít thay đổi, chỉ chấm được 10 lần: Nên mua đúng 1/1, Nên chờ đúng 0/9. Trang web hiện riêng kết quả này. Muốn kết luận cần thu giá thật trong nhiều tháng.

#### Câu 42: Gộp dữ liệu thật và mô phỏng như vậy có làm sai kết quả không?
- **Trả lời cốt lõi:**
  - Hai nguồn vẫn nằm ở schema và bucket riêng, không trộn trong kho gốc. Chỉ bảng kết quả của Cỗ máy thời gian (schema `shopping_insights`) đặt chung, và **mỗi dòng đều giữ nhãn nguồn**.
  - Người xem bấm một nút để chỉ xem dữ liệu thật hoặc chỉ xem mô phỏng, và tên sản phẩm nào cũng có chữ Thật hoặc Mô phỏng bên cạnh.
