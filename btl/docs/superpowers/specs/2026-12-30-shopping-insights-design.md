# Ba chức năng mới cho người mua: thiết kế ngắn

- **Ngày:** 2026-12-30. **Trạng thái:** người dùng đã duyệt làm cả ba và cho phép gộp dữ liệu thật với mô phỏng.

## Vì sao
Các chức năng đang có (lịch sử giá, so sánh, tìm kiếm, cảnh báo) đều quen thuộc. Ba chức năng dưới đây trả lời những câu ít nơi trả lời.

| Trang | Câu hỏi | Cách tính |
|---|---|---|
| Cỗ máy thời gian (`/time-machine`) | Lời khuyên của hệ thống có đúng không? | Với mỗi sản phẩm và mỗi ngày đã qua, tính lại lời khuyên chỉ từ dữ liệu đến hết ngày đó, rồi so với giá sau 7 ngày |
| Mạng đánh giá ảo (`/review-network`) | Ai đứng sau các lời khen? | Tìm văn bản gần giống (MinHash LSH), nối các tài khoản cùng đánh giá, gom thành nhóm |
| Hỏi người đã mua (`/ask`) | "Pin có tốt không?" | Đếm người khen, người chê từ từng câu trong đánh giá, kèm nguyên văn |

## Quy tắc
- **Chấm đúng sai:** chỉ chấm phần lời khuyên về giá ("Nên mua" khi giá thấp hơn thường ngày, "Nên chờ" khi cao hơn).
  Đánh giá của người mua không báo trước được giá nên không tham gia chấm. "Nên mua" đúng khi 7 ngày sau giá không rẻ hơn quá 2%.
  "Nên chờ" đúng khi 7 ngày sau giá rẻ hơn trên 2%. Luôn đặt cạnh tỷ lệ "đoán bừa": tỷ lệ đó trên mọi ngày, không cần lời khuyên.
- **Nhóm tài khoản:** hai tài khoản được nối khi viết gần giống nhau, trên cùng sản phẩm, cách nhau tối đa 2 ngày, ở ít nhất 3 sản phẩm. Nhóm có từ 3 tài khoản.
  Câu dưới 8 từ không dùng để so vì ai cũng có thể viết giống nhau.
- **Hỏi đáp:** không sinh văn bản. Mỗi con số là số đánh giá, mỗi câu trích là nguyên văn. Đánh giá của nhóm tài khoản ảo bị loại ra.
- **Gộp dữ liệu:** thật và mô phỏng nằm chung bảng kết quả, chung danh sách và chung con số tổng; mỗi dòng vẫn mang nhãn nguồn và có nút lọc.
  Kho gốc của từng bộ dữ liệu giữ nguyên, không trộn.

## Cách làm đã cân nhắc
| Cách | Được | Mất |
|---|---|---|
| Tính ngay trên web | Không cần thêm bảng | Quá chậm (khoảng 30.000 lượt tính lại), tốn bộ nhớ |
| Thêm bảng vào từng bộ dữ liệu | Gần dữ liệu gốc | Đụng vào bộ Tiki thật và bộ đang dùng cho slide |
| **Spark tính sẵn, ghi vào schema riêng `shopping_insights` (chọn)** | Web chỉ đọc; các bộ gốc giữ nguyên | Phải chạy lại khi dữ liệu đổi |

## Dữ liệu mô phỏng
`data/shopping_demo.py` có thêm 60 ngày giá phía trước, người mua quay lại và 5 nhóm tài khoản ảo được cài sẵn.
Tỷ lệ trên dữ liệu mô phỏng chỉ cho thấy cách làm chạy đúng, không chứng minh lời khuyên đúng ngoài đời.

## Không làm
Không dùng mô hình ngôn ngữ, không thêm thư viện, không cập nhật cổng 18502 khi chưa được đồng ý.
