# Giao diện SentinelAI gọn, dễ dùng

- **Ngày:** 2026-12-29. **Trạng thái:** người dùng đã duyệt.
- **Quan hệ:** thay phần bố cục, thanh trạng thái và hiệu ứng phát sáng của `2026-12-29-dark-command-center-ui-design.md`. Giữ nền tối.

## Mục đích

Người không rành kỹ thuật mở ra là hiểu ngay; bản này vẫn dùng được để demo.

## Phạm vi

- **Menu:** 7 mục chính (Trang chủ, Tìm kiếm, Sản phẩm, Đánh giá, Xu hướng, Cảnh báo, Bài viết). Còn lại nằm trong "Phân tích thêm" và "Quản trị". Giữ cả 14 trang và URL.
- **Đầu trang:** tiêu đề và một dòng loại dữ liệu + ngày cập nhật. Nhãn mô phỏng luôn hiện.
- **Trang chủ:** 4 chỉ số, một biểu đồ, sản phẩm cần chú ý, ngành hàng được quan tâm. Tiến trình 5 bước và lịch thu ở Quản trị.
- **Trang khác:** bộ lọc ở trên, kết quả ngay dưới; tên cột tiếng Việt; mã kỹ thuật nằm trong "Chi tiết".
- **Hình thức:** nền tối phẳng, chữ to hơn, font Be Vietnam Pro lưu trong dự án, biểu tượng theo ngành hàng.

## Lỗi hiển thị sửa kèm

- Trạng thái "Hoạt động ổn định" cố định, không kiểm tra gì.
- Đồng hồ đếm ngược chạy khi lịch thu tạm dừng.
- Thanh tỷ lệ ngành hàng nhân 1,8 và chia cho tổng của riêng top 5.
- Từ khóa tiếng Việt bị cắt theo âm tiết.

## Không làm

- Không đổi backend, truy vấn, hợp đồng dữ liệu; không thêm thư viện.
- Không ghép ảnh sản phẩm không có trong dữ liệu.
- Không ẩn nguồn gốc dữ liệu, không biến giá trị thiếu thành 0, không trộn tiền tệ.
- Không cập nhật container 18502 khi người dùng chưa xem và đồng ý.

## Phương án đã cân nhắc

1. **Chỉnh trên Streamlit hiện có (đã chọn).**
2. Chỉ đổi màu và font: các trang vẫn rối.
3. Viết lại bằng framework web khác: quá lớn so với nhu cầu.

## Bổ sung sau góp ý của người dùng (29/12/2026)

- Không hiện mã phiên, tên bộ dữ liệu, cột kỹ thuật hay cột trống (`None`) ở phần chính của trang.
- Đánh giá giống hệt nhau được gộp thành một dòng kèm số lần.
- Một nội dung chỉ xuất hiện ở một trang: điểm theo ngày ở Xu hướng, phân bố sao ở Đánh giá, số đánh giá theo ngày ở Trang chủ.
- Trang Quy trình xử lý và Xử lý trực tuyến giải thích từng bước đang làm gì.
- Cảnh báo thiếu ngày dữ liệu đổi từ khung vàng thành một dòng chú thích dưới biểu đồ.
- Khoảng thời gian dài hơn bốn tháng được gộp theo tháng; không nối đường qua ngày không có dữ liệu.

## Bản hiện đại hơn (29/12/2026)

Người dùng thấy bản đầu quá trống. Các quyết định thay thế phần "nền phẳng" ở trên:

- Khung nội dung rộng tới 1840px; nền có ánh sáng nhẹ, thẻ có viền và chiều sâu.
- Trang chủ thêm ô tìm nhanh, đường xu hướng trong thẻ số, so sánh các sàn, giá thay đổi nhiều nhất, đánh giá mới nhất.
- Phần trăm so với 7 ngày trước chỉ hiện khi có đủ hai tuần và mỗi tuần ít nhất 20 lượt.
- Biến động giá tính riêng cho từng sản phẩm và đơn vị tiền, trong 14 ngày gần nhất.
- Trang Sản phẩm và Tìm kiếm hiện dạng thẻ; dùng biểu tượng ngành hàng, không dùng ảnh giả.
