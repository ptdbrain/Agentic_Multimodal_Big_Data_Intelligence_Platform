# Giao diện gọn, dễ dùng: kế hoạch triển khai

**Goal:** Người không rành kỹ thuật đọc được dashboard ngay; không mất trang hay bằng chứng dữ liệu nào.

**Architecture:** Sửa phần dùng chung (`config.toml`, `theme.css`, `ui.py`, `navigation.py`) trước, rồi trang chủ, rồi từng trang. Truy vấn và backend giữ nguyên.

**Tech Stack:** Python 3.11, Streamlit, Plotly. Không thêm thư viện.

**Spec:** `docs/superpowers/specs/2026-12-29-simplified-ui-design.md`

**Cách làm:** thực hiện ngay trong phiên, không commit (cây làm việc đang có thay đổi chưa commit của người dùng). Test chạy trong image `sentinel-application:local` (Python 3.11).

## Ràng buộc chung

- Giữ 14 URL, mọi `key` của widget và cột mà test hiện có đọc.
- Giá trị thiếu hiện "Chưa có dữ liệu", không thành 0. Không trộn tiền tệ. Nhãn mô phỏng luôn hiện.
- Số trong văn bản viết kiểu Việt Nam: `14.520`, `4,36`.

## Review Focus

1. Kho rỗng: trang chủ báo chưa có dữ liệu, không lỗi.
2. Lịch thu tạm dừng: không hiện giờ chạy kế tiếp như thể sắp chạy.
3. Bộ dữ liệu mô phỏng: nhãn "Dữ liệu mô phỏng" hiện trên trang.
4. Tên sản phẩm/ngành hàng chứa HTML: được escape.
5. Mở thẳng URL trang trong nhóm thu gọn: nhóm đó tự mở.

## Các bước

- [ ] **1. Nền chung.** Font trong `dashboard/static/`; theme phẳng; `navigation.page_groups()` trả nhóm chính, "Phân tích thêm", "Quản trị"; `ui.setup_page(title, description, key)` chỉ còn tiêu đề và mô tả; `ui.warehouse()` in một dòng nguồn + ngày; `ui.table(frame, columns, detail=...)` giữ cột kỹ thuật nhưng ẩn mặc định; `ui.number` kiểu Việt Nam. Bỏ `hero_card`, `inject_live_countdown_script`, thẻ dung lượng ở sidebar.
- [ ] **2. Trang chủ.** 4 chỉ số, biểu đồ theo sàn, sản phẩm cần chú ý, ngành hàng. Thanh ngành hàng tỷ lệ đúng với giá trị.
- [ ] **3. Trang chính.** Tìm kiếm, Sản phẩm, Đánh giá, Xu hướng, Cảnh báo, Bài viết: bộ lọc → kết quả → biểu đồ; nhãn tiếng Việt.
- [ ] **4. Quản trị.** Tiến trình 5 bước chuyển vào Luồng dữ liệu; lịch tạm dừng hiển thị đúng; Streaming vẽ tổng, không vẽ từng mã.
- [ ] **5. Từ khóa.** `extract_hot_keywords` ghép âm tiết luôn đi cùng nhau ("hài lòng"), dùng ở trang Đánh giá.
- [ ] **6. Kiểm tra.** Test đơn vị, lint, xem từng trang ở cổng 18503 (rộng và hẹp).
