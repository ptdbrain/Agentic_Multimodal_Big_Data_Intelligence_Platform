# Tư vấn mua hàng: thiết kế ngắn

- **Ngày:** 2026-12-30. **Trạng thái:** người dùng đã duyệt hướng làm và yêu cầu minh họa bằng dữ liệu mô phỏng đa dạng.

## Vì sao
Trang web chỉ có thống kê. Mục đích gốc của hệ thống là giúp người mua nhận ra giảm giá ảo, đánh giá giả và chất lượng tụt.
Người mua cần một kết luận kèm lý do: nên mua, nên chờ hay nên cẩn thận.

## Người dùng thấy gì
1. **Trang chủ** mở đầu bằng "Bạn định mua gì?", tiếp theo là ba nhóm: nên mua, nên chờ, nên cẩn thận. Thống kê nằm bên dưới.
2. **Trang Tư vấn mua hàng** (`/advice?id=<mã sản phẩm>`): kết luận, lý do, lịch sử giá, so các sàn, khen/chê, lựa chọn tương tự.
3. **Thẻ sản phẩm** ở trang Sản phẩm và Tìm kiếm có nút mở trang tư vấn.

## Quy tắc kết luận (`dashboard/advice.py`)
- Giá "thường ngày" là trung vị của tối đa 30 ngày gần nhất. Tốt: thấp hơn từ 5%. Cao: cao hơn từ 5%. Dưới 7 ngày quan sát: chưa kết luận.
- Giảm giá ảo: giá từng bị đẩy lên ít nhất 8% trong 14 ngày rồi chỉ về lại mức thường ngày.
- Rẻ bất thường: thấp hơn mức thường ngày trên 40%.
- Đánh giá: dưới 15 lượt chấm điểm thì chưa kết luận; so 7 ngày gần nhất với trước đó; đánh giá cùng chiều dồn vào một ngày bị coi là đáng ngờ.
- Ưu tiên: cẩn thận → chưa đủ dữ liệu → nên chờ → nên mua → có thể mua.
- Mọi kết luận đều kèm lý do. Dữ liệu mô phỏng luôn ghi rõ là ví dụ minh họa.

## Cách làm đã cân nhắc
| Cách | Được | Mất |
|---|---|---|
| Ghi đè `sim-marketplace` | Ít bước | Lệch các số đã đưa vào slide (14.520 đánh giá, 639 cảnh báo, 0,793) |
| **Bộ riêng `sim-shopping`, cùng 324 sản phẩm (chọn)** | Slide giữ nguyên; tình huống đa dạng có chủ đích | Thêm một bộ dữ liệu |
| Sửa câu chữ ngay trên giao diện | Nhanh | Hiển thị thứ không có trong kho dữ liệu |

`data/shopping_demo.py` tạo dữ liệu (`source_group=simulation`, `acquisition_method=generated`) và đưa qua pipeline chuẩn.

## Không làm
Không thu thêm dữ liệu thật, không dùng mô hình ngôn ngữ, không thêm thư viện, không cập nhật container 18502.
