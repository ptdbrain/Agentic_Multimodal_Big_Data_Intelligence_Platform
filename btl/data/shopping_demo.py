"""Simulated shopping dataset: 324 products on three marketplaces with varied price stories and reviews.

Everything is generated and labelled `source_group=simulation`; no line describes a real shop or a real buyer.
Run inside an environment bound to its own schema and bucket:  python -m data.shopping_demo --run-id <new id>
"""

import argparse
import json
import random
import tempfile
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from data.generator import synthetic_user_id, tag_generated

SEED = 20261230
DAYS = 30
PAST_DAYS = 60  # older prices, before the first review
SHOPS = {"tiki": "Tiki Trading", "shopee": "Shopee Mall", "lazada": "LazMall Flagship Store"}
VARIANTS = [("Bản Tiêu chuẩn", 1.0), ("Bản Nâng cấp Pro", 1.075), ("Bản Đặc biệt Chính hãng", 1.16)]
PHONE, LAPTOP, TABLET = "Điện Thoại Smartphone", "Laptop & Macbook", "Máy Tính Bảng"
AUDIO, WATCH, SCREEN = "Âm Thanh & Tai Nghe", "Đồng Hồ Thông Minh", "Màn Hình & Thiết Bị Số"
# name, brand, category, kind of device (chooses the review vocabulary), usual price in VND
MODELS = [
    ("iPhone 15 Pro Max 256GB", "Apple", PHONE, "phone", 30310000),
    ("iPhone 15 128GB Chính hãng", "Apple", PHONE, "phone", 19260000),
    ("Samsung Galaxy S24 Ultra 5G 256GB", "Samsung", PHONE, "phone", 29070000),
    ("Samsung Galaxy Z Flip6 256GB", "Samsung", PHONE, "phone", 24540000),
    ("Xiaomi 14 Ultra 5G 512GB", "Xiaomi", PHONE, "phone", 24690000),
    ("Redmi Note 13 Pro Plus 5G", "Xiaomi", PHONE, "phone", 9720000),
    ("OPPO Find X7 Ultra 5G", "Oppo", PHONE, "phone", 22010000),
    ("OPPO Reno12 5G 256GB", "Oppo", PHONE, "phone", 12180000),
    ("Google Pixel 8 Pro 256GB", "Google", PHONE, "phone", 20170000),
    ("MacBook Pro 14 M3 Pro 18GB/512GB", "Apple", LAPTOP, "laptop", 47000000),
    ("MacBook Air 13 M3 16GB/256GB", "Apple", LAPTOP, "laptop", 29640000),
    ("Dell XPS 15 9530 Core i7 OLED", "Dell", LAPTOP, "laptop", 46310000),
    ("Lenovo ThinkPad X1 Carbon Gen 11", "Lenovo", LAPTOP, "laptop", 38900000),
    ("ASUS ROG Zephyrus G16 OLED RTX 4070", "Asus", LAPTOP, "laptop", 50170000),
    ("ASUS Zenbook 14 OLED Ultra 7", "Asus", LAPTOP, "laptop", 27490000),
    ("HP Spectre x360 14 OLED Ultra 7", "Hp", LAPTOP, "laptop", 37170000),
    ("Lenovo Legion Slim 5 16 RTX 4060", "Lenovo", LAPTOP, "laptop", 31560000),
    ("Dell Inspiron 14 Plus 7440 Ultra 7", "Dell", LAPTOP, "laptop", 24850000),
    ("iPad Pro 11 M4 WiFi 256GB", "Apple", TABLET, "tablet", 28400000),
    ("iPad Air 6 M2 11 inch 128GB", "Apple", TABLET, "tablet", 16750000),
    ("Samsung Galaxy Tab S9 Ultra 256GB", "Samsung", TABLET, "tablet", 25470000),
    ("Samsung Galaxy Tab S9 FE WiFi", "Samsung", TABLET, "tablet", 9020000),
    ("Xiaomi Pad 6S Pro 12.4 256GB", "Xiaomi", TABLET, "tablet", 13620000),
    ("Lenovo Tab P12 Matte Display", "Lenovo", TABLET, "tablet", 8530000),
    ("Tai nghe Sony WH-1000XM5 Chống ồn", "Sony", AUDIO, "headphone", 6930000),
    ("Tai nghe Apple AirPods Pro 2 USB-C", "Apple", AUDIO, "headphone", 5670000),
    ("Loa Bluetooth Marshall Stanmore III", "Marshall", AUDIO, "speaker", 9030000),
    ("Loa Bluetooth JBL Xtreme 4 Portable", "Jbl", AUDIO, "speaker", 7550000),
    ("Tai nghe True Wireless Sony WF-1000XM5", "Sony", AUDIO, "headphone", 5510000),
    ("Tai nghe Marshall Major V Chính hãng", "Marshall", AUDIO, "headphone", 4030000),
    ("Đồng hồ Garmin Forerunner 265 AMOLED", "Garmin", WATCH, "watch", 11180000),
    ("Apple Watch Series 9 GPS 45mm", "Apple", WATCH, "watch", 10300000),
    ("Samsung Galaxy Watch Ultra LTE 47mm", "Samsung", WATCH, "watch", 15500000),
    ("Màn hình LG UltraGear 27GR95QE OLED 240Hz", "Lg", SCREEN, "monitor", 20040000),
    ("Màn hình Dell UltraSharp U2723QE 4K USB-C", "Dell", SCREEN, "monitor", 14090000),
    ("Trạm sạc dự phòng Anker Prime 27650mAh 250W", "Anker", SCREEN, "powerbank", 4180000),
]

# aspect: (praise, complaint). Each entry is one clause that can follow an opener or stand as a sentence.
SHARED = {
    "delivery": (
        ["giao hàng nhanh hơn dự kiến một ngày", "đóng gói chắc chắn, hộp không móp góc nào", "đặt tối hôm trước chiều hôm sau đã giao hàng tới nơi", "đóng gói ba lớp chống sốc, nhìn rất yên tâm"],
        ["giao hàng trễ bốn ngày so với hẹn", "đóng gói sơ sài, hộp móp một góc", "giao hàng hẹn lại ba lần mới nhận được", "đóng gói thiếu lớp chống sốc"],
    ),
    "price": (
        ["giá tốt hơn cửa hàng gần nhà", "so với số tiền bỏ ra thì giá quá hợp lý", "săn được mã giảm nên giá rất hời", "tầm giá này khó tìm món nào hơn"],
        ["giá hơi cao so với những gì nhận được", "vừa mua xong hôm sau thấy giá giảm, hơi tiếc", "giá phụ kiện đi kèm quá đắt", "giá niêm yết đổi liên tục nên khó tin khuyến mãi"],
    ),
    "seller": (
        ["shop tư vấn kỹ, hỏi gì cũng trả lời", "bảo hành kích hoạt đúng ngày nhận hàng", "shop hỗ trợ đổi màu miễn phí trước khi gửi", "người bán gọi xác nhận trước khi giao, rất chu đáo"],
        ["shop trả lời tin nhắn rất chậm", "hỏi bảo hành thì shop trả lời vòng vo", "người bán hứa tặng quà mà không thấy gửi", "yêu cầu đổi hàng phải chờ gần hai tuần mới được hỗ trợ"],
    ),
}
WORDS = {
    "phone": {
        "battery": (["pin dùng thoải mái từ sáng tới tối", "pin trâu, cả ngày còn hơn 30%", "lướt web xem phim liên tục pin vẫn trụ được 8 tiếng", "đi công tác hai ngày mới phải nghĩ tới pin"], ["pin tụt nhanh khi bật 5G", "pin chỉ được hơn nửa ngày là phải cắm", "để qua đêm pin tự hao gần 10%", "chơi game một tiếng mất gần 30% pin"]),
        "camera": (["camera chụp đêm rõ và ít nhiễu", "chụp chân dung xóa phông rất tự nhiên", "quay video chống rung tốt, đi bộ quay vẫn mượt", "camera zoom xa vẫn đọc được biển hiệu"], ["camera chụp thiếu sáng bị bệt chi tiết", "chụp trong nhà màu da hơi ngả vàng", "camera lấy nét chậm khi chụp trẻ con", "cụm camera lồi nên đặt bàn bị kênh"]),
        "screen": (["màn hình sáng, ra nắng vẫn đọc tốt", "màn hình hiển thị màu rất đã mắt", "vuốt màn hình 120Hz sướng tay", "viền màn hình mỏng nhìn rất sang"], ["màn hình bám vân tay nhiều", "màn hình ám vàng nhẹ ở độ sáng thấp", "màn hình phản chiếu mạnh ngoài trời", "nhận máy đã thấy một điểm chết trên màn hình"]),
        "speed": (["mở ứng dụng nào cũng mượt", "chơi game nặng không thấy giật", "đa nhiệm hơn chục ứng dụng vẫn mượt", "hiệu năng dư dùng vài năm nữa"], ["thỉnh thoảng bị giật khi chuyển ứng dụng", "sau bản cập nhật máy hay lag", "hiệu năng tụt rõ khi pin dưới 20%", "bàn phím ảo đôi lúc bị lag"]),
        "heat": (["dùng lâu máy vẫn mát", "quay 4K mười phút chỉ hơi ấm, không nóng", "vừa sạc vừa dùng vẫn mát"], ["máy nóng rõ khi chơi game", "sạc nhanh làm lưng máy khá nóng", "gọi video nửa tiếng là máy nóng ran"]),
        "build": (["hoàn thiện chắc tay, không ọp ẹp", "thiết kế đẹp, cầm vừa tay", "chất liệu khung cao cấp, ít bám bẩn"], ["cạnh máy hơi cấn khi cầm lâu", "máy nặng, cầm một tay nhanh mỏi", "lớp hoàn thiện dễ xước dăm"]),
    },
    "laptop": {
        "battery": (["pin làm việc văn phòng được cả buổi", "pin đi học cả ngày không cần mang sạc", "xem phim 10 tiếng mới hết pin"], ["pin chỉ được khoảng 4 tiếng", "pin hao nhanh khi để độ sáng cao", "gập máy qua đêm vẫn mất pin"]),
        "screen": (["màn hình màu chuẩn, chỉnh ảnh rất thích", "màn hình sắc nét, nhìn lâu không mỏi mắt", "độ sáng màn hình đủ dùng ngoài quán cà phê"], ["màn hình gương nên khá chói", "màn hình bị hở sáng nhẹ góc dưới", "màn hình rung nhẹ khi gõ mạnh"]),
        "speed": (["biên dịch dự án lớn vẫn mượt", "dựng video 4K không giật", "hiệu năng ổn định cả khi rút sạc", "mở vài chục tab vẫn mượt"], ["hiệu năng giảm rõ khi không cắm sạc", "thỉnh thoảng bị lag lúc khởi động", "chạy máy ảo là giật ngay"]),
        "heat": (["quạt êm, họp trực tuyến không nghe ồn", "chạy nặng mà máy vẫn mát", "tản nhiệt tốt, để trên đùi không nóng"], ["quạt kêu to khi chạy nặng", "mặt trên máy nóng khi chơi game", "đáy máy nóng, không để trên đùi được"]),
        "keyboard": (["bàn phím gõ êm và có độ nảy", "touchpad rộng, vuốt rất chính xác", "gõ cả ngày trên bàn phím này không mỏi tay"], ["bàn phím hành trình nông, gõ chưa quen", "touchpad thỉnh thoảng nhận nhầm lòng bàn tay", "phím cách kêu lạch cạch"]),
        "build": (["thiết kế mỏng gọn, bỏ ba lô nhẹ tênh", "khung máy chắc, hoàn thiện rất đẹp", "bản lề mở một tay được, hoàn thiện tốt"], ["máy khá nặng nếu mang đi hằng ngày", "cục sạc đi kèm to và nặng", "lớp sơn hoàn thiện dễ bám mồ hôi tay"]),
    },
    "tablet": {
        "screen": (["màn hình rộng, đọc tài liệu rất thích", "màn hình màu đẹp, xem phim đã mắt", "màn hình viết vẽ mượt gần như giấy"], ["màn hình bóng, đọc ngoài trời khó", "màn hình bám vân tay phải lau liên tục", "độ sáng màn hình thấp khi ra ngoài"]),
        "battery": (["pin cho bé học trực tuyến hai buổi vẫn còn", "pin để vài ngày không dùng hầu như không hao", "pin xem phim cả chuyến bay dài"], ["pin tụt nhanh khi ghi chú bằng bút", "sạc đầy pin mất hơn ba tiếng", "pin yếu hơn quảng cáo"]),
        "speed": (["ghi chú và mở tài liệu cùng lúc vẫn mượt", "chơi game nhẹ rất mượt", "vẽ nhiều lớp không bị giật"], ["mở nhiều ứng dụng là bị giật", "ứng dụng hay tải lại từ đầu, hơi lag", "bàn phím rời kết nối chậm, gõ bị lag"]),
        "sound": (["loa bốn chiều nghe phim rất hay", "loa to, gọi video nghe rõ", "âm thanh cân bằng, không chói"], ["loa hơi mỏng, thiếu trầm", "âm thanh rè khi mở lớn nhất", "loa một bên nhỏ hơn bên kia"]),
        "build": (["máy mỏng, cầm đọc sách không mỏi", "hoàn thiện nhôm nguyên khối chắc chắn", "thiết kế gọn, bỏ vừa túi xách"], ["cầm một tay lâu thấy nặng", "không kèm bao da nên dễ xước phần hoàn thiện", "khung mỏng, cầm mạnh thấy hơi cong"]),
    },
    "headphone": {
        "sound": (["âm thanh chi tiết, nghe nhạc không lời rất hay", "bass sâu mà không lấn giọng hát", "âm thanh trong, nghe podcast rõ từng chữ"], ["bass hơi nhiều, nghe lâu mệt", "âm thanh mặc định khá tối", "âm thanh bị trễ khi chơi game"]),
        "noise": (["chống ồn tốt, ngồi máy bay ngủ ngon", "bật chống ồn là gần như không nghe tiếng xe", "chống ồn đủ dùng ở quán cà phê"], ["chống ồn kém với tiếng nói gần", "bật chống ồn thấy ù tai", "chống ồn yếu hơn đời trước"]),
        "comfort": (["đeo ba tiếng không đau tai", "đeo chạy bộ không rơi", "đệm tai mềm, đeo rất dễ chịu"], ["đeo lâu bị nóng tai", "đeo hơi chặt với người đầu to", "đeo kính kèm theo thì bị cấn"]),
        "battery": (["pin nghe cả tuần mới phải cắm", "hộp đựng cho thêm mấy lần pin", "pin đúng như quảng cáo"], ["pin bên trái hết nhanh hơn bên phải", "pin chai sau vài tháng", "pin báo không chính xác"]),
        "link": (["kết nối hai thiết bị cùng lúc rất tiện", "mở hộp là kết nối ngay", "kết nối ổn định cả khi để điện thoại phòng khác"], ["hay mất kết nối ở chỗ đông người", "chuyển kết nối giữa máy tính và điện thoại rất chậm", "ứng dụng đi kèm khó dùng, hay rớt kết nối"]),
    },
    "speaker": {
        "sound": (["âm thanh to và đầy, đủ cho phòng khách", "bass chắc, nghe nhạc điện tử rất đã", "âm thanh ở mức nhỏ vẫn rõ lời"], ["âm thanh vỡ khi mở lớn nhất", "bass ù trong phòng nhỏ", "âm thanh dải cao hơi gắt"]),
        "build": (["thiết kế đẹp, đặt kệ tivi như đồ trang trí", "hoàn thiện chắc chắn, nút vặn sướng tay", "chất liệu bọc ngoài dễ lau"], ["loa khá nặng, khó mang đi", "lớp hoàn thiện bám bụi nhiều", "nút bấm hơi lỏng, hoàn thiện chưa kỹ"]),
        "link": (["kết nối nhanh, nhớ thiết bị cũ", "kết nối bluetooth xa mười mét vẫn ổn", "ghép hai loa kết nối rất dễ"], ["kết nối hay ngắt khi có người đi qua", "không có cổng quang nên khó kết nối tivi đời cũ", "đổi thiết bị phải ngắt kết nối bằng tay"]),
    },
    "watch": {
        "battery": (["pin dùng bốn năm ngày mới phải cắm", "bật định vị chạy dài pin vẫn dư", "pin đủ cho cả tuần tập luyện"], ["pin phải sạc mỗi ngày", "bật chế độ luôn hiển thị là pin tụt nhanh", "pin hao mạnh khi dùng định vị"]),
        "health": (["đo nhịp tim sát với máy ở phòng khám", "theo dõi giấc ngủ khá chính xác", "đo quãng đường chạy gần đúng tuyệt đối"], ["đo nhịp tim lệch khi tập nặng", "theo dõi giấc ngủ hay tính nhầm lúc nằm đọc sách", "đếm bước chân dư khi đi xe máy"]),
        "screen": (["màn hình rõ dưới nắng", "màn hình lớn, đọc thông báo dễ", "màn hình cảm ứng nhạy cả khi ra mồ hôi"], ["màn hình dễ xước nếu không dán", "màn hình hơi tối khi ra nắng gắt", "chữ trên màn hình nhỏ với người lớn tuổi"]),
        "comfort": (["đeo ngủ cả đêm không cấn", "dây mềm, đeo tập gym thoải mái", "đeo nhẹ như không"], ["dây đeo gây ngứa khi ra mồ hôi", "mặt to, đeo cổ tay nhỏ bị lệch", "đeo khá nặng khi ngủ"]),
        "link": (["kết nối điện thoại nhanh, thông báo tới ngay", "đồng bộ dữ liệu tập luyện, kết nối ổn định"], ["hay rớt kết nối với điện thoại", "thông báo tới trễ do kết nối chập chờn"]),
    },
    "monitor": {
        "screen": (["màn hình màu chuẩn ngay khi mở hộp", "màn hình 4K chữ sắc nét, đọc mã rất thích", "độ tương phản màn hình ấn tượng", "màn hình tần số quét cao, chơi game rất sướng"], ["màn hình có một điểm chết ở góc", "màn hình hơi hở sáng khi xem cảnh tối", "chữ trên màn hình hơi viền màu"]),
        "build": (["chân đế chắc, xoay dọc được, hoàn thiện tốt", "thiết kế viền mỏng ghép hai màn rất đẹp", "hoàn thiện mặt lưng gọn, giấu dây tốt"], ["chân đế chiếm nhiều chỗ, thiết kế chưa gọn", "nút điều khiển phía sau khó bấm, thiết kế bất tiện", "nhựa mặt sau hoàn thiện chưa đẹp"]),
        "link": (["một dây vừa kết nối vừa sạc máy tính", "nhiều cổng kết nối, khỏi mua bộ chia"], ["kết nối từ chế độ ngủ hay bị chậm", "thiếu dây kết nối tốc độ cao trong hộp"]),
        "heat": (["mở cả ngày vẫn mát", "không có quạt nên rất yên tĩnh"], ["mặt sau khá nóng sau vài tiếng", "quạt tản nhiệt kêu nhẹ về đêm"]),
    },
    "powerbank": {
        "charge": (["sạc laptop từ 0 lên 50% trong nửa tiếng", "sạc ba thiết bị cùng lúc không chậm", "sạc đầy điện thoại được năm lần"], ["sạc đầy lại cục dự phòng mất khá lâu", "cắm nhiều thiết bị thì sạc chậm hẳn", "công suất sạc thực tế thấp hơn quảng cáo"]),
        "heat": (["sạc công suất lớn vẫn mát", "để trong ba lô không hề nóng"], ["khá nóng khi sạc laptop", "nóng lên rõ khi cắm hai cổng"]),
        "build": (["có màn hình báo phần trăm, thiết kế rất tiện", "hoàn thiện chắc chắn, vỏ ít xước"], ["nặng, bỏ túi áo khoác bị trễ", "vỏ bóng nên phần hoàn thiện dễ xước"]),
        "battery": (["dung lượng pin đúng như công bố", "để một tháng pin vẫn còn hơn 90%"], ["pin báo còn 20% là tắt", "dung lượng pin thực tế thấp hơn ghi trên hộp"]),
    },
}
OPENERS = [
    "Dùng được {n} tuần", "Mua cho bố mẹ", "Mua làm quà sinh nhật", "Đổi từ máy cũ sang", "Dùng cho công việc hằng ngày",
    "Đây là lần thứ hai mình mua", "Phân vân cả tháng mới đặt", "Được bạn giới thiệu", "Mua cho con đi học", "Dùng thử {n} ngày",
    "Mua trong đợt giảm giá", "So sánh ba sàn rồi mới chọn", "Mình khá khó tính", "Lần đầu mua hàng giá trị lớn qua mạng",
]
MILD = ["điểm trừ là", "tiếc là", "mỗi tội", "chỉ có điều"]
ENDINGS = {
    5: ["rất đáng mua", "sẽ giới thiệu cho bạn bè", "mười điểm", "sẽ quay lại ủng hộ", ""],
    4: ["nhìn chung hài lòng", "vẫn đáng tiền", "sẽ cân nhắc mua thêm", "", ""],
    3: ["tạm chấp nhận được", "nên cân nhắc trước khi mua", "dùng tạm ổn", ""],
    2: ["khá thất vọng", "không như mong đợi", "đang tính đổi trả", ""],
    1: ["không nên mua", "đã yêu cầu trả hàng", "quá thất vọng", ""],
}
TITLES = {
    5: ["Rất hài lòng", "Đáng từng đồng", "Vượt mong đợi", "Quá ưng", "Sẽ mua lại"],
    4: ["Tốt trong tầm giá", "Hài lòng", "Khá ổn", "Gần như hoàn hảo"],
    3: ["Tạm ổn", "Bình thường", "Có điểm được điểm chưa", "Cần cải thiện"],
    2: ["Chưa như kỳ vọng", "Hơi thất vọng", "Không đáng tiền"],
    1: ["Chất lượng kém", "Rất thất vọng", "Không nên mua"],
}
PRICE_STORIES = {"stable": 28, "deal": 24, "fake_sale": 16, "rising": 17, "sliding": 12, "too_cheap": 3}
REVIEW_STORIES = {"loved": 59, "mixed": 20, "declining": 4, "seeded": 5, "bombed": 3, "poor": 4, "few": 5}
STARS = {  # weights for 1..5 stars
    "loved": (1, 2, 6, 26, 65), "mixed": (5, 9, 22, 36, 28), "poor": (26, 24, 24, 16, 10),
}


def _pick(rng, weights):
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def price_path(rng, story, base):
    """One price per day, newest last."""
    path = [base * (1 + rng.uniform(-0.012, 0.012)) for _ in range(DAYS)]
    if story == "deal":
        cut, length = rng.uniform(0.08, 0.2), rng.randint(2, 6)
        path[-length:] = [p * (1 - cut) for p in path[-length:]]
    elif story == "fake_sale":
        lift, back = rng.uniform(0.12, 0.24), rng.randint(1, 3)
        up = rng.randint(3, 6)
        path[-back - up : -back] = [p * (1 + lift) for p in path[-back - up : -back]]
    elif story == "rising":
        gain, start = rng.uniform(0.08, 0.18), DAYS - rng.randint(6, 11)
        path[start:] = [p * (1 + gain * (i + 1) / (DAYS - start)) for i, p in enumerate(path[start:])]
    elif story == "sliding":
        loss = rng.uniform(0.05, 0.13)
        path = [p * (1 - loss * i / (DAYS - 1)) for i, p in enumerate(path)]
    elif story == "too_cheap":
        cut, length = rng.uniform(0.45, 0.62), rng.randint(1, 2)
        path[-length:] = [p * (1 - cut) for p in path[-length:]]
    return [float(round(p, -4)) for p in path]


def past_prices(rng, base):
    """Daily prices before the story starts: short sales, short hikes and lasting changes, ending at today's level."""
    levels, level = [], 1.0
    while len(levels) < PAST_DAYS:
        levels += [level] * rng.randint(4, 12)
        event = rng.choices(["sale", "hike", "cheaper", "dearer"], weights=[35, 25, 20, 20])[0]
        if event == "sale":
            levels += [level * (1 - rng.uniform(0.06, 0.18))] * rng.randint(2, 9)
        elif event == "hike":
            levels += [level * (1 + rng.uniform(0.07, 0.2))] * rng.randint(3, 10)
        else:
            level *= 1 - rng.uniform(0.05, 0.12) if event == "cheaper" else 1 + rng.uniform(0.05, 0.12)
    return [float(round(base * v / level * (1 + rng.uniform(-0.012, 0.012)), -4)) for v in levels[:PAST_DAYS]]


# One line per ring: accounts, products it pushes, stars, and the script its members reword
RINGS = [
    (9, 7, 5, "Mình đã dùng thử hai tuần và thấy sản phẩm này vượt xa mong đợi, đóng gói cẩn thận, tư vấn nhiệt tình, giá quá hợp lý so với chất lượng"),
    (12, 6, 5, "Hàng chính hãng đầy đủ tem, giao trong ngày, nhân viên gọi điện hỏi thăm rất chu đáo, cả nhà mình ai cũng khen nên sẽ mua thêm vài cái nữa"),
    (7, 9, 5, "Chất lượng tuyệt vời trong tầm giá, shop hỗ trợ đổi trả nhanh gọn, mình đã giới thiệu cho đồng nghiệp và mọi người đều rất ưng ý"),
    (14, 5, 5, "Lần thứ ba ủng hộ shop và chưa bao giờ thất vọng, máy đẹp như hình, nguyên hộp nguyên niêm phong, năm sao cho dịch vụ tận tâm"),
    (8, 6, 1, "Hàng giao tới trầy xước hết cả, gọi shop không ai nghe máy, dùng một hôm đã hỏng, mọi người tuyệt đối đừng mua kẻo mất tiền oan"),
]
REWORDS = [("rất", "vô cùng"), ("mình", "em"), ("shop", "cửa hàng"), ("sản phẩm", "món này"), ("nhanh", "lẹ"), ("mọi người", "ai nấy")]


def ring_reviews(rng, product_ids):
    """(product_id, day, second, stars, text, raw user id) from groups of accounts that reword one script together."""
    rows = []
    for ring, (size, spread, stars, script) in enumerate(RINGS):
        for product_id in rng.sample(product_ids, spread):
            day, start = rng.randint(3, DAYS - 3), rng.randint(8, 20) * 3600
            for member in range(size):
                if rng.random() < 0.15:
                    continue
                text = script
                for old, new in rng.sample(REWORDS, 2):
                    text = text.replace(old, new)
                parts = text.split(", ")
                if rng.random() < 0.4:
                    parts.pop(rng.randrange(1, len(parts)))
                rows.append((product_id, day, start + rng.randrange(9000), stars, ", ".join(parts) + ".", f"ring-{ring}-{member}"))
    return rows


def review_text(rng, stars, vocabulary, strong, weak):
    """A short review whose praise and complaints lean on what this product is good or bad at."""

    def clauses(side, count):
        liked = strong if side == 0 else weak
        # Mostly the product's own traits, sometimes anything else
        names = [rng.choice(liked) if rng.random() < 0.65 else rng.choice(list(vocabulary)) for _ in range(count)]
        return [rng.choice(vocabulary[name][side]) for name in dict.fromkeys(names)]

    if stars == 5:
        good, bad = clauses(0, rng.randint(1, 3)), []
    elif stars == 4:
        good, bad = clauses(0, rng.randint(1, 2)), clauses(1, 1) if rng.random() < 0.55 else []
    elif stars == 3:
        good, bad = clauses(0, 1), clauses(1, 1)
    else:
        good, bad = [], clauses(1, rng.randint(1, 3 if stars == 1 else 2))
        if stars == 2 and rng.random() < 0.3:
            good = clauses(0, 1)
    if stars >= 3:
        sentences = [*good, *(f"{rng.choice(MILD)} {text}" for text in bad)]
    else:
        sentences = [*bad, *(f"được cái {text}" for text in good)]
    if rng.random() < 0.55:
        sentences[0] = f"{rng.choice(OPENERS).format(n=rng.randint(2, 9))}, {sentences[0]}"
    sentences.append(rng.choice(ENDINGS[stars]))
    return " ".join(f"{text[0].upper()}{text[1:]}." for text in sentences if text)


def build(now, seed=SEED):
    """Products, reviews and prices for the 30 full days before `now`; the same seed and day give the same records."""
    rng = random.Random(seed)
    first = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=DAYS)
    products, reviews, prices = [], [], []
    others = random.Random(f"{seed}-accounts")  # its own stream, so prices and ordinary reviews stay as they were
    codes = [f"{shop}_p{index + 1:03d}" for shop in SHOPS for index in range(len(MODELS) * len(VARIANTS))]
    planted = {}
    for product_id, *row in ring_reviews(others, codes):
        planted.setdefault(product_id, []).append(row)
    # Every marketplace sells the same model, so its strengths and weaknesses are shared
    traits = {}
    for name, _, _, kind, _ in MODELS:
        aspects = rng.sample(list(WORDS[kind]), len(WORDS[kind]))
        traits[name] = (aspects[:2] + [rng.choice(list(SHARED))], aspects[2:3] + [rng.choice(list(SHARED))])

    def stamp(day, second):
        return (first + timedelta(days=day, seconds=second)).isoformat().replace("+00:00", "Z")

    for shop, seller in SHOPS.items():
        for index in range(len(MODELS) * len(VARIANTS)):
            variant, factor = VARIANTS[index // len(MODELS)]
            name, brand, category, kind, usual = MODELS[index % len(MODELS)]
            product_id = f"{shop}_p{index + 1:03d}"
            price_story, review_story = _pick(rng, PRICE_STORIES), _pick(rng, REVIEW_STORIES)
            path = price_path(rng, price_story, usual * factor * rng.uniform(0.97, 1.04))
            past = past_prices(random.Random(f"{seed}-{product_id}"), usual * factor)
            for day, price in enumerate([*past, *path], -PAST_DAYS):
                prices.append(
                    {
                        "price_id": f"shop-pr-{product_id}-{day + PAST_DAYS:02d}", "product_id": product_id, "price": price,
                        "currency": "VND", "seller": f"{brand} · {seller}", "timestamp": stamp(day, 36000), "source": shop,
                    }
                )

            vocabulary, (strong, weak) = {**WORDS[kind], **SHARED}, traits[name]
            total = rng.randint(3, 11) if review_story == "few" else min(170, max(24, int(rng.lognormvariate(3.8, 0.45))))
            rows = []
            for _ in range(total):
                day = rng.randrange(DAYS)
                mood = review_story if review_story in STARS else "loved"
                if review_story == "declining" and day >= DAYS - 7:
                    mood = "poor"
                stars = rng.choices(range(1, 6), weights=STARS[mood])[0]
                rows.append((day, rng.randrange(86400), stars, review_text(rng, stars, vocabulary, strong, weak), rng.random() < 0.85))
            if review_story in ("seeded", "bombed"):
                day, hour = rng.randint(DAYS - 12, DAYS - 2), rng.randint(9, 21) * 3600
                stars = 5 if review_story == "seeded" else 1
                canned = ["Sản phẩm tốt, nên mua", "Hàng chuẩn, shop uy tín", "Tuyệt vời", "Rất tốt, ủng hộ shop"]
                for i in range(rng.randint(24, 45)):
                    text = rng.choice(canned) if stars == 5 else review_text(rng, 1, vocabulary, strong, weak)
                    rows.append((day, hour + i * 75, stars, text, rng.random() < 0.15))
            rows = [(*row, None) for row in rows]
            rows += [(day, second, stars, text, True, user) for day, second, stars, text, user in planted.get(product_id, [])]
            for number, (day, second, stars, text, verified, user) in enumerate(rows, 1):
                if user is None:  # a third of the ordinary reviews come from people who buy more than once
                    user = f"buyer-{others.randrange(2500)}" if others.random() < 0.35 else f"{product_id}-{number}"
                reviews.append(
                    {
                        "review_id": f"shop-rv-{product_id}-{number:03d}", "product_id": product_id,
                        "user_id": synthetic_user_id(user), "rating": float(stars),
                        "review_title": rng.choice(TITLES[stars]), "review_text": text, "review_date": stamp(day, second),
                        "verified_purchase": verified, "helpful_count": rng.randint(0, 40), "source": shop, "language": "vi",
                        "created_at": stamp(day, second),
                    }
                )
            products.append(
                {
                    "product_id": product_id, "product_name": f"{name} ({variant})", "brand": brand, "category": category,
                    "subcategory": shop.upper(), "price": path[-1], "currency": "VND",
                    "rating": round(sum(row[2] for row in rows) / len(rows), 1), "review_count": len(rows),
                    "seller": f"{brand} · {seller}", "source": shop, "created_at": stamp(0, 0),
                    "updated_at": stamp(DAYS - 1, 36000),
                }
            )
    config = {"dataset": "shopping_demo", "days": DAYS, "first_day": first.date().isoformat()}
    return tuple(tag_generated(rows, seed, "shopping_demo", config) for rows in (products, reviews, prices))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    from scripts.run_e2e_pipeline import run_end_to_end

    datasets = dict(zip(("products", "reviews", "prices"), build(datetime.now(timezone.utc))))
    print({name: len(rows) for name, rows in datasets.items()}, Counter(r["rating"] for r in datasets["reviews"]), flush=True)
    with tempfile.TemporaryDirectory() as folder:
        paths = {}
        for name, rows in datasets.items():
            path = Path(folder) / f"{name}.json"
            path.write_text(json.dumps(rows, ensure_ascii=False, allow_nan=False), encoding="utf-8")
            paths[f"{name}_path"] = str(path)
        if not run_end_to_end(**paths, mode="integration", source_type="dataset", run_id=args.run_id):
            raise SystemExit(1)


if __name__ == "__main__":
    main()
