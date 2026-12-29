"""Single route registry for the application and sidebar."""

from pathlib import Path

ROOT = Path(__file__).resolve().parent


def page_groups():
    """Everyday pages first; the two named groups are collapsed in the sidebar."""
    import streamlit as st
    from dashboard.views.home import render_home

    def page(file, title, icon, url_path):
        return st.Page(str(ROOT / "pages" / file), title=title, icon=f":material/{icon}:", url_path=url_path)

    return [
        (
            "",
            [
                (
                    "home",
                    st.Page(render_home, title="Trang chủ", icon=":material/home:", default=True),
                ),
                ("advice", page("14_Advice.py", "Tư vấn mua hàng", "shopping_cart", "advice")),
                ("time-machine", page("15_Time_Machine.py", "Cỗ máy thời gian", "history", "time-machine")),
                ("review-network", page("16_Review_Network.py", "Mạng đánh giá ảo", "hub", "review-network")),
                ("ask", page("17_Ask_Buyers.py", "Hỏi người đã mua", "forum", "ask")),
                ("search", page("11_Search.py", "Tìm kiếm", "search", "search")),
                ("products", page("3_Products.py", "Sản phẩm", "shopping_bag", "products")),
                ("reviews", page("4_Reviews.py", "Đánh giá", "star", "reviews")),
                ("trends", page("5_Trends.py", "Xu hướng", "trending_up", "trends")),
                ("anomalies", page("6_Anomalies.py", "Cảnh báo", "notifications", "anomalies")),
                ("articles", page("8_Web_Content.py", "Bài viết", "article", "articles")),
            ],
        ),
        (
            "Phân tích thêm",
            [
                ("overview", page("1_Overview.py", "Tổng quan phân tích", "pie_chart", "overview")),
                ("basic", page("9_Basic_Analytics.py", "Phân tích cơ bản", "bar_chart", "basic-analytics")),
                (
                    "retail-history",
                    page("13_Retail_History.py", "Giao dịch lịch sử", "receipt_long", "retail-history"),
                ),
            ],
        ),
        (
            "Quản trị",
            [
                ("pipeline", page("2_Pipeline.py", "Quy trình xử lý", "account_tree", "pipeline")),
                ("streaming", page("10_Streaming.py", "Xử lý trực tuyến", "stream", "streaming")),
                ("quality", page("7_Data_Quality.py", "Chất lượng dữ liệu", "verified_user", "quality")),
                ("lineage", page("12_Lineage.py", "Truy vết dữ liệu", "fact_check", "lineage")),
            ],
        ),
    ]
