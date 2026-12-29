"""Application entrypoint with one route registry and a custom shared sidebar."""

import streamlit as st
from dashboard.navigation import page_groups

st.set_page_config(page_title="SentinelAI · Phân tích dữ liệu", page_icon=":material/monitoring:", layout="wide")
pages = page_groups()
routes = {label: [page for _, page in entries] for label, entries in pages}
# Streamlit serves the default page only at "/", so "/home" needs its own route that forwards there
home = pages[0][1][0][1]
routes[""].append(st.Page(lambda: st.switch_page(home), title="Trang chủ", url_path="home"))
st.navigation(routes, position="hidden").run()
