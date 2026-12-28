# Dark Command Center Dashboard & Multi-Chart Analytics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans and superpowers:test-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Upgrade SentinelAI's 14-page Streamlit dashboard into a unified Dark Command Center with live collection schedule countdowns, end-to-end Bronze/DLQ/Silver/Gold accounting, diverse multi-dimensional Plotly charts, default full-dataset visibility (`DASHBOARD_DATA_SCOPE=all`), and exhaustive end-user functional verification across all 14 routes.

**Architecture:** Extract pure-Python schedule/countdown/DLQ-reconciliation & keyword-extraction helpers into `btl/dashboard/schedule_status.py` (unit-tested independently); upgrade `.streamlit/config.toml`, `btl/dashboard/assets/theme.css`, and `btl/dashboard/ui.py` to a unified Dark Command Center design system with dark Plotly theming and a zero-rerun client-side JS countdown enhancer; rebuild `btl/dashboard/views/home.py` into the 4-tier Command Center layout and enrich `1_Overview.py`, `2_Pipeline.py`, `3_Products.py`, `5_Trends.py`, `6_Anomalies.py`, and `7_Data_Quality.py` with Funnel, Treemap, Multi-Platform Spline Area, ML Multi-Dimensional Scatter/Bubble, Anomaly Heatmap, Price Box Plot, and Rule Pass-Rate charts.

**Tech Stack:** Python 3.11, Streamlit, Plotly (`plotly.express`, `plotly.graph_objects`), `zoneinfo.ZoneInfo`, `streamlit.testing.v1.AppTest`, Docker Compose (`sentinel-nonai`).

**Spec:** `/mnt/DATA/TaiLieuHocTap/big data/btl/docs/superpowers/specs/2026-12-29-dark-command-center-ui-design.md`

## Global Constraints

- Preserve all 14 routes in `dashboard/navigation.py` (`/home`, `/overview`, `/search`, `/basic-analytics`, `/products`, `/reviews`, `/trends`, `/articles`, `/retail-history`, `/streaming`, `/anomalies`, `/lineage`, `/pipeline`, `/quality`).
- Keep `DASHBOARD_DATA_SCOPE` code fallback as `"real"` when env var is unset (so isolated unit tests in `tests/test_dataset_dashboard.py` pass unchanged), while setting `DASHBOARD_DATA_SCOPE: all` for the `dashboard` service in `docker-compose.yml` and preferring `sim-marketplace` when `scope == "all"` and `serving_commerce` has not yet been chosen by the user.
- Never invent numbers when warehouse tables are empty (`"Chưa có dữ liệu"` contract on empty DB; `"90.0%"` formatting on `dq_score=90.0`).
- Never use `[data-testid="stSidebar"] *{font-family:inherit}` in `theme.css` so Material Symbols icons remain crisp.
- Never combine distinct currencies on a single price axis without faceting by `currency`.
- Ruff Python 3.11 check (`ruff check .`) and `python -m compileall -q .` must exit 0.

## Review Focus

1. Empty SQLite warehouse cold start across all 14 pages must render clean empty states (`"Chưa có dữ liệu"`) with zero `KeyError`, `ZeroDivisionError`, or `ValueError` in new Funnel/Treemap/Scatter/Box/Schedule components.
2. Cron schedule parsing for daily expressions (`0 9 * * *`, `0 10 * * *`, `0 11 * * *`) across midnight boundaries in `Asia/Ho_Chi_Minh` and missing/unreadable `SOURCE_JOBS_CONFIG` must return accurate `HH:MM:SS` or safe `"Nạp theo phiên"` fallback without crashing.
3. Kafka DLQ reconciliation (`reconcile_pipeline_funnel`) must handle both live MinIO/local Data Lake `bronze/dead-letter` + `source_quality` artifacts (`24,684 -> 120 DLQ -> 24,564`) and pure SQLite unit-test mode where `selected_dataset_lake()` is `None` or offline.
4. Multi-platform time-window filtering (`7 ngày`, `14 ngày`, `30 ngày`, `Toàn bộ`) on `home.py` must slice relative to the dataset's latest observed date (`max(date)`), NOT wall-clock `datetime.now()`, so historical/snapshot datasets never go blank when `7 ngày` is clicked!
5. Cross-page links (`st.page_link`), sidebar scope/dataset switching (`all`, `real`, `simulation`, `unverified`), deep-links (`/overview`, `/anomalies`, `/pipeline`, `/search`, `/lineage`, `/streaming`, `/retail-history`), and CSV exports must work seamlessly together without session-state collisions.

---

### Task 1: Schedule Countdown, Pipeline DLQ Reconciliation & Keyword Extractor (`dashboard/schedule_status.py`)

**Files:**
- Create: `btl/dashboard/schedule_status.py`
- Test: `btl/tests/test_dashboard_schedule_status.py`

**Interfaces:**
- Produces:
  - `compute_next_cron_run(cron_expr: str, tz_name: str, now_utc: datetime | None = None) -> datetime | None`
  - `format_countdown_hms(seconds: int | float | None) -> str`
  - `load_schedule_overview(config_path: str | Path | None = None, now_utc: datetime | None = None, active_dataset_id: str | None = None) -> dict`
  - `reconcile_pipeline_funnel(quality_df: pd.DataFrame, *, products_count: int = 0, reviews_count: int = 0, gold_rows: int = 0, anomaly_count: int = 0, lake: Any = None) -> dict`
  - `extract_hot_keywords(texts: Iterable[str], top_n: int = 10) -> list[tuple[str, int]]`
  - `collect_system_inventory(registry_path: str | Path | None = None) -> list[dict]`

- [ ] **Step 1: Write failing unit tests in `btl/tests/test_dashboard_schedule_status.py`** covering cron rollover across midnight in `Asia/Ho_Chi_Minh`, `manifest.json` aggregation + paused-scheduler detection (>36h stale), snapshot dataset attribution (`sim-marketplace` vs `tiki`), DLQ reconciliation (`24,564` SQL valid + `120` lake DLQ = `24,684` raw input, plus no-lake fallback), and Vietnamese/English hot-keyword extraction.
- [ ] **Step 2: Run pytest on `btl/tests/test_dashboard_schedule_status.py` and verify RED.**
- [ ] **Step 3: Implement `btl/dashboard/schedule_status.py`.**
- [ ] **Step 4: Run pytest on `btl/tests/test_dashboard_schedule_status.py` and verify GREEN.**

---

### Task 2: Unified Dark Command Center Theme, Sidebar Quota/Countdown & Default Full-Dataset Selection

**Files:**
- Modify: `btl/.streamlit/config.toml`
- Modify: `btl/dashboard/assets/theme.css`
- Modify: `btl/dashboard/ui.py`
- Modify: `btl/dashboard/utils.py`
- Modify: `btl/docker-compose.yml`
- Test: `btl/tests/test_dashboard_dark_command_center.py`

**Interfaces:**
- Consumes: `load_schedule_overview`, `format_countdown_hms` from `dashboard.schedule_status`.
- Produces in `dashboard.ui`:
  - `DARK_COLORS: list[str]`
  - `hero_card(eyebrow: str, value: str, subtitle: str, footer_note: str, *, tone: str = "cyan", icon: str = "◈", sparkline: list[float] | None = None) -> None`
  - `pipeline_stepper(steps: list[dict]) -> None`
  - `inject_live_countdown_script() -> None`
  - Updated dark `chart()`, `metric_html()`, `setup_page()`, and `sidebar()` (with storage bar + next-scan `HH:MM:SS` footer card, and smart default `sim-marketplace` selection ONLY when `scope == "all"` and `serving_commerce` is not yet set in `st.session_state`).

- [ ] **Step 1: Write failing tests in `btl/tests/test_dashboard_dark_command_center.py`** verifying dark config/CSS invariants (no Material icon override, dark palette `#0b111e` / `#131c2e`), HTML escaping on `hero_card` & `pipeline_stepper`, `scope="all"` preferring `sim-marketplace` when available while `scope="real"` still selects `tiki`.
- [ ] **Step 2: Run pytest on `btl/tests/test_dashboard_dark_command_center.py` and verify RED.**
- [ ] **Step 3: Update `config.toml`, `theme.css`, `ui.py`, `utils.py`, and `docker-compose.yml` (`DASHBOARD_DATA_SCOPE: all` on `dashboard`).**
- [ ] **Step 4: Run `btl/tests/test_dashboard_dark_command_center.py` + existing `test_dashboard_*.py` & `test_dataset_dashboard.py` to verify GREEN.**

---

### Task 3: Redesign Home Command Center (`dashboard/views/home.py`) & Pipeline/Schedule Hub (`pages/2_Pipeline.py`)

**Files:**
- Modify: `btl/dashboard/views/home.py`
- Modify: `btl/dashboard/pages/2_Pipeline.py`
- Test: `btl/tests/test_dashboard_dark_command_center.py`

- [ ] **Step 1: Add failing `AppTest` tests** for:
  - `home.py`: empty-DB `"Chưa có dữ liệu"` & `"90.0%"` DQ contract preserved; time-window selector (`7 ngày`, `14 ngày`, `30 ngày`, `Toàn bộ`) anchored to `max(date)` so historical datasets stay populated; multi-platform spline trend chart (`TIKI`, `SHOPEE`, `LAZADA`); 5-step Pipeline Stepper; Anomaly Alerts table with platform/severity badges; Category progress bars & real keyword tags; System-Wide Inventory strip.
  - `2_Pipeline.py`: Schedule table + next-scan countdown card, Medallion + DLQ Plotly Funnel chart, Data Lake layer Donut + Bar charts, and Bronze sample viewer.
- [ ] **Step 2: Run pytest to verify RED.**
- [ ] **Step 3: Implement `btl/dashboard/views/home.py` and `btl/dashboard/pages/2_Pipeline.py`.**
- [ ] **Step 4: Run pytest to verify GREEN.**

---

### Task 4: Multi-Chart Analytics Upgrades Across `1_Overview.py`, `3_Products.py`, `5_Trends.py`, `6_Anomalies.py`, `7_Data_Quality.py`

**Files:**
- Modify: `btl/dashboard/pages/1_Overview.py`
- Modify: `btl/dashboard/pages/3_Products.py`
- Modify: `btl/dashboard/pages/5_Trends.py`
- Modify: `btl/dashboard/pages/6_Anomalies.py`
- Modify: `btl/dashboard/pages/7_Data_Quality.py`
- Test: `btl/tests/test_dashboard_dark_command_center.py`

- [ ] **Step 1: Add failing `AppTest` tests** asserting:
  - `1_Overview.py` renders Category→Brand `Treemap` alongside 7-day spline area, category donut, and top brands bar.
  - `6_Anomalies.py` renders multi-dimensional ML vs Statistical `Scatter` timeline + Daily Detector `Heatmap` / Stacked Bar while preserving all 14 columns of the detail table and `"Chưa có đánh giá thống kê"`.
  - `3_Products.py` renders currency-faceted Price `Box` plot alongside Price-vs-Rating `Scatter` while preserving `Tìm sản phẩm` and `Xóa bộ lọc`.
  - `7_Data_Quality.py` renders Rule Pass-Rate horizontal bar chart alongside rule evaluation table.
- [ ] **Step 2: Run pytest to verify RED.**
- [ ] **Step 3: Implement the chart & sectioned-layout upgrades on `1_Overview.py`, `3_Products.py`, `5_Trends.py`, `6_Anomalies.py`, and `7_Data_Quality.py`.**
- [ ] **Step 4: Run full unit + Spark test suite (`pytest -m "unit or spark"`) + `ruff check .` + `compileall` to verify 100% GREEN.**

---

### Task 5: Live Docker Redeployment, Strict End-User 14-Page Exhaustive Audit & Doc/Slide Screenshot Sync

**Files:**
- Rebuild & restart: `sentinel-application:local` -> `sentinel-nonai-dashboard-1`
- Verify & capture: All 14 live pages via headless Chromium / WebSocket inspection & `AppTest` full-matrix audit
- Sync screenshots: `SentinelAI_Slide_BaoCao_29-12-2026.pptx` (Slide 13) & `SentinelAI_BaoCaoHeThong_ChiTiet_29-12-2026.docx` (`Hình 5.1`, `Hình 5.2`)

- [ ] **Step 1: Rebuild `sentinel-application:local` and recreate `sentinel-nonai-dashboard-1` (`DASHBOARD_DATA_SCOPE=all`).**
- [ ] **Step 2: Run strict end-user QA script across ALL 14 live routes, every scope (`all`, `real`, `simulation`, `unverified`), every dataset switch, every filter/reset/search/lineage/streaming/CSV interaction, checking for 0 exceptions, 0 broken links, 0 contrast/overlap defects, and 100% cross-page data consistency.**
- [ ] **Step 3: Capture high-DPI Retina screenshots of the new Dark Command Center UI, visually inspect every screenshot, and update Slide 13 of `SentinelAI_Slide_BaoCao_29-12-2026.pptx` and `Hình 5.1–5.2` of `SentinelAI_BaoCaoHeThong_ChiTiet_29-12-2026.docx`.**
