"""Launch the Streamlit dashboard router without legacy pages/ cold-start fallback."""

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def disable_legacy_pages_directory() -> None:
    from streamlit.runtime.pages_manager import PagesManager

    # Prevent Streamlit's first cold-start session from running _mpa_v1 against
    # dashboard/pages/ before dashboard/app.py registers st.navigation() routes.
    PagesManager.uses_pages_directory = False


def build_streamlit_argv(extra_args: list[str] | None = None) -> list[str]:
    return ["streamlit", "run", str(ROOT / "dashboard/app.py"), *list(extra_args or [])]


def main(argv: list[str] | None = None) -> int:
    from streamlit.web import cli as stcli

    disable_legacy_pages_directory()
    sys.argv = build_streamlit_argv(sys.argv[1:] if argv is None else argv)
    stcli.main()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
