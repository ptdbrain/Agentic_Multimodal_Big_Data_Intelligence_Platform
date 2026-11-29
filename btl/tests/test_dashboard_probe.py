from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.request import urlopen

import pytest

from monitoring.dashboard_probe import DashboardProbe, ProbeSettings, metrics_server

pytestmark = pytest.mark.unit


@contextmanager
def endpoint(reply):
    hits = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append((self.path, self.headers.get("Authorization")))
            status, headers, body = reply(self.path)
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as httpd:
        thread = Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{httpd.server_port}", hits
        finally:
            httpd.shutdown()
            thread.join(timeout=2)


def test_success_and_latency_use_the_actual_http_response():
    with endpoint(lambda _: (200, {}, b"ok\n")) as (url, hits):
        probe = DashboardProbe(ProbeSettings(url + "/_stcore/health", budget_seconds=0.8))
        metrics = probe.collect()

    assert "sentinel_dashboard_probe_success 1\n" in metrics
    assert "sentinel_dashboard_probe_http_status 200\n" in metrics
    assert "sentinel_dashboard_probe_latency_budget_seconds 0.8\n" in metrics
    assert "sentinel_dashboard_probe_successful_duration_seconds " in metrics
    assert hits == [("/_stcore/health", None)]


@pytest.mark.parametrize(("status", "body"), [(503, b"ok"), (200, b"unhealthy"), (200, b"x" * 4097)])
def test_non_healthy_response_reports_failure_without_latency_sample(status, body):
    with endpoint(lambda _: (status, {}, body)) as (url, _):
        metrics = DashboardProbe(ProbeSettings(url)).collect()

    assert "sentinel_dashboard_probe_success 0\n" in metrics
    assert f"sentinel_dashboard_probe_http_status {status}\n" in metrics
    assert "sentinel_dashboard_probe_successful_duration_seconds " not in metrics


def test_redirect_is_not_followed():
    def reply(path):
        if path == "/redirect":
            return 302, {"Location": "/unexpected"}, b""
        return 200, {}, b"ok"

    with endpoint(reply) as (url, hits):
        metrics = DashboardProbe(ProbeSettings(url + "/redirect")).collect()

    assert "sentinel_dashboard_probe_http_status 302\n" in metrics
    assert "sentinel_dashboard_probe_success 0\n" in metrics
    assert hits == [("/redirect", None)]


@pytest.mark.parametrize(
    "url",
    [
        "http://user:secret@127.0.0.1/data",
        "http://127.0.0.1/?token=secret",
        "http://127.0.0.1/#fragment",
        "file:///run/secrets",
    ],
)
def test_url_rejects_secret_bearing_or_non_http_addresses(url):
    with pytest.raises(ValueError, match="probe URL"):
        ProbeSettings(url)


def test_authorization_can_only_be_sent_over_https(tmp_path):
    auth_file = tmp_path / "auth"
    auth_file.write_text("Basic isolated-test")
    with pytest.raises(ValueError, match="HTTPS"):
        DashboardProbe(ProbeSettings("http://dashboard:8502", authorization_file=auth_file))


def test_exporter_keeps_target_fixed_and_reports_upstream_failure_via_metrics():
    with endpoint(lambda _: (503, {}, b"unhealthy")) as (upstream, hits):
        probe = DashboardProbe(ProbeSettings(upstream + "/_stcore/health"))
        with metrics_server(probe, "127.0.0.1", 0) as exporter:
            thread = Thread(target=exporter.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{exporter.server_port}"
                with urlopen(base + "/metrics", timeout=2) as response:
                    assert response.status == 200
                    assert response.headers.get_content_type() == "text/plain"
                    assert "sentinel_dashboard_probe_success 0\n" in response.read().decode()
                with pytest.raises(OSError, match="404"):
                    urlopen(base + "/metrics?target=file:///run/secrets", timeout=2)
            finally:
                exporter.shutdown()
                thread.join(timeout=2)

    assert hits == [("/_stcore/health", None)]
