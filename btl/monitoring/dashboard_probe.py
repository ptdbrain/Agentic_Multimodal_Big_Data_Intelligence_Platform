"""Measure the health and latency of one configured dashboard endpoint."""
import argparse
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


@dataclass(frozen=True)
class ProbeSettings:
    url: str
    budget_seconds: float = 1.0
    timeout_seconds: float = 3.0
    authorization_file: Path | None = None

    def __post_init__(self):
        url = urlsplit(self.url)
        if (url.scheme not in ('http', 'https') or not url.hostname or url.username is not None
                or url.password is not None or url.query or url.fragment):
            raise ValueError('Invalid probe URL')
        if self.authorization_file is not None and url.scheme != 'https':
            raise ValueError('Probe authorization requires HTTPS')
        if not 0 < self.budget_seconds < float('inf') or not 0 < self.timeout_seconds < float('inf'):
            raise ValueError('Probe timings must be finite and positive')


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class DashboardProbe:
    def __init__(self, settings: ProbeSettings):
        self.settings = settings
        self.opener = build_opener(ProxyHandler({}), _NoRedirect())

    def collect(self) -> str:
        status = 0
        success = False
        started = monotonic()
        try:
            headers = {}
            if self.settings.authorization_file is not None:
                headers['Authorization'] = self.settings.authorization_file.read_text(encoding='utf-8').strip()
            request = Request(self.settings.url, headers=headers)
            with self.opener.open(request, timeout=self.settings.timeout_seconds) as response:
                status = response.status
                success = status == 200 and response.read(4097).strip() == b'ok'
        except HTTPError as exc:
            status = exc.code
            exc.close()
        except (URLError, OSError, ValueError):
            pass
        result = [
            f'sentinel_dashboard_probe_success {int(success)}',
            f'sentinel_dashboard_probe_http_status {status}',
            f'sentinel_dashboard_probe_latency_budget_seconds {self.settings.budget_seconds}',
        ]
        if success:
            result.append(f'sentinel_dashboard_probe_successful_duration_seconds {monotonic() - started:.6f}')
        return '\n'.join(result) + '\n'


def metrics_server(probe: DashboardProbe, host: str, port: int) -> ThreadingHTTPServer:
    class MetricsHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != '/metrics':
                self.send_error(404)
                return
            body = probe.collect().encode()
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain; version=0.0.4; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return ThreadingHTTPServer((host, port), MetricsHandler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', required=True)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9182)
    parser.add_argument('--budget-seconds', type=float, default=1.0)
    parser.add_argument('--timeout-seconds', type=float, default=3.0)
    parser.add_argument('--authorization-file', type=Path)
    args = parser.parse_args()
    probe = DashboardProbe(ProbeSettings(args.url, args.budget_seconds, args.timeout_seconds, args.authorization_file))
    with metrics_server(probe, args.host, args.port) as server:
        server.serve_forever()


if __name__ == '__main__':
    main()
