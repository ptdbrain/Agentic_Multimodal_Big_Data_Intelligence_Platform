"""Exercise the actual HTTPS gateway on an isolated Compose project."""

import base64
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import ssl
import subprocess
import time

import pytest


pytestmark = [pytest.mark.integration, pytest.mark.docker]
ROOT = Path(__file__).resolve().parents[2]


def test_gateway_requires_authentication_for_dashboard_health_and_websocket(tmp_path):
    if any(shutil.which(name) is None for name in ("docker", "openssl", "htpasswd")) or not os.getuid():
        pytest.skip("Requires Docker, OpenSSL, htpasswd and a non-root test user")
    if subprocess.run(
        ["docker", "image", "inspect", "sentinel-application:local"], capture_output=True
    ).returncode:
        pytest.skip("Build sentinel-application:local before running gateway integration tests")

    password = secrets.token_urlsafe(32)
    certificate = tmp_path / "cert.pem"
    key = tmp_path / "key.pem"
    htpasswd = tmp_path / "users"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
         "-keyout", str(key), "-out", str(certificate)],
        check=True, capture_output=True,
    )
    htpasswd.write_text(subprocess.run(
        ["htpasswd", "-niB", "viewer"], text=True, input=password + "\n", check=True, capture_output=True,
    ).stdout)
    htpasswd.chmod(0o600)
    app = tmp_path / "app.py"
    app.write_text('import streamlit as st\nst.write("Gateway test")\n')
    base = tmp_path / "compose.yml"
    base.write_text(f"""
services:
  dashboard:
    image: sentinel-application:local
    entrypoint: ["python", "-m", "streamlit", "run", "/tmp/gateway-test.py"]
    command: ["--server.address=0.0.0.0", "--server.port=8502", "--browser.gatherUsageStats=false"]
    ports: ["127.0.0.1:8502:8502"]
    volumes:
      - source: "{app}"
        target: /tmp/gateway-test.py
        type: bind
        read_only: true
    networks: [sentinel-network]
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://127.0.0.1:8502/_stcore/health"]
      interval: 1s
      timeout: 2s
      retries: 20
networks:
  sentinel-network:
""")
    environment = dict(
        os.environ, PRODUCTION_TLS_CERT=str(certificate), PRODUCTION_TLS_KEY=str(key),
        PRODUCTION_HTPASSWD=str(htpasswd), PRODUCTION_PROXY_UID=str(os.getuid()),
        PRODUCTION_PROXY_GID=str(os.getgid()), PRODUCTION_HTTPS_BIND="127.0.0.1", PRODUCTION_HTTPS_PORT="0",
    )
    compose = [
        "docker", "compose", "--project-directory", str(ROOT), "-p", f"sentinel-gateway-test-{secrets.token_hex(5)}",
        "-f", str(base), "-f", str(ROOT / "docker-compose.production-access.yml"),
    ]

    def run(*args):
        return subprocess.run(
            [*compose, *args], env=environment, check=True, capture_output=True, text=True, timeout=120,
        ).stdout

    services = json.loads(run("config", "--format", "json"))["services"]
    assert not services["dashboard"].get("ports")
    assert services["dashboard-gateway"]["ports"][0]["host_ip"] == "127.0.0.1"
    try:
        run("up", "-d", "--no-build", "--wait", "--wait-timeout", "45")
        port = int(run("port", "dashboard-gateway", "8443").strip().rsplit(":", 1)[1])
        context = ssl.create_default_context(cafile=str(certificate))
        authorization = "Basic " + base64.b64encode(f"viewer:{password}".encode()).decode()
        websocket = {
            "Connection": "Upgrade",
            "Upgrade": "websocket",
            "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
            "Sec-WebSocket-Version": "13",
            "Sec-WebSocket-Protocol": "streamlit",
            "Origin": f"https://127.0.0.1:{port}",
        }

        def get(path, headers=None):
            connection = http.client.HTTPSConnection("127.0.0.1", port, context=context, timeout=5)
            try:
                connection.request("GET", path, headers=headers or {})
                response = connection.getresponse()
                body = response.read() if response.status != 101 else b""
                return response.status, response.headers, body
            finally:
                connection.close()

        for attempt in range(20):
            try:
                status, headers, _ = get("/")
                break
            except (OSError, http.client.HTTPException):
                if attempt == 19:
                    raise
                time.sleep(0.25)
        assert status == 401
        assert headers["WWW-Authenticate"].startswith("Basic ")
        assert get("/", {"Authorization": "Basic " + base64.b64encode(b"viewer:wrong").decode()})[0] == 401
        assert get("/_stcore/health")[0] == 401
        assert get("/_stcore/stream", websocket)[0] == 401
        auth = {"Authorization": authorization}
        assert get("/", auth)[0] == 200
        assert get("/_stcore/health", auth)[2].strip() == b"ok"
        assert get("/_stcore/stream", {**websocket, **auth})[0] == 101
    finally:
        run("down", "--volumes", "--remove-orphans")
