"""Metrics pushes: right names, own grouping key per kind, and never fatal."""

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from pipeline import metrics
from pipeline.quality import CheckResult


@pytest.fixture
def gateway(monkeypatch):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_PUT(self):  # push_to_gateway uses PUT: replace the whole group
            body = self.rfile.read(int(self.headers["Content-Length"])).decode()
            received.append((self.path, body))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("PUSHGATEWAY_URL", f"http://127.0.0.1:{server.server_port}")
    yield received
    server.shutdown()


def test_load_metrics_go_to_their_own_group(gateway):
    metrics.push_load(
        logical_hour_ts=1.0,
        extracted=100,
        valid=90,
        quarantined=10,
        inserted=80,
        updated=5,
        api_errors=3,
        watermark_ts=1_800_000_000.0,
        newest_record_ts=1_700_000_000.0,
        consecutive_empty=0,
    )
    ((path, body),) = gateway
    assert path == "/metrics/job/crm_pipeline/kind/load"
    assert "crm_run_quarantine_ratio 0.1" in body
    assert "crm_watermark_timestamp_seconds 1.8e+09" in body
    assert "crm_consecutive_empty_runs 0.0" in body
    assert "crm_newest_record_timestamp_seconds 1.7e+09" in body


def test_dq_metrics_are_labelled_per_check(gateway):
    metrics.push_dq(
        [
            CheckResult("freshness", "error", True, 10.0, "<= 7200"),
            CheckResult("volume_nonzero", "warn", False, 0, "> 0"),
        ]
    )
    ((path, body),) = gateway
    assert path.endswith("/kind/dq")
    assert 'crm_dq_check_passed{check="freshness",severity="error"} 1.0' in body
    assert 'crm_dq_check_passed{check="volume_nonzero",severity="warn"} 0.0' in body


def test_no_gateway_configured_is_a_no_op(monkeypatch):
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    metrics.push_success(1.0)


def test_a_down_gateway_never_fails_the_caller(monkeypatch, caplog):
    monkeypatch.setenv("PUSHGATEWAY_URL", "http://127.0.0.1:9")
    metrics.safe(metrics.push_success, 1.0)
    assert "metrics push failed" in caplog.text
