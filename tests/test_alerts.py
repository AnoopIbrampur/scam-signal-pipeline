"""The failure callback must never raise, even when every channel is broken."""

from pipeline import alerts


def test_broken_channels_are_reported_not_raised(monkeypatch, caplog):
    monkeypatch.setenv("PUSHGATEWAY_URL", "http://127.0.0.1:9")  # nothing listens on port 9
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "http://127.0.0.1:9/hook")
    monkeypatch.setenv("WAREHOUSE_DSN", "postgresql://nobody:x@127.0.0.1:9/none")
    broken = alerts.task_failed(
        dag_id="d",
        task_id="merge",
        logical_hour="2025-07-15T10:00:00+00:00",
        load_run_id="r",
        error="RuntimeError: boom",
        log_url="http://airflow/log",
    )
    assert broken == ["metric", "load_runs", "slack"]
    assert "ALERT d.merge failed for hour 2025-07-15T10:00:00+00:00" in caplog.text


def test_no_slack_url_means_no_slack_call(monkeypatch):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    alerts.post_slack("hello")  # returns without trying the network
