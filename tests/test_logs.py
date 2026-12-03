"""Every pipeline log line is JSON and carries the load run id."""

import json
import logging
from datetime import UTC, datetime

from pipeline import logs


def test_json_line_carries_run_id_and_fields():
    record_holder = []

    class Capture(logging.Handler):
        def emit(self, record):
            line = json.loads(logs.JsonFormatter().format(record))
            line["filename"] = record.filename
            record_holder.append(json.dumps(line))

    base = logging.getLogger("pipeline.test_logs")
    base.addHandler(Capture())
    base.setLevel(logging.INFO)
    log = logs.get_logger("pipeline.test_logs")
    hour = datetime(2025, 7, 15, 10, tzinfo=UTC)
    with logs.run_context("20250715T1000Z-abc", hour):
        log.info("merged", inserted=5)
    log.info("outside")

    inside, outside = (json.loads(x) for x in record_holder)
    assert inside["event"] == "merged" and inside["inserted"] == 5
    assert inside["load_run_id"] == "20250715T1000Z-abc"
    assert inside["logical_hour"] == "2025-07-15T10:00:00+00:00"
    assert inside["level"] == "info" and inside["logger"] == "pipeline.test_logs"
    assert inside["filename"] == "test_logs.py"  # the caller, not pipeline/logs.py
    assert "load_run_id" not in outside  # context ends with the block
