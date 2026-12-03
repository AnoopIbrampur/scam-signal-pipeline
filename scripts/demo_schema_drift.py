"""Incident 2, reproduced: the CRM changed its payload without telling anyone.

A REPRODUCTION ON SYNTHETIC DATA. The mock CRM's "schema v2" stands in for the real change:
    updated_at  "2025-07-15 14:30:00"  ->  "2025-07-15T14:30:00Z"
    customer_phone renamed to phone_number, is_scam 0/1 -> true/false

Played against a sandbox warehouse (see demo_common.py):

    H0, H1    schema v1, pipeline as it was before the fix (SCHEMA_V2_ADAPTER=0)
    H2, H3    the CRM flips to v2: the contract rejects every record, the run fails LOUDLY,
              nothing reaches the warehouse, the watermark holds. The raw pages ARE in S3.
    fix       turn the v2 adapter on (pipeline/normalize.py) and reprocess H2 and H3 from S3:
              no API calls, same rows the API would have given in v1, no duplicates
    H4        a normal hourly run on v2 with the fix: green, and the failure alert clears

    make demo-schema-drift          (needs `make up`; about 3 minutes)
"""

from __future__ import annotations

import json
import os
import subprocess
from datetime import timedelta

import demo_common as d

from pipeline.land import MANIFEST, partition_prefix

BEFORE_FIX = {"SCHEMA_V2_ADAPTER": "0"}
LOOKBACK = timedelta(minutes=15)


def reprocess(hour: object) -> subprocess.CompletedProcess:
    """The CLI, as an engineer would run it, pointed at the sandbox."""
    env = {
        **os.environ,
        "WAREHOUSE_DSN": d.DEMO_DSN_HOST,
        "RAW_BUCKET": d.DEMO_BUCKET,
        "SCHEMA_V2_ADAPTER": "1",
    }
    return subprocess.run(
        ["uv", "run", "python", "-m", "pipeline.cli", "reprocess", "--hour", hour.isoformat()],
        cwd=d.ROOT,
        env=env,
        capture_output=True,
        text=True,
    )


def quarantine_counts(conn: object) -> list[tuple]:
    return conn.execute(
        "SELECT logical_hour, status, rows_quarantined FROM ops.load_runs ORDER BY started_at"
    ).fetchall()


def main() -> None:
    hours = d.demo_hours(5)
    h0, h2, h3, h4 = hours[0], hours[2], hours[3], hours[4]
    with d.demo_session("demo-schema-drift"):
        conn, store = d.fresh_sandbox()

        d.step("H0, H1 on schema v1, pipeline as it was before the fix")
        for h in hours[:2]:
            state = d.run_hour(h, BEFORE_FIX)
            d.say(f"   {h:%m-%d %H:00}  v1  {state}")
            d.check(state == "success", f"{h:%H}:00 green")
        wm_before = d.watermark(conn)
        rows_before = len(d.core_rows(conn))

        d.step("The CRM switches to schema v2 (no announcement, same endpoint, still 200 OK)")
        d.crm_config(schema_version=2)
        for h in (h2, h3):
            state = d.run_hour(h, BEFORE_FIX)
            d.say(f"   {h:%m-%d %H:00}  v2  {state}")
            d.check(state == "failed", f"{h:%H}:00 FAILED loudly at the contract")
        d.check(d.watermark(conn) == wm_before, f"watermark held at {wm_before:%H:%M:%S}")
        d.check(len(d.core_rows(conn)) == rows_before, "no v2 record reached the warehouse")
        for h in (h2, h3):
            manifest = json.loads(store.get(partition_prefix(h) + MANIFEST))
            d.check(
                manifest["record_count"] > 0,
                f"{h:%H}:00 raw v2 pages committed to S3 before validation"
                f" ({manifest['record_count']} records)",
            )
        runs = conn.execute(
            "SELECT status, error FROM ops.load_runs WHERE logical_hour >= %s ORDER BY started_at",
            (h2,),
        ).fetchall()
        d.say("   ops.load_runs: " + "; ".join(f"{s}: {(e or '')[:90]}" for s, e in runs))

        d.step("Prometheus")
        fired = d.wait_for_alert("CrmDagTaskFailed", timeout_s=120)
        d.check(fired is not None, "CrmDagTaskFailed fired: someone gets told")

        d.step("The fix: v2 adapter on, reprocess H2 and H3 from S3 (no API calls)")
        requests_before = d.crm_requests()
        for h in (h2, h3):
            res = reprocess(h)
            d.check(
                res.returncode == 0,
                f"reprocess {h:%H}:00 exit 0"
                + ("" if res.returncode == 0 else f": {res.stderr[-400:]}"),
            )
        api_calls = d.crm_requests() - requests_before
        d.check(api_calls == 0, f"reprocessing made {api_calls} API requests")
        d.check(d.duplicates(conn) == 0, "no duplicate record_ids")

        d.step("Run an hour twice: reprocess H3 again")
        snapshot = d.core_rows(conn)
        res = reprocess(h3)
        d.check(
            res.returncode == 0 and d.core_rows(conn) == snapshot and d.duplicates(conn) == 0,
            "identical warehouse after re-running H3, no duplicates",
        )

        d.step("H4: a normal hourly run, schema still v2, fix in place")
        state = d.run_hour(h4)
        d.check(state == "success", "H4 green on v2")
        cleared = d.wait_for_clear("CrmDagTaskFailed", timeout_s=120)
        d.check(cleared is not None, "CrmDagTaskFailed resolved after the successful run")

        d.step("Is the warehouse right? Compare every row with the API speaking v1")
        d.crm_config(schema_version=1)
        cmp = d.compare_with_api(conn, h0 - LOOKBACK, h4 + timedelta(hours=1))
        d.say(f"   API (v1): {cmp['truth']} records; warehouse: {cmp['have']} records")
        d.check(
            cmp["missing"] == 0,
            "every API record is in the warehouse, identical on " + ", ".join(d.COMPARED),
        )
        d.check(
            cmp["extra_explained"],
            f"{cmp['extra']} extra record(s), each updated again after"
            f" {h4 + timedelta(hours=1):%H}:00 (next hour's run takes the newer version)",
        )
        per_hour = d.rows_per_hour(conn, hours)
        d.say(
            "   by hour of last update: " + ", ".join(f"{h:%H}:00={n}" for h, n in per_hour.items())
        )

        d.step("Numbers for docs/incidents/02-schema-drift.md")
        d.say(
            f"   drifted hours: {h2:%H}:00 and {h3:%H}:00; both failed at validate;"
            f" reprocessed from S3 with {api_calls} API calls"
        )
        d.say(
            f"   warehouse after the fix: {cmp['have']} records, {cmp['missing']} missing,"
            f" 0 duplicates"
        )
    d.finish("demo-schema-drift")


if __name__ == "__main__":
    main()
