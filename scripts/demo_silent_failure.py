"""Incident 1, reproduced: the DAG was green, the data was stale.

A REPRODUCTION ON SYNTHETIC DATA. Not the company's code: a deliberately buggy mode of this
repo's extract (BUGGY_SWALLOW_ERRORS=1) that does what the original did.

The same five hours are played twice, against a sandbox warehouse (see demo_common.py):

    H0        healthy
    H1..H3    the CRM API returns HTTP 500s (a 3-hour outage)
    H4        API back

Scenario A, buggy code: the extract catches the error, logs it, and carries on with zero rows;
the watermark still moves to the end of the window; the run is green. Prometheus's freshness
alert (based on the newest record actually in the warehouse) must fire anyway.

Scenario B, fixed code (today's default): the extract fails, the run is red, the watermark does
not move, and the first run after the outage reads everything since the watermark. Nothing lost.

    make demo-silent-failure        (needs `make up`; about 5 minutes)
"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta

import demo_common as d

BUGGY = {"BUGGY_SWALLOW_ERRORS": "1"}
LOOKBACK = timedelta(minutes=15)
LATE_MAX = timedelta(minutes=10)  # mock_crm/generate.py: late commits are 1-10 min late


def fmt(ts: datetime | None) -> str:
    return ts.strftime("%m-%d %H:%M:%S") if ts else "none"


def lag(source_now: datetime, ts: datetime | None) -> str:
    if ts is None:
        return "n/a"
    minutes = (source_now - ts).total_seconds() / 60
    return f"{int(minutes // 60)}h{int(minutes % 60):02d}m"


def play(hours: list[datetime], env: dict[str, str]) -> tuple[dict, list[dict]]:
    """Run the five hours with the outage in the middle. Returns the sandbox snapshot + a log."""
    conn, _ = d.fresh_sandbox()
    rows = []
    d.say(
        f"   {'hour':<12} {'API':<8} {'DAG run':<8} {'loaded':>7}  {'watermark':<15}"
        f" {'data lag':>9} {'wm lag':>8}"
    )
    for i, h in enumerate(hours):
        outage = i in (1, 2, 3)
        d.crm_config(outage=outage)
        before = d.record_versions(conn)
        state = d.run_hour(h, env)
        source_now = h + timedelta(hours=1) + d.RUN_DELAY
        wm, newest = d.watermark(conn), d.newest_record(conn)
        loaded = len(d.record_versions(conn) - before)
        rows.append(
            {
                "hour": h,
                "outage": outage,
                "state": state,
                "wm": wm,
                "newest": newest,
                "loaded": loaded,
            }
        )
        d.say(
            f"   {h:%m-%d %H:00}  {'500s' if outage else 'ok':<8} {state:<8} {loaded:>7}"
            f"  {fmt(wm):<15} {lag(source_now, newest):>9} {lag(source_now, wm):>8}"
        )
    snap = {
        "versions": d.record_versions(conn),
        "per_hour": d.rows_per_hour(conn, hours),
        "dupes": d.duplicates(conn),
    }
    return snap, rows


def main() -> None:
    hours = d.demo_hours(5)
    h0, h3, h4 = hours[0], hours[3], hours[4]
    with d.demo_session("demo-silent-failure"):
        # ------------------------------------------------------------ A: buggy
        d.step("Scenario A: the buggy extract (BUGGY_SWALLOW_ERRORS=1), outage in H1..H3")
        d.crm_config(outage=False)
        # play H0..H3 first, stop with the source clock at the end of the outage
        buggy_snap, buggy = play(hours[:4], BUGGY)
        d.check(
            all(r["state"] == "success" for r in buggy),
            "every buggy run is GREEN, outage hours included",
        )
        out = [r for r in buggy if r["outage"]]
        d.check(all(r["loaded"] == 0 for r in out), "the outage hours loaded 0 rows")
        d.check(
            buggy[3]["wm"] is not None and buggy[3]["wm"] >= h3 + timedelta(minutes=59),
            f"the watermark moved anyway, to {fmt(buggy[3]['wm'])} (end of the outage)",
        )

        d.step("Prometheus, with the source clock at the end of the outage")
        d.say("   (waiting for the next scrape and rule evaluation...)")
        fired_after = d.wait_for_alert("CrmDataFreshnessLagHigh", timeout_s=240)
        data_lag = d.prom_value("crm:data_lag_seconds")
        wm_lag = d.prom_value("crm:watermark_lag_seconds")
        d.say(
            f"   crm:data_lag_seconds      = {data_lag and data_lag / 3600:.2f} h"
            "   (source clock - newest record in the warehouse)"
        )
        d.say(
            f"   crm:watermark_lag_seconds = {wm_lag and wm_lag / 60:.0f} min"
            "   (source clock - watermark: looks healthy, and is wrong)"
        )
        d.check(
            fired_after is not None,
            f"CrmDataFreshnessLagHigh fired ({fired_after:.0f} s after the last outage run)"
            if fired_after
            else "CrmDataFreshnessLagHigh fired",
        )
        d.check(
            d.alert_state("CrmZeroRowsTwoRuns") == "firing",
            "CrmZeroRowsTwoRuns is firing too (3 empty runs in a row)",
        )
        d.check(
            d.alert_state("CrmDagTaskFailed") != "firing",
            "nothing says a task FAILED: from Airflow's side all is well",
        )

        hold = int(os.getenv("DEMO_HOLD_SECONDS", "0"))
        if hold:  # time to look at Grafana (http://localhost:3000) while the alert is firing
            d.say(f"   holding {hold} s: open Grafana now")
            time.sleep(hold)

        d.step("API back: H4 with the buggy code")
        # same sandbox: H4 runs on top of scenario A's state
        d.crm_config(outage=False)
        state = d.run_hour(h4, BUGGY)
        conn = d.wh.connect(d.DEMO_DSN_HOST)
        buggy_snap = {
            "versions": d.record_versions(conn),
            "per_hour": d.rows_per_hour(conn, hours),
            "dupes": d.duplicates(conn),
        }
        d.check(state == "success", "H4 green")
        d.say(
            "   rows in the warehouse, by hour of last update: "
            + ", ".join(f"{h:%H}:00={n}" for h, n in buggy_snap["per_hour"].items())
        )

        # ------------------------------------------------------------ B: fixed
        d.step("Scenario B: the fixed code, same hours, same outage")
        fixed_snap, fixed = play(hours, {})
        d.check(
            [r["state"] for r in fixed] == ["success", "failed", "failed", "failed", "success"],
            "outage hours fail RED; H0 and H4 succeed",
        )
        wm0 = fixed[0]["wm"]
        d.check(
            all(r["wm"] == wm0 for r in fixed[1:4]),
            f"the watermark stayed at {fmt(wm0)} through the outage",
        )
        d.check(
            all(n > 0 for n in fixed_snap["per_hour"].values()),
            f"H4 caught up: {fixed[4]['loaded']} rows; every hour present: "
            + ", ".join(f"{h:%H}:00={n}" for h, n in fixed_snap["per_hour"].items()),
        )
        cleared = d.wait_for_clear("CrmDataFreshnessLagHigh", timeout_s=180)
        d.check(cleared is not None, "the freshness alert resolved once the data was current")

        d.step("Did anything get lost?")
        truth = d.api_truth(h0 - LOOKBACK, h4 + timedelta(hours=1))
        lost_buggy = truth - buggy_snap["versions"]
        lost_fixed = truth - fixed_snap["versions"]
        d.say(f"   API truth for H0..H4 (newest version per record): {len(truth)} records")
        d.say(
            f"   buggy run is missing {len(lost_buggy)} of them"
            f" ({len(lost_buggy) / len(truth):.0%}), every one from the outage hours"
        )
        d.check(len(lost_buggy) > 0, "the buggy run lost data")
        lost_ts = sorted(ts for _, ts in lost_buggy)
        # The mock commits 1% of versions up to 10 min after their updated_at (late arrivals).
        # One stamped 17:56 that commits at 18:07 was invisible to the 18:05 run and became
        # visible during the outage, so it is an outage casualty too.
        outage_from = h0 + timedelta(hours=1) - LATE_MAX
        late = sum(ts < h0 + timedelta(hours=1) for ts in lost_ts)
        outside = [ts for ts in lost_ts if not outage_from <= ts < h4 - LOOKBACK]
        if lost_ts:
            d.say(f"   lost records were last updated {fmt(lost_ts[0])} .. {fmt(lost_ts[-1])}")
        d.check(
            not outside,
            "every lost record became visible during the outage"
            f" ({late} of them late arrivals stamped just before it)"
            + (
                f"; {len(outside)} outside, e.g. {[fmt(t) for t in outside[:3]]}" if outside else ""
            ),
        )
        d.check(not lost_fixed, "the fixed run has every record the API has: nothing lost")
        cmp = d.compare_with_api(
            d.wh.connect(d.DEMO_DSN_HOST), h0 - LOOKBACK, h4 + timedelta(hours=1)
        )
        d.check(
            cmp["missing"] == 0 and cmp["extra_explained"],
            "fixed warehouse matches the API row for row on "
            + ", ".join(d.COMPARED)
            + f" ({cmp['extra']} extra, each updated again after the window)",
        )
        d.check(
            fixed_snap["dupes"] == 0 and buggy_snap["dupes"] == 0,
            "no duplicate record_ids in either warehouse",
        )

        d.step("Numbers for docs/incidents/01-silent-failure.md")
        d.say(
            f"   outage: {hours[1]:%H}:00-{h4:%H}:00 (3 h); buggy watermark after the outage:"
            f" {fmt(buggy[3]['wm'])}; fixed watermark: {fmt(wm0)}"
        )
        d.say(f"   records lost by the buggy code: {len(lost_buggy)} of {len(truth)}")
        d.say(
            f"   freshness alert fired: {fired_after and round(fired_after)} s after the"
            f" last outage run; data lag then {data_lag and data_lag / 3600:.2f} h,"
            f" watermark lag {wm_lag and wm_lag / 60:.0f} min"
        )
    d.finish("demo-silent-failure")


if __name__ == "__main__":
    main()
