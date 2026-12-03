# Postmortem 01: green DAG, stale data

> **This is a reproduction on synthetic data.** The original incident happened in a pipeline I
> worked on during my summer 2025 internship at UnifyCX. I don't have UnifyCX's code, data, logs
> or timeline, and this repo isn't affiliated with UnifyCX. What follows is the incident's
> *shape*, which I remember, rebuilt on this repo's synthetic CRM. Every number below comes from `make demo-silent-failure`; the full
> output of the run quoted here is in
> [`01-silent-failure-demo-output.txt`](01-silent-failure-demo-output.txt). Exact counts change a
> little between runs, because the demo uses the next few hours of the synthetic timeline.

## Summary

The source API failed for three hours. The extract step caught the errors, logged them, and
carried on with zero rows. Every hourly run went green. The watermark ("loaded up to here") still
moved forward each hour, so when the API came back the pipeline started reading **after** the
outage. The outage hours were never loaded and nothing alerted.

| | buggy code | fixed code |
|---|---|---|
| Airflow runs during the outage | 3 green | 3 red |
| watermark after the outage | 22:00 (end of the outage) | 18:59:59 (last real record) |
| records lost (of 12,505 the API had for those 5 hours) | **6,619 (53%)** | **0** |
| what tells a human | nothing, in the original | task-failure alert at once, freshness alert after 2 h |

## Timeline (demo hours, UTC, synthetic)

| time | event |
|---|---|
| 18:00 hour | healthy run, 3,489 records loaded |
| 19:00–22:00 | the CRM API returns HTTP 500 to every request |
| 19:05, 20:05, 21:05 | buggy runs: extract retries, gives up, **logs the error and returns no rows**; load, merge and the watermark update all "succeed"; the run is green |
| 22:05 | data lag 3 h 05 min. The watermark lag looks like 5 min |
| 22:05 + 75 s | `CrmDataFreshnessLagHigh` firing (didn't exist in the original) |
| 23:05 | the API has been back since 22:00; the 22:00 hour runs. The buggy run reads from 21:45 (watermark 22:00 minus a 15-minute lookback). 19:00–21:45 is a hole |

## Detection

- **Original (UnifyCX, from memory):** the extraction code caught an API error and only logged
  it, so the task "succeeded" and the DAG stayed green; there was no freshness check on the data
  itself. The fix there: fail the task on errors, retries plus alerts, a freshness check, and
  only advance the watermark after a successful load. This repo rebuilds each of those. (This
  reproduction doesn't model how the original was first noticed.)
- **Reproduction with today's monitoring, buggy code:**
  - `CrmDataFreshnessLagHigh` (newest record in the warehouse vs the source's clock, more than
    2 hours) fired 75 s after the third empty run.
  - `CrmZeroRowsTwoRuns` fired too (three empty runs in a row).
  - `CrmDagTaskFailed` stayed silent, correctly: from Airflow's side nothing failed.
  - Screenshot: [`../images/grafana-silent-failure-demo.jpg`](../images/grafana-silent-failure-demo.jpg).
- **A lesson from building the demo:** my Phase 7 freshness alert measured the *watermark*. In
  this incident the watermark kept moving, so that alert would have stayed quiet: 5 minutes of
  "lag" against 3 hours of real staleness. It now measures the newest record actually in `core`.
  The watermark lag stays on the dashboard next to it, and the gap between the two lines is the
  bug, drawn.

## Root cause

Two defects together. Either one alone would have been survivable:

1. **Errors swallowed.** The extract caught every exception and returned an empty result instead
   of failing. "No data because nothing changed" and "no data because the API is down" looked the
   same. (Reproduced by `BUGGY_SWALLOW_ERRORS=1` in `pipeline/extract.py`.)
2. **The watermark advanced to the end of the window, not to the data.** It recorded "I asked up
   to 22:00", not "I have records up to 18:59". An empty run moved it forward. (Reproduced in
   `pipeline/tasks.py::advance_watermark`.)

Contributing: no freshness check, so nothing compared the data with the clock.

## Fix (what the code does now)

- **Fail loudly:** after the retries (exponential backoff with jitter) are used up, extract
  raises. The run goes red, the failure callback writes `ops.load_runs`, pushes a failure metric,
  and `CrmDagTaskFailed` fires.
- **The watermark follows the data:** it advances only to `MAX(updated_at)` of rows actually
  merged, and never backwards (`GREATEST`). An empty or failed run leaves it alone.
- **Self-healing catch-up:** each run reads from `watermark − 15 min` to the end of its hour. The
  first run after the outage (the 22:00 hour, at 23:05) read 18:45–23:00 in one go: 9,074 records. The demo then
  compares the warehouse with the API row for row: nothing missing, no duplicates.

## Prevention

| layer | what | where |
|---|---|---|
| code | no blanket `except`; transient errors retried, then raised | `pipeline/extract.py` |
| state | watermark = data loaded, monotonic | `pipeline/tasks.py`, `pipeline/warehouse.py` |
| checks | freshness, volume, duplicates, nulls, star-vs-core after every run (error = run fails) | `pipeline/quality.py` |
| alerting, outside the scheduler | data freshness, zero rows twice, task failed, "metric missing", source down | `monitoring/prometheus/rules/crm.yml` |
| tests | `test_buggy_mode_reproduces_the_silent_failure`, promtool test "watermark moves, data doesn't" | `tests/test_load.py`, `monitoring/prometheus/tests/` |

## What I'd say in an interview

"The DAG was green and the data was three hours stale. The extract swallowed API errors and the
watermark advanced on empty runs, so the outage hours were skipped for good. I reproduced it on
synthetic data: same outage, the buggy code loses 53% of the records for those hours, the fixed
code loses none. The fix has two halves: fail loudly, and only move the watermark to data you
actually have. Then a freshness alert on the data itself, outside Airflow. Building the demo
showed me my first freshness alert was watching the watermark, which is the very number the bug
corrupts."
