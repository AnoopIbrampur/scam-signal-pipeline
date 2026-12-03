# Interview notes

The short version of [`LEARNING.md`](../LEARNING.md), for revising before an interview. Every
number here comes from a committed benchmark or demo output, which is linked next to it.

**How to frame it, honestly.** "During my summer 2025 data-engineering internship at UnifyCX I
worked on an hourly CRM-to-warehouse pipeline for scam detection. I don't have that code or
data, so I rebuilt the architecture from scratch on synthetic data to understand each piece
and to prove the two incident fixes." Don't present the rebuild's numbers as UnifyCX's numbers.
They describe this repo's mock, running on a laptop.

## The 30-second pitch

An hourly pipeline: CRM REST API → raw S3 → schema contract → incremental warehouse load
(watermark + MERGE) → star schema → monitoring → scam classifier. Airflow schedules it, with
retries. Prometheus and Grafana watch the *data* from outside the scheduler. Rerunning any hour
never duplicates anything, and any hour can be rebuilt from S3 without calling the API again.

## Numbers worth remembering

| claim | number | source |
|---|---|---|
| incremental vs full reload | 0.27 s per hourly run (median) vs 76.8 s to reload 30 days (1.36M rows) | [benchmarks](benchmarks.md) |
| star schema vs flat table | 3.5–4.8x faster on 5 business questions, identical answers | [benchmarks](benchmarks.md) |
| async extraction | 5.8x faster than sequential at 100 ms API latency | [benchmarks](benchmarks.md) |
| silent failure, same 3-hour outage | buggy code loses 6,619 of 12,505 records (53%); the fix loses 0; freshness alert fires 75 s after the third empty run | [incident 1](incidents/01-silent-failure.md) |
| schema drift | 100% of v2 records rejected, 0 bad rows loaded; recovered from S3 with 0 API calls; 12,505/12,505 identical to the API | [incident 2](incidents/02-schema-drift.md) |
| scam classifier (test set, 3.0% scams) | LightGBM PR-AUC 0.493 vs logistic regression 0.381 (difference +0.112, 95% CI +0.104 to +0.121) | [model](model.md) |
| review queue, top 2% of interactions | precision 0.60, recall 0.34 | [model](model.md) |
| leakage | adding the current-state "reported by customer" flag inflates PR-AUC to 0.605; that flag is set *after* the fact | [model](model.md) |

## Incident 1: green DAG, stale data (30 seconds)

> At UnifyCX: the CRM API failed, our extract step caught the error, logged it and carried on
> with zero rows, so the DAG stayed green, and the watermark moved forward anyway. There was no
> freshness check on the data itself. The fix there: fail the task on errors, retries plus
> alerts, a freshness check, and advance the watermark only after a successful load.
>
> Then the rebuild: I reproduced it on synthetic data to prove the fix. On the same 3-hour
> outage the buggy code loses 53% of the records and the fixed code loses none. Building the
> drill also taught me something new: my first freshness alert measured the watermark, which
> the bug keeps moving, so it would have stayed quiet. It now measures the newest record
> actually in the warehouse.

## Incident 2: unannounced schema change (30 seconds)

> At UnifyCX the CRM changed its timestamp format from `2025-07-15 14:30:00` to `2025-07-15T14:30:00Z`
> with no notice, which broke parsing and the watermark logic. The fix: a schema contract that
> runs before loading and fails the run loudly, an explicit adapter for the new format, and a
> reprocess of the failed batch from the raw files already in S3. In my rebuild the contract
> rejects 100% of the new records, nothing bad reaches the warehouse, and recovery takes zero
> API calls. Then the people part: ask the upstream team for versioning or a changelog.

## The model (30 seconds)

> This part is the rebuild only, on synthetic labels from the generator's own formula, so the
> numbers show the method, not real-world performance. Scams are 3% of interactions, so I measured PR-AUC, not accuracy or ROC-AUC, and split by
> time, not at random. The first version looked weak until I found the leak: the warehouse
> stores each record's *current* state, which includes things that only happen after a scam is
> reported. I added a point-in-time table that keeps each record as first seen. On that,
> LightGBM reached 0.49 PR-AUC against a 0.03 baseline, beating logistic regression by 0.11
> with a bootstrap interval that excludes zero. Class weights didn't help ranking and broke
> calibration, so I left them out.

## Likely questions, one-line answers

The full answers are in LEARNING.md under each phase's "Interview questions" boxes.

**Extraction**
- *Incremental extraction from an API?* An `updated_since` window from the watermark minus a
  15-minute lookback for late commits; the idempotent load absorbs the overlap.
- *429 vs 500 vs 400?* Retry 429 (honour `Retry-After`) and 5xx with exponential backoff and
  jitter, then fail loudly. Never retry a 400: it's your bug.
- *Cursor pagination is slow; how do you go faster?* One cursor chain can't be parallelised, so
  partition the query by time window and run the partitions concurrently, with a cap.

**Storage and loading**
- *Why land raw in S3 first?* Replay without the API, an audit trail, and a cheap way to
  reprocess after a bug. Incident 2 used exactly that.
- *Idempotent S3 writes?* A deterministic path per hour, plus a manifest written last as the
  commit marker.
- *Idempotent load?* MERGE on `record_id`, dedupe within the batch, update only when the
  incoming version is newer.
- *Incremental or full reload?* Full when the table is small or has no change timestamp;
  incremental when it's large or the source is rate-limited.
- *How do you prove there are no duplicates?* Run an hour twice and compare fingerprints; count
  `record_id` against distinct `record_id`.

**Modelling**
- *Star vs flat vs 3NF?* 3NF for apps that write, a star for analytics (shared definitions, SCD
  history), one big table for raw speed in columnar warehouses at the cost of consistency.
- *SCD1 vs SCD2?* SCD1 overwrites; SCD2 keeps a row per version with validity dates, so facts
  join to the attributes as they were at the time.

**Orchestration and monitoring**
- *Idempotent Airflow task?* Write to a location derived from its interval and replace it,
  MERGE on a key, never move the watermark backwards; then retries and backfills are just
  "run it again".
- *Why `max_active_runs=1`?* Runs share a watermark and a staging table; parallel hours could
  move the watermark past data that isn't loaded yet.
- *Catching silent failures?* Freshness and volume checks on the data, alerted from outside the
  scheduler, plus an alert for when the metric goes missing.
- *Testing an alert?* promtool unit tests on synthetic series, plus a live drill that breaks the
  real thing.

**Machine learning**
- *Leakage?* For every column ask "when does it get its value?"; measure how often later
  versions change it; run an ablation.
- *Imbalance?* Pick the right metric and a capacity-based threshold first; keep weights or
  resampling only if validation improves.
- *Unknown scam patterns?* An unsupervised second stream (Isolation Forest, PR-AUC 0.119 here),
  reviewed separately because it's much weaker than the supervised model.

## What I'd do differently in production

- Snowflake instead of Postgres: primary keys aren't enforced, so the MERGE's dedupe is the
  only thing keeping keys unique; `COPY INTO` straight from the S3 stage.
- Alertmanager to route alerts to on-call; this repo only evaluates and displays them.
- Score the model inside the hourly DAG, and monitor the score distribution for drift (the share
  of new accounts fell from 51% to 4% over the synthetic month).
- The point-in-time table starts filling on the day it's deployed. A real API can't replay the
  past the way this mock's clock can.
