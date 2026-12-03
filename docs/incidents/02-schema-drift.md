# Postmortem 02: the CRM changed its timestamp format without telling anyone

> **This is a reproduction on synthetic data.** The original incident happened in a pipeline I
> worked on during my summer 2025 internship at UnifyCX. What I know of it, from memory: the CRM
> API's timestamps changed from `2025-07-15 14:30:00` to `2025-07-15T14:30:00Z`, which broke
> parsing and the watermark logic; the fix was to normalize timestamps, add a schema check
> before loading so it failed loudly, and reprocess the batch from S3. I don't have UnifyCX's
> code, data or logs, and this repo isn't affiliated with UnifyCX. Everything else here is this repo's synthetic CRM and pipeline.
> Every number comes from `make demo-schema-drift`; the full output of the run quoted here is in
> [`02-schema-drift-demo-output.txt`](02-schema-drift-demo-output.txt).

## Summary

The mock CRM switches to "schema v2" between two hours. Same endpoint, same `200 OK`, no version
field. Besides the real incident's timestamp change, the mock's v2 also renames `customer_phone`
to `phone_number` and sends `is_scam` as `true/false` instead of `0/1`, to show that one adapter
handles a whole version, not one field.

| | before the fix | after the fix |
|---|---|---|
| hourly runs on v2 | **fail at `validate`**: 3,135/3,135 and 5,249/5,249 records (100%) rejected by the contract | green |
| bad rows in the warehouse | 0 (nothing past the contract) | 0 |
| raw v2 pages | committed to S3 before validation | reprocessed from S3 |
| API calls to recover | n/a | **0** |
| warehouse vs API (v1) after recovery | n/a | 12,505 of 12,505 records identical; 0 duplicates |

## Timeline (demo hours, UTC, synthetic)

| time | event |
|---|---|
| 18:00, 19:00 | v1, healthy |
| ~20:00 | the CRM starts sending v2 |
| 21:05 | the 20:00 run lands the raw pages in S3, then `validate` rejects 100% (the run fails above 5%) and fails with `AirflowFailException`, no retries. The watermark holds at 19:59:59 |
| 21:05 + ~5 s | `CrmDagTaskFailed` firing; `ops.load_runs` has the error message |
| 22:05 | the 21:00 run fails the same way. Its window starts at the held watermark, so its batch also covers 20:00 |
| fix | `SCHEMA_V2_ADAPTER` on; `pipeline.cli reprocess` for 20:00 and 21:00 reads S3 only |
| 23:05 | normal hourly run on v2: green; `CrmDagTaskFailed` resolves |

## Detection

- **Reproduction:** immediate and loud. The schema contract (`pipeline/contract.py`) rejects any
  record that doesn't parse. More than 5% rejected in a run fails the whole run, rather than
  quarantining most of the hour and calling it a success. Failed runs fire `CrmDagTaskFailed`
  through the failure callback.
- **Why fail and not quarantine?** A few bad records are noise: quarantine them, load the rest,
  warn. *All* records bad means the source changed, and a human has to decide what the new shape
  means. The threshold (`MAX_QUARANTINE_RATE`, 5%) separates the two; above 1%, `CrmQuarantineRateHigh` already warns.

## Root cause

An upstream API changed its payload format without notice or versioning. The pipeline's job is
not to prevent that; it's to (1) notice, (2) not corrupt the warehouse, and (3) recover without
re-asking the source.

## Fix

1. **An explicit adapter for one known version** (`pipeline/normalize.py`): if a record looks
   like v2 (`phone_number` present, `customer_phone` absent), rename the field, convert
   `...T...Z` timestamps to the canonical format, and turn booleans into 0/1. It runs before the
   contract, which stays strict and stays v1. Anything the adapter doesn't recognise still fails
   loudly. "Accept any timestamp format" would have been easier and worse: it hides the next
   change.
2. **Reprocess from S3, not the API.** Raw pages are committed to S3 (with a manifest) *before*
   validation, so a contract failure loses nothing. `reprocess` re-validates and re-merges the
   stored batch. The demo counts the mock API's requests before and after: **0**. That matters
   when the source is rate-limited, slow, or has changed the data since.
3. **Idempotent by construction:** MERGE on `record_id`, keeping the newest `updated_at`.
   Reprocessing 21:00 a second time left the warehouse identical. The demo then compares every
   row with the API speaking v1, on `record_id, customer_phone, is_scam, created_at, updated_at,
   channel`: none missing.
   - Two records in the warehouse weren't in that API list. Both were updated again at 23:01 and
     23:04, after the compared window ended. The warehouse correctly holds their older versions
     until the next hourly run, and the demo checks that this is the only reason for any extra.

## Prevention

| layer | what | where |
|---|---|---|
| contract | strict types and formats, quarantine with the original record, fail above 5% | `pipeline/contract.py` |
| adapters | one explicit mapping per known source version, tested | `pipeline/normalize.py`, `tests/test_normalize.py` |
| storage | raw lands before validation; the manifest is the commit point | `pipeline/land.py` |
| recovery | `make reprocess HOUR=...`, no API calls | `pipeline/cli.py` |
| alerting | task failed; quarantine rate > 1% | `monitoring/prometheus/rules/crm.yml` |
| tests | `test_after_the_fix_drifted_hours_reprocess_from_s3_to_the_same_rows` | `tests/test_load.py` |
| people (not code) | ask the source team for a changelog or versioned endpoint; a contract test against their staging API | — |

## What I'd say in an interview

"The CRM changed its timestamp format with no notice. A strict schema contract caught it at
once: 100% of records rejected, so the run failed instead of half-loading. Nothing bad reached
the warehouse, because raw data lands in S3 before validation and only validated rows merge. The
fix was an explicit adapter for the new version, not a looser contract. Then I reprocessed the
affected hours from S3 with zero API calls. MERGE on the record id meant re-running an hour
couldn't create duplicates, and I checked the result row by row against the source."
