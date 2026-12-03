-- Keep the earliest version of each staged record in core.interaction_first_seen.
-- Runs right after the MERGE, in the same transaction, from the same staging rows.
-- Idempotent: re-running an hour changes nothing (same version, not earlier).
INSERT INTO core.interaction_first_seen AS t (
    record_id, version_updated_at, message_length, reported_by_customer, is_scam,
    captured_at, _run_id
)
SELECT DISTINCT ON (record_id)
       record_id, updated_at, message_length, reported_by_customer, is_scam, now(), _run_id
FROM staging.customer_interactions
ORDER BY record_id, updated_at ASC          -- a batch can hold two versions: keep the older
ON CONFLICT (record_id) DO UPDATE SET
    version_updated_at   = EXCLUDED.version_updated_at,
    message_length       = EXCLUDED.message_length,
    reported_by_customer = EXCLUDED.reported_by_customer,
    is_scam              = EXCLUDED.is_scam,
    captured_at          = EXCLUDED.captured_at,
    _run_id              = EXCLUDED._run_id
WHERE EXCLUDED.version_updated_at < t.version_updated_at;
