# Fresh-clone check (definition of done)

Run on 2026-12-03 against commit `0e248dd`, from a new `git clone` of the public repo, with no
existing containers or volumes. The main stack was stopped first because the ports are shared.

`docker-compose.yml` pins `name: crm-pipeline`, so a second checkout would normally reuse the
same volumes. For this check the clone ran with `COMPOSE_PROJECT_NAME=crmfresh`, which gave it
its own empty volumes. Without that it wouldn't have been a fresh clone.

| step | result |
|---|---|
| `make up` | all 7 services healthy in 1 min 42 s (images from the local build cache) |
| `make demo-silent-failure` | every check PASS, exit 0; `CrmDataFreshnessLagHigh` fired 80 s after the last outage run, then resolved |
| `make demo-schema-drift` | every check PASS, exit 0; `CrmDagTaskFailed` fired after 5 s; reprocess made 0 API calls |
| `make test` | 105 passed, 1 skipped (`tests/test_ci.py`, which is only enforced in CI) |

Exact counts differ from the committed demo outputs because each run uses the next hours of the
synthetic timeline.

Not covered by this check: `make load-history` and the classifier steps of the README tour.
They need the full 30-day history loaded, about 2 GB, and the machine didn't have that much disk
free.
