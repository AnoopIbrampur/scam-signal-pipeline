"""Mock CRM API. Phase 0 placeholder: only a health endpoint.

Phase 1 adds the synthetic customer-interaction data, cursor pagination,
rate limiting and the failure modes (500s, 429s, schema v2, empty-on-error).
"""

from fastapi import FastAPI

app = FastAPI(title="Mock CRM API (synthetic data)")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
