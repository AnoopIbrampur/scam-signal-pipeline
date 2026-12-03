"""In CI the Postgres-backed tests must RUN. Without this, a broken service would turn them into
skips and the build would still be green: the silent-failure pattern, inside the test suite."""

import os

import pytest

from tests.test_load import pg_available


@pytest.mark.skipif(not os.getenv("REQUIRE_POSTGRES"), reason="only enforced in CI")
def test_postgres_is_reachable_in_ci():
    assert pg_available(), "Postgres not reachable: the warehouse tests would silently skip"
