"""Scam-model features: point in time, no leaky columns in the real model, a clean time split."""

from datetime import UTC, datetime, timedelta

import numpy as np
import pytest

from pipeline import star
from scam_model import features as F
from tests.test_load import conn, db, pg_available  # noqa: F401

T0 = datetime(2026, 11, 3, 6, tzinfo=UTC)


def test_the_real_feature_set_has_no_leaky_columns():
    assert not set(F.SAFE) & set(F.LEAKY)
    assert "reported_by_customer" not in F.SAFE and "message_length" not in F.SAFE


def test_split_windows_are_in_order_with_no_overlap():
    s = F.make_split(T0)
    assert s.train[0] == T0
    assert s.train[1] == s.valid[0] and s.valid[1] == s.test[0]
    assert s.train[0] < s.train[1] < s.valid[1] < s.test[1]
    assert s.test[1] - T0 == timedelta(days=28)  # 2 days of a 30-day timeline left for labels


def test_encode_maps_categories_and_keeps_missing_as_nan():
    row = ("rec_1", T0, "sms", "west", 7, 2, 3, 1, 12, None, 140, 150, 0, 1)
    unknown = ("rec_2", T0, "fax", "mars", 7, 2, 0, 0, 1, 2.5, None, 99, 1, 0)
    ds = F.encode([row, unknown])
    assert ds.select(("channel", "region")).tolist() == [[3, 4], [-1, -1]]
    assert np.isnan(ds.select(("days_since_phone_change",))[0, 0])
    assert ds.select(("days_since_phone_change",))[1, 0] == 2.5
    assert ds.select(("message_length_first",))[0, 0] == 140
    assert np.isnan(ds.select(("message_length_first",))[1, 0])
    assert ds.y.tolist() == [1, 0]
    assert ds.prevalence == 0.5


# ---------------------------------------------------------------- point in time, on a toy SCD2


def _insert(c, rid: str, phone: str, when: datetime) -> None:
    c.execute(
        """INSERT INTO core.customer_interactions VALUES
           (%s, 'cus_1', %s, 'sms', 'agt_0001', 'west', 100, 1, false, 400, false, false,
            %s, %s, now(), now(), 'test')""",
        (rid, phone, when, when),
    )


@pytest.mark.skipif(not pg_available(), reason="Postgres not running (make up)")
def test_phone_change_feature_only_uses_the_past(conn):  # noqa: F811
    # same customer: old number, then a new number first seen at T0+10d, used again 3 days later
    _insert(conn, "rec_a", "+1-000-000-0001", T0 + timedelta(days=1))
    _insert(conn, "rec_b", "+1-000-000-0001", T0 + timedelta(days=9))  # just before the change
    _insert(conn, "rec_c", "+1-000-000-0002", T0 + timedelta(days=10))
    _insert(conn, "rec_d", "+1-000-000-0002", T0 + timedelta(days=13))
    star.build_star(conn)
    ds = F.load(conn, T0, T0 + timedelta(days=30), min_coverage=0)
    days = ds.select(("days_since_phone_change",))[:, 0]
    assert np.isnan(days[0]) and np.isnan(days[1])  # the future change doesn't leak backwards
    assert days[2] == 0.0  # first sighting of the new number
    assert days[3] == pytest.approx(3.0)
    assert F.timeline_start(conn) == T0 + timedelta(days=1)
    with pytest.raises(RuntimeError, match="backfill-first-seen"):
        F.load(conn, T0, T0 + timedelta(days=30))  # first_seen empty: refuse, don't fall back
