"""Test parse_timestamp timezone handling."""

from __future__ import annotations

import datetime as dt
import json
import site
from pathlib import Path

import pandas as pd

parent_dir = Path(__file__).parent.parent.parent
site.addsitedir(str(parent_dir))

from ionbus_fast_persist import parse_timestamp
from ionbus_fast_persist.fast_persist_common import (
    normalize_datetime_fields,
    serialize_to_json,
)


def test_pandas_timestamps() -> None:
    """Preserve timestamp precision and offsets through JSON storage."""
    naive = pd.Timestamp("2025-01-15 10:30:00.123456")
    aware = pd.Timestamp("2025-01-15 10:30:00-05:00")
    assert parse_timestamp(naive) == naive.tz_localize("UTC")
    assert parse_timestamp(aware) == aware
    data = {"timestamps": [naive, aware]}
    restored = normalize_datetime_fields(json.loads(serialize_to_json(data)))
    assert restored["timestamps"] == [naive.tz_localize("UTC"), aware]
    assert restored["timestamps"][1].utcoffset() == dt.timedelta(hours=-5)


def test_iso_timestamps() -> None:
    """Honor explicit offsets and assume UTC for naive ISO strings."""
    utc = dt.datetime(2025, 1, 15, 10, 30, tzinfo=dt.timezone.utc)
    assert parse_timestamp("2025-01-15T10:30:00") == utc
    assert parse_timestamp("2025-01-15T10:30:00Z") == utc
    offset = parse_timestamp("2025-01-15T10:30:00-05:00")
    assert offset == utc + dt.timedelta(hours=5)
    assert offset.utcoffset() == dt.timedelta(hours=-5)


if __name__ == "__main__":
    test_pandas_timestamps()
    test_iso_timestamps()
