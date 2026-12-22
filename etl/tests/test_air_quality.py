import json
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pytest
from weather_etl.air_quality import (
    AIR_QUALITY_SCHEMA,
    ingest_air_quality,
    last_fetched,
    parse_air_quality,
    read_air_quality,
    upsert_air_quality,
)
from weather_etl.config import City
from weather_etl.openmeteo import FetchResult

FIXTURE = Path(__file__).parent / "fixtures" / "air_quality_vienna_2026-12-20.json"
FETCHED = datetime(2026, 12, 21, 6, tzinfo=UTC)
CITY = City(id="x", name="X", country="X", lat=1, lon=2, tz="UTC", climate="arid")


def recorded(fetched_at=FETCHED, **overrides) -> FetchResult:
    payload = json.loads(FIXTURE.read_text())
    payload["hourly"].update(overrides)
    return FetchResult("u", json.dumps(payload), fetched_at, 1.0)


def test_parse_recorded_response():
    table = parse_air_quality("vienna", recorded())
    assert table.schema == AIR_QUALITY_SCHEMA
    df = table.to_pandas()
    assert len(df) == 24
    first = df.iloc[0]
    assert first.ts_utc == pd.Timestamp("2026-12-20T00:00", tz="UTC")
    assert (first.pm2_5, first.pm10, first.nitrogen_dioxide, first.ozone) == (
        19.4,
        21.0,
        31.7,
        11.0,
    )
    assert first.european_aqi == 44.0
    assert (df.city_id == "vienna").all() and (df.fetched_at == FETCHED).all()


def test_parse_drops_hours_without_any_value_but_keeps_partial_ones():
    none = [None] * 24
    aqi = [None, None] + [40] * 22
    table = parse_air_quality(
        "vienna",
        recorded(
            pm2_5=[None] + [5.0] * 23,
            pm10=none,
            nitrogen_dioxide=none,
            ozone=none,
            european_aqi=aqi,
        ),
    )
    df = table.to_pandas()
    assert len(df) == 23  # hour 0 has nothing at all; hour 1 still has PM2.5
    assert df.iloc[0].pm2_5 == 5.0 and pd.isna(df.iloc[0].european_aqi)


def test_load_is_idempotent_and_a_revision_updates_in_place(lake):
    upsert_air_quality(lake, parse_air_quality("vienna", recorded()))
    upsert_air_quality(lake, parse_air_quality("vienna", recorded()))
    assert len(read_air_quality(lake)) == 24

    later = datetime(2026, 12, 22, 6, tzinfo=UTC)
    upsert_air_quality(lake, parse_air_quality("vienna", recorded(later, european_aqi=[99] * 24)))
    df = read_air_quality(lake)
    assert len(df) == 24 and set(df.european_aqi) == {99.0}
    assert last_fetched(lake) == {"vienna": later}


def test_read_and_marker_on_an_empty_lakehouse(lake):
    assert read_air_quality(lake).empty and last_fetched(lake) == {}


def test_ingest_fetches_trailing_window_through_yesterday(lake, fake_client):
    assert ingest_air_quality(CITY, lake, fake_client, date(2026, 12, 21)) == 14 * 24
    assert fake_client.aq_calls == [(1, 2, date(2026, 12, 7), date(2026, 12, 20))]
    assert set(read_air_quality(lake).city_id) == {"x"}


def test_ingest_refetches_gap_after_downtime(lake, fake_client):
    last = datetime(2026, 11, 1, 6, tzinfo=UTC)
    upsert_air_quality(lake, parse_air_quality("x", recorded(last)))
    ingest_air_quality(CITY, lake, fake_client, date(2026, 12, 21))
    assert fake_client.aq_calls == [(1, 2, date(2026, 10, 25), date(2026, 12, 20))]
    assert last_fetched(lake)["x"] > last


def test_failed_fetch_leaves_the_table_alone(lake):
    upsert_air_quality(lake, parse_air_quality("x", recorded()))

    class Down:
        def fetch_air_quality(self, *_):
            raise RuntimeError("quota exceeded")

    before = sorted(lake.rglob("*"))
    with pytest.raises(RuntimeError, match="quota"):
        ingest_air_quality(CITY, lake, Down(), date(2026, 12, 21))
    assert sorted(lake.rglob("*")) == before
