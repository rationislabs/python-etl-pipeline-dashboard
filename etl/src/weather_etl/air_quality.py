"""Hourly air quality (CAMS via Open-Meteo) -> silver.air_quality_hourly, written with delta-rs.

The table is small (a few hundred rows per city per fortnight) and already typed at the
source, so it skips landing, bronze and Spark: each fetch is MERGEd on (city_id, ts_utc).
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from weather_etl.config import City
from weather_etl.openmeteo import AIR_QUALITY_VARS, FetchResult
from weather_etl.paths import table_path

AIR_QUALITY = ("silver", "air_quality_hourly")
AIR_QUALITY_SCHEMA = pa.schema(
    [("city_id", pa.string()), ("ts_utc", pa.timestamp("us", tz="UTC"))]
    + [(v, pa.float64()) for v in AIR_QUALITY_VARS]
    + [("fetched_at", pa.timestamp("us", tz="UTC"))]
)


def parse_air_quality(city_id: str, result: FetchResult) -> pa.Table:
    """One row per hour that has at least one value (the newest forecast hours come back empty)."""
    hourly = json.loads(result.payload)["hourly"]
    df = pd.DataFrame({v: hourly.get(v) or [None] * len(hourly["time"]) for v in AIR_QUALITY_VARS})
    df = df.astype("float64")
    df.insert(0, "ts_utc", pd.to_datetime(hourly["time"], format="%Y-%m-%dT%H:%M", utc=True))
    df.insert(0, "city_id", city_id)
    df["fetched_at"] = pd.Timestamp(result.fetched_at)
    df = df.dropna(subset=list(AIR_QUALITY_VARS), how="all")
    return pa.Table.from_pandas(df, schema=AIR_QUALITY_SCHEMA, preserve_index=False)


def upsert_air_quality(root: Path, table: pa.Table) -> None:
    """MERGE on (city_id, ts_utc): a re-run never duplicates an hour, a revision overwrites it."""
    path = table_path(root, *AIR_QUALITY)
    if not DeltaTable.is_deltatable(path):
        write_deltalake(path, table, partition_by=["city_id"])
        return
    (
        DeltaTable(path)
        .merge(
            source=table,
            predicate="t.city_id = s.city_id AND t.ts_utc = s.ts_utc",
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )


def read_air_quality(root: Path) -> pd.DataFrame:
    path = table_path(root, *AIR_QUALITY)
    if not DeltaTable.is_deltatable(path):
        return AIR_QUALITY_SCHEMA.empty_table().to_pandas()
    return DeltaTable(path).to_pandas()


def last_fetched(root: Path) -> dict[str, datetime]:
    """Each city's latest successful fetch: the "fetched through" marker."""
    df = read_air_quality(root)
    return {str(k): v.to_pydatetime() for k, v in df.groupby("city_id")["fetched_at"].max().items()}


def ingest_air_quality(city: City, root: Path, client, today: date, days: int = 14) -> int:
    """Trailing window through yesterday; after downtime it reaches back to a week before the
    last fetch. Returns the hours loaded."""
    start, end = today - timedelta(days=days), today - timedelta(days=1)
    last = last_fetched(root).get(city.id)
    if last is not None:
        start = min(start, last.date() - timedelta(days=7))
    result = client.fetch_air_quality(city.lat, city.lon, start, end)
    table = parse_air_quality(city.id, result)
    if table.num_rows:
        upsert_air_quality(root, table)
    return table.num_rows
