"""Idempotent ingestion pipeline for the CelesTrak SATCAT catalog."""

from __future__ import annotations

import argparse
import io
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import dlt
import pandas as pd
import requests

SATCAT_URL = "https://celestrak.org/pub/satcat.csv"
REQUIRED_COLUMNS = ("NORAD_CAT_ID", "OBJECT_TYPE", "APOGEE", "PERIGEE")
DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "data" / "orbital.duckdb"
DEFAULT_CHUNK_SIZE = 10_000


def get_db_path(db_path: str | Path | None = None) -> Path:
    """Resolve the DuckDB file path and ensure its parent directory exists."""
    raw_path = db_path or os.environ.get("ORBITAL_DB_PATH") or DEFAULT_DB_PATH
    resolved = Path(raw_path).expanduser().resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    return resolved


def fetch_satcat_csv(url: str = SATCAT_URL, timeout: int = 60) -> str:
    """Download the CelesTrak SATCAT CSV as text."""
    response = requests.get(
        url,
        headers={"User-Agent": "orbital-warehouse/0.1"},
        timeout=timeout,
    )
    response.raise_for_status()
    return response.text


def _normalize_nulls(df: pd.DataFrame) -> pd.DataFrame:
    """Convert whitespace-only strings and NaN values to Python None."""
    cleaned = df.copy()
    for col in cleaned.columns:
        series = cleaned[col]
        is_blank = series.isna() | (series.astype(str).str.strip() == "")
        cleaned[col] = series.astype(object).mask(is_blank, None)
    return cleaned.astype(object).where(pd.notna(cleaned), None)


def parse_satcat_csv(
    csv_text: str,
    ingested_at: datetime | None = None,
) -> pd.DataFrame:
    """Parse and validate SATCAT CSV text, appending a UTC ingested_at timestamp."""
    if not csv_text or not csv_text.strip():
        raise ValueError("SATCAT CSV payload is empty.")

    df = pd.read_csv(io.StringIO(csv_text), dtype=str, keep_default_na=True)
    df.columns = [str(col).strip() for col in df.columns]

    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"SATCAT CSV is missing required columns: {missing}")

    if df.empty:
        raise ValueError("SATCAT CSV contains 0 data rows.")

    df = _normalize_nulls(df)
    timestamp = ingested_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    df["ingested_at"] = timestamp
    return df


def _iter_chunks(
    df: pd.DataFrame,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Iterator[list[dict[str, Any]]]:
    """Yield chunked lists of row dicts to avoid requiring pyarrow."""
    total_rows = len(df)
    for start in range(0, total_rows, chunk_size):
        chunk = df.iloc[start : start + chunk_size]
        yield chunk.to_dict(orient="records")


def load_satcat(
    df: pd.DataFrame,
    db_path: str | Path | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Any:
    """Load parsed SATCAT rows into raw_space.raw_satcat using dlt replace mode."""
    resolved_db = get_db_path(db_path)

    @dlt.resource(name="raw_satcat", write_disposition="replace")
    def satcat_resource() -> Iterator[list[dict[str, Any]]]:
        yield from _iter_chunks(df, chunk_size=chunk_size)

    pipeline = dlt.pipeline(
        pipeline_name="celestrak_satcat",
        destination=dlt.destinations.duckdb(str(resolved_db)),
        dataset_name="raw_space",
        pipelines_dir=str(resolved_db.parent / ".dlt"),
    )
    return pipeline.run(satcat_resource())


def run(url: str = SATCAT_URL, db_path: str | Path | None = None) -> int:
    """Fetch, parse, and load the CelesTrak SATCAT catalog."""
    csv_text = fetch_satcat_csv(url=url)
    df = parse_satcat_csv(csv_text)
    load_info = load_satcat(df, db_path=db_path)
    load_info.raise_on_failed_jobs()
    row_count = len(df)
    print(f"Loaded {row_count:,} rows into raw_space.raw_satcat ({get_db_path(db_path)})")
    return row_count


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load CelesTrak SATCAT into DuckDB.")
    parser.add_argument("--url", default=SATCAT_URL, help="SATCAT CSV URL")
    parser.add_argument("--db-path", default=None, help="Target DuckDB path")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run(url=args.url, db_path=args.db_path)
