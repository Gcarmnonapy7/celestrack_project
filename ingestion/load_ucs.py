"""Idempotent ingestion pipeline for the UCS Satellite Database."""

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

UCS_URLS = (
    "https://www.ucsusa.org/media/11493",
    "https://www.ucs.org/media/11493",
)
REQUIRED_COLUMNS = ("NORAD Number", "Operator/Owner", "Purpose")
DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "data" / "orbital.duckdb"
DEFAULT_CHUNK_SIZE = 5_000


def get_db_path(db_path: str | Path | None = None) -> Path:
    """Resolve the DuckDB file path and ensure its parent directory exists."""
    raw_path = db_path or os.environ.get("ORBITAL_DB_PATH") or DEFAULT_DB_PATH
    resolved = Path(raw_path).expanduser().resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    return resolved


def decode_bytes(raw_bytes: bytes) -> str:
    """Decode UCS payloads trying UTF-8 with BOM first, falling back to cp1252."""
    try:
        return raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw_bytes.decode("cp1252", errors="replace")


def _looks_like_html(text: str) -> bool:
    head = text.lstrip()[:512].lower()
    return head.startswith("<!doctype html") or head.startswith("<html")


def fetch_ucs_text(
    source: str | Path | None = None,
    url: str | None = None,
    timeout: int = 60,
) -> str:
    """Read UCS satellite data from a local file or download from official UCS URLs."""
    local_source = source or os.environ.get("UCS_DATA_PATH")
    if local_source:
        path = Path(local_source).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"UCS source file not found: {path}")
        return decode_bytes(path.read_bytes())

    env_url = os.environ.get("UCS_URL")
    candidate_urls: tuple[str, ...]
    if url:
        candidate_urls = (url,)
    elif env_url:
        candidate_urls = (env_url,)
    else:
        candidate_urls = UCS_URLS

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "text/plain,text/csv,text/tab-separated-values,*/*;q=0.8",
    }

    errors: list[str] = []
    for candidate in candidate_urls:
        try:
            response = requests.get(candidate, headers=headers, timeout=timeout)
            response.raise_for_status()
            text = decode_bytes(response.content)
            if _looks_like_html(text):
                errors.append(f"{candidate}: received HTML page instead of tabular data")
                continue
            return text
        except requests.RequestException as exc:
            errors.append(f"{candidate}: {exc}")

    raise RuntimeError(
        "Failed to fetch UCS Satellite Database from all candidate URLs: "
        + "; ".join(errors)
    )


def _detect_delimiter(raw_text: str) -> str:
    """Sniff tab vs comma delimiter from the first non-empty line."""
    for line in raw_text.splitlines():
        if line.strip():
            return "\t" if line.count("\t") > line.count(",") else ","
    return ","


def _normalize_nulls(df: pd.DataFrame) -> pd.DataFrame:
    """Convert whitespace-only strings and NaN values to Python None."""
    cleaned = df.copy()
    for col in cleaned.columns:
        series = cleaned[col]
        is_blank = series.isna() | (series.astype(str).str.strip() == "")
        cleaned[col] = series.astype(object).mask(is_blank, None)
    return cleaned.astype(object).where(pd.notna(cleaned), None)


def parse_ucs_csv(
    raw_text: str,
    ingested_at: datetime | None = None,
) -> pd.DataFrame:
    """Parse and validate UCS TSV/CSV text, dropping empty trailing columns and rows."""
    if not raw_text or not raw_text.strip():
        raise ValueError("UCS payload is empty.")

    sep = _detect_delimiter(raw_text)
    df = pd.read_csv(io.StringIO(raw_text), sep=sep, dtype=str, keep_default_na=True)

    normalized_cols = [" ".join(str(col).split()) for col in df.columns]
    df.columns = normalized_cols

    keep_cols = [
        col
        for col in df.columns
        if col != "" and not col.startswith("Unnamed:")
    ]
    df = df.loc[:, ~df.columns.duplicated()]
    keep_cols = [col for col in keep_cols if col in df.columns]
    df = df[keep_cols]

    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"UCS dataset is missing required columns: {missing}")

    df = _normalize_nulls(df)
    df = df[df["NORAD Number"].notna()].reset_index(drop=True)

    if df.empty:
        raise ValueError("UCS dataset contains 0 valid rows with NORAD Number.")

    timestamp = ingested_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    df["ingested_at"] = timestamp
    return df


def _iter_chunks(
    df: pd.DataFrame,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Iterator[list[dict[str, Any]]]:
    """Yield chunked lists of row dicts."""
    total_rows = len(df)
    for start in range(0, total_rows, chunk_size):
        chunk = df.iloc[start : start + chunk_size]
        yield chunk.to_dict(orient="records")


def load_ucs(
    df: pd.DataFrame,
    db_path: str | Path | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Any:
    """Load parsed UCS rows into raw_space.raw_ucs using dlt replace mode."""
    resolved_db = get_db_path(db_path)

    @dlt.resource(name="raw_ucs", write_disposition="replace")
    def ucs_resource() -> Iterator[list[dict[str, Any]]]:
        yield from _iter_chunks(df, chunk_size=chunk_size)

    pipeline = dlt.pipeline(
        pipeline_name="ucs_satellites",
        destination=dlt.destinations.duckdb(str(resolved_db)),
        dataset_name="raw_space",
        pipelines_dir=str(resolved_db.parent / ".dlt"),
    )
    return pipeline.run(ucs_resource())


def run(
    source: str | Path | None = None,
    url: str | None = None,
    db_path: str | Path | None = None,
) -> int:
    """Fetch, parse, and load the UCS Satellite Database."""
    raw_text = fetch_ucs_text(source=source, url=url)
    df = parse_ucs_csv(raw_text)
    load_info = load_ucs(df, db_path=db_path)
    load_info.raise_on_failed_jobs()
    row_count = len(df)
    print(f"Loaded {row_count:,} rows into raw_space.raw_ucs ({get_db_path(db_path)})")
    return row_count


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load the UCS Satellite Database into DuckDB."
    )
    parser.add_argument("--source", default=None, help="Local UCS CSV/TSV path")
    parser.add_argument("--url", default=None, help="Override UCS download URL")
    parser.add_argument("--db-path", default=None, help="Target DuckDB path")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run(source=args.source, url=args.url, db_path=args.db_path)
