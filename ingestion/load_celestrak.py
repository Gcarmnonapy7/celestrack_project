"""Idempotent ingestion pipeline writing daily CelesTrak SATCAT Parquet snapshots to S3."""

from __future__ import annotations

import argparse
import io
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import dlt
from dlt.common.configuration.specs import AwsCredentials
import pandas as pd
import requests

SATCAT_URL = "https://celestrak.org/pub/satcat.csv"
REQUIRED_COLUMNS = ("NORAD_CAT_ID", "OBJECT_TYPE", "APOGEE", "PERIGEE")
DEFAULT_RAW_BUCKET = "orbital-warehouse-raw-landing-local"
DEFAULT_S3_ENDPOINT = "http://localhost:4566"
DEFAULT_CACHE_DIR = Path(__file__).resolve().parent.parent / "data"
DEFAULT_PIPELINES_DIR = Path(
    os.environ.get(
        "DLT_PIPELINES_DIR",
        str(Path(__file__).resolve().parent.parent / "data" / ".dlt"),
    )
)
DEFAULT_CHUNK_SIZE = 10_000


def get_raw_bucket(bucket: str | None = None) -> str:
    """Resolve the target S3 raw landing bucket name."""
    return bucket or os.environ.get("RAW_S3_BUCKET") or DEFAULT_RAW_BUCKET


def get_s3_endpoint(endpoint_url: str | None = None) -> str:
    """Resolve the S3 endpoint URL (LocalStack by default)."""
    return endpoint_url or os.environ.get("AWS_ENDPOINT_URL") or DEFAULT_S3_ENDPOINT


def build_s3_credentials(endpoint_url: str | None = None) -> AwsCredentials:
    """Construct dlt AwsCredentials targeting LocalStack or AWS S3."""
    resolved_endpoint = get_s3_endpoint(endpoint_url)
    return AwsCredentials(
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        endpoint_url=resolved_endpoint,
        s3_url_style="path",
    )


def _latest_cached_satcat(cache_dir: Path) -> Path | None:
    """Return the most recent non-empty cached satcat_YYYY-MM-DD.csv file, if any."""
    if not cache_dir.is_dir():
        return None
    candidates = sorted(
        (p for p in cache_dir.glob("satcat_*.csv") if p.is_file() and p.stat().st_size > 0),
        reverse=True,
    )
    return candidates[0] if candidates else None


def fetch_satcat_csv(
    source: str | Path | None = None,
    url: str = SATCAT_URL,
    timeout: int = 60,
    snapshot_date: str | None = None,
    cache_dir: str | Path | None = DEFAULT_CACHE_DIR,
    force_refresh: bool = False,
) -> str:
    """Read SATCAT CSV from a local file, today's daily cache, or CelesTrak HTTP.

    CelesTrak updates satcat.csv once daily and enforces a 2-hour IP rate limit on
    repeated downloads. Caching each UTC day's download under data/satcat_YYYY-MM-DD.csv
    avoids unnecessary repeat fetches and falls back to the latest local cache on 403/429.
    """
    local_source = source or os.environ.get("SATCAT_DATA_PATH")
    if local_source:
        path = Path(local_source).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"SATCAT source file not found: {path}")
        return path.read_text(encoding="utf-8-sig")

    date_partition = snapshot_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    resolved_cache_dir = Path(cache_dir).expanduser().resolve() if cache_dir else None
    today_cache = (
        resolved_cache_dir / f"satcat_{date_partition}.csv"
        if resolved_cache_dir
        else None
    )

    if today_cache and not force_refresh and today_cache.is_file() and today_cache.stat().st_size > 0:
        print(
            f"Using cached daily SATCAT snapshot: {today_cache} "
            "(pass --force-refresh to re-download)"
        )
        return today_cache.read_text(encoding="utf-8-sig")

    try:
        response = requests.get(
            url,
            headers={"User-Agent": "orbital-warehouse/0.1"},
            timeout=timeout,
        )
        response.raise_for_status()
        text = response.text
        if today_cache:
            today_cache.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = today_cache.with_suffix(".csv.tmp")
            tmp_path.write_text(text, encoding="utf-8")
            tmp_path.replace(today_cache)
        return text
    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else None
        if status in (403, 429) and resolved_cache_dir is not None:
            fallback = _latest_cached_satcat(resolved_cache_dir)
            if fallback is not None:
                print(
                    f"Warning: CelesTrak returned HTTP {status} (rate-limited). "
                    f"Falling back to cached snapshot: {fallback}"
                )
                return fallback.read_text(encoding="utf-8-sig")
        raise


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
    """Yield chunked lists of row dicts."""
    total_rows = len(df)
    for start in range(0, total_rows, chunk_size):
        chunk = df.iloc[start : start + chunk_size]
        yield chunk.to_dict(orient="records")


def load_satcat(
    df: pd.DataFrame,
    bucket_url: str | None = None,
    endpoint_url: str | None = None,
    snapshot_date: str | None = None,
    pipelines_dir: str | Path | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Any:
    """Write parsed SATCAT rows as Parquet to s3://<bucket>/satcat/YYYY-MM-DD/ via dlt."""
    date_partition = snapshot_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    base_url = (bucket_url or f"s3://{get_raw_bucket()}").rstrip("/")
    partition_url = f"{base_url}/satcat/{date_partition}"

    is_s3 = partition_url.startswith("s3://")
    credentials = build_s3_credentials(endpoint_url) if is_s3 else None

    if pipelines_dir is not None:
        resolved_pipelines_dir = Path(pipelines_dir).resolve()
    elif not is_s3:
        resolved_pipelines_dir = Path(base_url).resolve() / ".dlt"
    else:
        resolved_pipelines_dir = DEFAULT_PIPELINES_DIR
    resolved_pipelines_dir.mkdir(parents=True, exist_ok=True)

    @dlt.resource(name="raw_satcat", write_disposition="replace", file_format="parquet")
    def satcat_resource() -> Iterator[list[dict[str, Any]]]:
        yield from _iter_chunks(df, chunk_size=chunk_size)

    destination = dlt.destinations.filesystem(
        bucket_url=partition_url,
        credentials=credentials,
        layout="{table_name}/{load_id}.{file_id}.{ext}",
    )
    pipeline = dlt.pipeline(
        pipeline_name=f"celestrak_satcat_{date_partition.replace('-', '_')}",
        destination=destination,
        dataset_name="snapshot",
        pipelines_dir=str(resolved_pipelines_dir),
    )
    return pipeline.run(satcat_resource())


def run(
    source: str | Path | None = None,
    url: str = SATCAT_URL,
    bucket: str | None = None,
    endpoint_url: str | None = None,
    snapshot_date: str | None = None,
    force_refresh: bool = False,
) -> int:
    """Fetch, parse, and land CelesTrak SATCAT daily Parquet snapshot into S3."""
    date_partition = snapshot_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    resolved_bucket = get_raw_bucket(bucket)
    bucket_url = f"s3://{resolved_bucket}"
    csv_text = fetch_satcat_csv(
        source=source,
        url=url,
        snapshot_date=date_partition,
        force_refresh=force_refresh,
    )
    df = parse_satcat_csv(csv_text)
    load_info = load_satcat(
        df,
        bucket_url=bucket_url,
        endpoint_url=endpoint_url,
        snapshot_date=date_partition,
    )
    load_info.raise_on_failed_jobs()
    row_count = len(df)
    print(
        f"Loaded {row_count:,} rows as Parquet to {bucket_url}/satcat/{date_partition}/ "
        f"(endpoint: {get_s3_endpoint(endpoint_url)})"
    )
    return row_count


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load CelesTrak SATCAT Parquet snapshot into S3 raw landing zone."
    )
    parser.add_argument("--source", default=None, help="Local SATCAT CSV path (optional cache)")
    parser.add_argument("--url", default=SATCAT_URL, help="SATCAT CSV URL")
    parser.add_argument("--bucket", default=None, help="Target S3 bucket name")
    parser.add_argument("--endpoint-url", default=None, help="Override AWS S3 endpoint URL")
    parser.add_argument("--snapshot-date", default=None, help="Partition date (YYYY-MM-DD)")
    parser.add_argument(
        "--force-refresh",
        action="store_true",
        help="Ignore today's local cache and re-download from CelesTrak",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run(
        source=args.source,
        url=args.url,
        bucket=args.bucket,
        endpoint_url=args.endpoint_url,
        snapshot_date=args.snapshot_date,
        force_refresh=args.force_refresh,
    )
