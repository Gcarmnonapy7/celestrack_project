"""Idempotent ingestion pipeline writing the UCS Satellite Database Parquet snapshot to S3."""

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

UCS_URLS = (
    "https://www.ucsusa.org/media/11493",
    "https://www.ucs.org/media/11493",
)
REQUIRED_COLUMNS = ("NORAD Number", "Operator/Owner", "Purpose")
DEFAULT_RAW_BUCKET = "orbital-warehouse-raw-landing-local"
DEFAULT_S3_ENDPOINT = "http://localhost:4566"
DEFAULT_PIPELINES_DIR = Path(
    os.environ.get(
        "DLT_PIPELINES_DIR",
        str(Path(__file__).resolve().parent.parent / "data" / ".dlt"),
    )
)
DEFAULT_CHUNK_SIZE = 5_000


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
    bucket_url: str | None = None,
    endpoint_url: str | None = None,
    pipelines_dir: str | Path | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Any:
    """Write parsed UCS rows as Parquet to s3://<bucket>/ucs/latest/ via dlt replace mode."""
    base_url = (bucket_url or f"s3://{get_raw_bucket()}").rstrip("/")
    is_s3 = base_url.startswith("s3://")
    credentials = build_s3_credentials(endpoint_url) if is_s3 else None

    if pipelines_dir is not None:
        resolved_pipelines_dir = Path(pipelines_dir).resolve()
    elif not is_s3:
        resolved_pipelines_dir = Path(base_url).resolve() / ".dlt"
    else:
        resolved_pipelines_dir = DEFAULT_PIPELINES_DIR
    resolved_pipelines_dir.mkdir(parents=True, exist_ok=True)

    @dlt.resource(name="latest", write_disposition="replace", file_format="parquet")
    def ucs_resource() -> Iterator[list[dict[str, Any]]]:
        yield from _iter_chunks(df, chunk_size=chunk_size)

    destination = dlt.destinations.filesystem(
        bucket_url=base_url,
        credentials=credentials,
        layout="{table_name}/{load_id}.{file_id}.{ext}",
    )
    pipeline = dlt.pipeline(
        pipeline_name="ucs_satellites_s3",
        destination=destination,
        dataset_name="ucs",
        pipelines_dir=str(resolved_pipelines_dir),
    )
    return pipeline.run(ucs_resource())


def run(
    source: str | Path | None = None,
    url: str | None = None,
    bucket: str | None = None,
    endpoint_url: str | None = None,
) -> int:
    """Fetch, parse, and land the UCS Satellite Database as Parquet into S3."""
    resolved_bucket = get_raw_bucket(bucket)
    bucket_url = f"s3://{resolved_bucket}"
    raw_text = fetch_ucs_text(source=source, url=url)
    df = parse_ucs_csv(raw_text)
    load_info = load_ucs(df, bucket_url=bucket_url, endpoint_url=endpoint_url)
    load_info.raise_on_failed_jobs()
    row_count = len(df)
    print(
        f"Loaded {row_count:,} rows as Parquet to {bucket_url}/ucs/latest/ "
        f"(endpoint: {get_s3_endpoint(endpoint_url)})"
    )
    return row_count


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load the UCS Satellite Database Parquet snapshot into S3 raw landing zone."
    )
    parser.add_argument("--source", default=None, help="Local UCS CSV/TSV path")
    parser.add_argument("--url", default=None, help="Override UCS download URL")
    parser.add_argument("--bucket", default=None, help="Target S3 bucket name")
    parser.add_argument("--endpoint-url", default=None, help="Override AWS S3 endpoint URL")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run(
        source=args.source,
        url=args.url,
        bucket=args.bucket,
        endpoint_url=args.endpoint_url,
    )
