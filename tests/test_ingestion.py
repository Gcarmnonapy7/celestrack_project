"""Offline unit tests for CelesTrak SATCAT and UCS Parquet-to-S3 ingestion pipelines."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest

from ingestion.load_celestrak import fetch_satcat_csv, load_satcat, parse_satcat_csv
from ingestion.load_ucs import load_ucs, parse_ucs_csv

SATCAT_FIXTURE = """OBJECT_NAME,OBJECT_ID,NORAD_CAT_ID,OBJECT_TYPE,OPS_STATUS_CODE,OWNER,LAUNCH_DATE,LAUNCH_SITE,DECAY_DATE,PERIOD,INCLINATION,APOGEE,PERIGEE,RCS,DATA_STATUS_CODE,ORBIT_CENTER,ORBIT_TYPE
ISS (ZARYA),1998-067A,25544,PAY,+,ISS,1998-11-20,TYMSC,,92.90,51.64,422,418,402.80,,EA,ORB
SL-1 R/B,1957-001A,1,R/B,D,CIS,1957-10-04,TYMSC,1957-12-01,96.19,65.10,938,214,20.42,,EA,IMP
FENGYUN 1C DEB,1999-025DX,31114,DEB,,PRC,1999-05-10,TSC,,101.20,98.80,860,780,   ,,EA,ORB
"""

UCS_TSV_FIXTURE = (
    "Name of Satellite, Alternate Names\tCountry/Org of UN Registry\tOperator/Owner\t"
    "Users\tPurpose\tLaunch Mass (kg.)\tNORAD Number\tUnnamed: 7\t\n"
    "ISS (Zarya)\tMultinational\tNASA/Roscosmos\tGovernment\tSpace Science\t420000\t25544\t\t\n"
    "Starlink-1007\tUSA\tSpaceX\tCommercial\tCommunications\t260\t44713\t\t\n"
    "\t\t\t\t\t\t\t\t\n"
)

UCS_CSV_FIXTURE = (
    "Name of Satellite,Operator/Owner,Purpose,Launch Mass (kg.),NORAD Number\n"
    "Landsat 9,NASA/USGS,Earth Observation,2711,49260\n"
)


def test_parse_satcat_valid_schema() -> None:
    ts = datetime(2026, 1, 1, 6, 30, tzinfo=timezone.utc)
    df = parse_satcat_csv(SATCAT_FIXTURE, ingested_at=ts)

    assert len(df) == 3
    for col in ("NORAD_CAT_ID", "OBJECT_TYPE", "APOGEE", "PERIGEE", "ingested_at"):
        assert col in df.columns

    assert df.loc[0, "DECAY_DATE"] is None
    assert df.loc[2, "OPS_STATUS_CODE"] is None
    assert df.loc[2, "RCS"] is None
    assert df.loc[0, "NORAD_CAT_ID"] == "25544"
    assert df.loc[0, "APOGEE"] == "422"
    assert df.loc[0, "PERIGEE"] == "418"
    assert df.loc[0, "ingested_at"] == ts


@pytest.mark.parametrize("missing_col", ["NORAD_CAT_ID", "OBJECT_TYPE", "APOGEE", "PERIGEE"])
def test_parse_satcat_missing_required_columns(missing_col: str) -> None:
    header = ["NORAD_CAT_ID", "OBJECT_TYPE", "APOGEE", "PERIGEE"]
    values = ["25544", "PAY", "422", "418"]
    idx = header.index(missing_col)
    header.pop(idx)
    values.pop(idx)
    csv_text = f"{','.join(header)}\n{','.join(values)}\n"

    with pytest.raises(ValueError, match=missing_col):
        parse_satcat_csv(csv_text)


def test_parse_satcat_empty_rows() -> None:
    header_only = "OBJECT_NAME,NORAD_CAT_ID,OBJECT_TYPE,APOGEE,PERIGEE\n"
    with pytest.raises(ValueError, match="0 data rows"):
        parse_satcat_csv(header_only)


def test_load_satcat_idempotent_parquet_partition(tmp_path: Path) -> None:
    bucket_dir = tmp_path / "raw_landing"
    df = parse_satcat_csv(SATCAT_FIXTURE)

    # Same-day reload must replace without creating duplicate Parquet files
    first = load_satcat(df, bucket_url=str(bucket_dir), snapshot_date="2026-12-16")
    first.raise_on_failed_jobs()
    second = load_satcat(df, bucket_url=str(bucket_dir), snapshot_date="2026-12-16")
    second.raise_on_failed_jobs()

    day1_files = [
        p
        for p in (bucket_dir / "satcat" / "2026-12-16").rglob("*.parquet")
        if ".dlt" not in p.parts
    ]
    assert len(day1_files) == 1

    # Different day preserves prior daily partition
    day2 = load_satcat(df, bucket_url=str(bucket_dir), snapshot_date="2026-12-17")
    day2.raise_on_failed_jobs()
    all_files = [
        p
        for p in (bucket_dir / "satcat").rglob("*.parquet")
        if ".dlt" not in p.parts
    ]
    assert len(all_files) == 2

    with duckdb.connect(":memory:") as conn:
        glob_path = f"{bucket_dir}/satcat/2026-12-16/**/*.parquet"
        row_count = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{glob_path}')").fetchone()[0]
        cols = {
            row[0]
            for row in conn.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{glob_path}')"
            ).fetchall()
        }

    assert row_count == 3
    for expected in ("norad_cat_id", "object_type", "apogee", "perigee", "ingested_at"):
        assert expected in cols


def test_parse_ucs_tsv_and_csv() -> None:
    ts = datetime(2026, 1, 1, 6, 30, tzinfo=timezone.utc)

    tsv_df = parse_ucs_csv(UCS_TSV_FIXTURE, ingested_at=ts)
    assert len(tsv_df) == 2
    assert all(not col.startswith("Unnamed:") and col != "" for col in tsv_df.columns)
    assert list(tsv_df["NORAD Number"]) == ["25544", "44713"]
    assert tsv_df.loc[0, "Operator/Owner"] == "NASA/Roscosmos"
    assert tsv_df.loc[1, "Purpose"] == "Communications"
    assert tsv_df.loc[0, "ingested_at"] == ts

    csv_df = parse_ucs_csv(UCS_CSV_FIXTURE, ingested_at=ts)
    assert len(csv_df) == 1
    assert csv_df.loc[0, "NORAD Number"] == "49260"
    assert csv_df.loc[0, "Operator/Owner"] == "NASA/USGS"
    assert csv_df.loc[0, "Purpose"] == "Earth Observation"


def test_parse_ucs_missing_columns_and_empty() -> None:
    missing_col_csv = "NORAD Number,Operator/Owner\n25544,NASA\n"
    with pytest.raises(ValueError, match="Purpose"):
        parse_ucs_csv(missing_col_csv)

    empty_norad_csv = "NORAD Number,Operator/Owner,Purpose\n   ,NASA,Science\n"
    with pytest.raises(ValueError, match="0 valid rows"):
        parse_ucs_csv(empty_norad_csv)


def test_load_ucs_idempotent_parquet_replace(tmp_path: Path) -> None:
    bucket_dir = tmp_path / "raw_landing"
    df = parse_ucs_csv(UCS_TSV_FIXTURE)

    first = load_ucs(df, bucket_url=str(bucket_dir))
    first.raise_on_failed_jobs()
    second = load_ucs(df, bucket_url=str(bucket_dir))
    second.raise_on_failed_jobs()

    parquet_files = list((bucket_dir / "ucs" / "latest").glob("*.parquet"))
    assert len(parquet_files) == 1

    with duckdb.connect(":memory:") as conn:
        glob_path = f"{bucket_dir}/ucs/latest/*.parquet"
        row_count = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{glob_path}')").fetchone()[0]
        cols = {
            row[0]
            for row in conn.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{glob_path}')"
            ).fetchall()
        }

    assert row_count == 2
    for expected in ("norad_number", "operator_owner", "purpose", "ingested_at"):
        assert expected in cols


def test_fetch_satcat_uses_daily_cache_without_http(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache_file = tmp_path / "satcat_2026-12-16.csv"
    cache_file.write_text(SATCAT_FIXTURE, encoding="utf-8")

    def _fail_if_called(*args, **kwargs):
        raise AssertionError("HTTP GET should not be called when today's cache exists")

    monkeypatch.setattr("ingestion.load_celestrak.requests.get", _fail_if_called)

    text = fetch_satcat_csv(snapshot_date="2026-12-16", cache_dir=tmp_path)
    assert "ISS (ZARYA)" in text


def test_fetch_satcat_falls_back_to_cache_on_403(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import requests as req

    prior_cache = tmp_path / "satcat_2026-12-15.csv"
    prior_cache.write_text(SATCAT_FIXTURE, encoding="utf-8")

    class _Resp403:
        status_code = 403

        def raise_for_status(self) -> None:
            raise req.HTTPError("403 Forbidden", response=self)

    monkeypatch.setattr(
        "ingestion.load_celestrak.requests.get", lambda *args, **kwargs: _Resp403()
    )

    text = fetch_satcat_csv(
        snapshot_date="2026-12-16", cache_dir=tmp_path, force_refresh=True
    )
    assert "ISS (ZARYA)" in text
