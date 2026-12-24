"""The DuckDB warehouse and the dbt runs against it.

The warehouse file is a cache, not a source of truth: everything in it is
derived from the Iceberg lake and can be rebuilt with `trendlake transform
--full-refresh`.

dbt reads bronze through one view, lake.bronze_events. Before each run that
view is pointed at exactly the data files Iceberg says hold the requested
window (see lake.plan_event_files). So Iceberg owns "which files are the
table", DuckDB only ever opens the files it needs, and the same code works
against a local catalog in tests and R2 in production.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, time, timedelta
from importlib import resources
from pathlib import Path

import duckdb

from trendlake import lake
from trendlake.config import Settings
from trendlake.parse import EVENT_COLUMNS

log = logging.getLogger("trendlake.warehouse")

_EMPTY_BRONZE = """
    SELECT NULL::BIGINT AS event_id, NULL::VARCHAR AS event_type, NULL::TIMESTAMPTZ AS created_at,
           NULL::BIGINT AS actor_id, NULL::VARCHAR AS actor_login, NULL::BIGINT AS repo_id,
           NULL::VARCHAR AS repo_name, NULL::BIGINT AS org_id, NULL::VARCHAR AS org_login,
           NULL::VARCHAR AS action, NULL::VARCHAR AS ref, NULL::VARCHAR AS ref_type,
           NULL::BIGINT AS number, NULL::INTEGER AS payload_bytes,
           NULL::TIMESTAMPTZ AS file_hour, NULL::TIMESTAMPTZ AS ingested_at
    WHERE false
"""


def dbt_project_dir() -> Path:
    override = os.environ.get("TRENDLAKE_DBT_DIR")
    if override:
        return Path(override).resolve()
    repo_copy = Path(__file__).resolve().parents[2] / "dbt"
    if (repo_copy / "dbt_project.yml").exists():
        return repo_copy
    return Path(str(resources.files("trendlake") / "_dbt"))


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def connect(settings: Settings, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.warehouse_path), read_only=read_only)
    con.execute("SET TimeZone = 'UTC'")
    if settings.is_remote:
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
        con.execute(f"""
            CREATE OR REPLACE TEMPORARY SECRET trendlake_r2 (
                TYPE s3,
                KEY_ID {_quote(settings.r2_access_key_id or '')},
                SECRET {_quote(settings.r2_secret_access_key or '')},
                ENDPOINT {_quote(f'{settings.r2_account_id}.r2.cloudflarestorage.com')},
                REGION 'auto',
                URL_STYLE 'path'
            )
        """)
    return con


def day_bounds(start: date, end: date) -> tuple[datetime, datetime]:
    """[start 00:00 UTC, the midnight after end)."""
    return (datetime.combine(start, time(), tzinfo=UTC),
            datetime.combine(end + timedelta(days=1), time(), tzinfo=UTC))


def register_bronze(settings: Settings, start: date, end: date) -> dict:
    """Point lake.bronze_events at the files covering start..end inclusive."""
    lower, upper = day_bounds(start, end)
    table = lake.events_table(lake.load_catalog(settings))
    files, snapshot_id = lake.plan_event_files(table, lower, upper)

    con = connect(settings)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS lake")
        if files:
            listing = ", ".join(_quote(path) for path in files)
            select = f"""
                SELECT {', '.join(EVENT_COLUMNS)}
                FROM read_parquet([{listing}], union_by_name = true)
                WHERE file_hour >= TIMESTAMPTZ {_quote(lower.isoformat())}
                  AND file_hour <  TIMESTAMPTZ {_quote(upper.isoformat())}
            """
        else:
            select = _EMPTY_BRONZE
        con.execute(f"CREATE OR REPLACE VIEW lake.bronze_events AS {select}")
        # Which snapshot the models were built from, for lineage and debugging.
        con.execute("""
            CREATE OR REPLACE TABLE lake.bronze_window AS
            SELECT ?::DATE AS start_date, ?::DATE AS end_date, ?::BIGINT AS snapshot_id,
                   ?::INTEGER AS data_files, now() AS registered_at
        """, [start, end, snapshot_id, len(files)])
    finally:
        con.close()
    log.info("bronze window %s..%s: %d files at snapshot %s", start, end, len(files), snapshot_id)
    return {"start": start, "end": end, "files": len(files), "snapshot_id": snapshot_id}


def dbt_env(settings: Settings) -> dict[str, str]:
    return {
        "TRENDLAKE_WAREHOUSE_PATH": str(settings.warehouse_path),
        "TRENDLAKE_DBT_TARGET": "r2" if settings.is_remote else "local",
    }


def run_dbt(settings: Settings, args: list[str], variables: dict | None = None) -> None:
    project = dbt_project_dir()
    # Prefer the dbt installed next to this interpreter over whatever is on PATH.
    beside = Path(sys.executable).parent / "dbt"
    dbt = str(beside) if beside.exists() else shutil.which("dbt")
    if dbt is None:
        raise RuntimeError("dbt is not installed in this environment")
    command = [dbt, *args, "--project-dir", str(project), "--profiles-dir", str(project)]
    if variables:
        command += ["--vars", json.dumps(variables, default=str)]
    log.info("dbt %s", " ".join(args))
    completed = subprocess.run(command, env={**os.environ, **dbt_env(settings)}, check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"dbt {' '.join(args)} failed with exit code {completed.returncode}")


def transform(settings: Settings, start: date, end: date, full_refresh: bool = False) -> dict:
    """Build the daily fact tables for start..end inclusive."""
    window = register_bronze(settings, start, end)
    args = ["build", "--select", "tag:daily"]
    if full_refresh:
        args.append("--full-refresh")
    run_dbt(settings, args, {"start_date": start.isoformat(), "end_date": end.isoformat()})
    return window


def build_trending(settings: Settings, as_of: date | None = None) -> None:
    """Build the trending mart for the 7 days ending on as_of (default: latest day)."""
    variables = {"as_of": as_of.isoformat()} if as_of else None
    run_dbt(settings, ["build", "--select", "tag:weekly"], variables)
