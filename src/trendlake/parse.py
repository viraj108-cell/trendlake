"""Turn one raw hourly file into typed rows plus the numbers the audit needs.

The bronze table keeps the event envelope and a handful of payload scalars,
not the raw payload. Raw payloads are most of the bytes and nothing in the
trend models reads them; GH Archive stays the system of record if a later
model needs a field, and re-ingesting an hour is idempotent. `payload_bytes`
is kept so the share that was dropped can be measured instead of guessed.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime

import duckdb

from trendlake.gharchive import SourceFile

# Column order here is the column order of the Iceberg table.
EVENT_COLUMNS = [
    "event_id", "event_type", "created_at",
    "actor_id", "actor_login", "repo_id", "repo_name", "org_id", "org_login",
    "action", "ref", "ref_type", "number", "payload_bytes",
    "file_hour", "ingested_at",
]

_READ = """
read_ndjson(
    ?,
    columns = {{
        id: 'VARCHAR', type: 'VARCHAR',
        actor: 'STRUCT(id BIGINT, login VARCHAR)',
        repo: 'STRUCT(id BIGINT, name VARCHAR)',
        org: 'STRUCT(id BIGINT, login VARCHAR)',
        payload: 'JSON', created_at: 'TIMESTAMPTZ'
    }},
    compression = 'gzip',
    ignore_errors = true
)
"""


@dataclass
class HourStats:
    """Everything quality.py needs to judge one hour, computed in one pass."""

    hour: datetime
    source_lines: int
    parsed_rows: int
    rows: int  # after dropping repeated event ids
    duplicate_rows: int
    null_counts: dict[str, int]
    future_rows: int  # created_at after the file's hour closed
    stale_rows: int  # created_at more than a day before the file's hour
    type_counts: dict[str, int] = field(default_factory=dict)
    payload_keys: dict[str, list[str]] = field(default_factory=dict)
    avg_payload_bytes: dict[str, float] = field(default_factory=dict)

    @property
    def stale_share(self) -> float:
        return self.stale_rows / self.parsed_rows if self.parsed_rows else 0.0

    def as_json(self) -> dict[str, str]:
        return {
            "type_counts": json.dumps(self.type_counts, sort_keys=True),
            "payload_keys": json.dumps(self.payload_keys, sort_keys=True),
        }


def connect(memory_limit: str | None = None, temp_dir: str | None = None) -> duckdb.DuckDBPyConnection:
    # Sized for a 4 GB machine that is also running Dagster and Postgres.
    memory_limit = memory_limit or os.environ.get("TRENDLAKE_DUCKDB_MEMORY", "1500MB")
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute("SET preserve_insertion_order = false")
    if temp_dir:
        con.execute(f"SET temp_directory = '{temp_dir}'")
    con.execute("""
        CREATE TABLE staged (
            event_id BIGINT, event_type VARCHAR, created_at TIMESTAMPTZ,
            actor_id BIGINT, actor_login VARCHAR, repo_id BIGINT, repo_name VARCHAR,
            org_id BIGINT, org_login VARCHAR,
            action VARCHAR, ref VARCHAR, ref_type VARCHAR, number BIGINT,
            payload_bytes INTEGER, file_hour TIMESTAMPTZ, ingested_at TIMESTAMPTZ
        )
    """)
    return con


def stage_hour(con: duckdb.DuckDBPyConnection, source: SourceFile, ingested_at: datetime) -> HourStats:
    """Parse one file into the `staged` table and return its audit numbers."""
    hour = source.hour
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE parsed AS
        SELECT
            TRY_CAST(id AS BIGINT) AS event_id,
            type AS event_type,
            created_at,
            actor.id AS actor_id, actor.login AS actor_login,
            repo.id AS repo_id, repo.name AS repo_name,
            org.id AS org_id, org.login AS org_login,
            payload->>'$.action' AS action,
            payload->>'$.ref' AS ref,
            payload->>'$.ref_type' AS ref_type,
            TRY_CAST(COALESCE(payload->>'$.number', payload->>'$.issue.number',
                              payload->>'$.pull_request.number') AS BIGINT) AS number,
            strlen(payload::VARCHAR)::INTEGER AS payload_bytes,
            json_keys(payload) AS payload_keys
        FROM {_READ.format()}
        """,
        [str(source.path)],
    )

    # With ignore_errors a line that is not JSON does not vanish, it arrives as
    # a row of NULLs. Drop those here so they count as malformed lines (source
    # lines minus parsed rows) and not as events with missing fields.
    con.execute("""
        DELETE FROM parsed
        WHERE event_id IS NULL AND event_type IS NULL AND created_at IS NULL
          AND actor_id IS NULL AND repo_id IS NULL
    """)

    parsed_rows, null_id, null_type, null_ts, null_actor, null_repo, future, stale = con.execute(
        """
        SELECT count(*),
               count(*) FILTER (event_id IS NULL), count(*) FILTER (event_type IS NULL),
               count(*) FILTER (created_at IS NULL), count(*) FILTER (actor_id IS NULL),
               count(*) FILTER (repo_id IS NULL),
               count(*) FILTER (created_at >= ?::TIMESTAMPTZ + INTERVAL 1 HOUR + INTERVAL 5 MINUTE),
               count(*) FILTER (created_at < ?::TIMESTAMPTZ - INTERVAL 1 DAY)
        FROM parsed
        """,
        [hour, hour],
    ).fetchone()

    per_type = con.execute(
        """
        SELECT event_type, count(*), avg(payload_bytes),
               list_sort(list_distinct(flatten(list(payload_keys))))
        FROM parsed WHERE event_type IS NOT NULL
        GROUP BY 1 ORDER BY 1
        """
    ).fetchall()

    # Keep the first copy of any repeated event id. Rows with no id are kept
    # as they are: the audit decides whether there are too many of them.
    con.execute(
        """
        INSERT INTO staged
        SELECT event_id, event_type, created_at, actor_id, actor_login, repo_id, repo_name,
               org_id, org_login, action, ref, ref_type, number, payload_bytes,
               ?::TIMESTAMPTZ, ?::TIMESTAMPTZ
        FROM parsed
        QUALIFY event_id IS NULL
             OR row_number() OVER (PARTITION BY event_id ORDER BY created_at) = 1
        """,
        [hour, ingested_at],
    )
    rows = con.execute("SELECT count(*) FROM staged WHERE file_hour = ?", [hour]).fetchone()[0]
    con.execute("DROP TABLE parsed")

    return HourStats(
        hour=hour,
        source_lines=source.line_count,
        parsed_rows=parsed_rows,
        rows=rows,
        duplicate_rows=parsed_rows - rows,
        null_counts={
            "event_id": null_id, "event_type": null_type, "created_at": null_ts,
            "actor_id": null_actor, "repo_id": null_repo,
        },
        future_rows=future,
        stale_rows=stale,
        type_counts={t: n for t, n, _, _ in per_type},
        payload_keys={t: keys for t, _, _, keys in per_type},
        avg_payload_bytes={t: round(b, 1) for t, _, b, _ in per_type},
    )


def staged_arrow(con: duckdb.DuckDBPyConnection):
    """The staged rows as Arrow, clustered so repo-level reads skip row groups."""
    columns = ", ".join(EVENT_COLUMNS)
    return con.sql(
        f"SELECT {columns} FROM staged ORDER BY file_hour, repo_id, created_at"
    ).to_arrow_table()
