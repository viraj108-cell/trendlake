"""The Iceberg side: catalog, table definitions, commits, scan planning.

Two tables live in the lake:

  bronze.events     one row per GitHub event, partitioned by the day of the
                    archive file it came from
  ops.ingest_log    one row per ingested hour: source size, row counts,
                    publish-to-queryable lag, payload key fingerprints

Locally the catalog is a SQLite file and the data sits on disk. In production
it is Cloudflare R2 Data Catalog (an Iceberg REST catalog) over an R2 bucket.
The code path is the same; only load_catalog() differs.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from trendlake.config import Settings

EVENTS = ("bronze", "events")
INGEST_LOG = ("ops", "ingest_log")

EVENTS_SCHEMA = Schema(
    NestedField(1, "event_id", LongType()),
    NestedField(2, "event_type", StringType()),
    NestedField(3, "created_at", TimestamptzType()),
    NestedField(4, "actor_id", LongType()),
    NestedField(5, "actor_login", StringType()),
    NestedField(6, "repo_id", LongType()),
    NestedField(7, "repo_name", StringType()),
    NestedField(8, "org_id", LongType()),
    NestedField(9, "org_login", StringType()),
    NestedField(10, "action", StringType()),
    NestedField(11, "ref", StringType()),
    NestedField(12, "ref_type", StringType()),
    NestedField(13, "number", LongType()),
    NestedField(14, "payload_bytes", IntegerType()),
    # The hour of the archive file the row came from. Rows are partitioned and
    # replaced by this, not by created_at, because an hour's file is the unit
    # that arrives, gets audited, and can be re-ingested.
    NestedField(15, "file_hour", TimestamptzType()),
    NestedField(16, "ingested_at", TimestamptzType()),
)
EVENTS_PARTITIONING = PartitionSpec(
    PartitionField(source_id=15, field_id=1000, transform=DayTransform(), name="file_day")
)

INGEST_LOG_SCHEMA = Schema(
    NestedField(1, "file_hour", TimestamptzType()),
    NestedField(2, "source_url", StringType()),
    NestedField(3, "source_bytes", LongType()),
    NestedField(4, "source_published_at", TimestamptzType()),
    NestedField(5, "started_at", TimestamptzType()),
    NestedField(6, "committed_at", TimestamptzType()),
    NestedField(7, "publish_to_commit_seconds", DoubleType()),
    NestedField(8, "source_lines", LongType()),
    NestedField(9, "rows", LongType()),
    NestedField(10, "duplicate_rows", LongType()),
    NestedField(11, "snapshot_id", LongType()),
    NestedField(12, "warnings", StringType()),
    NestedField(13, "type_counts", StringType()),
    NestedField(14, "payload_keys", StringType()),
    NestedField(15, "stale_rows", LongType()),
)

_TABLE_PROPERTIES = {
    "write.parquet.compression-codec": "zstd",
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "20",
}


def load_catalog(settings: Settings) -> Catalog:
    if settings.is_remote:
        from pyiceberg.catalog.rest import RestCatalog

        return RestCatalog(
            "trendlake",
            uri=settings.catalog_uri,
            warehouse=settings.catalog_warehouse,
            token=settings.catalog_token,
        )

    from pyiceberg.catalog.sql import SqlCatalog

    warehouse = settings.data_dir / "lake"
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "trendlake",
        uri=f"sqlite:///{settings.data_dir / 'catalog.db'}",
        warehouse=f"file://{warehouse}",
    )


def _ensure(catalog: Catalog, identifier: tuple[str, str], schema: Schema,
            partition_spec: PartitionSpec | None = None) -> Table:
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        pass
    try:
        catalog.create_namespace(identifier[0])
    except NamespaceAlreadyExistsError:
        pass
    kwargs = {"partition_spec": partition_spec} if partition_spec else {}
    return catalog.create_table(identifier, schema=schema, properties=_TABLE_PROPERTIES, **kwargs)


def events_table(catalog: Catalog) -> Table:
    return _ensure(catalog, EVENTS, EVENTS_SCHEMA, EVENTS_PARTITIONING)


def ingest_log_table(catalog: Catalog) -> Table:
    return _ensure(catalog, INGEST_LOG, INGEST_LOG_SCHEMA)


def _iso(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat()


def _hours_filter(start: datetime, end: datetime):
    return And(GreaterThanOrEqual("file_hour", _iso(start)), LessThan("file_hour", _iso(end)))


def commit_events(table: Table, rows: pa.Table, start: datetime, end: datetime,
                  properties: dict[str, str]) -> int:
    """Replace every row whose file_hour is in [start, end) with `rows`.

    One Iceberg transaction, so readers see either the old hours or the new
    ones, and running the same hour twice leaves the table as running it once.
    """
    rows = rows.cast(table.schema().as_arrow())
    table.overwrite(rows, overwrite_filter=_hours_filter(start, end),
                    snapshot_properties=properties)
    table.refresh()
    return table.current_snapshot().snapshot_id


def append_log(table: Table, entries: list[dict]) -> None:
    table.append(pa.Table.from_pylist(entries, schema=table.schema().as_arrow()))


def read_log(table: Table, start: datetime | None = None, end: datetime | None = None) -> list[dict]:
    """Ingest log rows with file_hour in [start, end), newest first.

    An hour that was re-ingested has several rows; only its latest counts.
    """
    if table.current_snapshot() is None:
        return []
    row_filter = _hours_filter(start or datetime(2000, 1, 1, tzinfo=UTC),
                               end or datetime(2200, 1, 1, tzinfo=UTC))
    latest: dict[datetime, dict] = {}
    for row in table.scan(row_filter=row_filter).to_arrow().to_pylist():
        current = latest.get(row["file_hour"])
        if current is None or row["committed_at"] > current["committed_at"]:
            latest[row["file_hour"]] = row
    out = []
    for row in sorted(latest.values(), key=lambda r: r["file_hour"], reverse=True):
        row["type_counts"] = json.loads(row["type_counts"] or "{}")
        row["payload_keys"] = json.loads(row["payload_keys"] or "{}")
        parsed = (row["rows"] or 0) + (row["duplicate_rows"] or 0)
        row["stale_share"] = (row["stale_rows"] or 0) / parsed if parsed else None
        out.append(row)
    return out


def history_before(table: Table, hour: datetime, hours: int = 24) -> list[dict]:
    return read_log(table, hour - timedelta(hours=hours), hour)


def plan_event_files(table: Table, start: datetime, end: datetime) -> tuple[list[str], int | None]:
    """Data files that can hold rows with file_hour in [start, end).

    Iceberg does the pruning from partition values and column bounds in its
    manifests, so the query engine never lists the bucket or opens a file it
    does not need. Returns the paths and the snapshot they belong to.
    """
    snapshot = table.current_snapshot()
    if snapshot is None:
        return [], None
    paths = set()
    scan = table.scan(row_filter=_hours_filter(start, end), snapshot_id=snapshot.snapshot_id)
    for task in scan.plan_files():
        if task.delete_files:
            # Every write here is copy-on-write. Delete files would mean some
            # other writer touched the table, and reading the Parquet directly
            # would then return rows that were deleted.
            raise RuntimeError(f"unexpected delete files on {task.file.file_path}")
        paths.add(task.file.file_path)
    return sorted(paths), snapshot.snapshot_id
