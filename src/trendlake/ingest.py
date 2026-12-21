"""Ingest: download, parse, audit, commit, log.

The unit of work is a contiguous run of archive hours. In steady state that is
one hour per run (one commit, one data file). A backfill passes a whole day at
a time so two years of history is about 800 commits instead of 20,000.
"""

from __future__ import annotations

import json
import logging
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from trendlake import alerts, gharchive, lake, parse, quality
from trendlake.config import Settings
from trendlake.gharchive import HOUR

log = logging.getLogger("trendlake.ingest")


@dataclass
class HourResult:
    hour: datetime
    rows: int
    duplicate_rows: int
    source_bytes: int
    publish_to_commit_seconds: float | None
    checks: list[quality.CheckResult] = field(default_factory=list)

    @property
    def warnings(self) -> list[quality.CheckResult]:
        return quality.warnings(self.checks)


@dataclass
class IngestResult:
    hours: list[HourResult]
    snapshot_id: int
    committed_at: datetime

    @property
    def rows(self) -> int:
        return sum(h.rows for h in self.hours)


def _contiguous(hours: list[datetime]) -> list[datetime]:
    hours = sorted(set(hours))
    if not hours:
        raise ValueError("no hours to ingest")
    for earlier, later in zip(hours, hours[1:], strict=False):
        if later - earlier != HOUR:
            raise ValueError("hours passed to one ingest must be contiguous")
    return hours


def ingest_hours(settings: Settings, hours: list[datetime]) -> IngestResult:
    """Ingest a contiguous run of hours as one atomic commit.

    Raises gharchive.SourceNotReady if a file is not published yet, and
    quality.QualityError if any hour fails a blocking check. In both cases the
    lake is left exactly as it was.
    """
    hours = _contiguous(hours)
    started_at = datetime.now(UTC)
    catalog = lake.load_catalog(settings)
    events = lake.events_table(catalog)
    ingest_log = lake.ingest_log_table(catalog)

    settings.data_dir.mkdir(parents=True, exist_ok=True)
    staged: list[tuple[gharchive.SourceFile, parse.HourStats, list[quality.CheckResult]]] = []

    with tempfile.TemporaryDirectory(dir=settings.data_dir, prefix="ingest-") as tmp:
        tmp_dir = Path(tmp)
        con = parse.connect(temp_dir=str(tmp_dir / "duckdb"))
        # Hours earlier in this same batch count as history for later ones.
        history = lake.history_before(ingest_log, hours[0])

        for hour in hours:
            source = gharchive.fetch(settings.source_for(hour), hour, tmp_dir)
            stats = parse.stage_hour(con, source, started_at)
            source.path.unlink()
            checks = quality.audit(stats, history, settings.min_rows)
            if quality.blocking_failures(checks):
                raise quality.QualityError(hour, checks)
            staged.append((source, stats, checks))
            history = [{"rows": stats.rows, "type_counts": stats.type_counts,
                        "payload_keys": stats.payload_keys,
                        "stale_share": stats.stale_share}, *history][:24]

        rows = parse.staged_arrow(con)
        con.close()

    snapshot_id = lake.commit_events(
        events, rows, hours[0], hours[-1] + HOUR,
        {
            "trendlake.first-hour": hours[0].isoformat(),
            "trendlake.last-hour": hours[-1].isoformat(),
            "trendlake.rows": str(rows.num_rows),
        },
    )
    committed_at = datetime.now(UTC)

    results, entries = [], []
    for source, stats, checks in staged:
        lag = (committed_at - source.last_modified).total_seconds() if source.last_modified else None
        warned = quality.warnings(checks)
        results.append(HourResult(stats.hour, stats.rows, stats.duplicate_rows,
                                  source.size_bytes, lag, checks))
        entries.append({
            "file_hour": stats.hour,
            "source_url": source.url,
            "source_bytes": source.size_bytes,
            "source_published_at": source.last_modified,
            "started_at": started_at,
            "committed_at": committed_at,
            "publish_to_commit_seconds": lag,
            "source_lines": stats.source_lines,
            "rows": stats.rows,
            "duplicate_rows": stats.duplicate_rows,
            "stale_rows": stats.stale_rows,
            "snapshot_id": snapshot_id,
            "warnings": json.dumps([{"check": c.name, "observed": c.observed} for c in warned]),
            **stats.as_json(),
        })
        log.info("%s: %s rows, %s duplicates dropped, lag %s",
                 f"{stats.hour:%Y-%m-%d %H}:00", f"{stats.rows:,}", stats.duplicate_rows,
                 f"{lag:.0f}s" if lag is not None else "n/a")
    lake.append_log(ingest_log, entries)

    return IngestResult(results, snapshot_id, committed_at)


def ingest_and_alert(settings: Settings, hours: list[datetime]) -> IngestResult:
    """ingest_hours, plus paging. This is what the CLI and Dagster call."""
    label = f"{hours[0]:%Y-%m-%d %H}:00"
    try:
        result = ingest_hours(settings, hours)
    except quality.QualityError as error:
        alerts.notify(settings.alert_url, f"trendlake: {label} rejected by audit", str(error))
        raise
    except gharchive.SourceNotReady:
        raise
    except Exception as error:
        alerts.notify(settings.alert_url, f"trendlake: ingest of {label} crashed",
                      f"{type(error).__name__}: {error}")
        raise
    for hour in result.hours:
        if hour.warnings:
            alerts.notify(
                settings.alert_url,
                f"trendlake: {hour.hour:%Y-%m-%d %H}:00 committed with warnings",
                "\n".join(f"{c.name}: {c.observed} (expected {c.expected})" for c in hour.warnings),
                level=alerts.NOTICE,
            )
    return result
