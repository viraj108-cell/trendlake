"""Freshness and coverage, computed from the ingest log in the lake.

Freshness here has one meaning: seconds between GH Archive publishing an
hour's file (its Last-Modified time) and that hour being committed to the
Iceberg table, at which point any reader can query it. It is not "age of the
newest event", which can never be under an hour because the archive only
publishes an hour after it closes.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

from trendlake import lake
from trendlake.config import Settings
from trendlake.gharchive import HOUR


@dataclass
class Freshness:
    window_hours: int
    hours_ingested: int
    hours_missing: int
    first_hour: datetime | None
    latest_hour: datetime | None
    rows: int
    lag_p50_seconds: float | None
    lag_p95_seconds: float | None
    lag_max_seconds: float | None
    slo_seconds: int
    slo_attainment: float | None  # share of hours committed within the SLO
    hours_with_warnings: int
    source_bytes: int = 0  # compressed size of the archive files in the window
    ingest_seconds_p50: float | None = None  # download + parse + audit + commit
    # Whole-table numbers from the current Iceberg snapshot, not just the window.
    lake_rows: int | None = None
    lake_bytes: int | None = None
    lake_data_files: int | None = None

    @property
    def lake_bytes_per_event(self) -> float | None:
        if not self.lake_rows or self.lake_bytes is None:
            return None
        return self.lake_bytes / self.lake_rows

    def as_dict(self) -> dict:
        out = asdict(self)
        for key in ("first_hour", "latest_hour"):
            out[key] = out[key].isoformat() if out[key] else None
        per_event = self.lake_bytes_per_event
        out["lake_bytes_per_event"] = round(per_event, 2) if per_event is not None else None
        return out


def _percentile(sorted_values: list[float], q: float) -> float:
    if len(sorted_values) == 1:
        return sorted_values[0]
    position = q * (len(sorted_values) - 1)
    lower = int(position)
    upper = min(lower + 1, len(sorted_values) - 1)
    return sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * (position - lower)


def summarize(entries: list[dict], slo_seconds: int, window_hours: int) -> Freshness:
    """Summarize ingest log rows (one per hour) into a Freshness report."""
    if not entries:
        return Freshness(window_hours, 0, 0, None, None, 0, None, None, None, slo_seconds, None, 0)

    hours = sorted(e["file_hour"] for e in entries)
    expected = int((hours[-1] - hours[0]) / HOUR) + 1
    # Only steady-state hours say anything about freshness. A backfilled hour
    # was published long before it was ingested, by design.
    lags = sorted(e["publish_to_commit_seconds"] for e in entries
                  if e["publish_to_commit_seconds"] is not None
                  and e["publish_to_commit_seconds"] < 6 * 3600)
    # A day batch shares one start and commit time across its hours, so only
    # count each run once.
    durations = sorted({(e["started_at"], e["committed_at"]) for e in entries
                        if e.get("started_at") and e.get("committed_at")})
    durations = sorted((done - began).total_seconds() for began, done in durations)
    return Freshness(
        window_hours=window_hours,
        hours_ingested=len(hours),
        hours_missing=expected - len(hours),
        first_hour=hours[0],
        latest_hour=hours[-1],
        rows=sum(e["rows"] for e in entries),
        lag_p50_seconds=_percentile(lags, 0.50) if lags else None,
        lag_p95_seconds=_percentile(lags, 0.95) if lags else None,
        lag_max_seconds=lags[-1] if lags else None,
        slo_seconds=slo_seconds,
        slo_attainment=sum(lag <= slo_seconds for lag in lags) / len(lags) if lags else None,
        hours_with_warnings=sum(1 for e in entries if e.get("warnings") not in (None, "", "[]")),
        source_bytes=sum(e.get("source_bytes") or 0 for e in entries),
        ingest_seconds_p50=_percentile(durations, 0.50) if durations else None,
    )


def freshness(settings: Settings, window_hours: int = 24 * 7) -> Freshness:
    """Freshness over the last `window_hours` of data present in the lake."""
    catalog = lake.load_catalog(settings)
    newest = lake.read_log(lake.ingest_log_table(catalog))
    if not newest:
        return summarize([], settings.freshness_slo_seconds, window_hours)
    latest = newest[0]["file_hour"]
    window = [e for e in newest if e["file_hour"] > latest - timedelta(hours=window_hours)]
    report = summarize(window, settings.freshness_slo_seconds, window_hours)

    snapshot = lake.events_table(catalog).current_snapshot()
    if snapshot is not None and snapshot.summary is not None:
        totals = snapshot.summary
        report.lake_rows = int(totals.get("total-records") or 0)
        report.lake_bytes = int(totals.get("total-files-size") or 0)
        report.lake_data_files = int(totals.get("total-data-files") or 0)
    return report


def ingested_hours(settings: Settings, start: datetime, end: datetime) -> set[datetime]:
    table = lake.ingest_log_table(lake.load_catalog(settings))
    return {e["file_hour"] for e in lake.read_log(table, start, end)}
