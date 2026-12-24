from datetime import UTC, datetime, timedelta

from trendlake import status

T0 = datetime(2026, 12, 20, 0, tzinfo=UTC)


def entry(hour_offset: int, lag: float | None, rows: int = 200_000, warnings: str = "[]") -> dict:
    return {"file_hour": T0 + timedelta(hours=hour_offset), "publish_to_commit_seconds": lag,
            "rows": rows, "warnings": warnings}


def test_empty_log():
    report = status.summarize([], slo_seconds=1200, window_hours=168)
    assert report.hours_ingested == 0 and report.slo_attainment is None


def test_percentiles_and_slo_attainment():
    lags = [60, 120, 180, 240, 300, 360, 420, 480, 540, 3000]
    report = status.summarize([entry(i, lag) for i, lag in enumerate(lags)],
                              slo_seconds=1200, window_hours=168)
    assert report.hours_ingested == 10 and report.hours_missing == 0
    assert report.lag_p50_seconds == 330
    assert report.lag_max_seconds == 3000
    assert report.slo_attainment == 0.9
    assert report.rows == 2_000_000


def test_gaps_are_counted():
    report = status.summarize([entry(0, 100), entry(1, 100), entry(5, 100)],
                              slo_seconds=1200, window_hours=168)
    assert report.hours_missing == 3


def test_backfilled_hours_do_not_count_against_freshness():
    # An hour loaded days after publication says nothing about steady state.
    report = status.summarize([entry(0, 5 * 86400), entry(1, 300)],
                              slo_seconds=1200, window_hours=168)
    assert report.lag_max_seconds == 300 and report.slo_attainment == 1.0


def test_hours_with_warnings_are_counted():
    report = status.summarize([entry(0, 100, warnings='[{"check": "stale_events"}]'), entry(1, 100)],
                              slo_seconds=1200, window_hours=168)
    assert report.hours_with_warnings == 1


def test_freshness_reads_the_lake(demo_settings):
    report = status.freshness(demo_settings)
    assert report.hours_ingested == 168 and report.hours_missing == 0
    assert report.latest_hour == datetime(2026, 12, 13, 23, tzinfo=UTC)
    # Fixture files have no publication time, so lag stays unmeasured.
    assert report.lag_p50_seconds is None
