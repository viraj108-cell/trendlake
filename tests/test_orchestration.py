"""The Dagster layer, run in process against fixture hours."""

import importlib
from datetime import UTC, datetime, timedelta

import pytest

dg = pytest.importorskip("dagster")

DAY = "2026-12-09"


@pytest.fixture(scope="module")
def defs_module(tmp_path_factory, source_dir):
    data_dir = tmp_path_factory.mktemp("dagster")
    patch = pytest.MonkeyPatch()
    patch.setenv("TRENDLAKE_DATA_DIR", str(data_dir / "data"))
    patch.setenv("TRENDLAKE_SITE_DIR", str(data_dir / "site"))
    patch.setenv("TRENDLAKE_SOURCE_URL", f"file://{source_dir}")
    patch.setenv("TRENDLAKE_MIN_ROWS", "100")
    patch.setenv("TRENDLAKE_START_DATE", "2026-12-07")
    patch.delenv("TRENDLAKE_CATALOG_URI", raising=False)
    patch.delenv("TRENDLAKE_ALERT_URL", raising=False)
    from trendlake.orchestration import definitions

    module = importlib.reload(definitions)
    yield module
    patch.undo()


@pytest.fixture(scope="module")
def instance():
    with dg.DagsterInstance.ephemeral() as ephemeral:
        yield ephemeral


@pytest.fixture(scope="module")
def ingested_day(defs_module, instance):
    """All 24 hours of DAY materialized through the real asset."""
    results = []
    for hour in range(24):
        results.append(dg.materialize([defs_module.bronze_events], instance=instance,
                                      partition_key=f"{DAY}-{hour:02d}:00"))
    return results


def test_definitions_load(defs_module):
    job_names = {job.name for job in defs_module.defs.resolve_all_job_defs()}
    assert {"ingest_hour", "build_daily", "publish_weekly"} <= job_names
    assert {s.name for s in defs_module.defs.sensors} == {
        "new_archive_hours", "freshness_slo", "page_on_failure"}


def test_hourly_asset_commits_and_reports_every_check(defs_module, ingested_day):
    first = ingested_day[0]
    assert first.success
    evaluations = first.get_asset_check_evaluations()
    assert {e.check_name for e in evaluations} == set(defs_module.quality.CHECK_NAMES)
    assert all(e.passed for e in evaluations)
    materialization = first.get_asset_materialization_events()[0].materialization
    assert materialization.metadata["dagster/row_count"].value > 100


def test_daily_build_refuses_a_day_with_missing_hours(defs_module, instance, ingested_day):
    result = dg.materialize([defs_module.daily_models], instance=instance,
                            partition_key="2026-12-08",  # nothing ingested for this day
                            resources=defs_module.defs.resources, raise_on_error=False)
    assert not result.success


def test_daily_then_weekly_then_site(defs_module, instance, ingested_day):
    daily = dg.materialize([defs_module.daily_models], instance=instance, partition_key=DAY,
                           resources=defs_module.defs.resources)
    assert daily.success

    weekly = dg.materialize([defs_module.weekly_models, defs_module.trending_site],
                            instance=instance, partition_key="2026-12-07",
                            resources=defs_module.defs.resources)
    assert weekly.success
    page = (defs_module.settings.site_dir / "index.html").read_text()
    assert "Fastest-rising repositories on GitHub" in page
    # One day of data out of seven: the page must say it is a preview.
    assert "Preview edition" in page


def test_sensor_requests_published_hours_that_are_not_in_the_lake(
        defs_module, instance, ingested_day, monkeypatch):
    # Pretend it is 02:30 on the 11th: hours through 01:00 have closed. The
    # fixture archive holds the 9th and 10th; only the 9th has been ingested.
    monkeypatch.setattr(defs_module.gharchive, "latest_closed_hour",
                        lambda now=None: datetime(2026, 12, 11, 1, tzinfo=UTC))
    context = dg.build_sensor_context(instance=instance)
    requests = defs_module.new_archive_hours(context)

    keys = [r.partition_key for r in requests]
    assert keys == [f"2026-12-10-{h:02d}:00" for h in range(defs_module.MAX_RUNS_PER_TICK)]


def test_freshness_sensor_pages_once_when_behind(defs_module, instance, ingested_day, monkeypatch):
    pages = []
    monkeypatch.setattr(defs_module.gharchive, "latest_closed_hour",
                        lambda now=None: datetime(2026, 12, 11, 1, tzinfo=UTC))
    monkeypatch.setattr(defs_module.alerts, "notify",
                        lambda url, title, body, level="page": pages.append((title, body)))
    # Fixture files were written seconds ago; make them look two hours old.
    monkeypatch.setattr(defs_module.gharchive, "probe",
                        lambda base_url, hour: datetime.now(UTC) - timedelta(hours=2))

    context = dg.build_sensor_context(instance=instance)
    defs_module.freshness_slo(context)
    assert len(pages) == 1 and "behind freshness SLO" in pages[0][0]

    # A second evaluation inside the hour must not page again.
    again = dg.build_sensor_context(instance=instance, cursor=context.cursor)
    defs_module.freshness_slo(again)
    assert len(pages) == 1
