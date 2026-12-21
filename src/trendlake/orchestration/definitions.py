"""Assets, jobs, sensors and schedules.

The graph:

    bronze_events (hourly)  ->  stg_events, fct_* (daily, dbt)  ->  mart_trending (weekly, dbt)  ->  site (weekly)

What starts each step:

    bronze_events   a sensor that polls GH Archive once a minute and launches
                    a run the moment a new hourly file exists
    daily models    a schedule shortly after the UTC day's last file lands
    weekly + site   a schedule every Monday morning UTC

What pages:

    any failed run (including an hour rejected by the audit)
    an hour that has been published for longer than the freshness SLO and is
    still not in the lake
"""

# No `from __future__ import annotations` here: Dagster inspects the real
# annotation objects on asset and sensor functions.

import json
import os
import subprocess
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from trendlake import alerts, gharchive, ingest, quality, site, status, warehouse
from trendlake.config import Settings
from trendlake.gharchive import HOUR

settings = Settings.from_env()
os.environ.update(warehouse.dbt_env(settings))

# First partition. Nothing before this date is orchestrated; older history is
# loaded with `trendlake ingest --batch day`, outside Dagster.
START_DATE = os.environ.get("TRENDLAKE_START_DATE", "2026-12-21")
PARTITION_FORMAT = "%Y-%m-%d-%H:%M"
WAREHOUSE_TAG = {"trendlake/warehouse": "writer"}

hourly = dg.HourlyPartitionsDefinition(start_date=f"{START_DATE}-00:00", timezone="UTC")
daily = dg.DailyPartitionsDefinition(start_date=START_DATE, timezone="UTC")
# Weeks run Monday to Sunday.
weekly = dg.WeeklyPartitionsDefinition(start_date=START_DATE, day_offset=1, timezone="UTC")


def _check_result(check: quality.CheckResult) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(
        check_name=check.name,
        passed=check.passed,
        severity=(dg.AssetCheckSeverity.ERROR if check.severity == quality.ERROR
                  else dg.AssetCheckSeverity.WARN),
        metadata={"observed": check.observed, "expected": check.expected},
    )


# ---------------------------------------------------------------------------
# Lake
# ---------------------------------------------------------------------------

@dg.asset(
    partitions_def=hourly,
    group_name="lake",
    kinds={"iceberg"},
    check_specs=[dg.AssetCheckSpec(name, asset="bronze_events") for name in quality.CHECK_NAMES],
    description="One GH Archive hour, audited and committed to the Iceberg table bronze.events.",
)
def bronze_events(context: dg.AssetExecutionContext) -> Iterator[Any]:
    hour = context.partition_time_window.start.astimezone(UTC)
    try:
        result = ingest.ingest_hours(settings, [hour])
    except quality.QualityError as error:
        # Record why, then fail. Nothing was committed.
        for check in error.checks:
            yield _check_result(check)
        raise dg.Failure(description=str(error)) from error
    except gharchive.SourceNotReady as error:
        raise dg.Failure(description=f"GH Archive has not published {error} yet") from error

    outcome = result.hours[0]
    for check in outcome.checks:
        yield _check_result(check)
    if outcome.warnings:
        alerts.notify(
            settings.alert_url,
            f"trendlake: {hour:%Y-%m-%d %H}:00 committed with warnings",
            "\n".join(f"{c.name}: {c.observed} (expected {c.expected})" for c in outcome.warnings),
            level=alerts.NOTICE,
        )
    metadata: dict[str, Any] = {
        "dagster/row_count": outcome.rows,
        "duplicate_rows_dropped": outcome.duplicate_rows,
        "source_bytes": outcome.source_bytes,
        "snapshot_id": str(result.snapshot_id),
    }
    if outcome.publish_to_commit_seconds is not None:
        metadata["publish_to_commit_seconds"] = round(outcome.publish_to_commit_seconds, 1)
    yield dg.MaterializeResult(metadata=metadata)


# ---------------------------------------------------------------------------
# Warehouse (dbt)
# ---------------------------------------------------------------------------

dbt_project = DbtProject(project_dir=warehouse.dbt_project_dir(),
                         profiles_dir=warehouse.dbt_project_dir())
if not dbt_project.manifest_path.exists():
    # dagster-dbt builds the asset graph from dbt's manifest. Parse once if a
    # fresh checkout or container has none.
    warehouse.run_dbt(settings, ["parse"])


class Translator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        # The dbt source and the Iceberg asset above are the same thing.
        if dbt_resource_props["resource_type"] == "source":
            return dg.AssetKey(dbt_resource_props["name"])
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str:
        return "warehouse"


def _require_complete_days(start, end) -> None:
    """Refuse to build a day from a partial set of hours."""
    lower, upper = warehouse.day_bounds(start, end)
    present = status.ingested_hours(settings, lower, upper)
    missing = [h for h in gharchive.hour_range(lower, upper) if h not in present]
    if missing:
        shown = ", ".join(f"{h:%m-%d %H}:00" for h in missing[:6])
        raise dg.Failure(
            description=f"{len(missing)} archive hours not in the lake yet ({shown}). "
            "Re-run once they land, or set TRENDLAKE_ALLOW_INCOMPLETE=1 if GH Archive "
            "itself is missing them."
        )


@dbt_assets(
    manifest=dbt_project.manifest_path,
    select="tag:daily",
    partitions_def=daily,
    dagster_dbt_translator=Translator(),
    backfill_policy=dg.BackfillPolicy.single_run(),
    project=dbt_project,
)
def daily_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    window = context.partition_time_window
    start, end = window.start.date(), (window.end - timedelta(days=1)).date()
    if os.environ.get("TRENDLAKE_ALLOW_INCOMPLETE") != "1":
        _require_complete_days(start, end)
    registered = warehouse.register_bronze(settings, start, end)
    context.log.info("bronze window: %s files at snapshot %s",
                     registered["files"], registered["snapshot_id"])
    variables = {"start_date": start.isoformat(), "end_date": end.isoformat()}
    yield from dbt.cli(["build", "--vars", json.dumps(variables)], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    select="tag:weekly",
    partitions_def=weekly,
    dagster_dbt_translator=Translator(),
    project=dbt_project,
)
def weekly_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    as_of = (context.partition_time_window.end - timedelta(days=1)).date()
    yield from dbt.cli(["build", "--vars", json.dumps({"as_of": as_of.isoformat()})],
                       context=context).stream()


@dg.asset(
    partitions_def=weekly,
    deps=[dg.AssetKey("mart_trending")],
    group_name="site",
    description="The static site, and optionally its publication.",
)
def trending_site(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    out = site.render(settings, settings.site_dir)
    # Publishing is deployment specific (git push to a Pages branch, rclone to
    # a bucket...), so it is a command, run from inside the rendered folder.
    command = os.environ.get("TRENDLAKE_PUBLISH_CMD")
    if command:
        subprocess.run(command, shell=True, cwd=out, check=True)
    return dg.MaterializeResult(metadata={"path": str(out), "published": bool(command)})


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------

ingest_job = dg.define_asset_job(
    "ingest_hour",
    selection=dg.AssetSelection.assets(bronze_events),
    tags={"dagster/max_retries": "2"},
)
daily_job = dg.define_asset_job(
    "build_daily",
    selection=dg.AssetSelection.assets(daily_models),
    tags=WAREHOUSE_TAG,
)
weekly_job = dg.define_asset_job(
    "publish_weekly",
    selection=dg.AssetSelection.assets(weekly_models) | dg.AssetSelection.assets(trending_site),
    tags=WAREHOUSE_TAG,
)

# 01:10 UTC: the 23:00 file is normally published a few minutes after midnight.
daily_schedule = dg.build_schedule_from_partitioned_job(
    daily_job, hour_of_day=1, minute_of_hour=10,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
# Mondays 02:00 UTC, after Sunday's daily build.
weekly_schedule = dg.build_schedule_from_partitioned_job(
    weekly_job, hour_of_day=2, minute_of_hour=0,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)


# ---------------------------------------------------------------------------
# Sensors
# ---------------------------------------------------------------------------

LOOKBACK = timedelta(hours=48)
MAX_RUNS_PER_TICK = 6
RETRY_EVERY = timedelta(minutes=30)
# GH Archive has holes. An hour still unpublished this long after it closed is
# treated as one, so it stops blocking the hours behind it.
GIVE_UP_AFTER = timedelta(hours=6)


def _missing_hours(context: dg.SensorEvaluationContext, now: datetime) -> list[datetime]:
    first = datetime.strptime(hourly.get_first_partition_key(), PARTITION_FORMAT).replace(tzinfo=UTC)
    newest = gharchive.latest_closed_hour(now)
    start = max(first, newest - LOOKBACK)
    done = context.instance.get_materialized_partitions(bronze_events.key)
    return [h for h in gharchive.hour_range(start, newest + HOUR)
            if h.strftime(PARTITION_FORMAT) not in done]


@dg.sensor(job=ingest_job, minimum_interval_seconds=60,
           default_status=dg.DefaultSensorStatus.RUNNING,
           description="Launch an ingest run as soon as GH Archive publishes an hour.")
def new_archive_hours(context: dg.SensorEvaluationContext):
    now = datetime.now(UTC)
    requests = []
    for hour in _missing_hours(context, now):
        if len(requests) >= MAX_RUNS_PER_TICK:
            break
        try:
            gharchive.probe(settings.source_for(hour), hour)
        except gharchive.SourceNotReady:
            if now - (hour + HOUR) > GIVE_UP_AFTER:
                continue
            break  # keep hours in order: wait for this one
        key = hour.strftime(PARTITION_FORMAT)
        # One launch per hour per retry window, so a failed hour is tried
        # again later without stacking duplicate runs every minute.
        bucket = int(now.timestamp() // RETRY_EVERY.total_seconds())
        requests.append(dg.RunRequest(run_key=f"{key}@{bucket}", partition_key=key))
    return requests or dg.SkipReason("no new archive hours")


@dg.sensor(minimum_interval_seconds=300, default_status=dg.DefaultSensorStatus.RUNNING,
           description="Page when a published hour has been waiting longer than the freshness SLO.")
def freshness_slo(context: dg.SensorEvaluationContext):
    now = datetime.now(UTC)
    missing = _missing_hours(context, now)
    # The oldest published-but-missing hour is the one furthest behind, so it
    # alone decides whether the SLO is breached.
    oldest, waiting = None, 0.0
    for hour in missing[:MAX_RUNS_PER_TICK]:
        try:
            published = gharchive.probe(settings.source_for(hour), hour)
        except gharchive.SourceNotReady:
            continue
        if published is not None:
            oldest, waiting = hour, (now - published).total_seconds()
            break
    if oldest is None or waiting <= settings.freshness_slo_seconds:
        return dg.SkipReason("within freshness SLO")

    last_paged = float(context.cursor or 0)
    if now.timestamp() - last_paged < 3600:
        return dg.SkipReason("behind SLO, already paged within the last hour")
    alerts.notify(
        settings.alert_url,
        "trendlake: behind freshness SLO",
        f"{oldest:%Y-%m-%d %H}:00 was published {waiting / 60:.0f} min ago and is not in the "
        f"lake ({len(missing)} hours outstanding). SLO is "
        f"{settings.freshness_slo_seconds / 60:.0f} min.",
    )
    context.update_cursor(str(now.timestamp()))
    return dg.SkipReason("behind SLO, paged")


@dg.run_failure_sensor(default_status=dg.DefaultSensorStatus.RUNNING,
                       description="Page on any failed run.")
def page_on_failure(context: dg.RunFailureSensorContext):
    run = context.dagster_run
    partition = run.tags.get("dagster/partition", "")
    alerts.notify(
        settings.alert_url,
        f"trendlake: {run.job_name} failed {partition}".strip(),
        context.failure_event.message or "see the Dagster run page",
    )


defs = dg.Definitions(
    assets=[bronze_events, daily_models, weekly_models, trending_site],
    jobs=[ingest_job, daily_job, weekly_job],
    schedules=[daily_schedule, weekly_schedule],
    sensors=[new_archive_hours, freshness_slo, page_on_failure],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
