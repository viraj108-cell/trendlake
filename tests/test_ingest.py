import gzip
import json
from datetime import UTC, datetime, timedelta

import pytest

from trendlake import devdata, gharchive, ingest, lake, quality
from trendlake.gharchive import HOUR

from .conftest import FINAL_WEEK, make_settings

H0 = datetime(2026, 12, 9, 0, tzinfo=UTC)
DAY2 = [datetime(2026, 12, 10, h, tzinfo=UTC) for h in range(24)]


def _events(settings):
    table = lake.events_table(lake.load_catalog(settings))
    return table, table.scan().to_arrow()


def test_one_hour_lands_with_its_rows_deduplicated(settings):
    result = ingest.ingest_hours(settings, [H0])
    _, rows = _events(settings)

    assert rows.num_rows == result.rows > 100
    ids = rows.column("event_id").to_pylist()
    assert len(ids) == len(set(ids)), "repeated event ids must be dropped"
    # The fixture plants repeats in every hour, so some must have been dropped.
    assert result.hours[0].duplicate_rows > 0
    assert set(rows.column("file_hour").to_pylist()) == {H0}


def test_reingesting_an_hour_changes_nothing(settings):
    ingest.ingest_hours(settings, [H0])
    ingest.ingest_hours(settings, [H0 + HOUR])
    _, before = _events(settings)

    ingest.ingest_hours(settings, [H0])
    table, after = _events(settings)

    assert after.num_rows == before.num_rows
    assert sorted(after.column("event_id").to_pylist()) == sorted(before.column("event_id").to_pylist())
    files, _ = lake.plan_event_files(table, H0, H0 + 2 * HOUR)
    assert len(files) == 2, "the replaced file must no longer be part of the table"


def test_day_batch_replaces_hours_ingested_one_at_a_time(settings):
    ingest.ingest_hours(settings, [DAY2[0]])
    ingest.ingest_hours(settings, [DAY2[1]])
    result = ingest.ingest_hours(settings, DAY2)

    table, rows = _events(settings)
    assert rows.num_rows == result.rows
    files, _ = lake.plan_event_files(table, DAY2[0], DAY2[-1] + HOUR)
    assert len(files) == 1, "a day batch is one data file"


def test_scan_planning_prunes_to_the_requested_hours(settings):
    for hour in (H0, H0 + HOUR, H0 + 2 * HOUR):
        ingest.ingest_hours(settings, [hour])
    table = lake.events_table(lake.load_catalog(settings))

    files, snapshot_id = lake.plan_event_files(table, H0 + HOUR, H0 + 2 * HOUR)
    assert len(files) == 1
    assert snapshot_id == table.current_snapshot().snapshot_id
    assert lake.plan_event_files(table, H0 + timedelta(days=30), H0 + timedelta(days=31))[0] == []


def test_hours_must_be_contiguous(settings):
    with pytest.raises(ValueError):
        ingest.ingest_hours(settings, [H0, H0 + 2 * HOUR])


def test_ingest_log_records_each_hour_once(settings):
    ingest.ingest_hours(settings, [H0])
    ingest.ingest_hours(settings, [H0])  # second attempt for the same hour
    ingest.ingest_hours(settings, [H0 + HOUR])

    log = lake.read_log(lake.ingest_log_table(lake.load_catalog(settings)))
    assert [entry["file_hour"] for entry in log] == [H0 + HOUR, H0]
    assert log[0]["type_counts"]["PushEvent"] > 0
    assert "ref" in log[0]["payload_keys"]["PushEvent"]


def test_rejected_hour_leaves_the_lake_untouched(tmp_path, source_dir):
    # A truncated file: far fewer rows than any real hour.
    bad_source = tmp_path / "archive"
    bad_source.mkdir()
    hour = H0 + 5 * HOUR
    events = devdata.hour_events(hour, FINAL_WEEK, events_per_hour=200)[:20]
    with gzip.open(bad_source / gharchive.file_name(hour), "wt") as handle:
        handle.writelines(json.dumps(e) + "\n" for e in events)

    good = make_settings(tmp_path / "data", source_dir)
    ingest.ingest_hours(good, [H0])
    _, before = _events(good)

    bad = make_settings(tmp_path / "data", bad_source)
    with pytest.raises(quality.QualityError) as raised:
        ingest.ingest_hours(bad, [hour])
    assert [c.name for c in raised.value.failures] == ["row_count"]

    _, after = _events(good)
    assert after.num_rows == before.num_rows
    log = lake.read_log(lake.ingest_log_table(lake.load_catalog(good)))
    assert [entry["file_hour"] for entry in log] == [H0]
