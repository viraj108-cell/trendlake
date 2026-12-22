import gzip
import json
from datetime import UTC, datetime

from trendlake import devdata, gharchive, parse

from .conftest import FINAL_WEEK

H0 = datetime(2026, 12, 9, 0, tzinfo=UTC)


def stage(source_dir, tmp_path):
    source = gharchive.fetch(f"file://{source_dir}", H0, tmp_path)
    con = parse.connect()
    return con, source, parse.stage_hour(con, source, datetime.now(UTC))


def test_stage_hour_counts_what_it_read_and_what_it_dropped(source_dir, tmp_path):
    _, source, stats = stage(source_dir, tmp_path)

    assert stats.source_lines == source.line_count == stats.parsed_rows
    assert stats.duplicate_rows > 0
    assert stats.rows == stats.parsed_rows - stats.duplicate_rows
    assert all(count == 0 for count in stats.null_counts.values())
    assert stats.future_rows == 0 and stats.stale_rows == 0
    assert sum(stats.type_counts.values()) == stats.parsed_rows


def test_payload_keys_are_fingerprinted_per_event_type(source_dir, tmp_path):
    _, _, stats = stage(source_dir, tmp_path)
    assert stats.payload_keys["WatchEvent"] == ["action"]
    assert stats.payload_keys["PushEvent"] == ["before", "head", "push_id", "ref", "repository_id"]


def test_staged_rows_come_out_typed_and_clustered_by_repo(source_dir, tmp_path):
    con, _, stats = stage(source_dir, tmp_path)
    table = parse.staged_arrow(con)

    assert table.column_names == parse.EVENT_COLUMNS
    assert table.num_rows == stats.rows
    repo_ids = table.column("repo_id").to_pylist()
    assert repo_ids == sorted(repo_ids)
    assert str(table.schema.field("created_at").type) == "timestamp[us, tz=UTC]"


def test_lines_that_do_not_parse_are_skipped_and_show_up_in_the_counts(tmp_path):
    events = devdata.hour_events(H0, FINAL_WEEK, events_per_hour=20)[:10]
    archive = tmp_path / "archive"
    archive.mkdir()
    with gzip.open(archive / gharchive.file_name(H0), "wt") as handle:
        for event in events:
            handle.write(json.dumps(event) + "\n")
        handle.write("this line is not json\n")

    source = gharchive.fetch(f"file://{archive}", H0, tmp_path)
    stats = parse.stage_hour(parse.connect(), source, datetime.now(UTC))
    assert stats.source_lines == 11
    assert stats.parsed_rows == 10


def test_events_older_than_a_day_are_counted_as_stale(tmp_path):
    events = devdata.hour_events(H0, FINAL_WEEK, events_per_hour=20)[:10]
    events[0]["created_at"] = "2026-12-01T00:00:00Z"
    archive = tmp_path / "archive"
    archive.mkdir()
    with gzip.open(archive / gharchive.file_name(H0), "wt") as handle:
        handle.writelines(json.dumps(event) + "\n" for event in events)

    source = gharchive.fetch(f"file://{archive}", H0, tmp_path)
    stats = parse.stage_hour(parse.connect(), source, datetime.now(UTC))
    assert stats.stale_rows == 1
    assert stats.stale_share == 0.1
