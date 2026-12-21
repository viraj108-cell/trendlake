import gzip
from datetime import UTC, datetime

import pytest

from trendlake import config, gharchive


def test_file_name_has_no_zero_padded_hour():
    assert gharchive.file_name(datetime(2026, 12, 20, 5, tzinfo=UTC)) == "2026-12-20-5.json.gz"
    assert gharchive.file_name(datetime(2026, 12, 20, 15, tzinfo=UTC)) == "2026-12-20-15.json.gz"


@pytest.mark.parametrize("text", ["2026-12-20T15", "2026-12-20-15", "2026-12-20-15:00",
                                  "2026-12-20T15:42:10+00:00"])
def test_parse_hour_accepts_the_usual_spellings(text):
    assert gharchive.parse_hour(text) == datetime(2026, 12, 20, 15, tzinfo=UTC)


def test_hour_range_is_half_open():
    hours = gharchive.hour_range(datetime(2026, 12, 20, 22, tzinfo=UTC),
                                 datetime(2026, 12, 21, 1, tzinfo=UTC))
    assert [h.hour for h in hours] == [22, 23, 0]


def test_latest_closed_hour_is_the_one_before_now():
    now = datetime(2026, 12, 21, 14, 45, tzinfo=UTC)
    assert gharchive.latest_closed_hour(now) == datetime(2026, 12, 21, 13, tzinfo=UTC)


@pytest.mark.parametrize("body, expected", [(b"a\nb\nc\n", 3), (b"a\nb\nc", 3), (b"", 0)])
def test_count_lines_handles_a_missing_final_newline(tmp_path, body, expected):
    path = tmp_path / "x.json.gz"
    path.write_bytes(gzip.compress(body))
    assert gharchive.count_lines(path) == expected


def test_count_lines_reads_concatenated_gzip_members(tmp_path):
    path = tmp_path / "x.json.gz"
    path.write_bytes(gzip.compress(b"a\nb\n") + gzip.compress(b"c\n"))
    assert gharchive.count_lines(path) == 3


def test_unpublished_hour_raises_source_not_ready(tmp_path):
    hour = datetime(2026, 12, 20, 15, tzinfo=UTC)
    with pytest.raises(gharchive.SourceNotReady):
        gharchive.probe(f"file://{tmp_path}", hour)
    with pytest.raises(gharchive.SourceNotReady):
        gharchive.fetch(f"file://{tmp_path}", hour, tmp_path)


def test_source_is_routed_by_date_unless_overridden(tmp_path):
    import dataclasses

    base = config.Settings.from_env()
    routed = dataclasses.replace(base, source_url=None)
    assert routed.source_for(datetime(2026, 12, 20, 15, tzinfo=UTC)) == config.OPENDIGGER_URL
    assert routed.source_for(datetime(2026, 9, 6, 0, tzinfo=UTC)) == config.OPENDIGGER_URL
    assert routed.source_for(datetime(2026, 9, 5, 23, tzinfo=UTC)) == config.GHARCHIVE_URL
    assert routed.source_for(datetime(2024, 3, 1, 0, tzinfo=UTC)) == config.GHARCHIVE_URL

    pinned = dataclasses.replace(base, source_url=f"file://{tmp_path}")
    assert pinned.source_for(datetime(2026, 12, 20, 15, tzinfo=UTC)) == f"file://{tmp_path}"
