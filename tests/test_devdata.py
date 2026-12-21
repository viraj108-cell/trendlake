import gzip
import json
from datetime import UTC, datetime, timedelta

from trendlake import devdata, gharchive

FINAL_WEEK = datetime(2026, 12, 7, tzinfo=UTC)
HOUR = datetime(2026, 12, 10, 8, tzinfo=UTC)


def test_hour_file_is_gzipped_ndjson_named_like_the_archive(tmp_path):
    path = devdata.write_hour(tmp_path, HOUR, FINAL_WEEK, events_per_hour=50)
    assert path.name == "2026-12-10-8.json.gz"

    with gzip.open(path, "rt") as handle:
        events = [json.loads(line) for line in handle]
    assert len(events) >= 50
    assert {"id", "type", "actor", "repo", "payload", "created_at"} <= set(events[0])
    assert gharchive.count_lines(path) == len(events)


def test_generation_is_deterministic():
    assert devdata.hour_events(HOUR, FINAL_WEEK, 50) == devdata.hour_events(HOUR, FINAL_WEEK, 50)


def test_every_hour_repeats_some_event_ids():
    # The real archive does this now and then, so the pipeline has to cope.
    ids = [event["id"] for event in devdata.hour_events(HOUR, FINAL_WEEK, 200)]
    assert len(ids) > len(set(ids))


def test_star_campaign_is_planted_only_in_its_two_hours():
    def campaign_stars(hour):
        return {event["id"] for event in devdata.hour_events(hour, FINAL_WEEK, 50)
                if event["type"] == "WatchEvent" and event["repo"]["name"] == "l33t/free-nitro-gen"}

    burst = FINAL_WEEK + timedelta(hours=80)
    assert len(campaign_stars(burst)) == 125
    assert not campaign_stars(burst - timedelta(days=7))
    assert not campaign_stars(burst + timedelta(hours=2))
