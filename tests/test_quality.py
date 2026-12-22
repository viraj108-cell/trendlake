from datetime import UTC, datetime

from trendlake import quality
from trendlake.parse import HourStats

HOUR = datetime(2026, 12, 20, 15, tzinfo=UTC)
PUSH_KEYS = ["before", "head", "push_id", "ref", "repository_id"]


def stats(**overrides) -> HourStats:
    base = dict(
        hour=HOUR, source_lines=200_000, parsed_rows=200_000, rows=199_500, duplicate_rows=500,
        null_counts={"event_id": 0, "event_type": 0, "created_at": 0, "actor_id": 0, "repo_id": 0},
        future_rows=0, stale_rows=0,
        type_counts={"PushEvent": 100_000, "WatchEvent": 10_000},
        payload_keys={"PushEvent": PUSH_KEYS, "WatchEvent": ["action"]},
    )
    return HourStats(**{**base, **overrides})


def history(n=24, rows=200_000, push_keys=PUSH_KEYS, stale_share=0.0):
    return [{"rows": rows, "type_counts": {"PushEvent": 100_000}, "stale_share": stale_share,
             "payload_keys": {"PushEvent": push_keys, "WatchEvent": ["action"]}} for _ in range(n)]


def outcome(results, name):
    return next(r for r in results if r.name == name)


def test_a_normal_hour_passes_everything():
    results = quality.audit(stats(), history(), min_rows=10_000)
    assert all(r.passed for r in results)
    assert {r.name for r in results} == set(quality.CHECK_NAMES)


def test_every_check_reports_even_with_no_history():
    results = quality.audit(stats(), [], min_rows=10_000)
    assert {r.name for r in results} == set(quality.CHECK_NAMES)
    assert all(r.passed for r in results)


def test_short_file_blocks():
    results = quality.audit(stats(rows=900), history(), min_rows=10_000)
    assert outcome(results, "row_count").blocking


def test_unparseable_lines_block():
    results = quality.audit(stats(source_lines=210_000), history(), min_rows=10_000)
    assert outcome(results, "malformed_lines").blocking


def test_missing_repo_ids_block():
    nulls = {"event_id": 0, "event_type": 0, "created_at": 0, "actor_id": 0, "repo_id": 5_000}
    results = quality.audit(stats(null_counts=nulls), history(), min_rows=10_000)
    assert outcome(results, "not_null_repo_id").blocking
    assert outcome(results, "not_null_actor_id").passed


def test_events_from_after_the_hour_block():
    results = quality.audit(stats(future_rows=3), history(), min_rows=10_000)
    assert outcome(results, "no_future_events").blocking


def test_stale_events_are_judged_against_the_source_normal():
    # On the OpenDigger mirror about a third of events are more than a day old
    # every hour. That is normal there and must not warn.
    third_stale = stats(stale_rows=66_000)
    usual_for_mirror = history(stale_share=0.33)
    assert outcome(quality.audit(third_stale, usual_for_mirror, min_rows=10_000), "stale_events").passed

    # The same hour on a source that normally has none is a real change.
    check = outcome(quality.audit(third_stale, history(stale_share=0.0), min_rows=10_000), "stale_events")
    assert not check.passed and not check.blocking


def test_unknown_event_type_warns_but_does_not_block():
    counts = {"PushEvent": 100_000, "TeleportEvent": 12}
    results = quality.audit(stats(type_counts=counts), history(), min_rows=10_000)
    check = outcome(results, "known_event_types")
    assert not check.passed and not check.blocking
    assert "TeleportEvent" in check.observed


def test_volume_collapse_warns():
    results = quality.audit(stats(rows=40_000), history(), min_rows=10_000)
    assert not outcome(results, "volume_vs_trailing_median").passed
    assert not quality.blocking_failures(results)


def test_october_2025_style_payload_trim_is_caught():
    # What actually happened on 7 October 2025: GitHub dropped the commit list
    # and counts from PushEvent with no version change.
    before_trim = [*PUSH_KEYS, "commits", "distinct_size", "size"]
    results = quality.audit(stats(), history(push_keys=before_trim), min_rows=10_000)
    drift = outcome(results, "payload_schema_drift")
    assert not drift.passed and not drift.blocking
    for key in ("commits", "distinct_size", "size"):
        assert key in drift.observed


def test_new_payload_key_is_caught():
    keys = {"PushEvent": [*PUSH_KEYS, "signed_off_by"], "WatchEvent": ["action"]}
    drift = outcome(quality.audit(stats(payload_keys=keys), history(), min_rows=10_000),
                    "payload_schema_drift")
    assert not drift.passed and "signed_off_by" in drift.observed


def test_rare_types_do_not_trigger_missing_key_noise():
    # 12 MemberEvents in an hour can easily all lack an optional key.
    past = [{"rows": 200_000, "type_counts": {"MemberEvent": 15},
             "payload_keys": {"MemberEvent": ["action", "changes", "member"]}} for _ in range(24)]
    current = stats(type_counts={"MemberEvent": 12},
                    payload_keys={"MemberEvent": ["action", "member"]})
    assert outcome(quality.audit(current, past, min_rows=10_000), "payload_schema_drift").passed
