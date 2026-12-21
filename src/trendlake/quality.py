"""The audit that runs between parsing an hour and committing it.

This is write-audit-publish without the staging branch: rows are parsed into
memory, judged here, and only reach the Iceberg table if no ERROR check fails.
A bad hour therefore never becomes visible to readers. WARN checks do not
block the commit; they page at low priority so a human looks.
"""

from __future__ import annotations

from dataclasses import dataclass
from statistics import median

from trendlake.parse import HourStats

ERROR = "error"
WARN = "warn"

CHECK_NAMES = (
    "row_count", "malformed_lines",
    "not_null_event_id", "not_null_event_type", "not_null_created_at",
    "not_null_actor_id", "not_null_repo_id",
    "duplicate_event_ids", "no_future_events", "stale_events", "known_event_types",
    "volume_vs_trailing_median", "payload_schema_drift",
)

# Types the public events API emits today. An unknown type is a WARN, not an
# ERROR: GitHub adds types now and then, and the row is still valid.
KNOWN_EVENT_TYPES = frozenset({
    "CommitCommentEvent", "CreateEvent", "DeleteEvent", "DiscussionEvent", "ForkEvent",
    "GollumEvent", "IssueCommentEvent", "IssuesEvent", "MemberEvent", "PublicEvent",
    "PullRequestEvent", "PullRequestReviewCommentEvent", "PullRequestReviewEvent",
    "PullRequestReviewThreadEvent", "PushEvent", "ReleaseEvent", "SponsorshipEvent",
    "WatchEvent",
})

MAX_MALFORMED_SHARE = 0.001
MAX_NULL_SHARE = 0.001
MAX_DUPLICATE_SHARE = 0.05
# How far the share of day-old events may move from its trailing median. An
# absolute limit does not work: the official archive files events by their own
# timestamp (share near zero), while the OpenDigger mirror files them by when
# it saw them, and about a third of what it sees is more than a day old.
MAX_STALE_DRIFT = 0.10
VOLUME_BAND = (0.3, 3.0)
# Only call a payload key "missing" for types with enough rows that its
# absence is not just chance.
DRIFT_MIN_ROWS = 1000


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    severity: str
    observed: str
    expected: str

    @property
    def blocking(self) -> bool:
        return self.severity == ERROR and not self.passed


class QualityError(Exception):
    def __init__(self, hour, checks: list[CheckResult]):
        self.hour = hour
        self.checks = checks
        self.failures = failures = [c for c in checks if c.blocking]
        detail = "; ".join(f"{c.name}: {c.observed} (expected {c.expected})" for c in failures)
        super().__init__(f"{hour:%Y-%m-%d %H}:00 failed audit: {detail}")


def _share(part: int, whole: int) -> float:
    return part / whole if whole else 0.0


def _pct(value: float) -> str:
    return f"{value:.3%}"


def audit(stats: HourStats, history: list[dict], min_rows: int) -> list[CheckResult]:
    """Judge one hour.

    `history` is the ingest log for the preceding hours (newest first is fine),
    each a dict with `rows`, `type_counts`, `payload_keys` and `stale_share`. It is empty on
    the first run, in which case the comparative checks pass vacuously.
    """
    results: list[CheckResult] = []

    def add(name: str, passed: bool, severity: str, observed: str, expected: str) -> None:
        results.append(CheckResult(name, passed, severity, observed, expected))

    add("row_count", stats.rows >= min_rows, ERROR, f"{stats.rows:,} rows", f">= {min_rows:,}")

    malformed = _share(max(stats.source_lines - stats.parsed_rows, 0), stats.source_lines)
    add("malformed_lines", malformed <= MAX_MALFORMED_SHARE, ERROR,
        _pct(malformed), f"<= {_pct(MAX_MALFORMED_SHARE)}")

    for column, nulls in stats.null_counts.items():
        share = _share(nulls, stats.parsed_rows)
        add(f"not_null_{column}", share <= MAX_NULL_SHARE, ERROR,
            _pct(share), f"<= {_pct(MAX_NULL_SHARE)}")

    duplicates = _share(stats.duplicate_rows, stats.parsed_rows)
    add("duplicate_event_ids", duplicates <= MAX_DUPLICATE_SHARE, ERROR,
        _pct(duplicates), f"<= {_pct(MAX_DUPLICATE_SHARE)}")

    # An event stamped after its own archive hour closed means the file is not
    # the hour it claims to be.
    add("no_future_events", stats.future_rows == 0, ERROR, f"{stats.future_rows:,} rows", "0")

    past_stale = [h["stale_share"] for h in history if h.get("stale_share") is not None]
    if len(past_stale) >= 6:
        usual = median(past_stale)
        add("stale_events", abs(stats.stale_share - usual) <= MAX_STALE_DRIFT, WARN,
            f"{stats.stale_share:.1%} against a usual {usual:.1%}",
            f"within {MAX_STALE_DRIFT:.0%} of usual")
    else:
        add("stale_events", True, WARN, f"{stats.stale_share:.1%}, not enough history yet",
            f"within {MAX_STALE_DRIFT:.0%} of usual")

    unknown = sorted(set(stats.type_counts) - KNOWN_EVENT_TYPES)
    add("known_event_types", not unknown, WARN, ", ".join(unknown) or "none", "no unknown types")

    low, high = VOLUME_BAND
    past_rows = [h["rows"] for h in history if h.get("rows")]
    if len(past_rows) >= 6:
        typical = median(past_rows)
        ratio = stats.rows / typical if typical else 1.0
        add("volume_vs_trailing_median", low <= ratio <= high, WARN,
            f"{ratio:.2f}x of {typical:,.0f}", f"{low}x to {high}x")
    else:
        add("volume_vs_trailing_median", True, WARN, "not enough history yet", f"{low}x to {high}x")

    if not history:
        add("payload_schema_drift", True, WARN, "no history yet", "same payload keys")
    else:
        seen: dict[str, set[str]] = {}
        for past in history:
            for event_type, keys in past.get("payload_keys", {}).items():
                seen.setdefault(event_type, set()).update(keys)
        drift = []
        for event_type, keys in stats.payload_keys.items():
            if event_type not in seen:
                continue
            added = set(keys) - seen[event_type]
            if added:
                drift.append(f"{event_type} +{sorted(added)}")
            enough = stats.type_counts.get(event_type, 0) >= DRIFT_MIN_ROWS
            always = set.intersection(*[
                set(p["payload_keys"][event_type]) for p in history
                if event_type in p.get("payload_keys", {})
            ])
            removed = always - set(keys)
            if enough and removed:
                drift.append(f"{event_type} -{sorted(removed)}")
        # This is the check that would have fired on 7 October 2025, when
        # GitHub dropped `commits` from PushEvent with no version change.
        add("payload_schema_drift", not drift, WARN, "; ".join(drift) or "none", "same payload keys")

    return results


def blocking_failures(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.blocking]


def warnings(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.severity == WARN and not r.passed]
