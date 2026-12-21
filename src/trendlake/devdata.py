"""Synthetic GH Archive hours for the tests and the offline demo.

The files have the same shape as the real archive (gzipped NDJSON, the
post-October-2025 slimmed payloads) and the same file naming, so they go
through exactly the code path real hours do. Nothing here is used in
production.

Four repos are planted on top of background noise so the ranking has something
to find, and something to refuse:

  acme/breakout       new in the final week, large organic star burst
  rising/accelerator  established, stars jump about 5x in the final week
  steady/giant        established, large but flat (should NOT rank high)
  l33t/free-nitro-gen about 250 stars inside two hours from accounts that do
                      nothing else (should be held back as inorganic)
"""

from __future__ import annotations

import gzip
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

from trendlake.gharchive import HOUR, file_name, hour_range

BACKGROUND_REPOS = 400
ORGANIC_ACTORS = 6000

# (event type, weight) roughly matching the real mix.
_MIX = [
    ("PushEvent", 50.0),
    ("CreateEvent", 12.0),
    ("PullRequestEvent", 8.0),
    ("IssueCommentEvent", 7.0),
    ("WatchEvent", 5.0),
    ("DeleteEvent", 3.5),
    ("IssuesEvent", 3.0),
    ("PullRequestReviewEvent", 3.0),
    ("ForkEvent", 2.5),
    ("PullRequestReviewCommentEvent", 2.0),
    ("ReleaseEvent", 1.0),
    ("MemberEvent", 0.4),
    ("PublicEvent", 0.3),
    ("GollumEvent", 0.3),
]
_TYPES = [t for t, _ in _MIX]
_WEIGHTS = [w for _, w in _MIX]

PLANTED = {
    "acme/breakout": 900_001,
    "rising/accelerator": 900_002,
    "steady/giant": 900_003,
    "l33t/free-nitro-gen": 900_004,
}


def _sha(rng: random.Random) -> str:
    return f"{rng.getrandbits(160):040x}"


def _actor(actor_id: int) -> dict:
    login = f"dev{actor_id}"
    return {
        "id": actor_id,
        "login": login,
        "display_login": login,
        "gravatar_id": "",
        "url": f"https://api.github.com/users/{login}",
        "avatar_url": f"https://avatars.githubusercontent.com/u/{actor_id}?",
    }


def _repo(repo_id: int, name: str) -> dict:
    return {"id": repo_id, "name": name, "url": f"https://api.github.com/repos/{name}"}


def _payload(event_type: str, rng: random.Random, repo_id: int) -> dict:
    number = rng.randint(1, 4000)
    if event_type == "PushEvent":
        return {
            "repository_id": repo_id,
            "push_id": rng.randint(10**10, 10**11),
            "ref": "refs/heads/main",
            "head": _sha(rng),
            "before": _sha(rng),
        }
    if event_type == "WatchEvent":
        return {"action": "started"}
    if event_type == "ForkEvent":
        return {"action": "forked", "forkee": {"id": rng.randint(10**8, 10**9)}}
    if event_type == "CreateEvent":
        ref_type = rng.choice(["branch", "branch", "tag", "repository"])
        ref = None if ref_type == "repository" else f"feature-{number}"
        return {"ref": ref, "ref_type": ref_type, "master_branch": "main", "pusher_type": "user"}
    if event_type == "DeleteEvent":
        return {"ref": f"feature-{number}", "ref_type": "branch", "pusher_type": "user"}
    if event_type == "PullRequestEvent":
        return {
            "action": rng.choice(["opened", "opened", "closed", "merged"]),
            "number": number,
            "pull_request": {"id": rng.randint(10**9, 10**10), "number": number},
        }
    if event_type == "IssuesEvent":
        return {
            "action": rng.choice(["opened", "opened", "closed"]),
            "issue": {"id": rng.randint(10**9, 10**10), "number": number},
        }
    if event_type == "IssueCommentEvent":
        return {
            "action": "created",
            "issue": {"number": number},
            "comment": {"id": rng.randint(10**9, 10**10)},
        }
    if event_type == "PullRequestReviewEvent":
        return {
            "action": "created",
            "review": {"id": rng.randint(10**9, 10**10), "state": "approved"},
            "pull_request": {"number": number},
        }
    if event_type == "PullRequestReviewCommentEvent":
        return {
            "action": "created",
            "comment": {"id": rng.randint(10**9, 10**10)},
            "pull_request": {"number": number},
        }
    if event_type == "ReleaseEvent":
        return {"action": "published", "release": {"tag_name": f"v1.{number % 40}.0"}}
    if event_type == "MemberEvent":
        return {"action": "added", "member": {"id": rng.randint(1, ORGANIC_ACTORS)}}
    if event_type == "GollumEvent":
        return {"pages": [{"page_name": "Home", "action": "edited"}]}
    return {}


def _event(event_id: int, event_type: str, actor_id: int, repo_id: int, repo_name: str,
           created_at: datetime, rng: random.Random) -> dict:
    event = {
        "id": str(event_id),
        "type": event_type,
        "actor": _actor(actor_id),
        "repo": _repo(repo_id, repo_name),
        "payload": _payload(event_type, rng, repo_id),
        "public": True,
        "created_at": created_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    if repo_id % 5 == 0:
        org = repo_name.split("/")[0]
        event["org"] = {"id": 5_000_000 + repo_id, "login": org, "gravatar_id": "",
                        "url": f"https://api.github.com/orgs/{org}"}
    return event


def _planted_stars(hour: datetime, final_week_start: datetime) -> list[tuple[str, int, bool]]:
    """(repo, stars this hour, from star-only bot accounts?) for the planted repos."""
    in_final_week = final_week_start <= hour < final_week_start + timedelta(days=7)
    hours_in = (hour - final_week_start) / HOUR
    out: list[tuple[str, int, bool]] = []

    # Flat and large: about 420 a week, every week.
    out.append(("steady/giant", 3 if hour.hour % 2 == 0 else 2, False))

    # About 60 a week before, about 330 in the final week.
    if in_final_week:
        out.append(("rising/accelerator", 2, False))
    elif hour.hour % 3 == 0:
        out.append(("rising/accelerator", 1, False))

    # Appears on the Tuesday of the final week, front-page style decay.
    if in_final_week and hours_in >= 30:
        age = hours_in - 30
        out.append(("acme/breakout", max(1, int(40 * 0.93**age)), False))

    # Two-hour burst on the Thursday of the final week, all from bots.
    if in_final_week and 80 <= hours_in < 82:
        out.append(("l33t/free-nitro-gen", 125, True))
    return out


def hour_events(hour: datetime, final_week_start: datetime, events_per_hour: int) -> list[dict]:
    seed = int(hour.timestamp()) // 3600
    rng = random.Random(seed)
    base_id = seed * 100_000
    events: list[dict] = []

    def stamp() -> datetime:
        return hour + timedelta(seconds=rng.randint(0, 3599))

    for _ in range(events_per_hour):
        # Zipf-ish repo popularity so a few repos dominate, as in real data.
        repo_idx = min(int(rng.paretovariate(1.1)), BACKGROUND_REPOS)
        repo_id = 100_000 + repo_idx
        actor_id = rng.randint(1, ORGANIC_ACTORS)
        event_type = rng.choices(_TYPES, _WEIGHTS)[0]
        events.append(_event(base_id + len(events), event_type, actor_id, repo_id,
                             f"org{repo_idx % 37}/project-{repo_idx}", stamp(), rng))

    for name, stars, bots in _planted_stars(hour, final_week_start):
        repo_id = PLANTED[name]
        for n in range(stars):
            if bots:
                # Fresh account per star, never seen doing anything else.
                actor_id = 9_000_000 + seed * 1000 + n
            else:
                actor_id = rng.randint(1, ORGANIC_ACTORS)
            events.append(_event(base_id + len(events), "WatchEvent", actor_id, repo_id,
                                 name, stamp(), rng))
        if not bots and rng.random() < 0.5:
            events.append(_event(base_id + len(events), "PushEvent",
                                 rng.randint(1, 50), repo_id, name, stamp(), rng))

    # GH Archive occasionally repeats an event; the pipeline has to dedupe.
    for original in rng.sample(events, k=max(1, len(events) // 200)):
        events.append(original)

    events.sort(key=lambda e: e["created_at"])
    return events


def write_hour(dest_dir: Path, hour: datetime, final_week_start: datetime,
               events_per_hour: int = 300) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    path = dest_dir / file_name(hour)
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        for event in hour_events(hour, final_week_start, events_per_hour):
            handle.write(json.dumps(event, separators=(",", ":")) + "\n")
    return path


def generate(dest_dir: Path, start: datetime, end: datetime, final_week_start: datetime,
             events_per_hour: int = 300) -> list[Path]:
    """Write every hour in [start, end) and return the paths."""
    return [write_hour(dest_dir, hour, final_week_start, events_per_hour)
            for hour in hour_range(start, end)]
