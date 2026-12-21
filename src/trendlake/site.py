"""Render the static site from the trending mart.

Output layout:

    index.html                 the latest edition
    editions/<as_of>.html      every edition, including the latest
    editions/index.html        list of editions
    data/<as_of>.json          the same rows, machine readable
    data/latest.json
    status.json                pipeline freshness
    assets/                    stylesheet and the one font file

Plain files with relative links, so the folder works on GitHub Pages, on any
bucket, or opened from disk.
"""

from __future__ import annotations

import json
import shutil
from datetime import UTC, date, datetime, timedelta
from importlib import resources
from pathlib import Path
from urllib.parse import quote

import yaml
from jinja2 import Environment, FileSystemLoader, select_autoescape

from trendlake import status, warehouse
from trendlake.config import Settings

SOURCE_URL = "https://github.com/viraj108-cell/trendlake"
TOP_N = 50

_COLUMNS = [
    "as_of_date", "window_start", "window_days_covered", "baseline_weeks",
    "lookback_days_covered", "rank", "repo_id",
    "repo_name", "stargazers_7d", "baseline_weekly", "score", "is_new", "is_held_back",
    "star_only_share", "peak_hour_share", "forks_7d", "pushes_7d", "prs_opened_7d",
    "weekly_stargazers",
]


def ranking_vars() -> dict:
    """The ranking knobs, read from dbt_project.yml so the page cannot disagree with the SQL."""
    project = yaml.safe_load((warehouse.dbt_project_dir() / "dbt_project.yml").read_text())
    return project["vars"]


def _assets_dir() -> Path:
    return Path(str(resources.files("trendlake") / "site_assets"))


def _day(d: date) -> str:
    return f"{d.day} {d:%B}"


def range_label(start: date, end: date) -> str:
    """7 to 13 December 2026, or 30 November to 6 December 2026."""
    if start.year != end.year:
        return f"{_day(start)} {start.year} to {_day(end)} {end.year}"
    if start.month != end.month:
        return f"{_day(start)} to {_day(end)} {end.year}"
    return f"{start.day} to {_day(end)} {end.year}"


def _count(value: float) -> str:
    return f"{round(value):,}"


def _duration(seconds: float | None) -> str:
    if seconds is None:
        return "not measured yet"
    if seconds < 90:
        return f"{seconds:.0f} seconds"
    return f"{seconds / 60:.0f} minutes"


def _note(row: dict) -> str:
    parts = []
    usual = row["baseline_weekly"]
    if row["is_new"]:
        parts.append("First seen this week")
    elif usual is not None and usual >= 1:
        parts.append(f"{row['stargazers_7d'] / usual:.1f} times its usual week")
    extras = [(row["forks_7d"], "fork", "forks"), (row["prs_opened_7d"], "pull request opened",
                                                    "pull requests opened")]
    for value, one, many in extras:
        if value:
            parts.append(f"{_count(value)} {one if value == 1 else many}")
    return ", ".join(parts) if parts else "No other public activity this week"


def _bars(weekly: list[int], as_of: date) -> list[dict]:
    top = max(weekly) or 1
    bars = []
    for index, value in enumerate(weekly):
        week_end = as_of - timedelta(days=7 * (len(weekly) - 1 - index))
        bars.append({
            "height": round(100 * value / top, 1),
            "tip": f"Week to {_day(week_end)}: {_count(value)}",
        })
    return bars


def _present(row: dict) -> dict:
    full_name = row["repo_name"]
    owner, _, name = full_name.partition("/")
    usual = row["baseline_weekly"]
    return {
        "rank": row["rank"],
        "full_name": full_name,
        "owner": owner,
        "name": name or owner,
        "url": f"https://github.com/{quote(full_name, safe='/')}",
        "note": _note(row),
        "weekly": row["weekly_stargazers"],
        "bars": _bars(row["weekly_stargazers"], row["as_of_date"]),
        "stargazers_label": _count(row["stargazers_7d"]),
        "usual_label": "no earlier weeks yet" if usual is None else f"usually {_count(usual)}",
        "star_only_label": f"{row['star_only_share']:.0%}",
        "peak_label": f"{row['peak_hour_share']:.0%}",
    }


def _export(row: dict) -> dict:
    edition_level = ("as_of_date", "window_start", "window_days_covered", "baseline_weeks",
                     "lookback_days_covered")
    out = {key: row[key] for key in _COLUMNS if key not in edition_level}
    for key in ("baseline_weekly", "score", "star_only_share", "peak_hour_share"):
        if out[key] is not None:
            out[key] = round(out[key], 4)
    for key in ("forks_7d", "pushes_7d", "prs_opened_7d"):
        out[key] = int(out[key] or 0)
    return out


def load_editions(settings: Settings) -> list[dict]:
    """Every edition in the mart, newest first, with its rows."""
    if not settings.warehouse_path.exists():
        return []
    con = warehouse.connect(settings, read_only=True)
    try:
        exists = con.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = 'mart_trending'"
        ).fetchone()[0]
        if not exists:
            return []
        cursor = con.execute(
            f"SELECT {', '.join(_COLUMNS)} FROM mart_trending "
            "ORDER BY as_of_date DESC, is_held_back, rank, stargazers_7d DESC"
        )
        names = [d[0] for d in cursor.description]
        rows = [dict(zip(names, values, strict=True)) for values in cursor.fetchall()]
    finally:
        con.close()

    editions: dict[date, dict] = {}
    for row in rows:
        edition = editions.setdefault(row["as_of_date"], {
            "as_of": row["as_of_date"].isoformat(),
            "window_start": row["window_start"].isoformat(),
            "range_label": range_label(row["window_start"], row["as_of_date"]),
            "window_days_covered": row["window_days_covered"],
            "baseline_weeks": row["baseline_weeks"],
            "lookback_days_covered": row["lookback_days_covered"],
            "rows": [],
        })
        edition["rows"].append(row)
    return list(editions.values())


def _status_view(report: status.Freshness) -> dict:
    if report.latest_hour is None:
        return {"latest_label": None}
    expected = report.hours_ingested + report.hours_missing
    return {
        "latest_label": f"{report.latest_hour.day} {report.latest_hour:%b %Y, %H}:00 UTC",
        "hours_label": f"{report.hours_ingested:,} of {expected:,}",
        "rows_label": f"{report.rows:,}",
        "p50_label": _duration(report.lag_p50_seconds),
        "p95_label": _duration(report.lag_p95_seconds),
    }


def render(settings: Settings, out_dir: Path, notices: list[str] | None = None) -> Path:
    """Write the whole site into out_dir and return it."""
    variables = ranking_vars()
    notices = list(notices or [])
    out_dir.mkdir(parents=True, exist_ok=True)
    for sub in ("assets", "data", "editions"):
        (out_dir / sub).mkdir(exist_ok=True)
    for asset in _assets_dir().iterdir():
        if asset.suffix in (".css", ".woff2", ".txt"):
            shutil.copyfile(asset, out_dir / "assets" / asset.name)

    env = Environment(loader=FileSystemLoader(_assets_dir()),
                      autoescape=select_autoescape(default=True, default_for_string=True),
                      trim_blocks=True, lstrip_blocks=True)
    report = status.freshness(settings)
    generated = datetime.now(UTC)
    shared = {
        "source_url": SOURCE_URL,
        "status": _status_view(report),
        "generated_label": f"{generated.day} {generated:%B %Y at %H:%M} UTC",
        "min_stargazers": variables["min_stargazers"],
        "score_prior": variables["score_prior"],
        "min_score": variables["min_score"],
        "held_threshold": f"{variables['held_back_star_only_share']:.0%}",
    }

    editions = load_editions(settings)
    for edition in editions:
        rows = edition.pop("rows")
        ranked = [r for r in rows if not r["is_held_back"]]
        held = [r for r in rows if r["is_held_back"]]
        edition["ranked"] = [_present(r) for r in ranked[:TOP_N]]
        edition["held_back"] = [_present(r) for r in held]
        top = edition["ranked"][0]["full_name"] if edition["ranked"] else "no ranked repositories"
        edition["top_label"] = f"Top: {top}" if edition["ranked"] else top

        edition_notices = list(notices)
        if edition["window_days_covered"] < 7 or edition["baseline_weeks"] == 0:
            edition_notices.append(
                f"Preview edition. The lake holds {edition['window_days_covered']} of the 7 days "
                f"in this window and {edition['baseline_weeks']} complete earlier weeks, so "
                "repositories are ranked mostly by raw stars. It becomes a real ranking once "
                "five weeks of history are in."
            )
        if edition["lookback_days_covered"] < variables["held_back_min_days"]:
            edition_notices.append(
                f"The purchased-star filter is off for this edition. It needs "
                f"{variables['held_back_min_days']} days of history to judge an account and the "
                f"lake has {edition['lookback_days_covered']}."
            )

        payload = {
            "as_of": edition["as_of"],
            "window_start": edition["window_start"],
            "window_days_covered": edition["window_days_covered"],
            "baseline_weeks": edition["baseline_weeks"],
            "generated_at": generated.isoformat(),
            "notices": edition_notices,
            "ranked": [_export(r) for r in ranked],
            "held_back": [_export(r) for r in held],
        }
        (out_dir / "data" / f"{edition['as_of']}.json").write_text(json.dumps(payload, indent=1))

        template = env.get_template("edition.html.j2")
        (out_dir / "editions" / f"{edition['as_of']}.html").write_text(
            template.render(edition=edition, notices=edition_notices, root="../", **shared))
        if edition is editions[0]:
            (out_dir / "index.html").write_text(
                template.render(edition=edition, notices=edition_notices, root="", **shared))
            (out_dir / "data" / "latest.json").write_text(json.dumps(payload, indent=1))

    if not editions:
        empty = {"as_of": "none", "range_label": "no editions yet", "window_days_covered": 0,
                 "baseline_weeks": 0, "ranked": [], "held_back": []}
        (out_dir / "index.html").write_text(env.get_template("edition.html.j2").render(
            edition=empty, notices=[*notices, "Nothing has been ingested yet."], root="", **shared))

    (out_dir / "editions" / "index.html").write_text(env.get_template("archive.html.j2").render(
        editions=editions, notices=notices, root="../", **shared))
    (out_dir / "status.json").write_text(json.dumps(report.as_dict(), indent=1))
    # Stops GitHub Pages running Jekyll over the output.
    (out_dir / ".nojekyll").write_text("")
    return out_dir
