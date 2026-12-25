"""Command line entry point. Every Dagster asset calls the same functions."""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import sys
from datetime import UTC, date, datetime, timedelta
from itertools import groupby
from pathlib import Path

from trendlake import gharchive, ingest, status, warehouse
from trendlake.config import Settings

log = logging.getLogger("trendlake")

# The offline demo always covers the same five weeks so its output is
# reproducible: Monday 9 November to Sunday 13 December 2026.
DEMO_START = datetime(2026, 11, 9, tzinfo=UTC)
DEMO_END = datetime(2026, 12, 14, tzinfo=UTC)
DEMO_FINAL_WEEK = datetime(2026, 12, 7, tzinfo=UTC)


def _batches(hours: list[datetime], by_day: bool) -> list[list[datetime]]:
    if not by_day:
        return [[hour] for hour in hours]
    return [list(group) for _, group in groupby(hours, key=lambda h: h.date())]


def cmd_ingest(settings: Settings, args: argparse.Namespace) -> int:
    if args.hour:
        hours = [gharchive.parse_hour(args.hour)]
    elif args.start and args.end:
        hours = gharchive.hour_range(gharchive.parse_hour(args.start), gharchive.parse_hour(args.end))
    else:
        newest = gharchive.latest_closed_hour()
        hours = [newest - timedelta(hours=n) for n in reversed(range(args.latest))]

    if not args.force and hours:
        done = status.ingested_hours(settings, hours[0], hours[-1] + gharchive.HOUR)
        skipped = [h for h in hours if h in done]
        hours = [h for h in hours if h not in done]
        if skipped:
            log.info("skipping %d hours already in the lake (use --force to redo)", len(skipped))

    exit_code = 0
    for batch in _batches(hours, args.batch == "day"):
        try:
            result = ingest.ingest_and_alert(settings, batch)
            log.info("committed %s rows for %d hour(s) at snapshot %s",
                     f"{result.rows:,}", len(batch), result.snapshot_id)
        except gharchive.SourceNotReady as error:
            # Normal for the newest hour: the archive has not published it yet.
            log.info("not published yet: %s", error)
            exit_code = 75  # EX_TEMPFAIL, so a scheduler can tell "retry later" from "broken"
            break
    return exit_code


def cmd_transform(settings: Settings, args: argparse.Namespace) -> int:
    warehouse.transform(settings, date.fromisoformat(args.start), date.fromisoformat(args.end),
                        full_refresh=args.full_refresh)
    return 0


def cmd_trending(settings: Settings, args: argparse.Namespace) -> int:
    warehouse.build_trending(settings, date.fromisoformat(args.as_of) if args.as_of else None)
    return 0


def cmd_render(settings: Settings, args: argparse.Namespace) -> int:
    from trendlake import site

    out = site.render(settings, Path(args.out) if args.out else settings.site_dir)
    log.info("site written to %s", out)
    return 0


def cmd_status(settings: Settings, args: argparse.Namespace) -> int:
    report = status.freshness(settings, window_hours=args.hours)
    print(json.dumps(report.as_dict(), indent=2))
    return 0


def cmd_demo(settings: Settings, args: argparse.Namespace) -> int:
    """Run the whole pipeline on five weeks of synthetic data, offline."""
    from trendlake import devdata, site

    root = Path(args.dir).resolve()
    source = root / "source"
    settings = dataclasses.replace(
        settings,
        data_dir=root / "data",
        source_url=f"file://{source}",
        catalog_uri=None,
        alert_url=None,
        min_rows=100,
    )
    log.info("generating %d synthetic archive hours", int((DEMO_END - DEMO_START) / gharchive.HOUR))
    devdata.generate(source, DEMO_START, DEMO_END, DEMO_FINAL_WEEK, args.events_per_hour)

    for batch in _batches(gharchive.hour_range(DEMO_START, DEMO_END), by_day=True):
        ingest.ingest_hours(settings, batch)
    last_day = (DEMO_END - timedelta(days=1)).date()
    warehouse.transform(settings, DEMO_START.date(), last_day, full_refresh=True)
    warehouse.build_trending(settings, last_day)
    out = site.render(settings, root / "site", notices=[
        "Demo edition built from synthetic events, not real GitHub activity. "
        "The repositories on this page do not exist."])
    log.info("demo site: %s", out / "index.html")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="trendlake", description=__doc__)
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ingest", help="load archive hours into the Iceberg lake")
    p.add_argument("--hour", help="one hour, e.g. 2026-12-20T15")
    p.add_argument("--from", dest="start", help="first hour (inclusive)")
    p.add_argument("--to", dest="end", help="last hour (exclusive)")
    p.add_argument("--latest", type=int, default=1, help="the N most recent closed hours")
    p.add_argument("--batch", choices=["hour", "day"], default="hour",
                   help="commit per hour (steady state) or per day (backfill)")
    p.add_argument("--force", action="store_true", help="re-ingest hours already in the lake")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("transform", help="build the daily fact tables with dbt")
    p.add_argument("--start", required=True, help="first day, YYYY-MM-DD")
    p.add_argument("--end", required=True, help="last day (inclusive)")
    p.add_argument("--full-refresh", action="store_true")
    p.set_defaults(func=cmd_transform)

    p = sub.add_parser("trending", help="build the trending mart")
    p.add_argument("--as-of", help="last day of the 7-day window (default: latest day)")
    p.set_defaults(func=cmd_trending)

    p = sub.add_parser("render", help="write the static site")
    p.add_argument("--out", help="output directory")
    p.set_defaults(func=cmd_render)

    p = sub.add_parser("status", help="freshness and coverage from the ingest log")
    p.add_argument("--hours", type=int, default=24 * 7)
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("demo", help="run everything on synthetic data, no network needed")
    p.add_argument("--dir", default="demo")
    p.add_argument("--events-per-hour", type=int, default=300)
    p.set_defaults(func=cmd_demo)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(name)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("pyiceberg").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return args.func(Settings.from_env(), args)


if __name__ == "__main__":
    sys.exit(main())
