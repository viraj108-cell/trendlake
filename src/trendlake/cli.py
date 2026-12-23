"""Command line entry point."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timedelta
from itertools import groupby

from trendlake import gharchive, ingest, status
from trendlake.config import Settings

log = logging.getLogger("trendlake")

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


def cmd_status(settings: Settings, args: argparse.Namespace) -> int:
    report = status.freshness(settings, window_hours=args.hours)
    print(json.dumps(report.as_dict(), indent=2))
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

    p = sub.add_parser("status", help="freshness and coverage from the ingest log")
    p.add_argument("--hours", type=int, default=24 * 7)
    p.set_defaults(func=cmd_status)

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
