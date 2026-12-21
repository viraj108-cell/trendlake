"""Talking to GH Archive: URL scheme, availability probe, download.

GH Archive publishes one gzipped NDJSON file per UTC hour at
    https://data.gharchive.org/YYYY-MM-DD-H.json.gz
where H is the hour with no zero padding. A file only appears after its hour
has closed, so "the latest hour" is always at least an hour old in event time.
"""

from __future__ import annotations

import shutil
import time
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlparse

import httpx

HOUR = timedelta(hours=1)
_TIMEOUT = httpx.Timeout(connect=10.0, read=120.0, write=30.0, pool=10.0)


class SourceNotReady(Exception):
    """The hourly file does not exist yet (HTTP 404, or a missing fixture)."""


@dataclass(frozen=True)
class SourceFile:
    hour: datetime
    url: str
    path: Path
    size_bytes: int
    last_modified: datetime | None
    line_count: int


def floor_hour(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def parse_hour(text: str) -> datetime:
    """Accepts 2026-12-20T15, 2026-12-20-15, or a full ISO timestamp."""
    text = text.strip()
    for fmt in ("%Y-%m-%dT%H", "%Y-%m-%d-%H", "%Y-%m-%d-%H:%M", "%Y-%m-%dT%H:%M"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    return floor_hour(datetime.fromisoformat(text))


def hour_range(start: datetime, end: datetime) -> list[datetime]:
    """Every hour in [start, end)."""
    hours, cursor = [], floor_hour(start)
    while cursor < end:
        hours.append(cursor)
        cursor += HOUR
    return hours


def latest_closed_hour(now: datetime | None = None) -> datetime:
    now = now or datetime.now(UTC)
    return floor_hour(now) - HOUR


def file_name(hour: datetime) -> str:
    return f"{hour:%Y-%m-%d}-{hour.hour}.json.gz"


def file_url(base_url: str, hour: datetime) -> str:
    return f"{base_url.rstrip('/')}/{file_name(hour)}"


def _local_path(url: str) -> Path | None:
    parsed = urlparse(url)
    return Path(parsed.path) if parsed.scheme == "file" else None


def _http_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return parsedate_to_datetime(value).astimezone(UTC)
    except (TypeError, ValueError):
        return None


def probe(base_url: str, hour: datetime) -> datetime | None:
    """When the hour's file was published, or raise SourceNotReady.

    Returns None when the file exists but the server gave no Last-Modified.
    """
    url = file_url(base_url, hour)
    local = _local_path(url)
    if local is not None:
        if not local.exists():
            raise SourceNotReady(url)
        return datetime.fromtimestamp(local.stat().st_mtime, tz=UTC)
    response = httpx.head(url, timeout=_TIMEOUT, follow_redirects=True)
    if response.status_code == 404:
        raise SourceNotReady(url)
    response.raise_for_status()
    return _http_date(response.headers.get("last-modified"))


def count_lines(path: Path) -> int:
    """Newline count of a gzip file, streamed so memory stays flat."""
    decompressor = zlib.decompressobj(wbits=zlib.MAX_WBITS | 16)
    lines, last = 0, b"\n"
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            data = decompressor.decompress(chunk)
            # gzip members can be concatenated; restart on each new member.
            while decompressor.eof and decompressor.unused_data:
                rest = decompressor.unused_data
                decompressor = zlib.decompressobj(wbits=zlib.MAX_WBITS | 16)
                data += decompressor.decompress(rest)
            if data:
                lines += data.count(b"\n")
                last = data[-1:]
    return lines if last == b"\n" else lines + 1


def fetch(base_url: str, hour: datetime, dest_dir: Path, *, attempts: int = 4) -> SourceFile:
    """Download one hourly file into dest_dir, retrying transient failures."""
    url = file_url(base_url, hour)
    dest = dest_dir / file_name(hour)
    local = _local_path(url)

    if local is not None:
        if not local.exists():
            raise SourceNotReady(url)
        shutil.copyfile(local, dest)
        # A fixture's mtime is not a publication time; leave freshness unmeasured.
        modified = None
    else:
        modified = None
        for attempt in range(1, attempts + 1):
            try:
                with httpx.stream("GET", url, timeout=_TIMEOUT, follow_redirects=True) as response:
                    if response.status_code == 404:
                        raise SourceNotReady(url)
                    response.raise_for_status()
                    modified = _http_date(response.headers.get("last-modified"))
                    with dest.open("wb") as out:
                        for chunk in response.iter_bytes(1 << 20):
                            out.write(chunk)
                break
            except SourceNotReady:
                raise
            except (httpx.TransportError, httpx.HTTPStatusError) as error:
                retryable = not isinstance(error, httpx.HTTPStatusError) or (
                    error.response.status_code >= 500 or error.response.status_code == 429
                )
                if attempt == attempts or not retryable:
                    raise
                time.sleep(min(2**attempt, 30))

    return SourceFile(
        hour=hour,
        url=url,
        path=dest,
        size_bytes=dest.stat().st_size,
        last_modified=modified,
        line_count=count_lines(dest),
    )
