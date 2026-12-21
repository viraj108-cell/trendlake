"""Runtime settings, read once from the environment.

Everything has a local default, so `trendlake demo` runs with no accounts and
no network. Pointing the same code at Cloudflare R2 is a matter of setting the
TRENDLAKE_CATALOG_* and R2_* variables (see docs/setup.md).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

# The official archive. Complete enough through early 2025; since then it has
# been losing most events (igrigorik/gharchive.org#326), and by late 2026 an
# hour holds about 4,000 events with no pushes at all.
GHARCHIVE_URL = "https://data.gharchive.org"
# OpenDigger's mirror: same file naming and format, collected independently,
# available from 6 September 2026. Measured at about 840,000 events an hour.
OPENDIGGER_URL = "https://gharchive.open-digger.cn"
OPENDIGGER_START = datetime(2026, 9, 6, tzinfo=UTC)


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    # Where local state lives: the DuckDB warehouse, and (in local mode) the
    # SQLite catalog and the Iceberg data files.
    data_dir: Path
    # Base URL of the hourly archive, or None to pick per hour (see source_for).
    # file:// URLs are accepted, which is how the tests and the offline demo
    # feed fixture files through the real code.
    source_url: str | None

    # Iceberg REST catalog (Cloudflare R2 Data Catalog). Unset means a local
    # SQLite catalog under data_dir.
    catalog_uri: str | None
    catalog_warehouse: str | None
    catalog_token: str | None

    # S3-compatible credentials DuckDB uses to read the data files on R2.
    r2_account_id: str | None
    r2_access_key_id: str | None
    r2_secret_access_key: str | None

    # ntfy topic URL or Slack-compatible webhook. Unset means alerts only log.
    alert_url: str | None

    # Audit thresholds. The defaults fit real GH Archive hours; the tests and
    # the demo lower min_rows because their fixture hours are tiny.
    min_rows: int
    freshness_slo_seconds: int

    def source_for(self, hour: datetime) -> str:
        """Where to fetch an hour from: the mirror once it exists, the official archive before."""
        if self.source_url:
            return self.source_url
        return OPENDIGGER_URL if hour >= OPENDIGGER_START else GHARCHIVE_URL

    @property
    def is_remote(self) -> bool:
        return self.catalog_uri is not None

    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse.duckdb"

    @property
    def site_dir(self) -> Path:
        return Path(_env("TRENDLAKE_SITE_DIR", str(self.data_dir / "site")))

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            data_dir=Path(_env("TRENDLAKE_DATA_DIR", "data")).resolve(),
            source_url=(_env("TRENDLAKE_SOURCE_URL") or "").rstrip("/") or None,
            catalog_uri=_env("TRENDLAKE_CATALOG_URI"),
            catalog_warehouse=_env("TRENDLAKE_CATALOG_WAREHOUSE"),
            catalog_token=_env("TRENDLAKE_CATALOG_TOKEN"),
            r2_account_id=_env("R2_ACCOUNT_ID"),
            r2_access_key_id=_env("R2_ACCESS_KEY_ID"),
            r2_secret_access_key=_env("R2_SECRET_ACCESS_KEY"),
            alert_url=_env("TRENDLAKE_ALERT_URL"),
            min_rows=int(_env("TRENDLAKE_MIN_ROWS", "10000")),
            freshness_slo_seconds=int(_env("TRENDLAKE_FRESHNESS_SLO_SECONDS", "1200")),
        )
