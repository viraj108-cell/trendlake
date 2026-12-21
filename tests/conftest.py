"""Shared fixtures.

Nothing here touches the network. Tests feed synthetic archive hours through
the real code by pointing TRENDLAKE_SOURCE_URL at a file:// directory.
"""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime
from pathlib import Path

import pytest

from trendlake import cli, devdata
from trendlake.config import Settings

FINAL_WEEK = datetime(2026, 12, 7, tzinfo=UTC)
# Two days is enough for everything except the ranking, which needs five weeks
# and uses the `demo` fixture below.
SMALL_START = datetime(2026, 12, 9, tzinfo=UTC)
SMALL_END = datetime(2026, 12, 11, tzinfo=UTC)


def make_settings(data_dir: Path, source_dir: Path) -> Settings:
    return dataclasses.replace(
        Settings.from_env(),
        data_dir=data_dir,
        source_url=f"file://{source_dir}",
        catalog_uri=None,
        alert_url=None,
        min_rows=100,
    )


@pytest.fixture(scope="session")
def source_dir(tmp_path_factory) -> Path:
    directory = tmp_path_factory.mktemp("archive")
    devdata.generate(directory, SMALL_START, SMALL_END, FINAL_WEEK, events_per_hour=200)
    return directory


@pytest.fixture
def settings(tmp_path, source_dir) -> Settings:
    return make_settings(tmp_path / "data", source_dir)


@pytest.fixture(scope="session")
def demo(tmp_path_factory) -> Path:
    """The full five-week demo, run once per test session."""
    root = tmp_path_factory.mktemp("demo")
    assert cli.main(["demo", "--dir", str(root), "--events-per-hour", "150"]) == 0
    return root


@pytest.fixture(scope="session")
def demo_settings(demo) -> Settings:
    return make_settings(demo / "data", demo / "source")
