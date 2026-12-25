"""End to end on the five-week demo: archive files in, ranked page out."""

import json
from datetime import date

from trendlake import site, warehouse

AS_OF = date(2026, 12, 13)


def mart(demo_settings) -> dict[str, dict]:
    con = warehouse.connect(demo_settings, read_only=True)
    try:
        cursor = con.execute("SELECT * FROM mart_trending WHERE as_of_date = ?", [AS_OF])
        names = [d[0] for d in cursor.description]
        return {row[names.index("repo_name")]: dict(zip(names, row, strict=True))
                for row in cursor.fetchall()}
    finally:
        con.close()


def test_breakout_and_accelerator_lead_the_ranking(demo_settings):
    rows = mart(demo_settings)
    assert rows["acme/breakout"]["rank"] == 1
    assert rows["rising/accelerator"]["rank"] == 2
    assert rows["acme/breakout"]["is_new"]
    assert not rows["rising/accelerator"]["is_new"]


def test_a_big_repo_having_a_normal_week_is_not_listed(demo_settings):
    # steady/giant gets about 400 stars every week: more than the accelerator,
    # but not rising, so it must not appear.
    assert "steady/giant" not in mart(demo_settings)


def test_star_campaign_is_held_back_not_ranked(demo_settings):
    row = mart(demo_settings)["l33t/free-nitro-gen"]
    assert row["is_held_back"] and row["rank"] is None
    assert row["star_only_share"] == 1.0
    assert row["peak_hour_share"] >= 0.4


def test_window_and_baseline_coverage_are_recorded(demo_settings):
    row = mart(demo_settings)["rising/accelerator"]
    assert row["window_days_covered"] == 7
    assert row["baseline_weeks"] == 4
    assert len(row["weekly_stargazers"]) == 5
    assert row["weekly_stargazers"][-1] == row["stargazers_7d"]
    assert 50 <= row["baseline_weekly"] <= 62  # planted at 56 a week


def test_rebuilding_a_day_is_idempotent(demo_settings):
    def counts():
        con = warehouse.connect(demo_settings, read_only=True)
        try:
            return con.execute("""
                SELECT (SELECT count(*) FROM fct_repo_daily), (SELECT count(*) FROM fct_stars),
                       (SELECT count(*) FROM fct_actor_daily), (SELECT sum(stargazers) FROM fct_repo_daily)
            """).fetchone()
        finally:
            con.close()

    before = counts()
    warehouse.transform(demo_settings, date(2026, 12, 10), date(2026, 12, 10))
    assert counts() == before


def test_site_shows_the_ranking_and_never_links_held_back_repos(demo, demo_settings):
    out = site.render(demo_settings, demo / "site-test")
    page = (out / "index.html").read_text()

    assert "7 to 13 December 2026" in page
    assert page.index("acme/</span>breakout") < page.index("rising/</span>accelerator")
    assert 'href="https://github.com/acme/breakout"' in page
    assert "l33t/free-nitro-gen" in page
    assert "github.com/l33t" not in page
    assert (out / "editions" / "2026-12-13.html").exists()
    assert (out / "assets" / "style.css").exists()

    data = json.loads((out / "data" / "latest.json").read_text())
    assert [r["repo_name"] for r in data["ranked"][:2]] == ["acme/breakout", "rising/accelerator"]
    assert [r["repo_name"] for r in data["held_back"]] == ["l33t/free-nitro-gen"]


def test_repo_names_are_escaped_on_the_page():
    row = {
        "rank": 1, "repo_name": 'evil/<script>alert("x")</script>', "as_of_date": AS_OF,
        "stargazers_7d": 30, "baseline_weekly": None, "is_new": False, "forks_7d": 0,
        "prs_opened_7d": 0, "weekly_stargazers": [0, 0, 0, 0, 30],
        "star_only_share": 0.1, "peak_hour_share": 0.2,
    }
    presented = site._present(row)
    assert "<" not in presented["url"] and '"' not in presented["url"]


def test_range_label_spans_months_and_years():
    assert site.range_label(date(2026, 12, 7), date(2026, 12, 13)) == "7 to 13 December 2026"
    assert site.range_label(date(2026, 11, 30), date(2026, 12, 6)) == "30 November to 6 December 2026"
    assert site.range_label(date(2026, 12, 28), date(2027, 1, 3)) == "28 December 2026 to 3 January 2027"
