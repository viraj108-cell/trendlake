"""End to end on the five-week demo: archive files in, ranking out."""

from datetime import date

from trendlake import warehouse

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
