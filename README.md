# trendlake

trendlake finds the GitHub repositories whose star counts grow faster than usual. Each hour, it downloads the public GitHub events, checks them and saves them to an Apache Iceberg table. dbt then compares each repository with its own usual week.

## Data source

The usual source for GitHub events is GH Archive. On the first real hour, the audit in this pipeline rejected the GH Archive file. The file had 4,288 events, and I expected more than 100,000. The archive has [lost events since 2025](https://github.com/igrigorik/gharchive.org/issues/326).

For 6 September 2026 and later, trendlake uses [OpenDigger's copy](https://github.com/igrigorik/gharchive.org/issues/323). It had approximately 841,000 events each hour when I measured it. A third party operates this copy, and it can stop.

## Rank formula

The formula compares each repository with its last four weeks:

```
score = (this week - usual week) / sqrt(usual week + 25)
```

A very large project with a usual week gets a score near zero. A repository must have 25 new stars and a score of 3 to be on the page.

Some stars are bought. For each repository, trendlake counts the accounts that did nothing else on GitHub for five weeks. If they are 90% or more of the new stars, the repository goes to a separate list without a link. I did not calibrate the 90% limit.

## Run the demo

The demo uses synthetic data and needs no accounts.

```sh
python -m venv .venv && . .venv/bin/activate
make install
make demo
open demo/site/index.html
make test
```

The demo data contains four special repositories. Two must be at the top of the page. One is large but does not grow, and must not be on the page. One buys stars, and must be on the separate list.

To use three real hours (approximately 640 MB each), run these commands:

```sh
trendlake ingest --latest 3
trendlake transform --start 2026-12-21 --end 2026-12-21   # use today's date in UTC
trendlake trending
trendlake render --out site
trendlake status
```

## Data age

The source publishes each hour approximately one hour after it ends. trendlake measures the time from publication to the first possible query. The target is 20 minutes.

## Status

trendlake does not run on a server yet, and I did not connect it to real Cloudflare storage. The tests pass, and I processed a few real hours. The rank needs weeks of real data before it is useful.

At the current volume, the table uses approximately 16 GB each month. The server is most of the cost. For the cost calculation, the design decisions and the known problems, see [docs/design.md](docs/design.md). For the setup steps, see [docs/setup.md](docs/setup.md).

The code has an MIT license. The events come from the public GitHub timeline.
