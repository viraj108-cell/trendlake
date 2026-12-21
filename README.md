# trendlake

This finds the GitHub repositories whose stars are growing unusually fast. Every hour of public GitHub activity gets downloaded, checked and saved to an Apache Iceberg table. Then dbt works out which repositories are beating their own normal week.

## What surprised me

I planned to use GH Archive, the usual source. My own check rejected the first real hour because it had 4,288 events, and I expected well over 100,000. The archive has been [losing events since 2025](https://github.com/igrigorik/gharchive.org/issues/326).

So anything from 6 September 2026 on comes from [OpenDigger's copy](https://github.com/igrigorik/gharchive.org/issues/323), which had about 841,000 events an hour when I measured it. The catch is that someone else runs it, and it could go away.

## How the ranking works

Each repository is compared with its own last four weeks:

```
score = (this week - usual week) / sqrt(usual week + 25)
```

So a huge project having a normal week scores close to zero. A repository needs at least 25 new stars and a score of 3 to show up.

Some stars are bought. If 90% or more of the people starring a repository did nothing else on GitHub for five weeks, it goes in a separate list with no link. That cutoff is a guess for now.

## Try it

It runs on made-up data, with no accounts needed:

```sh
python -m venv .venv && . .venv/bin/activate
make install
make demo
open demo/site/index.html
make test
```

The demo hides four repositories in the noise. Two should lead the page, one is big but flat and shouldn't appear, and one buys stars and should be held back.

To try three real hours, which is about 640 MB each:

```sh
trendlake ingest --latest 3
trendlake transform --start 2026-12-21 --end 2026-12-21   # use today's date in UTC
trendlake trending
trendlake render --out site
trendlake status
```

## How fresh it is

The source publishes each hour about an hour after it ends, so the data is always at least an hour old. What I track is the time from when a file is published to when you can query it. The target is 20 minutes.

## What isn't done

It isn't running anywhere yet. The pieces work in tests and on a few real hours, but I haven't put it on a server or connected it to real Cloudflare storage. The ranking needs weeks of real data before it means much.

At the current volume it should store about 16 GB a month, so storage would cost very little and a small server would be most of the bill. The math, the design choices and the known weak spots are in [docs/design.md](docs/design.md). Setup steps are in [docs/setup.md](docs/setup.md).

The code is MIT. The events come from GitHub's public timeline.
