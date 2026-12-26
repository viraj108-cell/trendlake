# trendlake

This finds the GitHub repositories whose stars are growing unusually fast. Every hour of public GitHub activity gets downloaded, checked and saved to an Apache Iceberg table. Then dbt works out which repositories are beating their own normal week.

I'm still adding pieces. The download, checks, tables, ranking and weekly page are here. Scheduling and deployment come next.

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

The code is MIT.
