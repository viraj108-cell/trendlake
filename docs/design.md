# Design notes

Why each piece is the way it is, what was traded away, and where the weak spots are.

## Two sources, routed by date

The official GH Archive was the intended source. Its collector has been losing events since 2025, and on 21 December 2026 an hour held about 4,200 events with no pushes. OpenDigger's mirror uses the same file naming and format, starts on 6 September 2026, and held about 841,000 events for the same hours. `Settings.source_for` sends each hour to the mirror from that date and to the official archive before it.

The two sources differ in one way that matters to the models. The official archive files an event under the hour in its own timestamp: every event in a file falls inside that hour. The mirror files an event under the hour it was observed. In the measured hours the median event was stamped two minutes into its file's hour, but about a third were stamped more than a day earlier, and one in a hundred more than 44 hours earlier. GitHub's feed delivers some events late and the mirror records them when they show up.

Because rows are keyed on the file hour (next section), late events cannot break replacement or double count. They do blur dates: a star observed on Monday that happened on Saturday is counted in Monday's week. For a weekly ranking that is a small error at the boundary, and it is the price of a source that actually has the stars.

Depending on a third-party mirror with no stated terms is a risk. The other option is a collector of its own against GitHub's events API, which is how both archives work. That is a project in itself and is not built.

## The unit of work is an archive hour

GH Archive hands over data one hourly file at a time. A file can be late, can be re-published, and can be re-ingested. So the pipeline treats "the rows from file H" as the thing that is written, audited, replaced, and tracked.

Concretely, `bronze.events` carries a `file_hour` column, is partitioned by `day(file_hour)`, and every write is an Iceberg `overwrite` filtered to the hours being loaded. Loading an hour twice leaves the table exactly as loading it once. A backfill that passes 24 hours at a time replaces any of those hours that were loaded singly before. There is a test for each of those statements in `tests/test_ingest.py`.

The alternative was partitioning by event time (`created_at`). That is the natural query key, but it makes replacement ambiguous: an hour's file can contain events stamped in a neighboring hour, so "delete hour H, insert file H" would either leave strays or delete a neighbor's rows. Downstream, dbt keys its daily facts on the archive date for the same reason.

## Bronze keeps the envelope, not the payload

Each row keeps ids, type, timestamps, actor, repo, org, and four payload scalars (`action`, `ref`, `ref_type`, `number`). The raw payload is dropped.

The cost of keeping it is storage: payloads are most of every file. The cost of dropping it is that a future model needing a payload field has to re-ingest. That is acceptable because GH Archive is the system of record and re-ingest is idempotent. `payload_bytes` is kept per row so the dropped share is a number that can be queried, and so a sudden change in payload size per event type is visible.

## Audit before commit

Rows are parsed into a local DuckDB table, judged by `quality.audit`, and only then written to Iceberg. If a blocking check fails, nothing is committed and the run fails, which pages. Readers never see a bad hour.

This is the write-audit-publish pattern without a staging branch. Iceberg branches would let the audit run against data already in object storage, which matters when the data is too big to hold on one machine. One archive hour fits in memory with room to spare, so the simpler version is enough.

Checks that compare against history (volume, payload keys, the share of day-old events) read the previous 24 rows of `ops.ingest_log`. They warn instead of blocking: a real change upstream should get a human's attention, not stop the pipeline. They compare a source with its own recent past, not with a fixed number, because what is normal differs between the two sources.

The row floor does block, and it earned its place on the first real run: it rejected the official archive's collapsed hour before anything was written.

## PyIceberg writes, DuckDB reads the files Iceberg names

Writes go through PyIceberg. For reads, `lake.plan_event_files` asks Iceberg which data files can contain the requested hours (it prunes using partition values and column bounds in the manifests), and `warehouse.register_bronze` points a DuckDB view at exactly those files. dbt reads that view.

DuckDB has its own Iceberg extension that can attach R2 Data Catalog directly, and for ad hoc queries that is the better tool. The pipeline does not use it for one reason: the file-list approach runs identically against a local SQLite catalog and against R2, with no REST catalog to stand up in tests. The price is that DuckDB is trusted to read the Parquet files as they are, which is only safe while the table has no delete files. Every write here is copy-on-write, and `plan_event_files` raises if it ever sees a delete file.

## The warehouse is a cache

Fact tables and the mart live in a DuckDB file next to the orchestrator. It holds nothing that cannot be rebuilt from the lake with `trendlake transform --full-refresh`. That keeps the stateful part of the system in one place (object storage) and makes the server disposable.

The daily models are incremental with `delete+insert` keyed on the day, so re-running a day replaces that day. `mart_trending` is keyed on its as-of date, so past editions stay put.

DuckDB allows one writer per file. Dagster enforces that with a tag concurrency limit of one on the jobs that touch the warehouse.

## Orchestration

| Asset | Partitions | Started by |
|---|---|---|
| `bronze_events` | hourly | a sensor that probes GH Archive every minute |
| `stg_events`, `fct_*` (dbt) | daily | a schedule at 01:10 UTC |
| `mart_trending` (dbt), `trending_site` | weekly | a schedule on Mondays at 02:00 UTC |

The sensor, not a cron, starts ingestion because the archive's publish time varies. Polling once a minute puts the floor on freshness at about a minute plus the ingest itself.

The daily build refuses to run if any of the day's 24 hours is missing from the ingest log. Without that guard a late hour would silently produce an undercounted day. GH Archive does have permanent holes, so the guard has an override.

Paging has two triggers: any failed run, and a published hour that has waited past the freshness target. The second matters because a pipeline that is stuck, with no run failing, pages nobody otherwise.

## Ranking

The formula is in `dbt/models/marts/mart_trending.sql`. Choices behind it:

- **Unique stargazers, not star events.** Starring, unstarring and starring again should count once.
- **Against the repo's own baseline.** GitHub's own trending page already answers "what got the most stars". This answers "what changed".
- **A square-root denominator.** If stars arrived at random at the usual rate, the week-to-week spread would be about the square root of that rate. Dividing by it puts large and small repos on one scale.
- **A prior of 25 in the denominator.** Without it, any repo with no history and 25 stars would outrank everything.
- **Held back, not deleted.** Showing what was excluded and why is more convincing than a silent filter, and makes mistakes visible.

Known limits: the star-only share uses only five weeks of public events, so a real person who only ever stars things looks the same as a purchased account. The 90% threshold is not calibrated. The filter stays off until the lake has 14 days of history, because "no other activity recently" means nothing over a three-hour window. The published list from the fake-stars study is the obvious thing to calibrate against.

## Cost

Prices as of 21 December 2026.

**Storage.** R2 Standard is $0.0185 per GB-month for new subscriptions, with 10 GB free and no egress fee. What matters is bytes per event in the lake:

Measured on three mirror hours on 21 December 2026: 841,288 events an hour, 26.3 bytes per event after dropping payloads and compressing, so 22 MB an hour against a 639 MB download. At that volume the lake grows by about 0.53 GB a day, 16 GB a month.

| Events in the lake | Size | Monthly storage after the free 10 GB |
|---:|---:|---:|
| 1 billion | 26 GB | $0.30 |
| 3 billion | 79 GB | $1.28 |
| 7.4 billion (a year at current volume) | 194 GB | $3.40 |

**Requests.** An hourly commit is on the order of ten object writes and a similar number of catalog calls, so a month is a few thousand of each against free tiers of one million. Requests are not a cost at this scale.

**Compute.** Everything else is one small server. Hetzner's entry shared-CPU plan was reported at EUR 5.49 a month after its June 2026 price increase. That single line is most of the bill, which also means the "$8 a month" target lives or dies on the server price, not on storage. One hour took 28 seconds to download, parse, audit and commit on a GitHub-hosted runner with four cores; a two-core server will be slower and has not been timed.

**Bandwidth.** 639 MB an hour is about 460 GB a month of download. That is free on R2's side and well inside the traffic allowance of any server plan, but it rules out metered connections.

**Backfill.** The mirror's history back to 6 September 2026 is about 2,500 hourly files and 1.6 TB of download for roughly two billion events, if volume has been steady. It is a one-time job that moves a lot of bytes and stores few, and neither R2 nor GitHub's hosted runners charge for the transfer.

## Weak spots

- **R2 has not been exercised.** The catalog and S3 paths are written from documentation.
- **No table maintenance yet.** Each hourly commit adds a snapshot and replaced files linger until snapshots expire. R2 Data Catalog can expire snapshots on its own; compaction of 24 small files a day into one is not set up.
- **Duplicates across days are not removed.** Ingest drops repeats within an hour and staging drops them within a build window. The same event appearing in two files on different days would be counted twice. It has not been measured how often that happens, and with the mirror filing events by observation time it is worth measuring.
- **The warehouse will outgrow a small disk.** At 20 million events a day the per-account daily table gains a few million rows a day. Only the last five weeks are ever read, so it needs a retention step that does not exist yet.
- **The live source is someone else's mirror.** See the first section.
- **One machine.** If the server is down, hours queue up at the archive and the sensor catches up when it returns, six at a time. Nothing is lost, but freshness is.
- **The ranking has only met synthetic data** beyond a three-hour preview. In that preview every leading repository had 80% or more star-only accounts, which is what a three-hour window does to that measure and why the filter waits for two weeks of history.
