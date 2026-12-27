# Setup: from laptop to production

`make install`, `make demo` and `make test` work with no accounts. This page is the rest: object storage, a server, paging, backfill, publishing. None of it has been run end to end yet, so treat each step as a first attempt and write down what breaks.

## 1. Cloudflare R2 and the data catalog

1. Create a Cloudflare account and subscribe to R2. Expect to be asked for a payment method even though usage starts inside the free tier.
2. Create a bucket, for example `trendlake`.
3. In the bucket's settings, enable **R2 Data Catalog**. Copy the **Catalog URI** and **Warehouse name** it shows.
4. Create an R2 API token that covers both R2 storage and the data catalog (Cloudflare's data catalog getting-started page names the exact permission). Copy the token value, and the **Access Key ID** and **Secret Access Key** shown with it.
5. Turn on automatic snapshot expiration for the catalog. It is free and stops metadata from growing forever.

Then, on your own machine:

```sh
export TRENDLAKE_CATALOG_URI=...        # from step 3
export TRENDLAKE_CATALOG_WAREHOUSE=...  # from step 3
export TRENDLAKE_CATALOG_TOKEN=...      # from step 4
export R2_ACCOUNT_ID=...                # the hex id in the R2 endpoint
export R2_ACCESS_KEY_ID=...
export R2_SECRET_ACCESS_KEY=...
pip install -e ".[r2]"

trendlake ingest --latest 3
trendlake transform --start <today UTC> --end <today UTC>
trendlake trending
trendlake status
```

This is the first time the R2 code path runs. The two places most likely to need a fix are in `lake.load_catalog` (how PyIceberg authenticates to the catalog) and `warehouse.connect` (the DuckDB S3 secret for reading the data files).

## 2. Paging

Install the ntfy app on your phone, subscribe to a long random topic name, and set:

```sh
export TRENDLAKE_ALERT_URL=https://ntfy.sh/<your-topic>
```

Anyone who knows the topic name can read and send to it, so make it unguessable. Test it:

```sh
python -c "from trendlake import alerts; alerts.notify('$TRENDLAKE_ALERT_URL', 'trendlake test', 'paging works')"
```

A Slack incoming webhook URL works in the same variable.

## 3. A server

Any Linux machine with 4 GB of RAM and Docker will do.

```sh
git clone https://github.com/viraj108-cell/trendlake.git && cd trendlake
cp deploy/.env.example deploy/.env      # fill in the values from steps 1 and 2
docker compose -f deploy/docker-compose.yml up -d --build
```

Set `TRENDLAKE_START_DATE` in `.env` to today's date before the first start. The Dagster UI is bound to localhost because it has no login. Open it through a tunnel:

```sh
ssh -L 3000:localhost:3000 <server>
```

The `new_archive_hours` sensor starts on its own and launches one ingest run per published hour. The daily and weekly schedules are on by default.

## 4. Backfill

History before `TRENDLAKE_START_DATE` is loaded outside Dagster, a day per commit:

```sh
trendlake ingest --from 2026-09-06T00 --to 2026-12-21T00 --batch day
trendlake transform --start 2026-09-06 --end 2026-12-20 --full-refresh
```

`ingest` skips hours already in the lake, so it can be stopped and restarted. Hours from 6 September 2026 come from the OpenDigger mirror at about 640 MB each; earlier hours come from the official archive, which is complete enough only through early 2025. Run a single day first and time it before committing to a range, and expect a handful of hours that neither source has.

## 5. Publishing the page

1. In the GitHub repository, add an SSH deploy key with write access and mount its private half into the `code` container.
2. In `.env`, set `TRENDLAKE_PUBLISH_CMD=/opt/trendlake/deploy/publish-gh-pages.sh` and `PAGES_REMOTE=git@github.com:viraj108-cell/trendlake.git`.
3. In the repository's Pages settings, serve from the `gh-pages` branch.

Do not publish before the lake holds five weeks of history. Until then every edition is labeled a preview, because it is one.
