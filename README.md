# trendlake

A small lakehouse over the public GitHub event archive: hourly event files into Apache Iceberg, modeled with dbt, orchestrated with Dagster, and published as a weekly page of the repositories whose stars are rising fastest.

Work in progress. What is in the repository is tested. What is not here yet is not claimed.

## Build order

1. Archive client and synthetic test data
2. Parsing an hour and auditing it
3. The Iceberg lake and the ingest command
4. dbt models and the ranking
5. The weekly page
6. Dagster orchestration
7. Deployment files and a smoke run on real data
8. Design notes and measured numbers

## Run the tests

```sh
python -m venv .venv && . .venv/bin/activate
make install
make test
```

Nothing in the tests touches the network. They feed synthetic archive hours, written by `trendlake.devdata` in the same format and naming as the real ones, through the real code.

## License

MIT.
