# One image for the three Dagster processes (code server, webserver, daemon).
# Build from the repository root:  docker build -f deploy/Dockerfile -t trendlake .

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DAGSTER_HOME=/opt/dagster/home \
    TRENDLAKE_DATA_DIR=/data

# git is only needed by the optional Pages publish script.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git openssh-client \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/trendlake
COPY pyproject.toml README.md ./
COPY src ./src
COPY dbt ./dbt
RUN pip install -e ".[orchestration,r2]" "dagster-postgres>=0.29,<0.30"

# Bake in the DuckDB extension the R2 target needs, and dbt's manifest, so a
# container start does no downloads and no parsing.
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL httpfs')" \
    && dbt parse --project-dir dbt --profiles-dir dbt

COPY deploy/dagster.yaml deploy/workspace.yaml ${DAGSTER_HOME}/
COPY deploy/publish-gh-pages.sh /opt/trendlake/deploy/publish-gh-pages.sh
RUN chmod +x /opt/trendlake/deploy/publish-gh-pages.sh && mkdir -p /data

EXPOSE 3000 4000
