.PHONY: install test lint demo dev clean

install:
	pip install -e ".[orchestration,dev]"

test:
	pytest

lint:
	ruff check .

# Five weeks of synthetic archive hours through the whole pipeline, offline.
# Open demo/site/index.html when it finishes.
demo:
	trendlake demo --dir demo

# Dagster UI on http://localhost:3000 against local files.
dev:
	dagster dev -m trendlake.orchestration.definitions

clean:
	rm -rf demo data dbt/target dbt/logs .pytest_cache .ruff_cache
