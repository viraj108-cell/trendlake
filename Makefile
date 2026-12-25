.PHONY: install test lint demo clean

install:
	pip install -e ".[dev]"

test:
	pytest

lint:
	ruff check .

# Five weeks of synthetic archive hours through the whole pipeline, offline.
# Open demo/site/index.html when it finishes.
demo:
	trendlake demo --dir demo

clean:
	rm -rf demo data dbt/target dbt/logs .pytest_cache .ruff_cache
