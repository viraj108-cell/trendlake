.PHONY: install test lint clean

install:
	pip install -e ".[dev]"

test:
	pytest

lint:
	ruff check .

clean:
	rm -rf demo data dbt/target dbt/logs .pytest_cache .ruff_cache
