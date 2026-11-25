VENV ?= .venv

.PHONY: setup lint types dashes test all demo demo-fail

setup:
	uv venv --clear --python 3.13 $(VENV)
	uv pip install --python $(VENV)/bin/python -e ".[dev]"

lint:
	. $(VENV)/bin/activate && ruff check . && ruff format --check .

types:
	. $(VENV)/bin/activate && mypy --strict src

dashes:
	@! LC_ALL=C git grep -nIP --untracked '\xe2\x80[\x93\x94]' -- . && echo dash check ok

test:
	. $(VENV)/bin/activate && pytest

all: lint types dashes test

demo:
	. $(VENV)/bin/activate && python scripts/demo.py

demo-fail:
	. $(VENV)/bin/activate && python scripts/demo.py --fail; test $$? -eq 1
