VENV ?= .venv

.PHONY: setup lint types dashes numbers test all demo demo-fail plan proof-plan proof-files

setup:
	uv venv --clear --python 3.13 "$(VENV)"
	uv pip install --python "$(VENV)/bin/python" -e ".[dev]"

lint:
	. "$(VENV)/bin/activate" && ruff check . && ruff format --check .

types:
	. "$(VENV)/bin/activate" && mypy --strict src tests scripts

dashes:
	@! LC_ALL=C git grep -nIP --untracked '\xe2\x80[\x90-\x95]|\xe2\x81\x93|\xe2\x88\x92|\xe2\xb8[\x97\x9a\xba\xbb]|\xe2\xb9[\x80\x9d]|\xe3\x80[\x9c\xb0]|\xe3\x82\xa0|\xef\xb8[\xb1\xb2]|\xef\xb9[\x98\xa3]|\xef\xbc\x8d|\xd6\x8a|\xcb\x97' -- . && echo dash check ok

numbers:
	. "$(VENV)/bin/activate" && python scripts/reproduce_readme.py --check

test:
	. "$(VENV)/bin/activate" && pytest

all: lint types dashes numbers test

demo:
	. "$(VENV)/bin/activate" && python scripts/demo.py --stable

demo-fail:
	. "$(VENV)/bin/activate" && python scripts/demo.py --stable --fail; test $$? -eq 1

plan:
	. "$(VENV)/bin/activate" && python -m ledgerfabric.deploy workspace

proof-plan:
	. "$(VENV)/bin/activate" && python -m ledgerfabric.proof

proof-files:
	uv build --wheel --out-dir out/proof-wheel
	. "$(VENV)/bin/activate" && python -m ledgerfabric.proof_build --wheel-dir out/proof-wheel --out out
