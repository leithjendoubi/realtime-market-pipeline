# realtime-market-pipeline task runner.
#
# Must work under both cmd.exe/sh on Windows (scoop GNU make) and sh on Linux CI:
# one plain command per recipe line, no shell-specific syntax. Logic belongs in Python (scripts/).
# make uses sh when it is on PATH (Git Bash, CI) and cmd.exe otherwise (PowerShell), so echo
# text must avoid ( ) quotes & | < > ; - cmd prints quotes literally, sh chokes on parentheses.
# Targets tagged (Mx) are wired to their final interface and become functional in that milestone.

COMPOSE ?= docker compose
MIN     ?= 10
T       ?=
FROM    ?=
TO      ?=
S       ?=

.DEFAULT_GOAL := help
.PHONY: help install lint format test test-unit check-bronze ui up migrate down reset ps logs record producer stream drill drills drills-report measure replay sales recheck page page-data page-shot test-page

help:
	@echo Usage: make TARGET
	@echo   install     create .venv from uv.lock
	@echo   lint        ruff check + format check
	@echo   format      ruff autofix + format
	@echo   test-unit   fast offline unit tests on the host
	@echo   test        all tests inside the Spark image - integration needs make up
	@echo   check-bronze  bronze row count, offsets, duplicates and gaps
	@echo   up          start infra stack and wait until healthy - M1
	@echo   migrate     add the version 2 tables to an existing database - safe to repeat
	@echo   ui          start Kafka UI - opt-in to save memory
	@echo   down        stop the stack
	@echo   reset       stop the stack AND delete volumes - deletes all recorded data
	@echo   ps          show service status
	@echo   logs        follow logs, optionally S=service
	@echo   record      record MIN minutes of raw WebSocket messages to the fixture - M1
	@echo   producer    start ingestion - M2
	@echo   stream      start spark-bronze + spark-candles - M3/M4
	@echo   sales       start sales-generator + price-checker - the sales are synthetic
	@echo   recheck     recompute stored verdicts and compare: FROM=iso TO=iso
	@echo   page        show the web page on http://localhost:8081
	@echo   page-data   export the recorded minutes for the web page
	@echo   page-shot   take the README picture of the web page - needs Chrome
	@echo   test-page   test the web page in a headless Chrome
	@echo   drill       run a failure drill: T=T1..T10
	@echo   drills      run all drills in order T6 T7 T1 T2 T3 T5 T8 T9 T10 T4, then rebuild docs/drills.md
	@echo   drills-report  rebuild docs/drills.md from docs/drills/T1..T10.txt
	@echo   replay      recompute candles from bronze: FROM=iso TO=iso - M6
	@echo   measure     p50/p95 latency and events/s with the queries used

# ---------------------------------------------------------------- dev
install:
	uv sync --locked

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff check --fix .
	uv run ruff format .

test-unit:
	uv run pytest tests/unit -m "not spark"

test:
	$(COMPOSE) --profile tools run --rm spark-tools python -m pytest

check-bronze:
	$(COMPOSE) --profile tools run --rm spark-tools python -m scripts.check_bronze

# ---------------------------------------------------------------- stack
up:
	uv run python -m scripts.stack up --compose "$(COMPOSE)"

migrate:
	uv run python -m scripts.migrate

ui:
	$(COMPOSE) --profile ui up -d kafka-ui

down:
	$(COMPOSE) --profile app --profile tools --profile ui down

reset:
	$(COMPOSE) --profile app --profile tools --profile ui down -v --remove-orphans

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100 $(S)

# ---------------------------------------------------------------- pipeline
record:
	uv run python -m scripts.record_ws --minutes $(MIN)

producer:
	uv run python -m scripts.stack up --compose "$(COMPOSE)" --profile app producer

stream:
	uv run python -m scripts.stack up --compose "$(COMPOSE)" --profile app spark-bronze spark-candles

sales:
	uv run python -m scripts.stack up --compose "$(COMPOSE)" --profile app sales-generator price-checker

recheck:
	$(if $(and $(FROM),$(TO)),,$(error Usage: make recheck FROM=2026-12-28T12:00:00Z TO=2026-12-28T13:00:00Z))
	uv run python -m treasury.recheck --from $(FROM) --to $(TO)

drill:
	$(if $(T),,$(error Usage: make drill T=T1 -- one of T1..T10))
	uv run python -m scripts.drills $(T)

drills:
	uv run python -m scripts.drills.run_all

drills-report:
	uv run python -m scripts.drills.report

measure:
	uv run python -m scripts.measure

replay:
	$(if $(and $(FROM),$(TO)),,$(error Usage: make replay FROM=2026-12-06T12:00:00Z TO=2026-12-06T13:00:00Z))
	$(COMPOSE) --profile tools run --rm spark-tools python -m streaming.jobs.replay_batch --from $(FROM) --to $(TO)

# ---------------------------------------------------------------- web page
page:
	uv run python -m scripts.serve_page

page-data:
	uv run python -m scripts.export_page_data

page-shot:
	uv run python -m scripts.page_shot

test-page:
	uv run pytest tests/web
