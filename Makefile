ifneq ($(GATEWAY),)
export WORKER_GATEWAY := $(GATEWAY)
endif
ifneq ($(NAME),)
export WORKER_NAME := $(NAME)
endif

.PHONY: config start ctrader-auth ctrader-check init install install-dev run dev test format lint fix lock-check check

.PHONY: preflight
preflight:
	uv run python -m scripts.config --check

config: export CONFIG_ACCOUNT := $(ACCOUNT)
config: export CONFIG_PROP := $(PROP)
config: export CONFIG_FROM_ENV := $(FROM_ENV)
config: export CONFIG_FORCE := $(FORCE)
config:
	uv run python -m scripts.config $(if $(or $(ACCOUNT),$(GATEWAY),$(PROP)),--generate,--check)

ctrader-auth ctrader-check: export WORKER_GATEWAY := ctrader
ctrader-auth ctrader-check:
	uv run python -m worker.gateways.forex.ctrader.cli $@

init:
	uv run python -m scripts.init_env

install:
	uv sync

install-dev:
	uv sync --dev

start:
	uv run python -m worker.main

dev:
	uv run python -m worker.main --reload

# Must run before any `uv run`, which relocks silently and hides a stale uv.lock.
lock-check:
	uv lock --check

# A recipe, not more prerequisites, so lock-check stays first even under `make -j`.
check: lock-check
	uv run ruff check .
	uv run pytest -q

test:
	uv run pytest

format:
	uv run ruff format .

lint:
	uv run ruff check .

fix:
	uv run ruff check --fix .
