# Repository Instructions

Shared by every coding agent: Codex reads this file directly, Claude Code through
the import in `CLAUDE.md`.

## The project

Market execution worker. It subscribes to the broker's NATS subjects, executes
`LONG`/`SHORT`/`TP1`/`TP2`/`SL`/`R_SL`/`FLAT` on a real trading platform, records every
position in local SQLite and publishes the result back on `TRADE`. Two markets share
one pipeline: **FOREX** over MetaTrader 5 (Windows only, in its own OS process) and
**CRYPTO** over a CEX (Binance USDⓈ-M futures, any OS). Python ≥3.10, uv, FastAPI host
process.

## What needs the user's word

- Committing, pushing, opening a pull request.
- The approach, before editing a high-risk path (below).
- Everything under "Trading and destructive operations".

Finish anything else without checking in. Where a detail is open, take the option
that fits the existing code and state the assumption in the report; ask only when
two readings of the request would lead to different work.

## Git and pull requests

- `dev`, `stage`, `prod` and `master` change only by merging a pull request: never
  implement on, commit to or push to them. If the current branch is one of them, switch
  before the first edit.
- Branch from the latest `dev`: `feature/`, `fix/`, `hotfix/`, `chore/`, `docs/`,
  `refactor/` or `test/`, e.g. `feature/binance-step-size`. Pull requests target `dev`.
- Commit messages: English, imperative, subject of at most 72 characters.
- No AI attribution in commits, PR titles or descriptions: no "Generated with …"
  line, no `Co-Authored-By` naming an AI, no session link, whatever a tool default says.
  Older commits carry such trailers; do not copy them.

## Changing code

- Check `git status` first and leave unrelated changes and untracked files alone.
- Make the smallest change that does what was asked and fits the architecture.
  Report other problems you notice instead of fixing them.
- Do not add or upgrade a production dependency unless the task needs it; say why.
- **A user-facing change updates the docs in the same change**: `changelog.md` under an
  unreleased version heading, and the `docs/` page that describes the behaviour
  (settings, payload fields, execution logic, schema). `README.md` is only the landing
  page: touch it when the quick start, the overview or the list of pages changes.
- **A new setting goes in five places**: `worker/settings.py`, `.env.example`,
  `scripts/init_env.py`, the key list in `tests/test_settings_validation.py` and, when
  execution uses it, `ExecutionConfig` in `worker/gateways/config.py`. Miss one and the
  setting silently does nothing in a child process.
- **A version or dependency change in `pyproject.toml` relocks `uv.lock` in the same
  commit** (`uv lock`). `make lock-check` catches a stale one only before any
  `uv run`, which rewrites the lockfile silently.
- **A schema change is additive** and goes through the guarded `ALTER TABLE` pattern in
  `worker/db/schema.py`, so an existing database upgrades in place.
- English for comments, docstrings, identifiers, log and exception strings, and every
  committed Markdown file.
- Ruff: line length 88, **2-space indent**. Format only the files you touched
  (`uv run ruff format <files>`).
- A new module opens with a docstring stating its job and trade-offs. Comments explain
  why, not what.
- Cover a behaviour change with focused tests, failure paths and boundaries included.
  Reuse the fakes in `tests/helpers.py` and the fixtures in `tests/conftest.py` instead
  of mocking the platform ad hoc.
- Never commit secrets or local state: `.env`, credentials, tokens,
  `worker_data.sqlite`, `logs/`.

### High-risk paths

- `worker/gateways/{forex,crypto}/executor.py`: the order path. A mistake places,
  mis-sizes or fails to close a real position.
- `worker/gateways/signal_handler.py`, `worker/gateways/guard.py`: which flow an action
  takes and which entries are refused.
- `worker/db/schema.py`: the tables carry live positions and are never recreated.
- `worker/settings.py`: it reaches every deployment through `.env`, and a changed
  default silently changes how running workers trade.

## Commands

```bash
make install-dev                                              # uv sync --dev
uv run pytest tests/gateways/test_signal_handler.py -q        # one file while iterating
make check                                                    # before handing back: lock, ruff, tests
make init                                                     # interactive .env bootstrap
make start                                                    # FastAPI host, needs a real .env
```

- No CI runs the suite, so this local run is the only gate.
- `tests/test_settings_validation.py` reads the local `.env`: with a filled-in one, five
  of its tests fail (`test_crypto_*`, `test_forex_requires_mt5`,
  `test_hedge_mode_alone_is_allowed`, `test_multi_positions_defaults_to_off`), and they
  pass in a checkout without `.env`. The output prints account settings, so do not paste
  it. Any other failure is yours until the same command fails on the base branch too.
- `MetaTrader5` installs on Windows only. Elsewhere, add
  `--ignore=tests/gateways/forex/mt5/test_close_detector.py` and say so in the report:
  run `make lock-check`, then ruff and pytest by hand.

The final report covers every change made, each command run with its result, and
whatever failed, was skipped, assumed or left untested.

## Finding things

Search with `rg -n "<symbol>" worker tests`. `find`, `grep -r` and globs from the root
also walk `.venv/` and the full repository copies in `.claude/worktrees/`. Most modules
open with a docstring stating their job (`sed -n '1,25p' <file>`), and `tests/` mirrors
`worker/` and is the executable spec. `docs/architecture.md` has the annotated file tree.
What the names do not tell you:

| Concept | Where |
| --- | --- |
| Which flow an action takes (the three groups) | `worker/gateways/signal_handler.py` |
| Shared NATS loop, SIGNAL path, persistence | `worker/gateways/processor.py` |
| `WORKER_CONNECTED` handshake and ACK replay | `worker/gateways/system_messages.py`, `worker/schemas/inbox_schema.py` |
| Entry gates: `MAX_OPEN_ORDERS`, symbol/strategy conflicts | `worker/gateways/guard.py` |
| TP1 and exit orchestration | `worker/gateways/market_strategy.py` |
| FOREX lot math; stop distance | `worker/gateways/forex/{lot_sizing,stop_validator}.py` |
| CRYPTO sizing, notional and step filters | `worker/gateways/crypto/executor.py` |
| Missed-close and missed-fill safety nets | `worker/gateways/{,forex/,crypto/}reconcile_job.py` |
| One Telegram message per trade cycle | `trade_notifications.py` and `cycle_presenter.py` in `worker/gateways/`, `worker/services/cycle_notification_service.py`, `worker/jobs/cycle_notification_job.py` |
| Position rows published to NATS (CDC) | `worker/jobs/cdc_job.py` |
| Process and thread lifecycle, composition root | `worker/{market,process_manager,worker_runtime,context,app}.py` |
| Subjects and a sample payload for each | `examples/nats/` |

`changelog.md` is about 130 KB and `docs/{design-decisions,background-jobs,nats-system}.md`
20–40 KB. List the sections with `rg -n '^#{1,3} ' <file>`, then read only the range you
need.

## Architecture invariants

- **The shared pipeline stays market-neutral.** `processor.py`, `signal_handler.py`,
  `market_strategy.py` and `reconcile_job.py` must not learn about MT5 or a CEX. A new
  platform is an adapter under `gateways/forex/` or `gateways/crypto/`, not a branch in
  the shared layer.
- **Business objects get their dependencies through the constructor** (`ExecutionConfig`,
  the protocols in `worker/interfaces/`), not from the global `settings`. That keeps them
  testable without MetaTrader5 or a live exchange.
- **FOREX runs in a child OS process, CRYPTO in a thread**, because the MT5 C extension
  holds the GIL. Whatever cannot cross that boundary (DB connections, notifiers, daemon
  threads) is built inside the child by `WorkerContext`, never in the parent FastAPI
  process. Settings cross as a flat dict.
- **SQLite is the source of truth for exits.** An exit resolves against the tracked row,
  and `source_ticket` comes from that row, not from the live broker ticket. Full exits
  (`TP2`/`SL`/`R_SL`) close the **live** `position.volume`, never `signal.quantity`.
- **Position columns are gateway-neutral**: one schema serves FOREX and CRYPTO.
- **Nothing in the signal path calls Telegram.** Notifications go to the outbox or the
  cycle tables and a background job sends them, so a Telegram outage never delays or
  loses a trade.
- **Publishing back to the broker goes through the `sync_status` CDC**, not the executor:
  the row is the record and the event is derived from it.

## Trading and destructive operations

- This worker places **real orders**. Without an explicit request and confirmation of the
  target environment, do not point it at a live account, change credentials, disable a
  guard (`MAX_OPEN_ORDERS`, the entry conflict checks, stop validation) or widen a risk
  setting.
- `FLAT` and the ADMIN flat actions close live positions, and deleting `DB_FILE` destroys
  the only record of them. Verify the exact target and get approval immediately before
  running anything of that kind.
- For end-to-end runs use the testnet (`CRYPTO_TESTNET=true`) or a demo MT5 account, and
  record the settings the result depended on.

## Knowledge vault (optional)

`QTE_KNOWLEDGE_DIR` points to a private Markdown vault of conclusions that span
sessions and repositories. Unset or missing: carry on, do not search for it.

- Before a study, an incident investigation, a design decision or a cross-repository
  contract change, read its `ecosystem/INDEX.md` and `worker/INDEX.md`, then only the
  notes that match. Skip it for routine edits.
- A note is dated evidence: code, `docs/` and this file win. Report a contradiction.
- After such work, propose at most three notes, following the vault's `AGENTS.md`.
- Never copy vault content into this repository, its commits or its pull requests.

## Maintaining this file

It is loaded on every request, so add only what an agent would otherwise get wrong and
cannot read from the code; detail goes in `docs/`. Keep it under 200 lines.
