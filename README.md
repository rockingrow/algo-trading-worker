![Trading ecosystem: Ingester, QTE, Broker and Worker, with Strategies, Forecast and TradingView](docs/assets/ecosystem-landscape.png)

# 🚀 Algo Trading Worker

The execution end of an event-driven trading system. The worker subscribes to
trading signals from the central Broker over NATS, executes them on a real
trading platform, records every position in a local SQLite database, and
publishes the result back to the Broker.

Two markets share one pipeline. Set **MARKET_TYPE** in **.env** to exactly **mt5**, **ctrader** or **crypto**.

| Market | Gateway | Runs on |
| --- | --- | --- |
| `FOREX` | MetaTrader 5 terminal (`worker/gateways/forex/mt5/`) | **Windows only**, in its own OS process |
| `FOREX` | cTrader Open API (`ctrader`, demo only) | Linux container or local thread. Signal delivery requires Broker support for `CTRADER`. |
| `CRYPTO` | Binance USDⓈ-M futures (`worker/gateways/crypto/binance/`) | Any OS, in a background thread |

For FTMO 2-Step Swing, read the [startup and entry checks](docs/ftmo.md).
Both FOREX gateways use the same opt-in guard. Use `make config PROP=ftmo`
to prepare the separate account profile and `make preflight` to validate it.

## How it works

1. The Broker publishes a `SIGNAL` (`LONG` / `SHORT` / `TP1` / `TP2` / `TP` / `SL` / `R_SL` / `FLAT`) on NATS.
2. The worker validates it, applies the entry guards, and executes it on the gateway.
3. The outcome is stored in SQLite, the source of truth for every open position.
4. A change-data-capture job publishes each position change back on the `TRADE` subject, and a
   background job sends the Telegram notifications.

Background safety nets reconcile SQLite against the live broker, so a missed close or fill is
repaired rather than left stuck. See [Architecture](docs/architecture.md) for the full picture.

## Quick start

Use Python 3.10 or later with [uv](https://docs.astral.sh/uv/). MT5 requires Windows
and its own configured terminal. Use a separate deployment per account.

~~~sh
uv sync --dev
make init                     # shared .env values and required MARKET_TYPE
make config ACCOUNT=1         # once, if config/account.toml is missing
make config GATEWAY=mt5       # or ctrader or crypto, matching .env
~~~

Fill in the [account template](config/account.example.toml) and the selected
gateway file. Set up the [fund profile](docs/ftmo.md) when applicable. Run
**make preflight** before **make start** or follow the [container runbook](docs/containers.md).
An existing deployment needs its original SQLite state and a
[configuration migration](docs/configuration.md). For cTrader, complete the
[demo authorization](docs/ctrader.md) before starting the listener.

`NATS_URL`, `NATS_USER` and `NATS_TOKEN` come from whoever runs the broker: their Telegram bot
prints the three lines when it adds your worker (`/admin_worker_add`). The key works for one
trading account, the first one that uses it. Which strategies you receive is decided on the
broker and can change while the worker runs. If the key is revoked, the worker says so in its
management chat; it then receives nothing more, and open positions stay open.

`make start` initialises `worker_data.sqlite`, starts the market worker and connects to the
broker. Logs are printed to the console.

> [!WARNING]
> This worker places **real orders**. Use the Binance testnet (`crypto.testnet = true`) or a demo
> MT5 account until you have verified your configuration.

## Documentation

| Topic | Page |
| --- | --- |
| System overview, project structure, process lifecycle and watchdog | [docs/architecture.md](docs/architecture.md) |
| Settings and environment variables | [docs/configuration.md](docs/configuration.md) |
| Container deployment and Binance cutover | [docs/containers.md](docs/containers.md) |
| FTMO 2-Step Swing risk limits and preflight | [docs/ftmo.md](docs/ftmo.md) |
| FOREX / cTrader demo and OAuth | [docs/ctrader.md](docs/ctrader.md) |
| Signal actions, entry sizing, scale-in, cycle notifications | [docs/signal-execution.md](docs/signal-execution.md) |
| Design decisions: strategy isolation, entry guards, exposure cap | [docs/design-decisions.md](docs/design-decisions.md) |
| `ADMIN` subject: `FLAT`, `BLOCK_SIGNAL` / `ALLOW_SIGNAL` | [docs/nats-admin.md](docs/nats-admin.md) |
| `SYSTEM` subject: `WORKER_CONNECTED` handshake, runtime updates | [docs/nats-system.md](docs/nats-system.md) |
| Background jobs: close detection, reconciliation, CDC, notifications | [docs/background-jobs.md](docs/background-jobs.md) |
| SQLite schema and position lifecycle | [docs/database.md](docs/database.md) |
| FOREX / MetaTrader 5 gateway | [docs/forex.md](docs/forex.md) |
| CRYPTO / Binance gateway, clock sync, position mode, leverage | [docs/crypto.md](docs/crypto.md) |
| Example payload for every NATS subject | [examples/nats/](examples/nats/subjects.md) |
| Release history | [changelog.md](changelog.md) |

## Development

```bash
make install-dev   # uv sync --dev
make test          # uv run pytest
make lint          # uv run ruff check .
make format        # uv run ruff format .
make dev           # run with auto-reload
```

The `MetaTrader5` package is Windows-only. On Linux or macOS, skip the suite that imports it:

```bash
uv run pytest --ignore=tests/gateways/forex/mt5/test_close_detector.py
```

Contributor and coding-agent rules live in [AGENTS.md](AGENTS.md).

## License

[MIT](LICENSE)
