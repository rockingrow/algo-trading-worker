# FOREX (MetaTrader 5)

This page covers the Windows-only MT5 module. [cTrader demo](ctrader.md) shares the FOREX executor, lot sizing and stop validator. Its session, streamed prices and server-side fills use the Open API.

For a protected Windows account, verify the [FTMO configuration](ftmo.md)
with `make preflight` or `make preflight GATEWAY=mt5`. The child verifies
its settings against the parent and reports readiness every five seconds.
MT5 responses PLACED and DONE_PARTIAL require position reconciliation.

## FOREX Gateway Module Flow (`worker/gateways/forex/`)

`ForexSignalProcessor` builds the selected platform via `PlatformFactory`, wraps it in `ForexExecutor`, formats messages via `ForexMessagePresenter` and starts the background jobs. On MT5 the gateway owns the terminal connection and symbol resolution. Solid arrows show the signal path and dotted arrows show composition.

```mermaid
graph TD
    Manager["mt5/manager.py<br/>MT5Manager (parent process)"]

    subgraph Child["Child process — worker/gateways/forex/"]
        SP["signal_processor.py<br/>ForexSignalProcessor — hub"]
        Factory["factory.py<br/>PlatformFactory"]
        Executor["executor.py<br/>ForexExecutor"]
        Presenter["message_presenter.py<br/>ForexMessagePresenter"]
        LotSizer["lot_sizing.py<br/>LotSizer"]
        StopVal["stop_validator.py<br/>StopValidator"]

        subgraph MT5Pkg["mt5/ — MetaTrader 5 adapter"]
            Gateway["gateway.py<br/>MT5Gateway (BasePlatformGateway)"]
            Bridge["bridge.py<br/>MT5 (terminal connection)"]
            Resolver["symbol_resolver.py<br/>SymbolResolver"]
            CloseDet["close_detector.py<br/>scan_terminal_closed_positions"]
        end
    end

    Manager -. "spawns child (market.forex_worker_main)" .-> SP

    %% Composition — signal_processor builds the stack
    SP -. "builds gateway via" .-> Factory
    Factory -. "creates" .-> Gateway
    SP -. "owns" .-> Executor
    SP -. "owns / formats msgs" .-> Presenter
    Executor -. "delegates platform calls to" .-> Gateway
    Executor -. "sizes lot" .-> LotSizer
    Executor -. "validates SL/TP" .-> StopVal
    Gateway -. "owns lifecycle" .-> Bridge
    Gateway -. "resolves symbol" .-> Resolver

    %% Live signal path
    Sub["services/nats_service.py<br/>NATSSubscriber"] -- "SIGNAL / ADMIN" --> SP
    SP -- "handle(signal)" --> Handler["gateways/signal_handler.py<br/>SignalHandler"]
    Handler -- "routes action" --> Strategy["gateways/market_strategy.py<br/>ForexMarket"]
    Strategy -- "open / close / SL<br/>(scoped by strategy magic)" --> Executor
    Gateway -- "order_send" --> Term[(MetaTrader5 Terminal)]
    Bridge -- "connect / account info" --> Term

    %% Background jobs started by the hub
    SP -. "starts" .-> EventJob["jobs/mt5_event_job.py<br/>MT5EventJob"]
    SP -. "starts" .-> CDC["jobs/cdc_job.py<br/>PositionCDC"]
    EventJob -- "poll owned_magics()" --> CloseDet
    CloseDet -- "positions_get / history" --> Term
    EventJob -- "update positions" --> DB[("SQLite<br/>positions")]
    CDC -- "publish PENDING rows" --> Pub["services/nats_service.py<br/>NATSPublisher → TRADE"]
```

### Busy trade context — `order_send` retry

The terminal serialises every trade request through a single **trade context**. A request that arrives while another one is still in flight is refused outright rather than queued, and the refusal reads `Trade context is busy` (the server-side sibling is retcode `10024` *Too many requests*). It says nothing about the order: the identical request succeeds once the context frees up. Two signals landing together — a `TP1` partial and the breakeven SL move that follows it, or two symbols filling on the same tick — hit it routinely.

`MT5Gateway._send_order_request` therefore wraps **every** `order_send` (entry, close, SL update) in a bounded retry with a sleep between attempts: **4 attempts**, delay **0.3 s doubling** (0.3 → 0.6 → 1.2, ~2.1 s at worst). The condition is matched on the terminal's own wording as well as on the retcode, because it arrives by two routes — a rejected result carries it in `comment`, while a request the terminal refused to send at all returns `None` and leaves it in `last_error()`.

The budget is deliberately small: an entry is a market order priced off the live quote, so retrying for seconds would fill it at a price the signal never meant. Once the budget is spent the refusal is surfaced as the failed `TradeResult` it now really is. Anything that is *not* a busy context — `10019` *No money*, `10014` *Invalid volume*, `10016` *Invalid stops* — is a verdict on the request and is returned on the first attempt, unretried. There is no setting to tune; the attempt count and delay are module constants next to the existing deal-lookup budget in `worker/gateways/forex/mt5/gateway.py`.

### Orders whose outcome the terminal never settled

A busy context is a verdict. A **timeout** is not: retcode `10012` *Request
cancelled by timeout* says the terminal stopped waiting, not what the trade
server did with the order. The same question arises when `order_send` returns
`None` and `last_error()` is `RES_E_INTERNAL_FAIL_RECEIVE` (-10002, the request
went out and the answer was lost) or `RES_E_INTERNAL_FAIL_TIMEOUT` (-10005).
Reporting those as plain failures was a guess that cost a position: if the order
did fill, it is live with no stop the worker placed and no DB row tracking it.

MT5 accepts **no client-side order id**, so there is nothing to look the order
up by — the `magic` is per-strategy and the comment holds only the
`signal_uxid`. Instead `MT5Gateway` takes a snapshot: the tickets this
strategy holds on the symbol are read immediately *before* the send, and re-read
after an unknown outcome on the same budget as the deal lookup (6 attempts,
0.25 s apart, ~1.25 s).

* Exactly **one** new ticket → that is the order. It is reported as the fill,
  with the ticket, entry price and volume the platform actually holds.
* **Nothing** new, or **more than one** → `TradeResult` fails with
  `TradeFailureEnum.OUTCOME_UNKNOWN` and a CRITICAL log. Two new tickets are
  deliberately not resolved: picking one could attach the stop to the wrong
  position.

A close is easier, because its request names the ticket: the position being gone
(or smaller) settles it, and a partial fill reports the volume that actually
went rather than the volume asked for.

`OUTCOME_UNKNOWN` is not a refusal. The signal path leaves such an attempt
unresolved in `position_logs` (see
[database.md](database.md#attempt_outcome--why-a-signal-is-or-is-not-re-sent)),
so it is neither replayed nor written off, and the startup scan reports it. A
request the terminal never sent — `_SEND`, `_CONNECT`, or an argument the
wrapper itself refused — stays a plain failure, because that outcome *is* known
and treating it as unknown would block the replay of a signal that definitely
never executed.

### Importing a position the DB does not track

The reconcile job's other direction: a position live on the platform under one
of this worker's magic numbers with no DB row is imported after two consecutive
scans see it (`ForexSignalProcessor._on_manual_position`). FOREX had no such net
until recently — the job was built without a `manual_handler` — which is what
made the unknown-outcome case above a dead end on this market.

It is filed under the strategy its magic maps to rather than a synthetic one:
the reconciler only ever sees owned magics, so the position belongs to a real
strategy, and filing it elsewhere would hide it from that strategy's own guards
and exits. `MANUAL` remains the fallback for a magic the broker's map no longer
holds. `ref_source_id` is the platform ticket, as on every other FOREX row, so
the close backstops and an ADMIN FLAT reach it the usual way. The import is
notified loudly, because such a position may carry no stop.

## ForexExecutor Primitives (`worker/gateways/forex/executor.py`)

`ForexExecutor` implements the broker-neutral `TradeExecutorProtocol` (the same surface `CryptoExecutor` provides), delegating every platform call to its injected `BasePlatformGateway`:

| Method | Used By |
| --- | --- |
| `open_position(signal)` | Entry (Group 1) |
| `partial_close_position(symbol, close_volume, position_ticket?, strategy?)` | TP1 (Group 2) |
| `update_position_sl(symbol, new_sl, position_ticket?, strategy?)` | TP1 breakeven update |
| `close_all_positions(symbol, reason, strategy?)` | Full exit (Group 3) & broker FLAT |
| `close_single_position(pos, reason)` | Admin FLAT — closes one position by position object |
| `get_open_positions(symbol, strategy?)` | Pre-flight guard in all groups |
| `get_all_open_positions(strategy?)` | Admin FLAT — all positions, by strategy |
| `convert_quantity_to_lots(symbol, quantity)` | TP1 payload conversion |
| `normalize_volume(symbol, volume)` | Rounds/clamps volume to broker lot step & limits |

Risk-based entry sizing (`calculate_lot_size`) and lot-step rounding live in the `LotSizer` collaborator; `_resolve_entry_volume` invokes it internally during `open_position`.

`entry_risk_rejection(signal)` sizes the entry the same way before it is sent and returns a reason to reject it when the lot would risk more than `FOREX_MAX_RISK_RATIO` times what was asked for. `open_position` applies the same rule to the lot it is about to send. See [Design decisions](design-decisions.md).

## FOREX weekend market-closed handling

The FOREX market is closed from **Friday 22:00 UTC to Sunday 22:00 UTC**, when the broker's trade server is offline for its weekly maintenance. During this window MT5 legitimately reports "disconnected" — it is **not** a crash, and reconnecting cannot succeed until the market reopens. Left unchecked, the `forex-health` thread would treat it like a weekday outage and hammer the server every 15 s (up to 15 reconnect attempts, then `taskkill terminal64.exe` + relaunch + 15 more), flooding the logs and Telegram all weekend.

This is the default. An account that trades 24/7 instruments can [turn it off](#trading-through-the-weekend-forex_weekend_trading).

Only `forex-health` is driven by the calendar (`is_market_closed()` in `worker/settings.py`, `True` inside the Fri 22:00 → Sun 22:00 UTC window). The two close-detection jobs are driven by the **connection** instead:

| Thread | While the market is closed |
| --- | --- |
| `forex-health` | Closes the MT5 connection **once** (`gateway.close()`), sends a single **"Market Closed"** Telegram notice, then idles at `MT5_HEALTH_INTERVAL_WEEKEND` (default 15 min) — no reconnect attempts, no terminal relaunch — until the market reopens. |
| `MT5EventJob` | Keeps its 5 s polling **while the terminal is still connected**, and only pauses (at the 15-min cadence) once `forex-health` has parked the connection — a closed connection makes `positions_get()` return `None`, so without that it would warn on every scan. |
| `forex-reconcile` | Same rule: normal 60 s cadence while connected, 15-min idle once the connection is parked. |

> **Why not gate the close detectors on the calendar too?** Because a broker's **24/7 instruments** — crypto CFDs such as `BTCUSD` — trade straight through the FOREX weekend window. The terminal stays up (the health thread parks it only at its *next* check, up to 15 min in), signals still fill, and positions can still be closed by hand in the terminal. Gating on `is_market_closed()` made both detectors sleep through exactly that: a manual weekend close was never reported, the row stayed `OPENED`, and it blocked every later signal on the symbol until an operator sent an ADMIN FLAT. Connectivity is the only state that actually makes `positions_get()` meaningless, so it is the only thing that gates a scan.

On **reopen** (Sunday 22:00 UTC = Monday 05:00 UTC+7) the first health check reconnects through the normal path and emits the usual *reconnecting → connected* Telegram pair; both jobs resume their normal cadence and catch up on anything that fired while the connection was parked (`MT5EventJob` still holds the pre-park `seen_tickets`, so a close during the window surfaces on the first scan after reconnect). Open-market behaviour is otherwise unchanged — a genuine disconnect still triggers the full aggressive relaunch/reconnect path immediately.

### Trading through the weekend (`FOREX_WEEKEND_TRADING`)

Set `FOREX_WEEKEND_TRADING=true` (default `false`) for an account that trades 24/7 instruments such as `BTCUSD` or `ETHUSD`. The worker then ignores the weekend window:

- `forex-health` keeps the connection and checks it every 15 s. A disconnect goes through the weekday recovery, terminal restart included.
- `MT5EventJob` and `forex-reconcile` keep their normal cadence while disconnected, so they resume as soon as the connection is back.
- The listener gets its weekday reconnect budget (3 attempts, 5 s apart).

The setting covers the connection, not chosen symbols: a signal on a symbol whose market is closed is still sent, and the broker refuses it. If the broker takes its trade server offline during the weekend, expect the weekday disconnect notices and terminal restarts until it is back. The value is read at startup, so restart the worker after changing it.

### Terminal restart

When 15 reconnect attempts fail, `forex-health` kills the terminal and starts it again. It kills only the processes that run from `MT5_PATH` (with a blank path, from the terminal the last connection used), so terminals of other accounts or services on the same host keep running. This needs a **separate MT5 installation per worker**: two workers with the same `MT5_PATH` share one terminal.

Nothing is started when the terminal's path is unknown or names no file, or when Windows refuses the kill (a terminal started as administrator under a worker that was not). The worker then reports the failed restart on Telegram and the terminal has to be restarted by hand. The log has the reason.

### Reconnecting from the listener

A signal or ADMIN FLAT that finds MT5 disconnected also tries to reconnect before it executes. That attempt runs on the NATS listener thread under the pipeline lock, so every other message and the reconcile handlers wait for it. It is therefore **bounded**: 3 attempts, 5 s apart, after which the worker gives up on that message: an exit of a tracked position stays in [`pending_exits`](signal-execution.md#exits-that-have-to-wait) and runs once MT5 is back, an entry is recorded as `REJECTED`, and an ADMIN FLAT has to be sent again. Each case is reported by name. While the market is closed (and `FOREX_WEEKEND_TRADING` is off) it makes a **single** attempt: the health thread parked the connection on purpose, but 24/7 instruments (crypto CFDs) still trade. If that attempt fails, the same rules apply, so an exit waits for the market to open. The long recovery (15 attempts, then a terminal restart) belongs to `forex-health`. `MT5Gateway` serialises reconnect, terminal restart and the weekend park. A caller waits at most 20 s (`_SESSION_LOCK_WAIT`) for the other thread's change before giving up, and a thread that finds the session already restored returns at once instead of tearing it down.

The window and cadence are module constants in `worker/settings.py`:

| Constant | Default | Meaning |
| --- | --- | --- |
| `MARKET_CLOSE_HOUR_UTC` | `22` | Friday: market is closed at/after this UTC hour |
| `MARKET_OPEN_HOUR_UTC` | `22` | Sunday: market reopens at/after this UTC hour |
| `MT5_HEALTH_INTERVAL_WEEKEND` | `900` (15 min) | Health-check / poll cadence while the market is closed |

> **DST note:** `22:00 UTC` matches the New-York close (17:00 ET) in winter. During northern-hemisphere summer the market opens/closes an hour earlier — set both hour constants to `21` if your broker follows it.
