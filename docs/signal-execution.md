# Signal Execution Logic

Every incoming signal is parsed into a `SignalSchema` and passed to `SignalHandler.handle()`, which routes it — based on the `action` field — to the correct method on the market-agnostic `BaseMarketStrategy` (`ForexMarket` or `CryptoMarket`). The action-group logic below is identical for both markets; only the concrete executor/gateway underneath differs.

## Action Groups

| Group | Action(s) | Behaviour |
| --- | --- | --- |
| **1 — Entry** | `LONG` / `SHORT` | Force-close any stale position for the same strategy → open a fresh market order with a hard SL set on the broker/exchange server. Gated by the broker-supplied `max_open_orders` cap: an entry that would exceed the open-position cap is rejected (status `REJECTED`) and never sent to the broker. Also rejected when **another** strategy already holds the symbol, unless `FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL` is on (FOREX only), and when **this** strategy already holds it, unless `FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL` is on and the entry carries a new `signal_uxid` — see [Key Design Decisions](design-decisions.md#signal-execution--key-design-decisions). |
| **2 — Partial Exit** | `TP1` | Partial close using the resolved TP1 percent of live volume (or signal `quantity` when `VOLUME_DECISION_ENABLED=false`) → optionally move remaining SL to breakeven (`price_open`). TP1 percent and breakeven flag are resolved from the signal (`tp1_percent`, `move_sl_to_be`) or overridden by config (`USE_CUSTOM_POSITION_TP1_PERCENT` / `TP1_MOVE_SL_TO_BREAKEVEN`). |
| **3 — Full Exit** | `TP2` / `TP` / `SL` / `R_SL` | Close ALL open volume using the **actual live `position.volume`** — signal `quantity` is intentionally ignored. `TP` is the one exit of a single-target trade and is handled exactly as `TP2` |
| **4 — Flat** | `FLAT` | Close all `OPENED`/`TP1` positions for the strategy+symbol at market price, marks status `FLATTED`. Under `FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL` the close is narrowed to the one ticket the payload's `signal_uxid` tracks, so the strategy's sibling signals on that symbol keep running — and a `FLAT` whose uxid resolves to no tracked row closes **nothing** rather than falling back to the symbol-wide close, which would flatten those siblings to clean up one position that is already gone. The DB row is synced to `FLATTED` without a close **only** when the broker reports nothing to close (`TradeFailureEnum.NO_POSITION`). A close the broker refuses, or one that leaves a ticket open, leaves the row open, because the position is still live |

### Entry Risk — broker, `.env` or the signal

How much an entry risks is decided once, in `worker/gateways/risk_level.py`, before the entry guards. Highest priority first:

| Priority | Source | In effect when |
| --- | --- | --- |
| 1 | The broker's `risk_level` (`/risk` in the Telegram bot) | it is 1–5; `0` is "default" |
| 2 | `RISK_PERCENTAGE` (.env) | `USE_CUSTOM_RISK_PERCENTAGE=true` |
| 3 | The signal: the book's own default | neither of the above |

An entry may carry the same trade at other risks in `risk_levels`, keyed `"1"` to `"5"`, where level N risks N percent:

```json
"risk_percent": 4.0, "sl": 2329.5, "tp": 2345.0, "quantity": 8.0,
"risk_levels": {
  "1": { "price": 2334.5, "sl": 2332.0, "tp": 2339.75, "quantity": 4.0, "risk_percent": 1.0 }
}
```

- **A whole percent from 1 to 5** replaces price, SL, TP and quantity with that level's. Guards, sizing, the stored position, the `TRADE` event and the messages all see those values.
- **Any other percent (2.5), or a level the signal does not have**, keeps the book's SL and TP and changes the size alone. When a level was asked for, the entry message says it was missing.
- **When the entry is sized from the payload's quantity** (below) and the level is missing, the broker's choice rescales that quantity by `percent / risk_percent`. `RISK_PERCENTAGE` never does so; the message then says that it was not applied.
- **A level that is malformed**, states more risk than its number, has another set of targets than the entry, or a stop or target on the wrong side, counts as missing. It never refuses the signal.
- An open position keeps the levels it was opened with. A `TP1` that is sized by its own `quantity` (`VOLUME_DECISION_ENABLED=false`) is multiplied by the ratio between the size opened and the size the signal asked for (`positions.quantity_scale`), so it closes the same share.
- The broker's minimum lot is still a floor: on a small account the money at risk can exceed the level. `FOREX_MAX_RISK_RATIO` rejects such entries.
- **A level wider than the book's own bracket outlives it.** When the book's bracket is hit, the strategy considers the trade closed and sends no exit for it. From then on such a position has its resting SL and TP, `/flat`, and the producer's `FLAT` when its market closes for the weekend.

### Entry Sizing Mode — `USE_ACCOUNT_EQUITY` vs `position.use_equity_sizing`

An entry is sized in one of two ways: **equity sizing** (the worker computes the volume itself from risk % / SL against the account's *real* equity, and the payload's `quantity` is ignored) or **payload quantity** (the volume is `signal.quantity` as sent).

Which one applies is resolved per signal, highest priority first:

| Priority | Source | Value | Effect |
| --- | --- | --- | --- |
| 1 | `USE_ACCOUNT_EQUITY` (.env) | `true` | Equity sizing — live account equity is the risk base, `quantity` ignored |
| 1 | `USE_ACCOUNT_EQUITY` (.env) | `false` | Payload quantity — the entry uses `signal.quantity` |
| 2 | `position.use_equity_sizing` (payload) | `true` / `false` | Same meaning as above; consulted **only** when `USE_ACCOUNT_EQUITY` is unset |
| 3 | neither is set | — | Legacy behaviour: `VOLUME_DECISION_ENABLED` decides, and risk sizing uses the fixed `CAPITAL` |

`USE_ACCOUNT_EQUITY` is therefore **tri-state**: leave it out of `.env` (or comment it out) to let each position decide for itself; set it to `true`/`false` to override every incoming signal from the worker side. The startup banner reflects this — `USE_ACCOUNT_EQUITY: PER SIGNAL` when unset, `ENABLED` / `DISABLED` when set.

When equity sizing is on but the account equity cannot be read, the entry falls back to the broker's **minimum** lot/qty rather than silently sizing off `CAPITAL`.

```json
{
  "strategy": "MT5_GOLD_M5_V1",
  "action": "LONG",
  "symbol": "XAUUSD",
  "price": 2000.0,
  "quantity": 1.0,
  "sl": 1990.0,
  "use_equity_sizing": true
}
```

With `USE_ACCOUNT_EQUITY` unset, the payload above ignores `quantity: 1.0` and sizes the lot from the live account equity, the resolved risk percent and the effective SL.

### Scale-In (Averaging) Positions

A signal may carry an optional `is_scale_position` boolean and a nested `scaling` object (`tp`, `sl`, `quantity`). **The broker has already applied these multipliers** — `sl`, `tp1`, `tp2`, and `quantity` arrive as their final, scaled values. The `scaling` object is passed through as metadata only. The worker therefore uses the payload's SL/TP/quantity **verbatim** for order entry, notifications, and persistence; it never re-scales them.

The one exception is risk-based sizing. When the worker sizes the entry itself (see [Entry Sizing Mode](#entry-sizing-mode--use_account_equity-vs-positionuse_equity_sizing)), it computes the entry volume from risk/capital-or-equity/SL and **ignores** `signal.quantity`. To keep a scale-in entry proportional, the executor re-applies `scaling.quantity` to that self-computed volume (sizing is linear in risk, so the lot/qty scales by the same factor). `scaling.tp`/`scaling.sl` are never re-applied.

| Mode | What sizes the entry | Where `scaling.quantity` applies |
| --- | --- | --- |
| Payload-quantity mode | `signal.quantity` (already broker-scaled) | Not re-applied — used as-is |
| Risk sizing (equity or `CAPITAL` base) | risk % / capital-or-equity / SL → computed volume | Re-applied to the computed volume |

A signal without `is_scale_position: true` is passed through untouched (any `scaling` object is ignored), and an absent `scaling.quantity` leaves the computed volume unchanged.

```json
{
  "strategy": "MT5_GOLD_M5_V1",
  "timestamp": "2026-04-18T21:55:00Z",
  "action": "LONG",
  "symbol": "XAUUSD",
  "price": 2000.0,
  "quantity": 1.0,
  "sl": 1791.0,
  "tp1": 2222.0,
  "tp2": 2255.0,
  "is_scale_position": true,
  "scaling": { "tp": 1.1, "sl": 0.9, "quantity": 2.0 }
}
```

With the payload above, the worker executes against the SL/TP/quantity exactly as sent (`tp1=2222.0`, `tp2=2255.0`, `sl=1791.0`, `quantity=1.0`). In payload-quantity mode it enters `1.0`; in risk-sizing mode it computes the lot from risk and then multiplies by `scaling.quantity` (`2.0`).

### FLAT Payload (minimal — no price/quantity required)

```json
{
  "strategy": "MT5_GOLD_M5_V1",
  "signal_uxid": "9F2C4B7E18A3D605",
  "timestamp": "2026-04-18T21:55:00Z",
  "action": "FLAT",
  "symbol": "XAUUSD"
}
```

## Exits that have to wait

A strategy sends each exit once and then takes the position for closed. So `TP1`, `TP2`, `TP`, `SL`, `R_SL` and `FLAT` are written to [`pending_exits`](database.md#pending_exits--exits-not-carried-out-yet) before they are tried, bound to the `positions` row that is open at that moment, and deleted once settled (`worker/gateways/pending_exits.py`).

| Situation | What happens |
| --- | --- |
| The platform is not connected | The exit waits, with one `Exit Waiting` message, and runs when the platform is back or after a restart |
| Its position is closed by then, or another one is open instead | Nothing is sent; `Exit Not Needed` |
| A full close is refused, fails or gets no answer | Tried again after 15 s, then 30, 60, 120, 240, 480 and every 600 s, until the position is closed. A new exit for the position cuts the pause short. The operator is told once; every attempt is in `position_logs` |
| The platform cannot say what is open, so nothing was sent | Tried again after 30 s, `TP1` included |
| `TP1` is refused, or the worker stopped while sending it | Not sent again: each `TP1` closes another part. The operator is told |
| `BLOCK_SIGNAL` is on | Exits run all the same, those already waiting included. Skipped are the exit of an entry the block stopped and one no tracked position matches, see [the action](nats-admin.md#actions-block_signal--allow_signal) |
| No tracked position matches | Tried once if the platform is connected. If not, it is not kept: logged as `FAILED` and reported as `Exit Not Executed` |

- **There is no age limit.** The position it belongs to is still open, its strategy considers it closed and will not ask again. The 60-second limit on signals the *broker* replays stays: nothing ties those to a position. A late `TP1` behaves like any other: if the price has fallen back past the entry, the stop cannot be moved to breakeven and the rest of the position is closed as well.
- **Order.** Exits of one position run in the order they arrived, and one that still waits holds back the later ones. Waiting exits run before a new entry.
- **Entries never wait.** An entry that finds the platform disconnected is recorded as `REJECTED`.
- **CRYPTO** has no connection to lose, but an exchange that does not answer is treated the same way.

## Signal-cycle notifications

Two ids travel on every signal and they answer different questions:

| Field | Scope | Used for |
| --- | --- | --- |
| `signal_id` | This one signal — unique per action | **De-duplication**: a signal seen live and again in the ACK replay is recognised by this id |
| `signal_uxid` | The whole trade — the entry and every TP/SL/FLAT that follows share one | **Correlation**: echoed on outbound `TRADE` events so the broker can gather this worker's executions under one cycle, and used locally to fold every action of a trade into a single Telegram message. Under `FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL` it is also **addressing**, not only correlation: it is the third component of the key a tracked position is held under, so every close is scoped to the ticket its own uxid resolves to. It arrives upper-cased — the broker normalises it before publishing — and comparisons are exact |

`signal_uxid` is optional, so a broker that predates the field keeps working — those signals simply fall back to one message per action. When it is present, the worker reports the whole trade in **one broadcast message that it edits in place**, laid out as three boxes:

```
[⏳ OPENED]                        ← headline: icon + the position's latest status
🟩 LONG XAUUSD                     ┐
----------------------------------  │ Box 1 — position: what the trade is
Strategy: MT5_GOLD_M5_V1            │ (🟩 LONG / 🟥 SHORT, as in the broker's
Signal: 9f2c4b7e18a3d605            │ message), which strategy and cycle, at
Price: 2340.15 | Volume: 0.5 lot ⚙️ │ what price/size, with which levels, and
SL: 2330 | TP1: 2350 | TP2: 2360    │ its risk and who set it, and what the
Risk: 3%, set by: Worker .env       │ trade has booked so far (summed over
Book default: 4%                    │ every close — omitted while nothing
Ticket: 778899                      │ has closed yet).
Realized: +154.65 📈                ┘
----------------------------------
📡 Actions                         ┐
----------------------------------  │ Box 2 — the timeline, one entry per
✅ LONG — Filled                    │ action, appended as the trade moves.
Price: 2340.15 | Volume: 0.5 lot ⚙️ │ The icon is the *outcome*, so a TP1
2026-04-10 22:55:00 (UTC)           │ the broker refused never looks like a
                                    │ TP1 that hit. A close also reports the
🎯 TP1 — Filled                     │ PnL it booked, in the same format the
Price: 2350.4 | Volume: 0.25 lot (TP1 50%)
PnL: +51.25 📈                      │ standalone close message used. Every
2026-04-11 15:05:00 (UTC)          ┘ time carries its zone (see below).
----------------------------------
⚙️ Settings                        ┐
----------------------------------  │ Box 3 — the worker configuration this
VOLUME_DECISION_ENABLED: ENABLED    │ trade ran under (same wording as the
RISK_PERCENTAGE: ENABLED (3.0%)     │ startup banner) and the live account
...                                 ┘ footer.
```

The headline status is **the position's**, not the action's: a TP1 the broker refused leaves an `OPENED` position `OPENED`, and once a position is closed (`TP2`/`SL`/`R_SL`/`FLATTED`/…) a late or replayed action can never advertise it as live again. An admin `FLAT` closes out the position's own cycle rather than opening a new message.

Each chat entry keeps its `_<topic id>` suffix, so a cycle lands in the same forum topic as every other notification, and two topics of the same group each own their own message.

Every action line in box 2 ends with the time that action happened **and the zone it is quoted in** — `2026-04-11 15:05:00 (UTC)`. Times are stored in UTC; `TELEGRAM_MESSAGE_TIMEZONE` (a UTC offset in **hours**, default `0`) chooses the zone they are rendered in, and the label follows it: `7` → `2026-04-11 22:05:00 (UTC+7)`, `-4` → `(UTC-4)`, `5.5` → `(UTC+5:30)`. Set it to the zone the broker reports in and both reports of the same trade read off one clock. An offset that is unset, non-numeric or outside ±14h falls back to UTC rather than failing the render, and a stored timestamp that carries no offset is read as UTC — which is what the worker writes.

Delivery, retries and the `TELEGRAM_CYCLE_ENABLED` toggle are covered in [CycleNotificationJob](background-jobs.md#cyclenotificationjob--one-telegram-message-per-trade-workerjobscycle_notification_jobpy).
