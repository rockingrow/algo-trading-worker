# Settings (`worker/settings.py`)

## Choosing a module

Use one deployment directory per account. A blank or unsupported **MARKET_TYPE**
stops startup. The application checks the selector before it reads any gateway.
The matching Compose service or a supplied GATEWAY must agree with that choice.

| File | Purpose |
| --- | --- |
| .env | MARKET_TYPE, NATS, Telegram, strategy, risk, logging, web and optional database path |
| configs/crypto.toml | Binance credentials, testnet, leverage and position mode |
| configs/ctrader.toml | cTrader demo identity, credentials, token path and FOREX options |
| configs/mt5.toml | Terminal, login, server and FOREX options |
| config/account.toml | Administrator-declared capital, capital_currency and trading balance |
| configs/props/ftmo.toml | Optional account binding, preset, clock and max_daily_loss |

Select **crypto**, **ctrader** or **mt5** in the root .env. The internal market
and Broker identity remain CRYPTO/BINANCE, FOREX/CTRADER or FOREX/MT5.
A named gateway file uses WORKER_NAME in the process environment. Its gateway
must match MARKET_TYPE. The template uses the testnet for Binance and the demo
endpoint for cTrader. Keep all completed files and backups private.

~~~sh
make init
make config ACCOUNT=1
make config GATEWAY=mt5
make config PROP=ftmo
make preflight
~~~

The first command initializes common settings. Choose only the templates you
need and complete them before preflight. ACCOUNT and PROP refuse to overwrite
existing files. The gateway generator backs up changed files. To migrate legacy
Binance or MT5 credentials, use **make config GATEWAY=crypto FROM_ENV=legacy.env**
or substitute mt5. This imports only platform settings. Copy shared values into
a new .env based on the current example. Check the actual database path,
testnet flag, account budget, risk and NATS login against the old deployment.
Old all-in-one TOML and FOREX/CRYPTO dotenv selectors cannot start a service.

## Prop trading

Enable prop_enabled and set prop_firm at the top of the selected gateway TOML.
Only FTMO 2-Step Swing on MT5 and demo cTrader is supported.
See [startup and exposure checks](ftmo.md) and the [container runbook](containers.md).
Use **make preflight** to run scripts.config in offline check mode.

## Settings groups

Configuration is grouped into nested `<specific>Settings` sub-models on the main `Settings`, so related options live together:

| Group | Access | Covers |
| --- | --- | --- |
| `LoggingSettings` | `settings.logging` | `notification_mode`, `log_level` |
| `NatsSettings` | `settings.nats` | `url`, `user`, `token` — all three from the broker's operator (`/admin_worker_add`). `tls://` encrypts from the first byte, for a broker behind Tailscale Funnel or another TLS proxy. There is no list of strategies: the broker picks them |
| `ForexSettings` | `settings.forex` | `platform`, MT5 `server`/`login`/`password`/`path`/`name`, hedging toggles, `max_risk_ratio` |
| `CryptoSettings` | `settings.crypto` | `exchange`, API keys, `hedge_mode`, leverage caps, … |
| `PropSettings` | `settings.prop` | [FTMO profile and strict daily loss ceiling](ftmo.md) |
| `CTraderSettings` | `settings.ctrader` | [Demo OAuth, account and token path](ctrader.md) |
| `StrategySettings` | `settings.strategy` | `slippage_deviation`, entry-drift limits, `magic_map`, TP1 overrides |
| `RiskSettings` | `settings.risk` | `capital`, `balance`, `risk_percentage`, `max_open_orders`, … |
| `TelegramSettings` | `settings.telegram` | `enabled`, tokens, chat ids, error-log hook |
| `DatabaseSettings` | `settings.database` | `file` |
| `WebSettings` | `settings.web` | `host`, `port` |

`market_type` and the derived `account_id` stay at the top level (`settings.market_type` / `settings.account_id`).

- **Shared settings** use the flat keys shown in .env.example. Gateway tables use the field names in their templates. Never keep a second copy of common values in a gateway TOML.
- **A refused setting is reported without its input.** The startup error names the setting or the settings group and the reason; every settings class sets `hide_input_in_errors`, so check the value itself in `.env`. One message names values on purpose: a duplicate magic number lists the strategies and the number, so you can tell which entry to fix.
- **One field reads no env var at all:** `risk.max_open_orders`. The broker owns that value (see [the `settings` ACK section](nats-system.md#worker_connected_ack-payload-broker--worker-reply)), so there is no `MAX_OPEN_ORDERS` variable and a line for it in a `.env` does nothing. The field survives with a default of `5` purely as the backfill until the first handshake lands, and its `validation_alias` points at a name nothing sets — without one, pydantic-settings would match the field *name* case-insensitively and a stale `MAX_OPEN_ORDERS` could quietly cap a worker below what the broker told it.
- **Flat dict for subprocesses.** `Settings.flat_dump()` reproduces the original flat `settings_dict` (legacy keys, with `SecretStr`/enum values intact) that is handed across the multiprocessing fork boundary and consumed by gateways, factories and presenters via `settings_dict.get("<flat_key>")`. Read config off the nested objects (`settings.nats.url`); consume the fork-boundary dict off the flat keys (`settings_dict["nats_url"]`).

## Telegram chat ids: many chats, and group topics

`TELEGRAM_WORKER_LOG_CHAT_IDS`, `TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS` and `TELEGRAM_LOG_CHAT_ID` all run through the same `notification_service.parse_chat_targets()` — none of them is special — so each can reach several chats and can address a **topic** inside a group that has the Topics feature switched on:

```bash
# Two groups + one topic inside a third, all from one setting
TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS="-1001111111111,@public_channel,-1002173777783_924584"
# The same syntax works for the management chat and the error-log chat
TELEGRAM_WORKER_LOG_CHAT_IDS="-1001111111111,-1002173777783_100"
TELEGRAM_LOG_CHAT_ID="-1002173777783_555"
```

| Entry | Delivered to |
| ----- | ------------ |
| `-1001111111111` | The group/channel itself (a group with Topics enabled gets it in **General**) |
| `@public_channel` | Public channel by username |
| `-1002173777783_924584` | Topic `924584` of supergroup `-1002173777783` |

The `_<topic id>` suffix makes the worker add [`message_thread_id`](https://core.telegram.org/bots/api#sendmessage) to the `sendMessage` call — the Bot API's identifier for "the target message thread (topic) of a forum", and the only way a bot can post into a specific topic rather than General. Both numbers are the ones in the topic's own link: `t.me/c/2173777783/924584` → `-1002173777783_924584` (the chat id is the link's first number prefixed with `-100`).

Notes:

- Only a **numeric** chat id may carry a topic suffix — usernames may contain underscores themselves (`@my_group_2`), so those are never split.
- The suffix is sent *only* when configured: Telegram answers `400 Bad Request: message thread not found` if a `message_thread_id` is passed for a chat that has no such topic.
- Each chat gets its own Bot API call, and one failing chat (bot kicked, topic deleted) is logged without stopping the others; `send_message()` returns `False` if any of them failed.
- Whitespace and empty entries are ignored, and a chat listed twice is only notified once.
- An empty `TELEGRAM_LOG_CHAT_ID` still falls back to `TELEGRAM_WORKER_LOG_CHAT_IDS`, list and topics included.
