# cTrader Open API demo

This module targets a dedicated **demo hedging account**. It rejects live
accounts. The optional [FTMO entry guard](ftmo.md) preserves the existing lot calculation.
Validate on demo before relying on server behavior. A successful simulated test
does not establish that a particular broker supports each order field.

## Prerequisites and identity

Register an app with Spotware and configure a redirect URI you control. See
[application authorization](https://help.ctrader.com/open-api/account-authentication/)
and the [account ID FAQ](https://help.ctrader.com/open-api/faq/).

Set **MARKET_TYPE=ctrader** in .env, fill in config/account.toml and run `make config GATEWAY=ctrader`. Fill the `[ctrader]` table with `client_id`,
`client_secret`, `redirect_uri`, numeric `account_id` (the Open API
`ctidTraderAccountId`), numeric `login` (the displayed `traderLogin`),
`env = "demo"`, a display `name` and a private `token_file`. The corresponding
environment keys use the `CTRADER_` prefix and uppercase field names. Keep
the grant file separate from the TOML, database and other workers.

The Worker uses `FOREX-CTRADER-<account_id>` for SYSTEM and the bare account ID
with gateway `CTRADER` for ADMIN targeting and TRADE. Confirm that the Broker
accepts that identity, provisions a dedicated NATS key and returns the strategy
magic map. A Broker limited to MT5 and BINANCE cannot complete this handshake.
The following checks work independently of NATS.

## Authorize and verify

For the container, run these commands with the service stopped.

```sh
docker compose build ctrader
docker compose run --rm --no-deps ctrader python -m worker.gateways.forex.ctrader.cli ctrader-auth
docker compose run --rm --no-deps ctrader python -m worker.gateways.forex.ctrader.cli ctrader-check
```

For a local host use `make ctrader-auth` and `make ctrader-check`. Follow the
printed URL, grant trading scope only for the selected demo account and paste the
short-lived code into the hidden prompt. Never put a token or authorization code
in the command line. The check verifies the account, reads equity and lists the
number of positions without sending a trading request. The worker acquires an
exclusive token lock, renews the grant within seven days of expiry, saves the
new pair atomically and authenticates again. If the grant is revoked or the
process stops after remote rotation but before the local write, repeat authorization.

After completing the Broker setup, configure the NATS and Telegram tables.
Starting `docker compose up -d ctrader` enables **demo trading**. Check
`docker compose ps` for readiness. Never run both local and container listeners
for an account.

## Execution and verification

- One [JSON WebSocket](https://help.ctrader.com/open-api/proxies-endpoints/)
  connects to the demo endpoint over TLS. Only the configured account is
  authorized. Startup requires trade scope, the matching login and ID, a demo
  flag, full access, hedging and no limited-risk requirement.
- Symbol lookup removes a slash and ignores case. Ambiguous names and suffix
  guesses are rejected. The gateway derives each lot from the symbol's
  `lotSize` and converts integer hundredths of units to lots. Entries need
  fresh bid and ask data. Non-account quote currencies require a conversion
  chain. Percentage stop distances and prices beyond five decimals are
  unsupported. The server enforces session hours. The client checks symbol
  mode, short permission and holidays.
- Equity uses the server balance and an on-demand [net unrealized PnL snapshot](https://help.ctrader.com/open-api/profit-loss-calculation/)
  with matching open position IDs. Margin estimates feed the existing FOREX
  preflight. The template leaves the same risk settings available as MT5.
- The label is `qte:<magic>`, the comment carries the signal cycle ID and
  the ticket is `positionId`. MARKET orders require a relative SL and carry
  the selected TP when supplied. A fill can require an amendment to the exact
  levels. If that fails, inspect the server stops immediately. An acknowledged
  order alone is insufficient evidence of a fill.
- A lost reply or an incomplete fill leaves the trade outcome uncertain.
  The adapter never retries a submitted order. Existing pending-exit handling
  checks live state before retrying full exits. Verify ambiguous partial closes
  against platform history before further action.
  Reconciliation matches stable position IDs and can import a late fill with
  its label and comment. Check unresolved attempts by ticket on the platform.
- Streamed full closes update SQLite through the same handler as terminal
  closes. CDC publishes the resulting row. When the stream misses a close,
  reconciliation can recover the closed status without the precise reason.

Before using signals, verify token rotation and disconnect recovery on the demo
server. Then verify LONG, SHORT, TP1 with TP preservation, full exits, server
SL/TP, partial fills and a restart with an open demo position. Check IDs, lots,
protection prices and realized PnL against the cTrader UI. Any FLAT exercise
requires separate confirmation of the exact demo target.
