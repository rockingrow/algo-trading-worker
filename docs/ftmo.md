# FTMO 2-Step Swing on MT5 or cTrader demo

The Worker enforces operator-selected limits. Check the account order form
and [FTMO objectives](https://ftmo.com/en/trading-objectives/) before deployment.
The per-entry 1% rule and the selectable daily denominator are local policy.
Neither is a statement of the account's contractual daily percentage.

## Configure one account

Start with the [shared configuration](configuration.md). Keep one deployment
and database per account. Prepare a backup before migrating an existing Worker.

1. Create .env from .env.example and select exactly one gateway. This example
   uses Windows MT5. Use MARKET_TYPE=ctrader for the demo container.

```dotenv
MARKET_TYPE=mt5
USE_ACCOUNT_EQUITY=false
RISK_PERCENTAGE=0.5
USE_CUSTOM_RISK_PERCENTAGE=false
```

2. Run **make config ACCOUNT=1** if config/account.toml does not exist. Set
   the real capital declared by the administrator, the account currency and the
   fixed allocation. The Worker never updates this file on fills or restarts.

```toml
capital = 100000
capital_currency = "USD"
balance = 20000
```

3. Use **make config GATEWAY=mt5** or **make config GATEWAY=ctrader** and
   complete the selected credentials. Keep these keys above all tables in
   configs/mt5.toml or configs/ctrader.toml.

```toml
prop_enabled = true
prop_firm = "ftmo"
```

4. Run **make config PROP=ftmo** once. Configure the matching section in
   configs/props/ftmo.toml. The section name is the gateway file stem.
   Replace these examples with the verified ID, currency, daily percentage
   and MT5 server clock. A percentage of 3.0 means 3%, never 0.03%.

```toml
firm = "ftmo"

[mt5]
preset = "2step-swing"
account_id = "FOREX-MT5-12345"
max_daily_loss = 3.0
currency = "USD"
mt5_utc_offset_minutes = 120  # Example only. Verify the actual MT5 clock.

[ctrader]
preset = "2step-swing"
account_id = "FOREX-CTRADER-98765"
max_daily_loss = 3.0
currency = "USD"
```

For MT5, compare the fresh tick epoch with UTC and confirm the same offset in
[deal history](https://www.mql5.com/en/docs/python_metatrader5/mt5historydealsget_py).
Recheck after clock changes. Use a dedicated hedging terminal with Algo Trading
permitted, the correct server and login, and an explicit terminal path.
For cTrader use the Open API account ID and the separate displayed login.
Complete [demo setup](ctrader.md).

## Verify startup without trading

| Deployment | Offline check |
| --- | --- |
| Windows | `make preflight` |
| Named Windows profile | `make preflight GATEWAY=mt5 NAME=example` |
| Docker cTrader | `docker compose build ctrader` then `docker compose run --rm --no-deps ctrader python -m scripts.config --check` |

The scripts.config command defaults to validation. The service uses the same
preflight during settings load before opening SQLite, NATS or a trading session.
An invalid profile or unsafe declared risk prints **!!! ERROR / WARNING !!!
WORKER STARTUP BLOCKED** on stderr and exits with code **2**. Inspect stderr
or docker compose logs. No notification service is needed. The gateway generator
also validates a protected candidate before writing it. With protection off the
Worker does not read a fund file.

| USE_ACCOUNT_EQUITY | Volume and daily base | Strict single-order ceiling |
| --- | --- | --- |
| false or omitted | Fixed balance from config/account.toml | 1% of capital, calculated at startup |
| true | Current equity read from the gateway | 1% of current equity |

The startup check compares base × RISK_PERCENTAGE / 100 against both the order
ceiling and base × max_daily_loss / 100. In equity mode both checks reduce to
percentages without a platform connection. The guard checks actual money risk
again using fresh equity before submission. Equality blocks in both cases.
Startup also converts capital to the 90% total equity floor and the 90.5%
entry cutoff. The runtime guard uses those fixed cash thresholds.

In the example above, the declared loss is 100 USD, the order ceiling is
1,000 USD and the daily budget is 600 USD. At 5% risk on the same allocation,
startup refuses the estimated 1,000 USD stop. A passing configuration alone
cannot authorize an entry. The selected risk, actual lot, contract minimum,
effective stop and available headroom still matter.

Start the intended service only after verification with **make start** on
Windows or **docker compose up -d --build ctrader** in Docker. Check /readyz
for the Broker ACK, NATS listener, FOREX magic map and platform readiness.

## Entry checks and recovery

The FOREX executor checks before entry handling and again against the final
lot and effective stop. It rejects an entry with no signal ID, unresolved
earlier entry, missing stop, pending order, missing margin, stale quote,
inconsistent history or a position without a stop. Exposure includes positions
outside the strategy map. A new entry cannot force-close a stale position in
this mode. Existing exit signals, TP1 handling and stop management retain
their existing behavior. The FTMO guard never initiates a close.

- The day starts at midnight in Europe/Prague, including the 23- and 25-hour
  days. The Worker reconstructs the midnight balance from current balance
  and the day's realized changes on each check, including after restarts.
  Cash adjustments, incomplete history and an inconsistent reconstruction
  block entries. Compare the reconstructed day with account history after
  downtime. Check the clock and time synchronization on both hosts.
- Daily allowance is the selected base times max_daily_loss / 100. Remaining
  headroom is the smaller of equity minus the total floor and the daily
  allowance plus equity minus the larger of the Prague opening balance and
  current platform balance. The latter check protects the next rollover.
  Floating PnL is already in equity. Never add it a second time.
- Add only the loss from each current executable close price to its SL and
  the loss from the adverse entry quote to the new stop. Deduct 0.7% of
  those losses for conversion and 0.3% of the selected base for execution.
  Reject when the result reaches the available headroom. Entries also stop at
  9.5% total drawdown or 200 open positions.
- With the example's 600 USD daily budget, a 100 USD realized loss and 50 USD
  floating loss leave 450 USD. If another 200 USD can be lost on open stops,
  a new 200 USD stop needs 462.80 USD including reserves. Reject it. A 100 USD
  new stop needs 362.10 USD and passes this check if the total floor permits.
- Entries stop during the final 15 seconds of a Prague day and when a risk
  snapshot takes over 15 seconds. MT5 checks terminal and account permission,
  identity, hedge mode and server clock. cTrader checks a demo account and
  uses complete [deal history and PnL](https://github.com/spotware/openapi-proto-messages/blob/main/OpenApiMessages.proto).
- If a previous entry still has status `ATTEMPTING`, compare tickets and
  server history with the SQLite attempt before any repair. A late fill
  imported by reconciliation does not itself prove the original attempt's
  outcome. Restarting cannot clear the block. Never delete the database to
  clear a warning.

## Deployment boundaries

Before switching listeners, confirm that the exact account has one Worker,
a private management destination, matching open tickets, an intact SQLite
backup and the intended Broker mapping. Verify the daily baseline, lot sizes,
fees and stop prices on the demo platform before relying on the deployment.
Check unreceived exits after outages beyond the Broker replay window.

This guard makes decisions at entry time. It cannot prevent gaps, slippage,
external orders, funding events or losses while disconnected. It does not
automate news calendars, market breaks, correlated exposure, account-wide
request quotas, profit targets or cross-account policy. Review the applicable
[trading restrictions](https://ftmo.com/en/forbidden-trading-practices/) before use.
