import math
import os
import re
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Annotated, Any, Literal, Optional

from dotenv import dotenv_values
from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from worker.config_files import config_path, read_toml
from worker.gateways.registry import MODULES


class MarketTypeEnum(str, Enum):
  """Supported trading market types."""

  FOREX = "FOREX"
  CRYPTO = "CRYPTO"


class CryptoExchangeEnum(str, Enum):
  """Supported crypto centralized exchanges (CEX).

  The factory in :mod:`worker.gateways.crypto.factory` maps each member to a concrete
  gateway implementation, so adding an exchange means adding a member here and a
  gateway — no call site changes.
  """

  BINANCE = "BINANCE"


class ForexPlatformEnum(str, Enum):
  """Supported FOREX trading platforms.

  The factory in :mod:`worker.gateways.forex.factory` maps each member to a concrete
  :class:`~worker.gateways.forex.base.BasePlatformGateway`, so adding a platform
  (e.g. MT6) means adding a member here and a gateway — no call site changes.
  """

  MT5 = "MT5"
  CTRADER = "CTRADER"


WATCHDOG_INTERVAL = 10  # seconds
# Maximum age (seconds, against the signal's own timestamp) a signal replayed in
# the WORKER_CONNECTED_ACK may still be executed at. Older replays are dropped so
# the worker never fires a stale entry/exit fill hours after the market moved.
# See BaseSignalProcessor._apply_retry_signals.
MAX_RETRY_TIMEOUT = 60  # seconds
MT5_HEALTH_INTERVAL = 15  # seconds between MT5 connection health checks
# The FOREX market is closed from Friday 22:00 UTC to Sunday 22:00 UTC, when the
# broker's trade server is offline for its weekly maintenance. A disconnect
# during this window is expected — not a crash — so hammering the server with the
# weekday relaunch/reconnect storm only floods the logs and Telegram. While the
# market is closed the health loop backs off to this slower cadence.
MT5_HEALTH_INTERVAL_WEEKEND = 15 * 60  # seconds between health checks while closed
# Boundaries of the weekend-closed window, in UTC. These are the New-York-close
# times (17:00 ET) in winter; during northern-hemisphere summer (DST) the market
# opens/closes an hour earlier, so set both to 21 if your broker follows it.
MARKET_CLOSE_HOUR_UTC = 22  # Friday: market closed at/after this UTC hour
MARKET_OPEN_HOUR_UTC = 22  # Sunday: market open at/after this UTC hour


def is_market_closed(now: Optional[datetime] = None) -> bool:
  """True if `now` falls in the FOREX weekend-closed window (UTC).

  The window runs Friday ``MARKET_CLOSE_HOUR_UTC``:00 → Sunday
  ``MARKET_OPEN_HOUR_UTC``:00 UTC — the broker's weekly maintenance, when the
  trade server is offline and MT5 legitimately reports "disconnected". Callers
  use it to close/park the MT5 connection instead of hammering an unreachable
  server. A naive ``now`` is treated as UTC.
  """
  if now is None:
    moment = datetime.now(timezone.utc)
  elif now.tzinfo is None:
    moment = now.replace(tzinfo=timezone.utc)
  else:
    moment = now.astimezone(timezone.utc)

  weekday = moment.weekday()  # Mon=0 … Fri=4, Sat=5, Sun=6
  if weekday == 4:  # Friday — closed once the close hour passes
    return moment.hour >= MARKET_CLOSE_HOUR_UTC
  if weekday == 5:  # Saturday — closed all day
    return True
  if weekday == 6:  # Sunday — closed until the open hour
    return moment.hour < MARKET_OPEN_HOUR_UTC
  return False


# Every settings group below is its own ``BaseSettings`` so it reads the same
# flat environment variables the app has always used (kept via each field's
# ``validation_alias``), while grouping related settings under one nested object
# on the main :class:`Settings`. ``serialization_alias`` keeps ``model_dump``
# emitting the original flat keys, so :meth:`Settings.flat_dump` reproduces the
# exact legacy ``settings_dict`` every downstream consumer already expects.
#
# A refused setting is reported without its input: the text is printed at
# startup, and for a check on a whole group pydantic would quote every value it
# read from .env, secrets included.
_GROUP_CONFIG = SettingsConfigDict(
  env_file=".env",
  env_file_encoding="utf-8",
  extra="ignore",
  hide_input_in_errors=True,
)


def _req(env: str, dump: str, **kwargs) -> Any:
  """A required group field: read from env var *env*, dumped as key *dump*."""
  return Field(validation_alias=AliasChoices(env), serialization_alias=dump, **kwargs)


def _opt(default: Any, env: str, dump: str, **kwargs) -> Any:
  """An optional group field with *default*: env var *env*, dump key *dump*."""
  return Field(
    default, validation_alias=AliasChoices(env), serialization_alias=dump, **kwargs
  )


#: Order the settings groups are flattened in by :meth:`Settings.flat_dump`
#: (no key clashes — every ``serialization_alias`` is unique across groups).
_FLAT_GROUPS = (
  "logging",
  "nats",
  "forex",
  "prop",
  "ctrader",
  "crypto",
  "strategy",
  "risk",
  "telegram",
  "database",
  "web",
)


class LoggingSettings(BaseSettings):
  """Logging / notification verbosity."""

  model_config = _GROUP_CONFIG

  notification_mode: str = _opt(
    "VERBOSE", "NOTIFICATION_MODE", "notification_mode"
  )  # VERBOSE, SILENT, or ERROR
  level: str = _opt("INFO", "LOG_LEVEL", "log_level")


class NatsSettings(BaseSettings):
  """NATS connection: the address and the login the broker's operator hands out.

  Which strategies this worker trades is not here. The operator picks them on the
  broker, and can change them while the worker runs.
  """

  model_config = _GROUP_CONFIG

  url: str = _req("NATS_URL", "nats_url")
  # The worker's name on the broker, also a token in its NATS subjects.
  user: str = _req("NATS_USER", "nats_user")
  token: SecretStr = _req("NATS_TOKEN", "nats_token")

  @model_validator(mode="after")
  def _validate_login(self):
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{1,31}", self.user):
      raise ValueError(
        "NATS_USER must be the worker name the broker's operator gave you "
        "(a-z, 0-9, _ and -). A worker no longer connects with a shared token."
      )
    if not self.token.get_secret_value():
      raise ValueError(
        "NATS_TOKEN must be the key the broker's operator gave you with NATS_USER."
      )
    return self


class ForexSettings(BaseSettings):
  """MT5 / FOREX platform credentials.

  Required only when ``MARKET_TYPE == FOREX``; every field is optional at the
  group level so a pure CRYPTO deployment never has to set them (and the MT5 /
  MetaTrader5 stack is never initialized). The main-model validator enforces the
  required subset for a FOREX deployment.
  """

  model_config = _GROUP_CONFIG

  platform: ForexPlatformEnum = _opt(
    ForexPlatformEnum.MT5, "FOREX_PLATFORM", "forex_platform"
  )
  server: Optional[str] = _opt(None, "MT5_SERVER", "mt5_server")
  login: Optional[int] = _opt(None, "MT5_LOGIN", "mt5_login")
  password: Optional[SecretStr] = _opt(None, "MT5_PASSWORD", "mt5_password")
  path: Optional[str] = _opt(None, "MT5_PATH", "mt5_path")
  name: Optional[str] = _opt(None, "MT5_NAME", "mt5_name")
  # FOREX is the only market that can genuinely hold several *independent*
  # positions on one symbol: every strategy trades under its own magic number
  # (``strategy_magic_map``), so the platform keeps their tickets, SL/TP and
  # closes fully isolated. Set to True to let a second strategy enter a symbol
  # another strategy already holds. The one-active-position-per-(strategy,
  # symbol) rule still applies — a strategy re-entering its own symbol replaces
  # its existing position, it never stacks a second one.
  # Default False keeps the conservative one-strategy-per-symbol behaviour.
  # Requires a hedging-enabled account: on a netting account the broker merges
  # both strategies into a single net position and the isolation is lost.
  allow_multi_strategy_per_symbol: bool = _opt(
    False,
    "FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL",
    "forex_allow_multi_strategy_per_symbol",
  )
  # Several *signals* of the same strategy living on one symbol at the same
  # time. Each incoming signal carries its own ``signal_uxid``, which becomes
  # the third component of the position key (symbol + strategy + signal_uxid),
  # so a second signal opens its own ticket instead of replacing the first
  # one's. The exposure cap (MAX_OPEN_ORDERS) is unchanged: it still counts
  # every active position on the account, whatever strategy, symbol or signal
  # holds it, so five concurrent signals on one symbol fill the same five slots
  # as five signals on five symbols.
  # Default False keeps the one-position-per-(strategy, symbol) behaviour.
  # Requires a hedging account (FOREX_HEDGE_MODE) — a netting account merges
  # every ticket on a symbol into one net position and the isolation is lost.
  allow_multi_positions_per_symbol: bool = _opt(
    False,
    "FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL",
    "forex_allow_multi_positions_per_symbol",
  )
  # Declares that this account is expected to be in hedging mode. Checked once,
  # at broker connect: if the account reports anything else (or does not report
  # a margin mode at all), the worker refuses to start rather than trade with
  # the isolation its position key assumes. See
  # ``ForexSignalProcessor._enforce_hedge_mode``.
  hedge_mode: bool = _opt(False, "FOREX_HEDGE_MODE", "forex_hedge_mode")
  # Largest multiple of the intended risk an entry may carry. The broker's
  # minimum lot is a floor sizing cannot go under, so on a small account an entry
  # can risk many times RISK_PERCENTAGE; past this ratio it is rejected instead
  # of placed (see ``ForexExecutor.entry_risk_rejection``). 0 (default) disables
  # the check, so an existing worker trades as before until it is set.
  max_risk_ratio: float = _opt(0.0, "FOREX_MAX_RISK_RATIO", "forex_max_risk_ratio")
  # Keep the platform connection up over the FOREX weekend window (see
  # :func:`is_market_closed`) for an account that trades 24/7 instruments such as
  # BTCUSD: the window is then handled like any weekday. Default False parks the
  # connection, which suits an account whose trade server goes offline.
  weekend_trading: bool = _opt(False, "FOREX_WEEKEND_TRADING", "forex_weekend_trading")

  @field_validator("max_risk_ratio")
  @classmethod
  def validate_max_risk_ratio(cls, v: float) -> float:
    """Accept 0 (off) or a finite ratio of at least 1.

    Below 1 an entry sized exactly as intended would be rejected, so the value is
    a mistake (a percentage, most likely) and not a tight limit.
    """
    if v != 0 and not (math.isfinite(v) and v >= 1):
      raise ValueError(
        "FOREX_MAX_RISK_RATIO must be 0 (disabled) or at least 1: it is a "
        "multiple of the intended risk, e.g. 1.5."
      )
    return v


class PropSettings(BaseSettings):
  """Select a risk profile separately from the gateway credentials."""

  model_config = _GROUP_CONFIG

  enabled: bool = _opt(False, "PROP_ENABLED", "prop_enabled")
  firm: str = _opt("", "PROP_FIRM", "prop_firm")


class CTraderSettings(BaseSettings):
  """Demo credentials. An OAuth token is kept outside of deployment config."""

  model_config = _GROUP_CONFIG

  client_id: Optional[str] = _opt(None, "CTRADER_CLIENT_ID", "ctrader_client_id")
  client_secret: Optional[SecretStr] = _opt(
    None, "CTRADER_CLIENT_SECRET", "ctrader_client_secret"
  )
  account_id: Optional[int] = _opt(
    None, "CTRADER_ACCOUNT_ID", "ctrader_account_id", gt=0
  )
  login: Optional[int] = _opt(None, "CTRADER_LOGIN", "ctrader_login", gt=0)
  env: Literal["demo"] = _opt("demo", "CTRADER_ENV", "ctrader_env")
  name: Optional[str] = _opt(None, "CTRADER_NAME", "ctrader_name")
  redirect_uri: Optional[str] = _opt(
    None, "CTRADER_REDIRECT_URI", "ctrader_redirect_uri"
  )
  token_file: str = _opt(
    "data/ctrader.token.json", "CTRADER_TOKEN_FILE", "ctrader_token_file", min_length=1
  )


class CryptoSettings(BaseSettings):
  """Crypto CEX credentials + behaviour. Required only when ``MARKET_TYPE == CRYPTO``."""

  model_config = _GROUP_CONFIG

  exchange: CryptoExchangeEnum = _opt(
    CryptoExchangeEnum.BINANCE, "CRYPTO_EXCHANGE", "crypto_exchange"
  )
  quote_asset: str = _opt(
    "USDT", "CRYPTO_QUOTE_ASSET", "crypto_quote_asset"
  )  # quote currency appended to bare symbols
  api_key: Optional[SecretStr] = _opt(None, "CRYPTO_API_KEY", "crypto_api_key")
  api_secret: Optional[SecretStr] = _opt(None, "CRYPTO_API_SECRET", "crypto_api_secret")
  account_id: Optional[str] = _opt(None, "CRYPTO_ACCOUNT_ID", "crypto_account_id")
  testnet: bool = _opt(False, "CRYPTO_TESTNET", "crypto_testnet")
  # Desired exchange position mode, enforced at startup: the gateway calls the
  # exchange after connect() to switch the account into this mode (True = Hedge,
  # False = One-way), so the account setting always matches the worker's payload
  # convention. True = Hedge (default): every order must carry an explicit
  # positionSide (LONG/SHORT). False = One-way: the account nets BUY/SELL into a
  # single position per symbol and the exchange infers direction from `side`
  # alone. A stale account setting is what produces Binance error -4061 ("Order's
  # position side does not match user's setting.") — this flag makes the worker
  # reconcile it rather than the operator flipping it by hand.
  hedge_mode: bool = _opt(True, "CRYPTO_HEDGE_MODE", "crypto_hedge_mode")
  # Binance USDⓈ-M futures use netting mode: all strategies on the same symbol
  # share one net position, so a second strategy opening on that symbol will
  # merge positions at the exchange level.  Set to True only if you deliberately
  # run multiple strategies on the same symbol and understand the implications.
  # NOTE: this worker only ever tracks one net position per symbol regardless of
  # hedge_mode — it does not manage simultaneous LONG and SHORT positions on the
  # same symbol even when the account is in Hedge mode.
  allow_multi_strategy_per_symbol: bool = _opt(
    False,
    "CRYPTO_ALLOW_MULTI_STRATEGY_PER_SYMBOL",
    "crypto_allow_multi_strategy_per_symbol",
  )
  # Symbols whose leverage must be initialised at worker startup. The
  # LeverageInitJob walks this list once after gateway.connect() succeeds and
  # sets each symbol's leverage to min(exchange_max, MAX_LEVERAGE_CAP). Empty
  # list (default) skips the init entirely. Comma-separated raw signal symbols
  # — they are resolved through the executor's symbol resolver, so the .env
  # form mirrors how upstream signals address the symbol (e.g. "BTCUSD,ETHUSD").
  # NoDecode: read the env var as a raw string and let parse_leverage_init_symbols
  # split it — otherwise pydantic-settings JSON-decodes the dotenv value first and
  # a plain "BTCUSD,ETHUSD" (not valid JSON) raises a SettingsError on startup.
  leverage_init_symbols: Annotated[list[str], NoDecode] = _opt(
    [], "CRYPTO_LEVERAGE_INIT_SYMBOLS", "crypto_leverage_init_symbols"
  )
  # Upper bound applied by LeverageInitJob. If the symbol's exchange-side max
  # leverage is below this, the lower value is used (sub-account caps are
  # honoured automatically); if it is at or above, this cap wins.
  max_leverage_cap: int = _opt(10, "MAX_LEVERAGE_CAP", "max_leverage_cap")
  # Last-resort floor for LeverageInitJob: if a symbol is rejected with -4421
  # (account-level cap) but the gateway cannot parse the real ceiling out of the
  # error message — e.g. Binance reworded it and the regex no longer matches —
  # it retries once at min(min_leverage_cap, target) instead of leaving the
  # symbol at its dangerous default. Set to the lowest leverage you know your
  # sub-accounts can take (5x on Binance); if an account is restricted below
  # this, the retry still fails and the symbol is logged for manual fixing.
  min_leverage_cap: int = _opt(5, "MIN_LEVERAGE_CAP", "min_leverage_cap")
  use_custom_leverage: bool = _opt(
    False, "USE_CUSTOM_LEVERAGE", "use_custom_leverage"
  )  # If true, force use custom leverage instead of broker crypto leverage initialization

  @field_validator("leverage_init_symbols", mode="before")
  @classmethod
  def parse_leverage_init_symbols(cls, v):
    if isinstance(v, list):
      return [s for s in (str(i).strip() for i in v) if s]
    if isinstance(v, str):
      return [s for s in (i.strip() for i in v.split(",")) if s]
    return v


class StrategySettings(BaseSettings):
  """Per-strategy execution configuration."""

  model_config = _GROUP_CONFIG

  slippage_deviation: int = _opt(100, "SLIPPAGE_DEVIATION", "slippage_deviation")
  # Staleness guard (worker.gateways.guard.stale_signal_rejection). Entries are
  # market orders, so they fill at the live quote, never at the price the signal
  # was built on. These bound how far the market may have moved before the entry
  # is rejected instead of placed. An entry whose live quote has already passed
  # the signal's own tp2 or sl is always rejected, with no threshold to tune.
  #
  # Drift measured as a percentage of the signal's entry-to-SL distance ("R").
  # Preferred over a raw price percentage because it is self-normalizing: 50%
  # means the same thing on BTCUSDT at 100,000 as on EURUSD at 1.08, and it
  # tightens automatically for a tight-stop signal. 0 disables the check.
  max_entry_drift_r_percent: float = _opt(
    50.0, "MAX_ENTRY_DRIFT_R_PERCENT", "max_entry_drift_r_percent"
  )
  # Fallback for a signal carrying no SL, where there is no risk distance to
  # measure against: drift as a plain percentage of the signal price. 0 disables.
  max_entry_drift_percent: float = _opt(
    0.5, "MAX_ENTRY_DRIFT_PERCENT", "max_entry_drift_percent"
  )
  # Per-strategy MT5 magic numbers. The broker now owns this mapping and pushes it
  # on connect in the WORKER_CONNECTED_ACK (``strategy_magic_map``), scoped to the
  # strategies this worker subscribes to — BaseSignalProcessor.
  # _apply_strategy_magic_map overwrites this key in the live settings dict on
  # receipt. The ``STRATEGY_MAGIC_MAP`` env var is kept only as an offline/legacy
  # fallback default (empty by default); a broker push replaces it.
  magic_map: dict[str, int] = _opt({}, "STRATEGY_MAGIC_MAP", "strategy_magic_map")
  use_custom_position_tp1_percent: bool = _opt(
    False, "USE_CUSTOM_POSITION_TP1_PERCENT", "use_custom_position_tp1_percent"
  )  # If true, use custom TP1 percentage instead of signal's tp1_percent
  position_tp1_percent: Optional[float] = _opt(
    50, "POSITION_TP1_PERCENT", "position_tp1_percent"
  )  # Only defined if you want custom TP1 percentage, otherwise default is tp1_percent in signal
  # When True, TP1 partial-closes and then moves the stop to breakeven (entry).
  # When False, TP1 only partial-closes and leaves the original entry SL
  # untouched, so the runner keeps its initial protection.
  tp1_move_sl_to_breakeven: Optional[bool] = _opt(
    None, "TP1_MOVE_SL_TO_BREAKEVEN", "tp1_move_sl_to_breakeven"
  )  # Only defined if you want to move SL to breakeven when TP1 is hit, otherwise default is move_sl_to_be in signal


class RiskSettings(BaseSettings):
  """Initial capital + risk management."""

  model_config = _GROUP_CONFIG

  capital: float = _opt(1000, "CAPITAL", "capital")
  balance: Optional[float] = _opt(None, "BALANCE", "balance")
  capital_currency: str = _opt("USD", "CAPITAL_CURRENCY", "capital_currency")
  volume_decision_enabled: bool = _opt(
    True, "VOLUME_DECISION_ENABLED", "volume_decision_enabled"
  )
  use_custom_risk_percentage: bool = _opt(
    False, "USE_CUSTOM_RISK_PERCENTAGE", "use_custom_risk_percentage"
  )  # If true, use custom risk percentage instead of signal's risk percentage
  risk_percentage: float = _opt(
    2.0, "RISK_PERCENTAGE", "risk_percentage"
  )  # Risk 2% of capital per trade
  use_account_equity: Optional[bool] = _opt(
    None, "USE_ACCOUNT_EQUITY", "use_account_equity"
  )  # With account.toml, false always sizes from balance and true from live equity.
  # Maximum number of concurrently open orders (OPENED/TP1 positions) this worker
  # may hold. A new entry (LONG/SHORT) that would exceed the cap is not sent to the
  # broker: it is recorded with status REJECTED, reported to the broker on the TRADE
  # subject (also REJECTED) and notified — but no order is placed. A re-entry/scale-in
  # on a symbol the strategy already holds replaces that position rather than opening
  # a new slot, so it never counts against the cap. 0 disables the limit.
  #
  # **Owned by the broker, not by .env.** The value in force comes from the
  # account's ``max_open_orders`` setting, which the broker resolves (the
  # account's own value, else its broker-wide default) and sends in the
  # ``settings`` block of every WORKER_CONNECTED_ACK, plus a SYSTEM
  # WORKER_SETTINGS_UPDATE when it changes mid-session. This field is therefore
  # deliberately **not** read from an env var — there is no MAX_OPEN_ORDERS to
  # set, and a stale one on a host could not win over the broker anyway. It
  # survives only as the backfill for the window before the first handshake, and
  # for a broker too old to send the field at all; the setting still flows into
  # the child process through ``flat_dump``, which is where the guard reads it.
  #
  # The validation_alias is a name nothing sets, and that is its whole job: with
  # no alias at all, pydantic-settings falls back to matching the *field name*
  # case-insensitively, so a stale MAX_OPEN_ORDERS left behind in a host's .env
  # would quietly come back and silently cap a worker below what the broker
  # told it. There is no env var for this value.
  max_open_orders: int = Field(
    5,
    validation_alias="max_open_orders_broker_owned",
    serialization_alias="max_open_orders",
  )


class TelegramSettings(BaseSettings):
  """Telegram notification + error-log hook."""

  model_config = _GROUP_CONFIG

  enabled: bool = _req("TELEGRAM_ENABLED", "telegram_enabled")
  bot_token: SecretStr = _req("TELEGRAM_BOT_TOKEN", "telegram_bot_token")
  # Every chat id in this group — chat_id, chat_channel_id and log_chat_id
  # below — is resolved through ``notification_service.parse_chat_targets``, so
  # each accepts a comma-separated list of chats, and any entry may address a
  # topic inside a supergroup that has Topics enabled by suffixing the topic
  # id: ``-1002173777783_924584`` sends with ``message_thread_id`` so the
  # message lands in that topic instead of General.
  chat_id: str = _req(
    "TELEGRAM_WORKER_LOG_CHAT_IDS", "telegram_chat_id"
  )  # management: NATS events, service start/stop, MT5 health
  # NoDecode (see crypto leverage_init_symbols): the documented unquoted
  # comma-separated form (-100123,-100987) is not valid JSON, so let
  # parse_channel_ids split the raw string instead of pydantic JSON-decoding it.
  chat_channel_id: Annotated[list[str], NoDecode] = _opt(
    [], "TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS", "telegram_chat_channel_id"
  )  # signals: order fills/failures, terminal closes

  # One message per trade cycle in the channel above, edited in place as the
  # trade progresses, instead of one message per action. Turn off to go back to
  # a separate message per fill/failure/close. Signals that carry no
  # ``signal_uxid`` fall back to per-action messages either way — there is no
  # cycle to group them by.
  cycle_enabled: bool = _opt(True, "TELEGRAM_CYCLE_ENABLED", "telegram_cycle_enabled")

  # Display timezone for the timestamps in that message, as a UTC offset in
  # hours: ``7`` renders UTC+7, ``-4`` UTC-4, ``5.5`` UTC+5:30. Timestamps are
  # stored in UTC and only their rendering changes; the offset is printed beside
  # every time, so an operator reading the message never has to guess which zone
  # it is in — and can line it up with the broker's own report.
  message_timezone: float = _opt(
    0.0, "TELEGRAM_MESSAGE_TIMEZONE", "telegram_message_timezone"
  )

  # ── Telegram error-log hook ──────────────────────────────────────
  # When enabled (and enabled is true), log records at ERROR level or above are
  # forwarded to Telegram. The dedicated log bot/chat is kept separate from the
  # main bot so an outage/ban on one never affects the other; both fall back to
  # bot_token / chat_id when left empty.
  log_errors_enabled: bool = _opt(
    False, "TELEGRAM_LOG_ERRORS_ENABLED", "telegram_log_errors_enabled"
  )
  log_dedup_window: int = _opt(
    60, "TELEGRAM_LOG_DEDUP_WINDOW", "telegram_log_dedup_window"
  )  # seconds — suppress identical messages
  log_chat_id: str = _opt("", "TELEGRAM_LOG_CHAT_ID", "telegram_log_chat_id")
  log_bot_token: Optional[SecretStr] = _opt(
    None, "TELEGRAM_LOG_BOT_TOKEN", "telegram_log_bot_token"
  )

  @field_validator("chat_channel_id", mode="before")
  @classmethod
  def parse_channel_ids(cls, v):
    if isinstance(v, list):
      return [i for i in v if i]
    if isinstance(v, str):
      return [i.strip() for i in v.split(",") if i.strip()]
    if isinstance(v, int):
      return [str(v)]
    return v


class DatabaseSettings(BaseSettings):
  """Local SQLite store."""

  model_config = _GROUP_CONFIG

  file: str = _opt("worker_data.sqlite", "DB_FILE", "db_file")


class WebSettings(BaseSettings):
  """FastAPI / web server."""

  model_config = _GROUP_CONFIG

  host: str = _opt("0.0.0.0", "APP_HOST", "app_host")
  port: int = _opt(8000, "APP_PORT", "app_port")


class Settings(BaseSettings):
  """Application configuration loaded from environment variables and .env file.

  Related settings are grouped under nested ``<specific>Settings`` objects
  (``settings.nats.url``, ``settings.telegram.enabled``, …). Each group reads the
  same flat environment variables as before, and :meth:`flat_dump` reproduces the
  legacy flat ``settings_dict`` handed to worker subprocesses.
  """

  model_config = SettingsConfigDict(
    env_file=".env",
    env_file_encoding="utf-8",
    extra="ignore",
    hide_input_in_errors=True,
  )

  market_type: MarketTypeEnum = MarketTypeEnum.FOREX

  # Identify — derived in _validate_market_requirements as
  # "<market_type>-<gateway>-<MT5_LOGIN|CRYPTO_ACCOUNT_ID>" once the per-market
  # credentials are validated, so it is never read from .env and can't drift
  # from the credential it identifies.
  account_id: str = ""

  logging: LoggingSettings = Field(default_factory=LoggingSettings)
  nats: NatsSettings = Field(default_factory=NatsSettings)
  forex: ForexSettings = Field(default_factory=ForexSettings)
  prop: PropSettings = Field(default_factory=PropSettings)
  _verified_profile: dict = {}
  ctrader: CTraderSettings = Field(default_factory=CTraderSettings)
  crypto: CryptoSettings = Field(default_factory=CryptoSettings)
  strategy: StrategySettings = Field(default_factory=StrategySettings)
  risk: RiskSettings = Field(default_factory=RiskSettings)
  telegram: TelegramSettings = Field(default_factory=TelegramSettings)
  database: DatabaseSettings = Field(default_factory=DatabaseSettings)
  web: WebSettings = Field(default_factory=WebSettings)

  def __init__(self, _env_file=".env", **values):
    # Pydantic does not forward _env_file to nested BaseSettings factories.
    for group in _FLAT_GROUPS:
      if group not in values:
        values[group] = type(self).model_fields[group].annotation(_env_file=_env_file)
    super().__init__(_env_file=_env_file, **values)

  @model_validator(mode="after")
  def _validate_market_requirements(self):
    """Require only the credentials the selected market actually needs, then
    derive ``account_id`` from them.

    FOREX must not boot without MT5 credentials; CRYPTO must not boot without
    the selected exchange's API keys. This keeps each deployment from carrying
    (or initializing) the other market's dependencies. Once the required
    credential is confirmed present, ``account_id`` is set to
    "<market_type>-<gateway>-<identifying credential>" — MT5_LOGIN behind the
    forex platform for FOREX, CRYPTO_ACCOUNT_ID behind the exchange for CRYPTO
    — so it is always in sync and never configured by hand. The gateway segment
    lets the broker route/identify by exchange without a separate lookup.
    """
    if (
      self.market_type == MarketTypeEnum.FOREX
      and self.forex.platform == ForexPlatformEnum.CTRADER
    ):
      account = self.ctrader
      if not (
        account.account_id
        and account.login
        and account.client_id
        and account.client_secret
        and account.client_secret.get_secret_value()
      ):
        raise ValueError(
          "CTRADER requires account_id, login, client_id and client_secret"
        )
      self.account_id = f"FOREX-CTRADER-{account.account_id}"
    elif self.market_type == MarketTypeEnum.FOREX:
      missing = [
        name
        for name, value in (
          ("MT5_SERVER", self.forex.server),
          ("MT5_LOGIN", self.forex.login),
          ("MT5_PASSWORD", self.forex.password),
        )
        if not value
      ]
      if missing:
        raise ValueError(f"MARKET_TYPE=FOREX requires: {', '.join(missing)}")
      self.account_id = (
        f"{self.market_type.value}-{self.forex.platform.value}-{self.forex.login}"
      )
    elif self.market_type == MarketTypeEnum.CRYPTO:
      if self.crypto.exchange == CryptoExchangeEnum.BINANCE:
        missing = [
          name
          for name, value in (
            ("CRYPTO_QUOTE_ASSET", self.crypto.quote_asset),
            ("CRYPTO_API_KEY", self.crypto.api_key),
            ("CRYPTO_API_SECRET", self.crypto.api_secret),
            ("CRYPTO_ACCOUNT_ID", self.crypto.account_id),
          )
          if not value
        ]
        if missing:
          raise ValueError(
            f"MARKET_TYPE=CRYPTO (BINANCE) requires: {', '.join(missing)}"
          )
        self.account_id = f"{self.market_type.value}-{self.crypto.exchange.value}-{self.crypto.account_id}"
    return self

  @model_validator(mode="after")
  def _validate_multi_strategy_magics(self):
    """Reject duplicate magic numbers when multi-strategy-per-symbol is on.

    With the toggle enabled, the magic number is the *only* thing separating two
    strategies that share a symbol: `get_open_positions(symbol, strategy)`
    filters on it, so two strategies mapped to the same magic would see — and
    force-close, on the next entry — each other's positions. Elsewhere a
    duplicate magic is merely a misconfiguration; here it silently defeats the
    isolation the feature is built on, so it fails fast at startup instead.
    """
    if not (
      self.market_type == MarketTypeEnum.FOREX
      and self.forex.allow_multi_strategy_per_symbol
    ):
      return self
    seen: dict[int, str] = {}
    collisions: list[str] = []
    for strategy, magic in self.strategy.magic_map.items():
      if magic in seen:
        collisions.append(f"{seen[magic]} + {strategy} → {magic}")
      else:
        seen[magic] = strategy
    if collisions:
      raise ValueError(
        "FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL=true requires a unique magic "
        f"number per strategy in STRATEGY_MAGIC_MAP; duplicates: {'; '.join(collisions)}"
      )
    return self

  @model_validator(mode="after")
  def _validate_multi_positions_needs_hedging(self):
    """Reject FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL without FOREX_HEDGE_MODE.

    Several tickets of one strategy on one symbol only stay separate on a
    hedging account; on a netting account the broker merges them into a single
    net position, so the per-``signal_uxid`` rows the worker tracks would all
    point at the same merged volume and every exit but the first would fail.
    FOREX_HEDGE_MODE is what makes the worker verify the account at connect, so
    requiring it here turns a silent mis-execution into a startup error.
    """
    if not (
      self.market_type == MarketTypeEnum.FOREX
      and self.forex.allow_multi_positions_per_symbol
    ):
      return self
    if not self.forex.hedge_mode:
      raise ValueError(
        "FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL=true requires FOREX_HEDGE_MODE=true: "
        "multiple positions on one symbol are only isolated on a hedging account."
      )
    return self

  def flat_dump(self) -> dict:
    """Reproduce the legacy flat ``settings_dict`` (original flat keys, with
    ``SecretStr`` / enum members preserved) that worker subprocesses, gateways
    and presenters consume via ``settings_dict.get("<flat_key>")``.

    Grouping the fields into nested models changed ``model_dump`` to a nested
    shape; this flattens it back so no downstream consumer had to change."""
    flat: dict = {"market_type": self.market_type, "account_id": self.account_id}
    for group in _FLAT_GROUPS:
      flat.update(getattr(self, group).model_dump(by_alias=True))
    if self.prop.enabled and not self._verified_profile:
      raise ValueError("ERROR: unverified prop configuration. Run Worker preflight.")
    flat.update(self._verified_profile)
    return flat


_CONFIGS = Path(__file__).resolve().parents[1] / "configs"


def _toml_group(group, model, source, module, env):
  data = source.get(group, {})
  if not isinstance(data, dict):
    raise ValueError(f"Expected TOML table [{group}]")
  values = {}
  for key, value in data.items():
    field = model.model_fields.get(key)
    if not field or not isinstance(field.validation_alias, AliasChoices):
      raise ValueError(f"Unknown or broker-owned setting in [{group}]")
    alias = field.validation_alias.choices[0]
    if module.name == "ctrader" and alias.startswith("MT5_"):
      raise ValueError("MT5 credentials do not belong in a cTrader module")
    if alias not in env:
      values[alias] = value
  if group == "forex":
    values.setdefault("FOREX_PLATFORM", os.getenv("FOREX_PLATFORM", module.platform))
    if module.name == "ctrader":
      values.update(
        {f"MT5_{key}": None for key in ("SERVER", "LOGIN", "PASSWORD", "PATH", "NAME")}
      )
  return model(_env_file=None, **values)


def _active_groups(module, source: dict) -> set[str]:
  active = {module.market.lower(), "prop"}
  if module.name == "ctrader":
    active.add("ctrader")
  if source.keys() - active:
    raise ValueError(
      "Unknown or inactive TOML section. Shared settings belong in .env."
    )
  if module.name == "crypto":
    crypto = source.get("crypto")
    if not isinstance(crypto, dict) or not isinstance(crypto.get("testnet"), bool):
      raise ValueError("Set crypto.testnet explicitly")
  return active


def _module_source(module, path, candidate):
  from worker.preflight import StartupError

  try:
    source = read_toml(path) if candidate is None else candidate.copy()
  except (OSError, ValueError):
    raise StartupError(
      f"Missing or invalid configs/{path.name} for MARKET_TYPE."
    ) from None
  if source.pop("gateway", None) != module.name:
    raise StartupError("The TOML gateway must match MARKET_TYPE.")
  if "prop" in source:
    raise StartupError("Use prop_enabled and prop_firm at the TOML root.")
  source["prop"] = {
    name: source.pop(f"prop_{name}")
    for name in ("enabled", "firm")
    if f"prop_{name}" in source
  }
  if "enabled" in source["prop"] and not isinstance(source["prop"]["enabled"], bool):
    raise StartupError("prop_enabled must be a TOML boolean.")
  return source


def _selector(dotenv):
  from worker.preflight import StartupError

  name = dotenv.get("MARKET_TYPE")
  if name not in MODULES:
    raise StartupError(
      "MARKET_TYPE is required. Set exactly crypto, ctrader or mt5 in .env."
    )
  if any(os.getenv(k, name) != name for k in ("MARKET_TYPE", "WORKER_GATEWAY")):
    raise StartupError(
      "MARKET_TYPE conflicts with the requested gateway or Compose service."
    )
  return name


def _shared_groups(directory, module, path, dotenv):
  from worker.preflight import StartupError, read_account

  obsolete = {"PROP_ENABLED", "PROP_FIRM", "CAPITAL", "CAPITAL_CURRENCY", "BALANCE"}
  if obsolete.intersection(dotenv.keys() | os.environ.keys()):
    raise StartupError(
      "Remove PROP_ENABLED and PROP_FIRM from the environment. Set them in the gateway TOML. "
      "Declare capital, capital_currency and balance only in config/account.toml."
    )
  account = read_account(directory)
  groups = {
    key: Settings.model_fields[key].annotation()
    for key in ("logging", "nats", "telegram", "strategy", "web", "database")
  }
  risk = RiskSettings(
    CAPITAL=account.capital,
    CAPITAL_CURRENCY=account.capital_currency,
    BALANCE=account.balance if account.balance is not None else 0.0,
  )
  if risk.use_account_equity is None:
    risk.use_account_equity = False
  if not risk.use_account_equity and (not risk.balance or risk.balance <= 0):
    raise StartupError(
      "Fixed sizing requires a positive balance in config/account.toml."
    )
  if not math.isfinite(risk.risk_percentage) or risk.risk_percentage <= 0:
    raise StartupError("RISK_PERCENTAGE must be finite and positive.")
  groups["risk"] = risk
  if module.name != "mt5" and "file" not in groups["database"].model_fields_set:
    groups["database"].file = f"data/{path.stem}.sqlite"
  return groups


def load_settings(directory: Path = _CONFIGS, *, candidate=None) -> Settings:
  """Load the explicitly selected gateway, shared dotenv and account before I/O."""
  from worker.preflight import StartupError, verify

  dotenv = dotenv_values(".env", encoding="utf-8-sig")
  gateway = _selector(dotenv)
  path = config_path(directory, gateway, os.getenv("WORKER_NAME", gateway))
  module = MODULES[gateway]
  source = _module_source(module, path, candidate)
  active = _active_groups(module, source)
  groups = _shared_groups(directory, module, path, dotenv)
  env = {name.upper() for name in os.environ}
  for group in ("prop", "crypto", "forex", "ctrader"):
    model = Settings.model_fields[group].annotation
    groups[group] = (
      _toml_group(group, model, source, module, env)
      if group in active
      else model.model_construct()
    )
  result = Settings(_env_file=None, market_type=module.market, **groups)
  platform = (
    result.forex.platform if module.market == "FOREX" else result.crypto.exchange
  )
  if platform.value != module.platform:
    raise StartupError("Platform conflicts with MARKET_TYPE.")
  return verify(result, directory, path.stem)


def __getattr__(name: str):
  """Allow config tools to inspect the schema before credentials exist."""
  if name == "settings":
    from worker.preflight import checked_settings

    globals()[name] = checked_settings()
    return globals()[name]
  raise AttributeError(name)
