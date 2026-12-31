"""Per-market credential validation in Settings.

Ensures a CRYPTO deployment does not require MT5 credentials and a FOREX
deployment does not boot without them — the mechanism that keeps each market
free of the other's dependencies.
"""

import pytest
from pydantic import SecretStr, ValidationError

from worker.settings import (
  CryptoExchangeEnum,
  ForexPlatformEnum,
  ForexSettings,
  MarketTypeEnum,
  NatsSettings,
  Settings,
)

# The exact flat keys the legacy (pre-grouping) ``settings.model_dump()`` emitted.
# ``Settings.flat_dump()`` must keep reproducing this set so every downstream
# consumer that reads ``settings_dict.get("<flat_key>")`` stays untouched.
_LEGACY_FLAT_KEYS = {
  "ctrader_client_id",
  "ctrader_client_secret",
  "ctrader_account_id",
  "ctrader_login",
  "ctrader_env",
  "ctrader_name",
  "ctrader_redirect_uri",
  "ctrader_token_file",
  "notification_mode",
  "nats_url",
  "nats_user",
  "nats_token",
  "market_type",
  "account_id",
  "forex_platform",
  "mt5_server",
  "mt5_login",
  "mt5_password",
  "mt5_path",
  "mt5_name",
  "forex_allow_multi_strategy_per_symbol",
  "forex_allow_multi_positions_per_symbol",
  "forex_hedge_mode",
  "forex_max_risk_ratio",
  "forex_weekend_trading",
  "prop_enabled",
  "prop_firm",
  "crypto_exchange",
  "crypto_quote_asset",
  "crypto_api_key",
  "crypto_api_secret",
  "crypto_account_id",
  "crypto_testnet",
  "crypto_hedge_mode",
  "crypto_allow_multi_strategy_per_symbol",
  "crypto_leverage_init_symbols",
  "max_leverage_cap",
  "min_leverage_cap",
  "use_custom_leverage",
  "slippage_deviation",
  "max_entry_drift_r_percent",
  "max_entry_drift_percent",
  "strategy_magic_map",
  "use_custom_position_tp1_percent",
  "position_tp1_percent",
  "tp1_move_sl_to_breakeven",
  "capital",
  "capital_currency",
  "balance",
  "volume_decision_enabled",
  "use_custom_risk_percentage",
  "risk_percentage",
  "use_account_equity",
  "max_open_orders",
  "telegram_enabled",
  "telegram_bot_token",
  "telegram_chat_id",
  "telegram_chat_channel_id",
  "telegram_cycle_enabled",
  "telegram_message_timezone",
  "telegram_log_errors_enabled",
  "telegram_log_dedup_window",
  "telegram_log_chat_id",
  "telegram_log_bot_token",
  "db_file",
  "log_level",
  "app_host",
  "app_port",
}


def _forex_env(monkeypatch):
  monkeypatch.setenv("MARKET_TYPE", "FOREX")
  monkeypatch.setenv("MT5_SERVER", "Exness-MT5Trial6")
  monkeypatch.setenv("MT5_LOGIN", "413652379")
  monkeypatch.setenv("MT5_PASSWORD", "pw")


def test_flat_dump_reproduces_legacy_flat_schema(monkeypatch):
  _forex_env(monkeypatch)
  flat = Settings(_env_file=None).flat_dump()
  assert set(flat) == _LEGACY_FLAT_KEYS


def test_flat_dump_preserves_secret_and_enum_types(monkeypatch):
  _forex_env(monkeypatch)
  flat = Settings(_env_file=None).flat_dump()
  # Secrets stay wrapped (consumers call .get_secret_value()).
  assert isinstance(flat["mt5_password"], SecretStr)
  assert isinstance(flat["telegram_bot_token"], SecretStr)
  # Enums stay as members (factories accept the member or its value).
  assert flat["market_type"] == MarketTypeEnum.FOREX
  assert flat["forex_platform"] == ForexPlatformEnum.MT5
  assert flat["crypto_exchange"] == CryptoExchangeEnum.BINANCE


def test_flat_dump_values_match_nested_access(monkeypatch):
  _forex_env(monkeypatch)
  s = Settings(_env_file=None)
  flat = s.flat_dump()
  assert flat["nats_url"] == s.nats.url
  assert flat["mt5_login"] == s.forex.login
  assert flat["max_open_orders"] == s.risk.max_open_orders
  assert flat["app_port"] == s.web.port
  assert flat["account_id"] == s.account_id


def test_crypto_requires_binance_keys(monkeypatch):
  monkeypatch.setenv("MARKET_TYPE", "CRYPTO")
  monkeypatch.delenv("CRYPTO_API_KEY", raising=False)
  monkeypatch.delenv("CRYPTO_API_SECRET", raising=False)
  with pytest.raises(ValidationError):
    Settings(_env_file=None)


def test_crypto_ok_with_keys_and_no_mt5(monkeypatch):
  monkeypatch.setenv("MARKET_TYPE", "CRYPTO")
  monkeypatch.setenv("CRYPTO_API_KEY", "key")
  monkeypatch.setenv("CRYPTO_API_SECRET", "secret")
  monkeypatch.setenv("CRYPTO_ACCOUNT_ID", "acct-1")
  # MT5 creds intentionally absent — must NOT be required for crypto.
  monkeypatch.delenv("MT5_SERVER", raising=False)
  monkeypatch.delenv("MT5_LOGIN", raising=False)
  monkeypatch.delenv("MT5_PASSWORD", raising=False)
  s = Settings(_env_file=None)
  assert s.market_type == MarketTypeEnum.CRYPTO
  assert s.crypto.exchange.value == "BINANCE"
  assert s.forex.server is None


def test_crypto_account_id_derived_from_binance_account_id(monkeypatch):
  monkeypatch.setenv("MARKET_TYPE", "CRYPTO")
  monkeypatch.setenv("CRYPTO_API_KEY", "key")
  monkeypatch.setenv("CRYPTO_API_SECRET", "secret")
  monkeypatch.setenv("CRYPTO_ACCOUNT_ID", "acct-1")
  # ACCOUNT_ID is never read from .env — set it anyway to prove it's ignored.
  monkeypatch.setenv("ACCOUNT_ID", "should-be-overwritten")
  s = Settings(_env_file=None)
  assert s.account_id == "CRYPTO-BINANCE-acct-1"


def test_forex_requires_mt5(monkeypatch):
  monkeypatch.setenv("MARKET_TYPE", "FOREX")
  monkeypatch.delenv("MT5_SERVER", raising=False)
  monkeypatch.delenv("MT5_LOGIN", raising=False)
  monkeypatch.delenv("MT5_PASSWORD", raising=False)
  with pytest.raises(ValidationError):
    Settings(_env_file=None)


def test_forex_account_id_derived_from_mt5_login(monkeypatch):
  monkeypatch.setenv("MARKET_TYPE", "FOREX")
  monkeypatch.setenv("MT5_SERVER", "Exness-MT5Trial6")
  monkeypatch.setenv("MT5_LOGIN", "413652379")
  monkeypatch.setenv("MT5_PASSWORD", "pw")
  s = Settings(_env_file=None)
  assert s.account_id == "FOREX-MT5-413652379"


def _forex_env(monkeypatch):
  monkeypatch.setenv("MARKET_TYPE", "FOREX")
  monkeypatch.setenv("MT5_SERVER", "Exness-MT5Trial6")
  monkeypatch.setenv("MT5_LOGIN", "413652379")
  monkeypatch.setenv("MT5_PASSWORD", "pw")


def test_max_open_orders_defaults_to_five(monkeypatch):
  # The backfill the worker runs on until the broker's first WORKER_CONNECTED_ACK
  # tells it the account's actual cap.
  _forex_env(monkeypatch)
  monkeypatch.delenv("MAX_OPEN_ORDERS", raising=False)
  assert Settings(_env_file=None).risk.max_open_orders == 5


def test_max_open_orders_ignores_the_env_var(monkeypatch):
  # The broker owns this value now, so MAX_OPEN_ORDERS is no longer a setting.
  # Without the explicit validation_alias, pydantic-settings would match the
  # field *name* case-insensitively and a stale entry in a host's .env would
  # silently cap a worker below what the broker told it.
  _forex_env(monkeypatch)
  monkeypatch.setenv("MAX_OPEN_ORDERS", "10")
  assert Settings(_env_file=None).risk.max_open_orders == 5


def test_max_open_orders_still_reaches_the_child_process(monkeypatch):
  # It is read from the flat settings dict by guard.max_open_orders_rejection,
  # which is also where the broker's pushed value lands — so the dump key has
  # to survive the field losing its env var.
  _forex_env(monkeypatch)
  monkeypatch.delenv("MAX_OPEN_ORDERS", raising=False)
  assert Settings(_env_file=None).flat_dump()["max_open_orders"] == 5


# ── Multi-strategy-per-symbol requires unique magics ─────────────────────── #


def test_duplicate_magics_rejected_when_multi_strategy_enabled(monkeypatch):
  """The magic number is the only isolation between strategies sharing a symbol,
  so a duplicate must fail fast rather than silently merge two strategies."""
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL", "true")
  monkeypatch.setenv("STRATEGY_MAGIC_MAP", '{"MT5_GOLD": 111, "MT5_GOLD_SHORT": 111}')
  with pytest.raises(ValidationError, match="unique magic"):
    Settings(_env_file=None)


def test_unique_magics_accepted_when_multi_strategy_enabled(monkeypatch):
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL", "true")
  monkeypatch.setenv("STRATEGY_MAGIC_MAP", '{"MT5_GOLD": 111, "MT5_GOLD_SHORT": 222}')
  s = Settings(_env_file=None)
  assert s.forex.allow_multi_strategy_per_symbol is True


def test_duplicate_magics_tolerated_when_multi_strategy_disabled(monkeypatch):
  """Unchanged for existing deployments: the check only guards the new mode."""
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL", "false")
  monkeypatch.setenv("STRATEGY_MAGIC_MAP", '{"MT5_GOLD": 111, "MT5_GOLD_SHORT": 111}')
  assert Settings(_env_file=None).forex.allow_multi_strategy_per_symbol is False


# ── Multi-positions-per-symbol requires a verified hedging account ───────── #


def test_multi_positions_rejected_without_hedge_mode(monkeypatch):
  """Several tickets on one symbol only stay separate on a hedging account, and
  FOREX_HEDGE_MODE is what makes the worker verify that at connect."""
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL", "true")
  monkeypatch.setenv("FOREX_HEDGE_MODE", "false")
  with pytest.raises(ValidationError, match="FOREX_HEDGE_MODE"):
    Settings(_env_file=None)


def test_multi_positions_accepted_with_hedge_mode(monkeypatch):
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL", "true")
  monkeypatch.setenv("FOREX_HEDGE_MODE", "true")
  s = Settings(_env_file=None)
  assert s.forex.allow_multi_positions_per_symbol is True
  assert s.forex.hedge_mode is True


def test_hedge_mode_alone_is_allowed(monkeypatch):
  """Asking for a verified hedging account does not require the new mode."""
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_HEDGE_MODE", "true")
  s = Settings(_env_file=None)
  assert s.forex.hedge_mode is True
  assert s.forex.allow_multi_positions_per_symbol is False


def test_multi_positions_defaults_to_off(monkeypatch):
  _forex_env(monkeypatch)
  s = Settings(_env_file=None)
  assert s.forex.allow_multi_positions_per_symbol is False
  assert s.forex.hedge_mode is False


# ── FOREX_MAX_RISK_RATIO ──────────────────────────────────────────────────── #


@pytest.mark.parametrize("raw, expected", [("0", 0.0), ("1", 1.0), ("1.5", 1.5)])
def test_max_risk_ratio_accepts_off_or_a_multiple(monkeypatch, raw, expected):
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_MAX_RISK_RATIO", raw)
  settings = Settings(_env_file=None)
  assert settings.flat_dump()["forex_max_risk_ratio"] == expected


@pytest.mark.parametrize("raw", ["0.5", "-1", "nan", "inf"])
def test_max_risk_ratio_rejects_a_value_that_would_refuse_every_entry(monkeypatch, raw):
  """Below 1, an entry sized exactly as intended would already be over it."""
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_MAX_RISK_RATIO", raw)
  with pytest.raises(ValidationError, match="FOREX_MAX_RISK_RATIO"):
    Settings(_env_file=None)


# ── FOREX_WEEKEND_TRADING ─────────────────────────────────────────────────── #


def test_weekend_trading_defaults_to_off(monkeypatch):
  # The group itself, so a local .env that turns the setting on is not read.
  monkeypatch.delenv("FOREX_WEEKEND_TRADING", raising=False)
  assert ForexSettings(_env_file=None).weekend_trading is False


def test_weekend_trading_reaches_the_child_process_dict(monkeypatch):
  _forex_env(monkeypatch)
  monkeypatch.setenv("FOREX_WEEKEND_TRADING", "true")
  assert Settings(_env_file=None).flat_dump()["forex_weekend_trading"] is True


@pytest.mark.parametrize(
  ("name", "value"),
  [
    ("NATS_USER", ""),
    ("NATS_USER", "Tung"),
    ("NATS_USER", "tung.1"),
    ("NATS_USER", ">"),
    ("NATS_TOKEN", ""),
  ],
)
def test_a_login_that_cannot_work_stops_the_worker_at_startup(monkeypatch, name, value):
  monkeypatch.setenv(name, value)
  with pytest.raises(ValidationError, match="operator gave you"):
    NatsSettings(_env_file=None)


def test_a_leftover_subject_list_is_ignored(monkeypatch):
  monkeypatch.setenv("NATS_SUBJECTS", "MT5_GOLD,MT5_FX")
  assert "nats_subjects" not in Settings(_env_file=None).flat_dump()
