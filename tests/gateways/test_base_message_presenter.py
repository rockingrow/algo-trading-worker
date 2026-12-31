"""Tests for the shared close-notification fragments in ``BaseMessagePresenter``.

The PnL line is what makes "did that close make money?" answerable from Telegram
alone, and both markets render it through the one function pinned here — so its
format, its sign, and above all its unknown/zero distinction are fixed in one
place rather than per market.
"""

import pytest
from helpers import make_signal

from worker.gateways.crypto.message_presenter import CryptoMessagePresenter
from worker.gateways.forex.message_presenter import ForexMessagePresenter
from worker.gateways.message_presenter import (
  BaseMessagePresenter,
  pnl_line,
  risk_lines,
)
from worker.icons import LOSS, PROFIT
from worker.schemas.signal_schema import SignalActionEnum
from worker.settings import settings

# ── The line itself ─────────────────────────────────────────────────────────── #


def test_a_profit_is_signed_and_marked():
  assert pnl_line(41.756) == f"PnL: <b>+41.76</b> {PROFIT}\n"


def test_a_loss_is_signed_and_marked():
  assert pnl_line(-18.2) == f"PnL: <b>-18.20</b> {LOSS}\n"


def test_break_even_is_zero_with_no_direction_icon():
  # A real result, just a flat one — distinct from "we could not read it".
  assert pnl_line(0.0) == "PnL: <b>+0.00</b>\n"


def test_an_unknown_amount_reads_n_a_rather_than_vanishing():
  # Dropping the line would read as break-even; printing 0.00 would be a lie.
  assert pnl_line(None) == "PnL: <b>n/a</b>\n"


def test_the_label_can_qualify_what_the_number_covers():
  assert pnl_line(5.0, label="PnL (est.)").startswith("PnL (est.): <b>+5.00</b>")


# ── Gating on exits ─────────────────────────────────────────────────────────── #


def test_exit_actions_all_carry_the_line():
  result = {"profit": 3.0}
  for action in (
    SignalActionEnum.TP1,
    SignalActionEnum.TP2,
    SignalActionEnum.SL,
    SignalActionEnum.R_SL,
    SignalActionEnum.FLAT,
  ):
    signal = make_signal(action)
    assert "PnL" in BaseMessagePresenter._exit_pnl_line(signal, result), action


def test_entries_carry_no_line():
  # An entry has booked nothing yet.
  for action in (SignalActionEnum.LONG, SignalActionEnum.SHORT):
    signal = make_signal(action)
    assert BaseMessagePresenter._exit_pnl_line(signal, {"profit": 3.0}) == ""


# ── The unprotected-position emergency close ────────────────────────────────── #


def test_emergency_close_reports_both_closes_it_performed():
  # Two closes happened: the TP1 partial, then the emergency close of the runner
  # after the breakeven SL failed. Netting them would hide what each cost.
  signal = make_signal(SignalActionEnum.TP1)
  result = {
    "profit": 6.0,
    "sl_update": {"success": False, "comment": "SL rejected"},
    "sl_failsafe_close": {
      "success": True,
      "volume": 0.07,
      "price": 2001.0,
      "profit": -2.5,
    },
  }

  msg = BaseMessagePresenter.position_unprotected_closed(signal, result, "FOOTER")

  assert "Emergency Closed" in msg
  assert "PnL (TP1 partial): <b>+6.00</b>" in msg
  assert "PnL (emergency close): <b>-2.50</b>" in msg


def test_a_failed_emergency_close_still_reports_the_partial_that_did_fill():
  # The remaining position is still live, so only the TP1 partial booked a result.
  signal = make_signal(SignalActionEnum.TP1)
  result = {
    "profit": 6.0,
    "sl_update": {"success": False, "comment": "SL rejected"},
    "sl_failsafe_close": {"success": False, "comment": "market closed"},
  }

  msg = BaseMessagePresenter.position_unprotected_closed(signal, result, "FOOTER")

  assert "STILL OPEN" in msg
  assert "PnL (TP1 partial): <b>+6.00</b>" in msg
  assert "PnL (emergency close)" not in msg


# ── Startup message: every setting, no secret ─────────────────────────────── #

#: Settings the startup message leaves out, on purpose.
NOT_SHOWN = {
  # Secrets, addresses and chat ids: the message goes to a chat.
  "nats_url",
  "nats_token",
  "mt5_server",
  "mt5_login",
  "mt5_password",
  "mt5_path",
  "crypto_api_key",
  "crypto_api_secret",
  "crypto_account_id",
  "ctrader_client_id",
  "ctrader_client_secret",
  "ctrader_login",
  "ctrader_account_id",
  "ctrader_token_file",
  "ctrader_redirect_uri",
  "ctrader_env",  # Demo only, shown in the account footer.
  "ctrader_name",
  "telegram_bot_token",
  "telegram_chat_id",
  "telegram_chat_channel_id",
  "telegram_log_chat_id",
  "telegram_log_bot_token",
  # Who and where this worker is: the title and the account footer say it.
  "market_type",
  "account_id",
  "nats_user",
  "mt5_name",
  # Nothing a trade depends on.
  "telegram_enabled",
  "telegram_log_dedup_window",
  "db_file",
  "app_host",
  "app_port",
  # The broker's, one number per strategy; the strategies themselves are listed.
  "strategy_magic_map",
}

#: One value per setting that cannot be mistaken for another one's.
_MARKED = {
  "capital": 987654.0,
  "capital_currency": "XYZ",
  "risk_percentage": 2.75,
  "position_tp1_percent": 43.5,
  "max_open_orders": 77,
  "slippage_deviation": 678,
  "max_entry_drift_r_percent": 61.5,
  "max_entry_drift_percent": 0.77,
  "forex_max_risk_ratio": 3.25,
  "crypto_quote_asset": "QUOTE",
  "max_leverage_cap": 19,
  "min_leverage_cap": 7,
  "crypto_leverage_init_symbols": ["SYMONE", "SYMTWO"],
  "notification_mode": "SILENT",
  "log_level": "CRITICAL",
  "telegram_message_timezone": 5.5,
}
_FLIPPED = {
  "volume_decision_enabled",
  "use_custom_risk_percentage",
  "use_custom_position_tp1_percent",
  "forex_allow_multi_strategy_per_symbol",
  "forex_allow_multi_positions_per_symbol",
  "forex_hedge_mode",
  "forex_weekend_trading",
  "prop_enabled",
  "crypto_testnet",
  "crypto_hedge_mode",
  "crypto_allow_multi_strategy_per_symbol",
  "use_custom_leverage",
  "telegram_cycle_enabled",
  "telegram_log_errors_enabled",
  "use_account_equity",
  "tp1_move_sl_to_breakeven",
}


def _startup_settings(**overrides):
  s = dict.fromkeys(_FLIPPED, False)
  # The override lines print their value only while they are on.
  s |= {"use_custom_risk_percentage": True, "use_custom_position_tp1_percent": True}
  s |= {"forex_platform": "MT5", "crypto_exchange": "BINANCE", **_MARKED}
  return {**s, "strategies": "gold, silver", "risk_level": 0, **overrides}


@pytest.mark.parametrize("market", ["forex", "crypto"])
def test_startup_shows_every_setting_that_is_not_listed_as_left_out(market):
  presenter = {"forex": ForexMessagePresenter, "crypto": CryptoMessagePresenter}[market]
  other = {
    "forex": ("crypto_", "use_custom_leverage", "max_leverage", "min_leverage"),
    "crypto": ("forex_", "ftmo_", "prop_"),
  }[market]
  base = _startup_settings()
  before = presenter.startup(base, "FOOTER")
  for key in set(settings.flat_dump()) - NOT_SHOWN:
    if key.startswith(other):
      continue
    # A setting is shown when changing it changes the message.
    changed = (not base[key]) if key in _FLIPPED else "OTHER-VALUE"
    if key in ("telegram_message_timezone", "max_open_orders"):
      changed = 9
    assert presenter.startup({**base, key: changed}, "FOOTER") != before, key


@pytest.mark.parametrize("presenter", [ForexMessagePresenter, CryptoMessagePresenter])
def test_startup_prints_nothing_that_is_left_out(presenter):
  hidden = {key: f"HIDDEN-{key}" for key in NOT_SHOWN}
  msg = presenter.startup({**_startup_settings(), **hidden}, "FOOTER")
  assert "HIDDEN" not in msg
  assert len(msg) < 4096


@pytest.mark.parametrize(
  "overrides, expected",
  [
    ({"risk_level": 1}, "<b>1%</b> (Level 1), set by: <b>Broker /risk</b>"),
    ({"risk_level": 0}, "<b>2.75%</b>, set by: <b>Worker .env</b>"),
    (
      {"use_custom_risk_percentage": False},
      "<b>each book's default</b>, set by: <b>Signal</b>",
    ),
  ],
)
def test_startup_names_the_risk_in_effect_and_who_set_it(overrides, expected):
  msg = ForexMessagePresenter.startup(_startup_settings(**overrides), "FOOTER")
  assert f"RISK IN EFFECT: {expected}" in msg


def test_startup_shows_what_the_broker_decided():
  msg = ForexMessagePresenter.startup(_startup_settings(signals_blocked=True), "F")
  assert "SIGNALS: <b>BLOCKED</b>" in msg
  assert "STRATEGIES: <b>gold, silver</b>" in msg
  waiting = ForexMessagePresenter.startup(_startup_settings(strategies=None), "F")
  assert "STRATEGIES: <b>NOT CONFIGURED YET</b>" in waiting


# ── The risk of one entry ─────────────────────────────────────────────────── #


def test_risk_lines_name_the_level_its_source_and_the_book():
  assert risk_lines(1, "BROKER", 1, 4.0) == [
    "Risk: <b>1%</b> (Level 1), set by: <b>Broker /risk</b>",
    "Book default: 4%",
  ]
  assert risk_lines(4.0, "SIGNAL", None, 4.0) == [
    "Risk: <b>4%</b>, set by: <b>Signal (book default)</b>"
  ]
  assert risk_lines(2.5, "WORKER_ENV", None, 4.0, "a <note>")[-1].endswith(
    "a &lt;note&gt;"
  )
  assert risk_lines(None, "SIGNAL") == []


def test_risk_changed_says_what_applies_now():
  msg = ForexMessagePresenter.risk_changed({"risk_level": 2}, "FOOTER")
  assert "Risk Changed" in msg and "(Level 2)" in msg and "FOOTER" in msg
