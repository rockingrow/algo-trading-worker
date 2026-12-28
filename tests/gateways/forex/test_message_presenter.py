from helpers import make_signal

from worker.gateways.forex.message_presenter import (
  ForexMessagePresenter,
  format_volume,
)
from worker.icons import GEAR, LOSS, PROFIT, REJECTED, SYNC
from worker.schemas.signal_schema import SignalActionEnum


def test_format_volume_plain():
  assert format_volume(0.5) == "0.5 lot"


def test_order_rejected_contains_reason_and_fields():
  signal = make_signal(SignalActionEnum.LONG)
  msg = ForexMessagePresenter.order_rejected(
    signal,
    "Max open orders reached (5/5); entry not placed (MAX_OPEN_ORDERS).",
    "FOOTER",
  )
  assert "Order Rejected" in msg and REJECTED in msg
  assert "XAUUSD" in msg and "strat-1" in msg and "LONG" in msg
  assert "Max open orders reached (5/5)" in msg
  assert "FOOTER" in msg


def test_startup_banner_shows_max_open_orders():
  msg = ForexMessagePresenter.startup({"capital": 1000, "max_open_orders": 7}, "FOOTER")
  assert "MAX_OPEN_ORDERS: <b>7</b>" in msg


def test_startup_banner_says_when_there_is_no_order_limit():
  msg = ForexMessagePresenter.startup({"capital": 1000, "max_open_orders": 0}, "FOOTER")
  assert "MAX_OPEN_ORDERS: <b>NO LIMIT</b>" in msg


def test_startup_banner_shows_multi_strategy_when_enabled():
  msg = ForexMessagePresenter.startup(
    {"capital": 1000, "forex_allow_multi_strategy_per_symbol": True}, "FOOTER"
  )
  assert "FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL: <b>ENABLED</b>" in msg


def test_startup_banner_shows_multi_strategy_when_disabled():
  msg = ForexMessagePresenter.startup(
    {"capital": 1000, "forex_allow_multi_strategy_per_symbol": False}, "FOOTER"
  )
  assert "FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL: <b>DISABLED</b>" in msg


def test_format_volume_auto_calculated_has_icon():
  out = format_volume(0.5, auto_calculated=True)
  assert "0.5 lot" in out and GEAR in out


def test_order_filled_contains_key_fields():
  signal = make_signal(SignalActionEnum.LONG)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.1, "ticket": 5}, 5, "FOOTER"
  )
  assert "Order Filled" in msg
  assert "XAUUSD" in msg
  assert "strat-1" in msg
  assert "FOOTER" in msg
  assert msg.startswith("<pre>") and msg.endswith("</pre>")


def test_order_filled_volume_gear_follows_volume_decision():
  # The gear means "worker-sized"; with VOLUME_DECISION_ENABLED off the lot is
  # the signal's own quantity, so no icon — and none either when the presenter
  # is called without settings at all.
  signal = make_signal(SignalActionEnum.LONG)
  result = {"price": 2000.0, "volume": 0.1, "ticket": 5}

  on = ForexMessagePresenter.order_filled(
    signal, result, 5, "FOOTER", settings_dict={"volume_decision_enabled": True}
  )
  assert f"0.1 lot {GEAR}" in on

  off = ForexMessagePresenter.order_filled(
    signal, result, 5, "FOOTER", settings_dict={"volume_decision_enabled": False}
  )
  assert "0.1 lot" in off and GEAR not in off

  no_settings = ForexMessagePresenter.order_filled(signal, result, 5, "FOOTER")
  assert "0.1 lot" in no_settings and GEAR not in no_settings


# ── A lot the margin pre-flight had to cut ─────────────────────────────────── #
#
# The reduction means the quoted risk percentage was never applied to this
# position, so it has to be visible beside the volume rather than only in the log.


def test_order_filled_flags_a_lot_cut_to_fit_margin():
  signal = make_signal(SignalActionEnum.LONG)
  msg = ForexMessagePresenter.order_filled(
    signal,
    {"price": 2000.0, "volume": 0.01, "ticket": 5, "requested_volume": 0.07},
    5,
    "FOOTER",
  )
  assert "0.01 lot" in msg
  assert "sized 0.07, cut to fit free margin" in msg


def test_order_filled_says_nothing_about_margin_on_a_normal_entry():
  signal = make_signal(SignalActionEnum.LONG)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.07, "ticket": 5}, 5, "FOOTER"
  )
  assert "cut to fit" not in msg


# ── Stops shown are the ones actually placed ───────────────────────────────── #
#
# The broker's minimum stop distance can move SL/TP, so reading the signal's own
# numbers back out of the notification is how an adjusted stop goes unnoticed —
# which is exactly how an entry can appear to sit beyond its own take-profit.


def test_order_filled_shows_the_stops_actually_placed():
  signal = make_signal(SignalActionEnum.LONG, sl=1990.0, tp2=2050.0)
  msg = ForexMessagePresenter.order_filled(
    signal,
    {"price": 2000.0, "volume": 0.1, "ticket": 5, "sl": 1990.0, "tp": 2050.0},
    5,
    "FOOTER",
  )
  assert "SL: <b>1990.0</b>" in msg
  assert "TP: <b>2050.0</b>" in msg
  # Nothing was moved, so no adjustment marker.
  assert "signal asked" not in msg


def test_order_filled_flags_a_stop_the_broker_moved():
  signal = make_signal(SignalActionEnum.LONG, sl=1999.45, tp2=2000.05)
  msg = ForexMessagePresenter.order_filled(
    signal,
    {"price": 2000.0, "volume": 0.33, "ticket": 5, "sl": 1999.39, "tp": 2000.11},
    5,
    "FOOTER",
  )
  # The placed level leads; the signal's request is shown beside it so the gap
  # is visible instead of silent.
  assert "SL: <b>1999.39</b>" in msg and "signal asked 1999.45" in msg
  assert "TP: <b>2000.11</b>" in msg and "signal asked 2000.05" in msg


def test_order_filled_flags_a_take_profit_that_was_not_placed():
  # Crypto path: the entry filled and the SL registered, but the resting TP
  # failed — the position is running without a target and must say so.
  signal = make_signal(SignalActionEnum.LONG, sl=1990.0, tp2=2050.0)
  msg = ForexMessagePresenter.order_filled(
    signal,
    {"price": 2000.0, "volume": 0.1, "ticket": 5, "sl": 1990.0, "tp": None},
    5,
    "FOOTER",
  )
  assert "TP: <b>none</b>" in msg and "signal asked 2050.0" in msg


def test_order_filled_omits_stops_the_signal_never_carried():
  signal = make_signal(SignalActionEnum.LONG, sl=None, tp2=None)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.1, "ticket": 5}, 5, "FOOTER"
  )
  assert "SL:" not in msg
  assert "TP:" not in msg


def test_order_filled_stops_absent_for_a_result_without_them():
  # A result predating the sl/tp fields (or an exit) must not render a bogus line.
  signal = make_signal(SignalActionEnum.LONG, sl=None, tp2=None)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.1, "ticket": 5}, 5, "FOOTER"
  )
  assert "Order Filled" in msg


def test_order_filled_shows_scale_position_block():
  # The broker pre-scales the signal, so tp1/tp2/sl here are already the final
  # values and are displayed verbatim; volume is the executed lot.
  signal = make_signal(
    SignalActionEnum.LONG,
    is_scale_position=True,
    tp1=2040.0,
    tp2=2100.0,
    sl=1980.0,
  )
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.2, "ticket": 5}, 5, "FOOTER"
  )
  assert "Scaled Position" in msg
  assert "TP1:" in msg and "2040.0" in msg
  assert "TP2:" in msg and "2100.0" in msg
  assert "SL:" in msg and "1980.0" in msg
  assert "0.2 lot" in msg  # final scaled volume


def test_order_filled_no_scale_block_for_normal_entry():
  signal = make_signal(SignalActionEnum.LONG)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.1, "ticket": 5}, 5, "FOOTER"
  )
  assert "Scaled Position" not in msg


def test_order_failed_contains_error():
  signal = make_signal(SignalActionEnum.SL)
  msg = ForexMessagePresenter.order_failed(
    signal, {"comment": "rejected", "retcode": 10016, "price": None}, "FOOTER"
  )
  assert "Order Failed" in msg
  assert "strat-1" in msg
  assert "rejected" in msg
  assert "10016" in msg


def test_force_closed_message():
  msg = ForexMessagePresenter.force_closed(
    "XAUUSD",
    "strat-1",
    {"price": 1999.0, "volume": 0.2, "ref_id": 7, "ref_source_id": 3},
    "FOOTER",
  )
  assert "Force Closed" in msg
  assert "strat-1" in msg
  assert "7" in msg and "3" in msg


def test_startup_message_includes_config():
  settings_dict = {
    "volume_decision_enabled": True,
    "capital": 1000,
    "capital_currency": "USD",
    "risk_percentage": 2.0,
    "use_account_equity": False,
    "position_tp1_percent": 30,
  }
  msg = ForexMessagePresenter.startup(settings_dict, "FOOTER")
  assert "FOREX Worker" in msg
  assert "RISK_PERCENTAGE" in msg
  assert "FOOTER" in msg
  # Override lines are always shown; unset ones read DISABLED.
  assert "RISK_PERCENTAGE: <b>DISABLED</b>" in msg
  assert "POSITION_TP1_PERCENT: <b>DISABLED</b>" in msg
  assert "TP1_MOVE_SL_TO_BREAKEVEN: <b>DISABLED</b>" in msg


def test_startup_message_override_lines_enabled():
  base = {
    "volume_decision_enabled": True,
    "capital": 1000,
    "capital_currency": "USD",
    "risk_percentage": 2.0,
    "use_account_equity": False,
  }
  msg = ForexMessagePresenter.startup(
    {
      **base,
      "use_custom_risk_percentage": True,
      "use_custom_position_tp1_percent": True,
      "position_tp1_percent": 50,
      "tp1_move_sl_to_breakeven": False,
    },
    "F",
  )
  assert "RISK_PERCENTAGE: <b>ENABLED (2.0%)</b>" in msg
  assert "POSITION_TP1_PERCENT: <b>ENABLED (50%)</b>" in msg
  # A declared boolean override is ENABLED even when its value is false.
  assert "TP1_MOVE_SL_TO_BREAKEVEN: <b>ENABLED (false)</b>" in msg


def test_startup_message_enabled_override_with_unset_percent_reads_na():
  # use_custom_position_tp1_percent on but POSITION_TP1_PERCENT never configured:
  # render "ENABLED (n/a)" rather than a literal "None%".
  base = {
    "volume_decision_enabled": True,
    "capital": 1000,
    "capital_currency": "USD",
    "use_account_equity": False,
  }
  msg = ForexMessagePresenter.startup(
    {
      **base,
      "use_custom_risk_percentage": True,
      "risk_percentage": None,
      "use_custom_position_tp1_percent": True,
      "position_tp1_percent": None,
    },
    "F",
  )
  assert "RISK_PERCENTAGE: <b>ENABLED (n/a)</b>" in msg
  assert "POSITION_TP1_PERCENT: <b>ENABLED (n/a)</b>" in msg
  assert "None%" not in msg


def test_startup_message_tp1_be_line():
  base = {
    "volume_decision_enabled": True,
    "capital": 1000,
    "capital_currency": "USD",
    "risk_percentage": 2.0,
    "use_account_equity": False,
  }
  msg_on = ForexMessagePresenter.startup(
    {**base, "tp1_move_sl_to_breakeven": True}, "F"
  )
  assert "TP1_MOVE_SL_TO_BREAKEVEN: <b>ENABLED (true)</b>" in msg_on

  msg_off = ForexMessagePresenter.startup(
    {**base, "tp1_move_sl_to_breakeven": False}, "F"
  )
  assert "TP1_MOVE_SL_TO_BREAKEVEN: <b>ENABLED (false)</b>" in msg_off


def test_shutdown_message():
  assert "Disconnected" in ForexMessagePresenter.shutdown("FOOTER")


def test_admin_flat_closed_contains_key_fields():
  db_pos = {"symbol": "XAUUSD", "strategy": "strat-A", "ref_source_id": 10}
  result = {"price": 2001.5, "volume": 0.5, "ticket": 999}
  msg = ForexMessagePresenter.admin_flat_closed(db_pos, result, "FOOTER")
  assert "Admin FLAT" in msg
  assert "XAUUSD" in msg
  assert "strat-A" in msg
  assert "2001.5" in msg
  assert "10" in msg
  assert "FOOTER" in msg


def test_position_reconciled_closed_contains_key_fields():
  db_pos = {
    "symbol": "XAUUSD",
    "strategy": "strat-A",
    "ref_source_id": "4587420656",
    "volume": 0.01,
  }
  msg = ForexMessagePresenter.position_reconciled_closed(db_pos, 2000.0, "FOOTER")
  assert "Position Reconciled" in msg and SYNC in msg
  assert "XAUUSD" in msg and "strat-A" in msg
  assert "0.01 lot" in msg
  assert "2000.0" in msg
  assert "4587420656" in msg
  assert "FOOTER" in msg


# ── Every close reports its PnL ─────────────────────────────────────────────── #
#
# A partial or full close is the moment a trade books money, so each of these
# messages carries the line whatever triggered the close — a signal, a stale-entry
# force close, an ADMIN FLAT, or the reconciler. An amount we could not read says
# "n/a" rather than dropping the line (silence reads as break-even).


def test_order_filled_shows_pnl_for_a_full_close():
  signal = make_signal(SignalActionEnum.TP2)
  msg = ForexMessagePresenter.order_filled(
    signal,
    {"price": 2050.0, "volume": 0.1, "ticket": 5, "profit": 41.75},
    5,
    "FOOTER",
  )
  assert "PnL: <b>+41.75</b>" in msg and PROFIT in msg


def test_order_filled_shows_pnl_for_a_tp1_partial_close():
  # TP1 closes only part of the position, but that part booked a real result.
  signal = make_signal(SignalActionEnum.TP1)
  msg = ForexMessagePresenter.order_filled(
    signal,
    {"price": 2020.0, "volume": 0.03, "ticket": 5, "profit": 5.4},
    5,
    "FOOTER",
  )
  assert "PnL: <b>+5.40</b>" in msg


def test_order_filled_shows_a_losing_close_with_its_sign():
  signal = make_signal(SignalActionEnum.SL)
  msg = ForexMessagePresenter.order_filled(
    signal,
    {"price": 1990.0, "volume": 0.1, "ticket": 5, "profit": -18.2},
    5,
    "FOOTER",
  )
  assert "PnL: <b>-18.20</b>" in msg and LOSS in msg


def test_order_filled_reports_an_unreadable_pnl_as_unknown():
  signal = make_signal(SignalActionEnum.TP2)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2050.0, "volume": 0.1, "ticket": 5}, 5, "FOOTER"
  )
  assert "PnL: <b>n/a</b>" in msg


def test_order_filled_has_no_pnl_line_for_an_entry():
  # An entry has booked nothing yet; a 0.00 (or an "n/a") there would be noise.
  signal = make_signal(SignalActionEnum.LONG)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.1, "ticket": 5}, 5, "FOOTER"
  )
  assert "PnL" not in msg


def test_force_closed_shows_pnl():
  msg = ForexMessagePresenter.force_closed(
    "XAUUSD",
    "strat-1",
    {"price": 1999.0, "volume": 0.2, "ref_id": 7, "ref_source_id": 3, "profit": -3.5},
    "FOOTER",
  )
  assert "PnL: <b>-3.50</b>" in msg


def test_admin_flat_closed_shows_pnl():
  msg = ForexMessagePresenter.admin_flat_closed(
    {"symbol": "XAUUSD", "strategy": "strat-A", "ref_source_id": 10},
    {"price": 2001.5, "volume": 0.5, "ticket": 999, "profit": 7.25},
    "FOOTER",
  )
  assert "PnL: <b>+7.25</b>" in msg


def test_position_reconciled_closed_labels_its_pnl_a_position_total():
  # The reconciler never saw the close, so the figure it reads from deal history
  # spans the position's whole life — the label has to say so.
  db_pos = {
    "symbol": "XAUUSD",
    "strategy": "strat-A",
    "ref_source_id": "458",
    "volume": 0.01,
  }
  msg = ForexMessagePresenter.position_reconciled_closed(
    db_pos, 2000.0, "FOOTER", profit=13.85
  )
  assert "PnL (position total): <b>+13.85</b>" in msg


def test_position_reconciled_closed_without_a_pnl_says_unknown():
  db_pos = {
    "symbol": "XAUUSD",
    "strategy": "strat-A",
    "ref_source_id": "458",
    "volume": 0.01,
  }
  msg = ForexMessagePresenter.position_reconciled_closed(db_pos, 2000.0, "FOOTER")
  assert "PnL (position total): <b>n/a</b>" in msg


def test_break_even_close_is_shown_as_zero_not_unknown():
  signal = make_signal(SignalActionEnum.FLAT)
  msg = ForexMessagePresenter.order_filled(
    signal, {"price": 2000.0, "volume": 0.1, "ticket": 5, "profit": 0.0}, 5, "FOOTER"
  )
  assert "PnL: <b>+0.00</b>" in msg
  assert "n/a" not in msg
