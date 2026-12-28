"""Tests for the Template-Method BaseSignalProcessor.

Verifies the base enforces the broker hooks (abstract methods) and that the
shared `_process_message` algorithm runs identically regardless of market.
"""

import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from helpers import FakePlatformGateway, make_signal

from worker.db.errors import PositionStoreUnavailableError
from worker.gateways import processor as processor_module
from worker.gateways import system_messages as system_module
from worker.gateways.config import ExecutionConfig
from worker.gateways.forex.executor import ForexExecutor
from worker.gateways.market_strategy import ForexMarket
from worker.gateways.processor import BaseSignalProcessor
from worker.schemas.cycle_schema import CycleOutcomeEnum, CycleStatusEnum
from worker.schemas.job_schema import (
  BLOCKING_ATTEMPT_OUTCOMES,
  AttemptOutcomeEnum,
)
from worker.schemas.nats_schema import NatsSubjectEnum
from worker.schemas.signal_schema import SignalActionEnum
from worker.schemas.system_schema import SystemActionEnum
from worker.schemas.trade_result import TradeFailureEnum
from worker.settings import MAX_RETRY_TIMEOUT


def fake_handler(**parts):
  """A SignalHandler double that tracks no position, so an exit goes straight to
  ``handle``. Exits of a tracked position are in test_pending_exits.py."""
  return SimpleNamespace(**{"tracked_position": lambda sig: None, **parts})


class FakePresenter:
  @staticmethod
  def startup(settings_dict, footer):
    return "startup"

  @staticmethod
  def shutdown(footer):
    return "shutdown"

  @staticmethod
  def force_closed(symbol, strategy, fc, footer):
    return f"force_closed:{symbol}"

  @staticmethod
  def order_filled(
    signal, result, pos_ticket, footer, risk_info=None, settings_dict=None
  ):
    return f"filled:{signal.action.value}:{pos_ticket}"

  @staticmethod
  def order_failed(signal, result, footer):
    return f"failed:{signal.action.value}"

  @staticmethod
  def order_rejected(signal, reason, footer):
    return f"order_rejected:{signal.action.value}:{reason}"

  @staticmethod
  def signal_rejected(reason, footer):
    return f"rejected:{reason}"

  @staticmethod
  def exit_notice(signal, title, reason, footer):
    return f"{title}:{signal.action.value}:{signal.symbol}:{reason}"

  @staticmethod
  def admin_flat_closed(db_pos, result, footer):
    return "admin_flat"

  @staticmethod
  def signals_blocked(footer):
    return "signals_blocked"

  @staticmethod
  def risk_changed(settings_dict, footer):
    return f"risk_changed:{settings_dict.get('risk_level')}"

  @staticmethod
  def strategies_changed(strategies, footer):
    return f"STRATEGIES {strategies}"

  @staticmethod
  def signals_allowed(footer):
    return "signals_allowed"

  @staticmethod
  def position_unprotected_closed(signal, result, footer):
    return f"unprotected:{signal.action.value}"


class FakeDb:
  def __init__(self):
    self.logged = []
    self.inserted = []
    self.updated = []
    self.rejected = []
    self.open_positions = []
    self.known_signal_ids = set()

  def get_pending_exits(self, market_type):
    # The queue itself is covered against the real store in test_pending_exits.py.
    return []

  def log_position(self, **kw):
    kw.setdefault("attempt_outcome", AttemptOutcomeEnum.EXECUTED.value)
    self.logged.append(kw)
    return len(self.logged) - 1

  def begin_signal_attempt(self, **kw):
    """Write the attempt row the way the real store does: before the broker
    call, with no outcome yet. The row's index is its id."""
    self.logged.append(
      dict(
        kw,
        attempt_outcome=AttemptOutcomeEnum.ATTEMPTING.value,
        ref_id=None,
        ref_source_id=None,
        gateway_return_code=-1,
        comment="",
      )
    )
    return len(self.logged) - 1

  def finalize_signal_attempt(self, log_id, **kw):
    row = self.logged[log_id]
    # Guarded like the real UPDATE: a settled row is never overwritten.
    if row.get("attempt_outcome") != AttemptOutcomeEnum.ATTEMPTING.value:
      return False
    row.update(kw)
    return True

  def stale_signal_attempts(self, older_than_seconds=120, market_type=None):
    return [
      row
      for row in self.logged
      if row.get("attempt_outcome") == AttemptOutcomeEnum.ATTEMPTING.value
      and (market_type is None or row.get("market_type") == market_type)
    ]

  def insert_position(self, **kw):
    self.inserted.append(kw)

  def insert_rejected_position(self, **kw):
    self.rejected.append(kw)

  def update_position_status(self, **kw):
    self.updated.append(kw)

  def get_open_positions_for_flat(self, strategy=None, symbol=None, ref_id=None):
    return [
      p
      for p in self.open_positions
      if (strategy is None or p.get("strategy") == strategy)
      and (symbol is None or p.get("symbol") == symbol)
      and (ref_id is None or p.get("ref_id") == ref_id)
    ]

  def signal_exists(self, signal_id, *, include_unsettled=True):
    if signal_id in self.known_signal_ids:
      return True
    # Same rule as the real query: an EXECUTED row blocks a re-send, a FAILED
    # one does not, and a still-ATTEMPTING one blocks only an entry.
    blocking = (
      BLOCKING_ATTEMPT_OUTCOMES
      if include_unsettled
      else (AttemptOutcomeEnum.EXECUTED.value,)
    )
    return any(
      row.get("signal_id") == signal_id and row.get("attempt_outcome") in blocking
      for row in self.logged
    )


class FakeCycleNotifier:
  """Stand-in for CycleNotifier: owns an action only when it has a uxid.

  Mirrors the real contract — ``record`` returns True when the cycle has taken
  over reporting the action, and the processor must then NOT send its own
  message."""

  def __init__(self, accept: bool = True):
    self.accept = accept
    self.recorded = []

  def record(self, *, signal_uxid, strategy, symbol, event, status=None):
    if not signal_uxid or not self.accept:
      return False
    self.recorded.append((signal_uxid, strategy, symbol, event, status))
    return True


class FakeProcessor(BaseSignalProcessor):
  """Concrete processor wired entirely with fakes (bypasses the real __init__)."""

  name = "FAKE"
  presenter = FakePresenter

  def __init__(self, handle_result, *, connected=True, db=None):
    # Intentionally skip super().__init__ — inject fakes directly so the shared
    # algorithm can be exercised without a broker/NATS/factory.
    # *db* is injectable so a second processor can be built over the same store:
    # that is what a worker restart looks like, and the dedup has to survive it.
    self.db = db if db is not None else FakeDb()
    self.notifications = []
    self.mgmt_notifications = []
    self.cycle = FakeCycleNotifier()
    self.ctx = SimpleNamespace(
      db_service=self.db,
      channel_notifier=SimpleNamespace(
        send_message=lambda m: self.notifications.append(m)
      ),
      notifier=SimpleNamespace(
        send_message=lambda m: self.mgmt_notifications.append(m)
      ),
      direct_notifier=SimpleNamespace(send_message=lambda m: None),
      cycle_notifier=self.cycle,
    )
    self.handler = fake_handler(handle=lambda sig: handle_result)
    self.settings = {}
    self.config = ExecutionConfig(
      volume_decision_enabled=True,
      capital=1000.0,
      risk_percentage=2.0,
      use_account_equity=None,
    )
    self._market_type = "FAKE_MKT"
    self._connected = connected
    self.admin_calls = []
    self.system_calls = []
    self.magic_calls = []

  # Hooks
  def _build_executor(self):  # pragma: no cover - unused (init bypassed)
    return None

  def _connect_broker(self):  # pragma: no cover
    return True

  def _disconnect_broker(self):  # pragma: no cover
    pass

  def _account_footer(self):
    return "FOOTER"

  @property
  def _account_id(self):
    return "ACC"

  def _magic_for(self, strategy):
    self.magic_calls.append(strategy)
    return 777

  def _position_cdc_kwargs(self):  # pragma: no cover
    return {}

  def _start_broker_jobs(self, stop_event):  # pragma: no cover
    pass

  def _ensure_connected(self):
    return self._connected

  def _is_connected(self):
    return self._connected

  def _flat_match_key(self, pos):  # pragma: no cover - admin routing overridden below
    return getattr(pos, "ticket", None)

  def _flat_db_match_keys(self, db_pos):  # pragma: no cover
    return {db_pos.get("ref_id"), db_pos.get("ref_source_id")}

  # Override the (now concrete) shared FLAT handler to assert routing only.
  def _handle_admin_message(self, raw, *, private=False):
    self.admin_calls.append((raw, private))

  # Record dispatched runtime SYSTEM actions (the base parses the envelope and
  # routes by identity, then calls this hook; the connection check belongs to
  # whichever action needs the platform), then delegate like a real market does
  # — the base owns WORKER_SETTINGS_UPDATE, so swallowing everything here would
  # hide it.
  def _handle_system_action(self, action, data):
    self.system_calls.append((action, data))
    super()._handle_system_action(action, data)


# ── Abstract enforcement ──────────────────────────────────────────────────── #


def test_cannot_instantiate_base_directly():
  with pytest.raises(TypeError):
    BaseSignalProcessor(None, {})  # abstract methods unimplemented


def test_incomplete_subclass_is_abstract():
  class Incomplete(BaseSignalProcessor):
    name = "X"
    presenter = FakePresenter

    # Implement everything EXCEPT the FLAT match-key hooks.
    def _build_executor(self):
      return None

    def _connect_broker(self):
      return True

    def _disconnect_broker(self):
      pass

    def _account_footer(self):
      return ""

    @property
    def _account_id(self):
      return ""

    def _magic_for(self, strategy):
      return None

    def _position_cdc_kwargs(self):
      return {}

    def _start_broker_jobs(self, stop_event):
      pass

  with pytest.raises(TypeError):
    Incomplete(None, {})


# ── Shared _process_message ────────────────────────────────────────────────── #


def test_entry_signal_inserts_position_with_market_and_magic():
  result = {"success": True, "ticket": 555, "price": 30000.0, "volume": 0.02}
  proc = FakeProcessor(result)
  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert len(proc.db.inserted) == 1
  row = proc.db.inserted[0]
  assert row["strategy_code"] == 777  # came from the broker hook (_magic_for)
  assert row["market_type"] == "FAKE_MKT"
  assert row["action"] == "long"
  assert proc.notifications == ["filled:LONG:555"]
  # _magic_for is called twice: once by the unknown-strategy guard, once by
  # _persist_success when stamping the OPENED row's strategy_code.
  assert proc.magic_calls == ["strat-1", "strat-1"]


def test_exit_signal_updates_status():
  result = {
    "success": True,
    "ticket": 9,
    "source_ticket": 5,
    "price": 31000.0,
    "volume": 0.02,
  }
  proc = FakeProcessor(result)
  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.SL).model_dump_json()
  )

  assert proc.db.inserted == []
  assert len(proc.db.updated) == 1
  assert proc.db.updated[0]["ref_source_id"] == 5
  assert proc.notifications == ["filled:SL:5"]


def test_blocked_entries_are_skipped():
  # BLOCK_SIGNAL sets _signals_blocked; every new entry is then skipped (no order,
  # no DB write, no notification) until ALLOW_SIGNAL clears it. The exits, which
  # still run, are covered against the real store in test_pending_exits.py.
  result = {"success": True, "ticket": 555, "price": 30000.0, "volume": 0.02}
  proc = FakeProcessor(result)
  proc._signals_blocked = True
  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )
  assert proc.db.inserted == []
  assert proc.db.logged == []
  assert proc.notifications == []


def test_signals_resume_after_unblock():
  result = {"success": True, "ticket": 555, "price": 30000.0, "volume": 0.02}
  proc = FakeProcessor(result)
  proc._signals_blocked = True
  proc._signals_blocked = False  # ALLOW_SIGNAL cleared the gate
  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )
  assert len(proc.db.inserted) == 1
  assert proc.notifications == ["filled:LONG:555"]


def test_zero_fill_price_falls_back_to_signal_price():
  # Binance testnet can return price=0 on a filled MARKET order (entries AND
  # closes such as FLAT). The processor must substitute signal.price so neither
  # the DB row nor the notification records a misleading 0.0.
  result = {
    "success": True,
    "ticket": 9,
    "source_ticket": 5,
    "price": 0.0,
    "volume": 0.02,
  }
  proc = FakeProcessor(result)
  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.FLAT, price=65000.0).model_dump_json(),
  )
  # Both the position log and the close-status update record the signal price.
  assert proc.db.logged[0]["price"] == 65000.0
  assert proc.db.updated[0]["closed_price"] == 65000.0


def test_zero_fill_price_with_no_signal_price_stays_zero():
  # No fallback available (signal carries no price) → leave the result untouched
  # rather than inventing a price.
  result = {
    "success": True,
    "ticket": 9,
    "source_ticket": 5,
    "price": 0.0,
    "volume": 0.02,
  }
  proc = FakeProcessor(result)
  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.FLAT, price=None).model_dump_json(),
  )
  assert proc.db.logged[0]["price"] == 0.0


def test_failed_result_sends_failure_notification():
  proc = FakeProcessor({"success": False, "retcode": -1, "comment": "boom"})
  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )
  assert proc.db.inserted == []
  assert proc.notifications == ["failed:LONG"]


# ── MAX_OPEN_ORDERS exposure guard ─────────────────────────────────────────── #


def _open_row(strategy, symbol, signal_uxid=None):
  return {
    "strategy": strategy,
    "symbol": symbol,
    "status": "OPENED",
    "signal_uxid": signal_uxid,
    "ref_source_id": f"{strategy}:{symbol}:{signal_uxid}",
  }


def _capturing_handler(proc, result):
  """Replace the handler with one that records the signals it was asked to
  execute, so a test can assert the broker path was (not) reached."""
  seen = []
  proc.handler = fake_handler(handle=lambda sig: seen.append(sig) or result)
  return seen


def test_entry_rejected_when_at_max_open_orders():
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.settings = {"max_open_orders": 2}
  proc.db.open_positions = [_open_row("s1", "AAA"), _open_row("s2", "BBB")]
  seen = _capturing_handler(proc, {"success": True})

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, symbol="CCC").model_dump_json(),
  )

  # Broker execution never runs for a rejected entry.
  assert seen == []
  # Not tracked as an OPENED position...
  assert proc.db.inserted == []
  # ...but recorded as a REJECTED row so PositionCDC forwards it to the broker.
  assert len(proc.db.rejected) == 1
  rej = proc.db.rejected[0]
  assert rej["symbol"] == "CCC"
  assert rej["action"] == "long"
  assert "Max open orders reached (2/2)" in rej["comment"]
  # Audit-logged and reported on the community channel.
  assert len(proc.db.logged) == 1
  assert proc.notifications == ["order_rejected:LONG:" + rej["comment"]]


def test_entry_allowed_when_below_max_open_orders():
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.settings = {"max_open_orders": 5}
  proc.db.open_positions = [_open_row("s1", "AAA")]

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, symbol="CCC").model_dump_json(),
  )

  # Normal entry path: inserted as OPENED, no REJECTED row, filled notification.
  assert proc.db.rejected == []
  assert len(proc.db.inserted) == 1
  assert proc.notifications == ["filled:LONG:1"]


def test_entry_rejected_when_symbol_already_open_same_strategy():
  # One-open-order-per-symbol: an entry on a symbol this same strategy already
  # holds is REJECTED (no re-entry/scale-in while an order is live on the symbol).
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD")]
  seen = _capturing_handler(proc, {"success": True})

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG, symbol="XAUUSD", strategy="strat-1"
    ).model_dump_json(),
  )

  # Broker execution never runs; recorded as a REJECTED row + audit log + notice.
  assert seen == []
  assert proc.db.inserted == []
  assert len(proc.db.rejected) == 1
  rej = proc.db.rejected[0]
  assert rej["symbol"] == "XAUUSD"
  assert "open position on symbol" in rej["comment"]
  assert len(proc.db.logged) == 1
  assert proc.notifications == ["order_rejected:LONG:" + rej["comment"]]


def test_entry_rejected_when_symbol_open_under_other_strategy():
  # An order open on the symbol under a *different* strategy also blocks a new
  # entry (regardless of the MAX_OPEN_ORDERS cap, which is disabled here).
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD")]
  seen = _capturing_handler(proc, {"success": True})

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG, symbol="XAUUSD", strategy="strat-2"
    ).model_dump_json(),
  )

  assert seen == []
  assert len(proc.db.rejected) == 1
  assert "strat-1" in proc.db.rejected[0]["comment"]


def test_entry_allowed_when_symbol_open_under_other_strategy_and_multi_allowed():
  # FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL: a different strategy's position on
  # the symbol no longer blocks — the market keeps them isolated via magic.
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD")]
  seen = _capturing_handler(proc, {"success": True, "ticket": 1})
  proc.handler.strategy = SimpleNamespace(allows_multi_strategy_per_symbol=True)

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG, symbol="XAUUSD", strategy="strat-2"
    ).model_dump_json(),
  )

  assert len(seen) == 1
  assert proc.db.rejected == []


def test_entry_rejected_when_symbol_open_under_same_strategy_even_if_multi_allowed():
  # The toggle exempts *other* strategies only — this strategy's own open
  # position on the symbol still blocks a fresh entry.
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD")]
  seen = _capturing_handler(proc, {"success": True})
  proc.handler.strategy = SimpleNamespace(allows_multi_strategy_per_symbol=True)

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG, symbol="XAUUSD", strategy="strat-1"
    ).model_dump_json(),
  )

  assert seen == []
  assert len(proc.db.rejected) == 1


def test_entry_allowed_when_symbol_has_no_open_order():
  # A different symbol with no open order proceeds normally even while another
  # symbol is held.
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD")]

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, symbol="BTCUSDT").model_dump_json(),
  )

  assert proc.db.rejected == []
  assert len(proc.db.inserted) == 1
  assert proc.notifications == ["filled:LONG:1"]


def test_exit_signal_not_gated_by_max_open_orders():
  # An exit (SL) must still be processed when the worker is at its cap so a
  # position can always be closed.
  proc = FakeProcessor(
    {"success": True, "ticket": 9, "source_ticket": 5, "price": 1990.0, "volume": 0.1}
  )
  proc.settings = {"max_open_orders": 1}
  proc.db.open_positions = [_open_row("s1", "AAA"), _open_row("s2", "BBB")]

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.SL).model_dump_json()
  )

  assert proc.db.rejected == []
  assert len(proc.db.updated) == 1
  assert proc.notifications == ["filled:SL:5"]


def test_max_open_orders_zero_disables_cap():
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.settings = {"max_open_orders": 0}
  proc.db.open_positions = [_open_row("s1", "AAA"), _open_row("s2", "BBB")]

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, symbol="CCC").model_dump_json(),
  )

  assert proc.db.rejected == []
  assert len(proc.db.inserted) == 1


# ── Audit trail records the stop actually placed ───────────────────────────── #


def test_log_position_records_the_broker_side_stop():
  # The broker widened the stop to satisfy its minimum distance. The audit row
  # must hold what the position really carries, not what the signal asked for —
  # it is the record of the risk actually taken.
  proc = FakeProcessor(
    {
      "success": True,
      "ticket": 1,
      "price": 2000.0,
      "volume": 0.33,
      "sl": 1999.39,
      "tp": 2000.11,
    }
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, sl=1999.45, tp2=2000.05).model_dump_json(),
  )

  assert proc.db.logged[0]["sl"] == 1999.39


def test_log_position_falls_back_to_the_signal_stop():
  # Exits carry no stop of their own, so the signal's value still lands in the
  # audit row rather than a null.
  proc = FakeProcessor(
    {"success": True, "ticket": 9, "source_ticket": 5, "price": 1990.0, "volume": 0.1}
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.SL, sl=1990.0).model_dump_json(),
  )

  assert proc.db.logged[0]["sl"] == 1990.0


def test_log_position_keeps_tp1_as_the_signal_partial_target():
  # tp1 is the partial-close level, a different concept from the full-exit TP
  # resting at the broker — result["tp"] must not overwrite it.
  proc = FakeProcessor(
    {
      "success": True,
      "ticket": 1,
      "price": 2000.0,
      "volume": 0.1,
      "sl": 1990.0,
      "tp": 2050.0,
    }
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, tp1=2020.0, tp2=2050.0).model_dump_json(),
  )

  assert proc.db.logged[0]["tp1"] == 2020.0


# ── Stale-signal guard ─────────────────────────────────────────────────────── #


def _quoting_handler(proc, quote, result):
  """Give the processor a handler whose market strategy reports *quote* as the
  live entry price, and record the signals it was asked to execute."""
  seen = []
  proc.handler = fake_handler(
    handle=lambda sig: seen.append(sig) or result,
    strategy=SimpleNamespace(entry_price=lambda sig: quote),
  )
  return seen


def test_entry_rejected_when_market_already_past_tp():
  # The XPDUSD failure: signal planned at 1375 with TP 1377, but the ask has
  # already run to 1388. The entry must never reach the broker.
  proc = FakeProcessor({"success": True, "ticket": 1})
  seen = _quoting_handler(proc, 1388.0, {"success": True})

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG, symbol="XPDUSD", price=1375.0, sl=1370.0, tp2=1377.0
    ).model_dump_json(),
  )

  assert seen == []
  assert proc.db.inserted == []
  assert len(proc.db.rejected) == 1
  rej = proc.db.rejected[0]
  assert rej["symbol"] == "XPDUSD"
  assert "already reached its take-profit" in rej["comment"]
  assert proc.notifications == ["order_rejected:LONG:" + rej["comment"]]


def test_entry_rejected_when_market_already_past_sl():
  proc = FakeProcessor({"success": True, "ticket": 1})
  seen = _quoting_handler(proc, 1985.0, {"success": True})

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert seen == []
  assert len(proc.db.rejected) == 1
  assert "already reached its stop-loss" in proc.db.rejected[0]["comment"]


def test_entry_rejected_when_drift_exceeds_limit():
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.settings = {"max_entry_drift_r_percent": 50}
  seen = _quoting_handler(proc, 2006.0, {"success": True})

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert seen == []
  assert len(proc.db.rejected) == 1
  assert "price moved too far" in proc.db.rejected[0]["comment"]


def test_entry_allowed_when_quote_is_close_to_the_signal():
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2002.0, "volume": 0.1})
  _quoting_handler(
    proc, 2002.0, {"success": True, "ticket": 1, "price": 2002.0, "volume": 0.1}
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert proc.db.rejected == []
  assert len(proc.db.inserted) == 1
  assert proc.notifications == ["filled:LONG:1"]


def _risk_checking_handler(proc, check, result=None):
  """A handler whose market answers the risk ceiling with *check*."""
  seen = []
  proc.handler = fake_handler(
    handle=lambda sig: seen.append(sig) or (result or {"success": True}),
    strategy=SimpleNamespace(
      entry_price=lambda sig: 2000.0, entry_risk_rejection=check
    ),
  )
  return seen


def test_entry_over_the_risk_ceiling_is_recorded_as_rejected():
  """Through the REJECTED path, not as a failed order: only that one writes the
  row the CDC publishes, so the broker learns the account did not take it."""
  proc = FakeProcessor({"success": True, "ticket": 1})
  seen = _risk_checking_handler(proc, lambda sig: "2.0x the risk asked for")

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert seen == []
  assert proc.db.inserted == []
  assert [r["comment"] for r in proc.db.rejected] == ["2.0x the risk asked for"]
  assert proc.notifications == ["order_rejected:LONG:2.0x the risk asked for"]


def test_the_risk_ceiling_is_wired_from_the_setting_to_the_executor(config):
  """The real market strategy and executor: 2% of 250 allows half the minimum
  lot, so the same signal is placed with the ceiling off and rejected with it."""
  for ratio, placed in ((0.0, 1), (1.5, 0)):
    cfg = replace(config, capital=250.0, forex_max_risk_ratio=ratio)
    gateway = FakePlatformGateway()
    executor = ForexExecutor(
      gateway=gateway, config=cfg, strategy_magic_map={"strat-1": 12345}
    )
    market = ForexMarket(executor, cfg)
    proc = FakeProcessor({"success": True, "ticket": 1})
    proc.handler = fake_handler(handle=market.entry, strategy=market)

    proc._process_message(
      NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
    )

    assert len(gateway.placed) == placed
    assert len(proc.db.rejected) == 1 - placed


def test_entry_is_refused_when_the_risk_check_fails():
  def check(sig):
    raise RuntimeError("terminal gone")

  proc = FakeProcessor({"success": True, "ticket": 1})
  seen = _risk_checking_handler(proc, check)

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert seen == []
  assert "risk check failed" in proc.db.rejected[0]["comment"]


def test_exit_signal_is_not_gated_by_the_risk_ceiling():
  def check(sig):
    raise AssertionError("an exit must not be checked")

  proc = FakeProcessor({"success": True, "ticket": 1})
  seen = _risk_checking_handler(
    proc, check, {"success": True, "ticket": 1, "price": 2050.0, "volume": 0.1}
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.TP2).model_dump_json()
  )

  assert len(seen) == 1
  assert proc.db.rejected == []


def test_exit_signal_not_gated_by_stale_guard():
  # An exit must always be executable, however far the market has run — a TP2
  # exit is *expected* to arrive with the price through the target.
  proc = FakeProcessor(
    {"success": True, "ticket": 9, "source_ticket": 5, "price": 2050.0, "volume": 0.1}
  )
  _quoting_handler(
    proc,
    2060.0,
    {
      "success": True,
      "ticket": 9,
      "source_ticket": 5,
      "price": 2050.0,
      "volume": 0.1,
    },
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.TP2).model_dump_json()
  )

  assert proc.db.rejected == []
  assert proc.notifications == ["filled:TP2:5"]


def test_entry_proceeds_when_no_live_quote_is_available():
  # A missing quote must not block trading — the guard simply has nothing to
  # judge on and defers to the broker.
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  _quoting_handler(
    proc, None, {"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1}
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert proc.db.rejected == []
  assert len(proc.db.inserted) == 1


def test_entry_proceeds_when_quote_lookup_raises():
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})

  def _boom(_sig):
    raise RuntimeError("broker unreachable")

  proc.handler = fake_handler(
    handle=lambda sig: {
      "success": True,
      "ticket": 1,
      "price": 2000.0,
      "volume": 0.1,
    },
    strategy=SimpleNamespace(entry_price=_boom),
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert proc.db.rejected == []
  assert len(proc.db.inserted) == 1


def test_cheaper_db_guards_run_before_the_quote_lookup():
  # The staleness guard needs a broker round-trip, so an entry already rejected
  # by a DB-only guard must not pay for one.
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD")]
  quote_calls = []

  def _quote(_sig):
    quote_calls.append(_sig)
    return 2000.0

  proc.handler = fake_handler(
    handle=lambda sig: {"success": True},
    strategy=SimpleNamespace(entry_price=_quote),
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.LONG).model_dump_json()
  )

  assert quote_calls == []
  assert len(proc.db.rejected) == 1
  assert "already has an open order" in proc.db.rejected[0]["comment"]


def test_unknown_strategy_signal_is_skipped_with_alert():
  # A FOREX signal for a strategy that isn't in STRATEGY_MAGIC_MAP used to bubble
  # a KeyError out of the executor as an unhandled "manual reconciliation may be
  # required" error. It must now be skipped cleanly with an operator alert.
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  seen = _capturing_handler(proc, {"success": True})

  def _raise_key_error(strategy):
    proc.magic_calls.append(strategy)
    raise KeyError(f"Strategy '{strategy}' not found in strategy_magic_map.")

  proc._magic_for = _raise_key_error

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, strategy="MT5_MULTI_M5_V1").model_dump_json(),
  )

  # Broker execution never runs; nothing recorded in the DB.
  assert seen == []
  assert proc.db.inserted == []
  assert proc.db.logged == []
  assert proc.db.rejected == []
  assert proc.notifications == []
  # Operator is alerted via the management notifier (routes to Telegram).
  assert len(proc.mgmt_notifications) == 1
  assert "MT5_MULTI_M5_V1" in proc.mgmt_notifications[0]


def test_admin_subject_routed_to_hook():
  proc = FakeProcessor({"success": True})
  proc._process_message(NatsSubjectEnum.ADMIN, '{"action":"FLAT"}')
  assert proc.admin_calls == [('{"action":"FLAT"}', False)]
  assert proc.db.logged == []  # not treated as a signal


def test_private_admin_subject_routed_to_hook():
  proc = FakeProcessor({"success": True})
  proc._process_message(NatsSubjectEnum.PRIVATE_ADMIN, '{"action":"FLAT"}')
  assert proc.admin_calls == [('{"action":"FLAT"}', True)]
  assert proc.db.logged == []  # not treated as a signal


# A runtime SYSTEM broadcast: the broker's leverage settings changed after this
# worker was already connected, so it cannot ride in the handshake ACK.
def _leverage_broadcast(account_id="FAKE_MKT-FAKE_GW-acct-1", **fields):
  import json as _json

  return _json.dumps(
    {
      "action": SystemActionEnum.CRYPTO_LEVERAGE_INIT.value,
      "timestamp": "2026-06-30T00:00:00+00:00",
      "account_id": account_id,
      **fields,
    }
  )


def test_system_subject_parsed_and_dispatched_to_action_hook():
  proc = FakeProcessor({"success": True})
  proc.settings = {"account_id": "FAKE_MKT-FAKE_GW-acct-1"}

  proc._process_message(
    NatsSubjectEnum.SYSTEM,
    _leverage_broadcast(symbols=["BTC", "ETH"], default_leverage=10),
  )

  assert len(proc.system_calls) == 1
  action, data = proc.system_calls[0]
  assert action == SystemActionEnum.CRYPTO_LEVERAGE_INIT
  assert data["symbols"] == ["BTC", "ETH"]
  assert proc.db.logged == []  # not treated as a signal


def test_system_matching_account_id_dispatched():
  proc = FakeProcessor({"success": True})
  # account_id is already "<market>-<gateway>-<id>" by the time Settings hands
  # it over (see Settings._validate_market_requirements) — processor compares as-is.
  proc.settings = {"account_id": "FAKE_MKT-acct-1"}

  proc._process_message(
    NatsSubjectEnum.SYSTEM, _leverage_broadcast("FAKE_MKT-acct-1", symbols=["BTC"])
  )

  assert len(proc.system_calls) == 1


def test_system_wrong_account_id_silently_skips():
  proc = FakeProcessor({"success": True})
  proc.settings = {"account_id": "FAKE_MKT-acct-1"}

  proc._process_message(
    NatsSubjectEnum.SYSTEM, _leverage_broadcast("FAKE_MKT-other", symbols=["BTC"])
  )

  assert proc.system_calls == []


def test_system_malformed_json_dropped_without_dispatch():
  proc = FakeProcessor({"success": True})
  proc._process_message(NatsSubjectEnum.SYSTEM, "not json {{")
  assert proc.system_calls == []


def test_system_invalid_envelope_dropped_without_dispatch():
  proc = FakeProcessor({"success": True})
  # Unknown action fails SystemActionEnum validation → dropped before dispatch.
  proc._process_message(
    NatsSubjectEnum.SYSTEM, '{"action":"NOPE","timestamp":"2026-06-30T00:00:00+00:00"}'
  )
  assert proc.system_calls == []


def test_worker_connected_payload_includes_identity_market_and_gateway():
  proc = FakeProcessor({"success": True})
  proc.settings = {"account_id": "FAKE_MKT-FAKE_GW-acct-1", "gw_key": "FAKE_GW"}
  proc._gateway_setting_key = "gw_key"
  import json as _json

  payload = _json.loads(proc._worker_connected_payload())
  assert payload["action"] == SystemActionEnum.WORKER_CONNECTED.value
  assert payload["account_id"] == "FAKE_MKT-FAKE_GW-acct-1"
  assert payload["market"] == "FAKE_MKT"  # FakeProcessor._market_type
  assert payload["gateway"] == "FAKE_GW"
  assert payload["timestamp"]  # auto-stamped


def test_worker_connected_payload_none_without_account_id():
  proc = FakeProcessor({"success": True})
  proc.settings = {}  # no account_id derived yet
  assert proc._worker_connected_payload() is None


# ── WORKER_CONNECTED handshake (request/reply) ─────────────────────────────── #


class FakePublisher:
  """Records each request() call; returns/raises the next queued response."""

  def __init__(self, responses):
    self.responses = list(responses)
    self.requests = []

  def request(self, subject, data, timeout=5.0):
    self.requests.append((subject, data, timeout))
    resp = self.responses.pop(0)
    if isinstance(resp, Exception):
      raise resp
    return resp


def _connected_proc():
  proc = FakeProcessor({"success": True})
  proc.settings = {"account_id": "FAKE_MKT-FAKE_GW-acct-1", "gw_key": "FAKE_GW"}
  proc._gateway_setting_key = "gw_key"
  proc.subscriber = None
  return proc


@pytest.fixture(autouse=True)
def _no_handshake_jitter(monkeypatch):
  """Pin the pre-request jitter to 0 so handshake tests are deterministic and
  don't pay a real 0-0.5s sleep."""
  monkeypatch.setattr(system_module.random, "uniform", lambda a, b: 0)


def test_announce_worker_connected_ack_needs_no_dispatch():
  proc = _connected_proc()
  proc.publisher = FakePublisher(
    [
      '{"action":"WORKER_CONNECTED_ACK","timestamp":"2026-06-30T00:00:00+00:00",'
      '"account_id":"FAKE_MKT-FAKE_GW-acct-1"}'
    ]
  )
  proc._announce_worker_connected()

  assert len(proc.publisher.requests) == 1
  subject, payload, timeout = proc.publisher.requests[0]
  assert subject == NatsSubjectEnum.HANDSHAKE
  import json as _json

  assert _json.loads(payload)["action"] == SystemActionEnum.WORKER_CONNECTED.value
  assert timeout == 5


_REFUSED = (
  '{"action":"WORKER_CONNECTED_ERROR","timestamp":"2026-06-30T00:00:00+00:00",'
  '"account_id":"FAKE_MKT-FAKE_GW-acct-1","reason":"key in use"}'
)
_ACCEPTED = (
  '{"action":"WORKER_CONNECTED_ACK","timestamp":"2026-06-30T00:00:00+00:00",'
  '"account_id":"FAKE_MKT-FAKE_GW-acct-1"}'
)


class FakeTimer:
  """Stands in for ``threading.Timer``: a test decides when the time is up."""

  started: list["FakeTimer"] = []

  def __init__(self, interval, function):
    self.interval, self.function = interval, function
    self.cancelled = False

  def start(self):
    FakeTimer.started.append(self)

  def cancel(self):
    self.cancelled = True


@pytest.fixture(autouse=True)
def _timers(monkeypatch):
  FakeTimer.started = []
  monkeypatch.setattr(system_module.threading, "Timer", FakeTimer)
  return FakeTimer.started


def _handled(proc) -> list[SignalActionEnum]:
  """The actions that reach the handler from here on."""
  handled = []

  def handle(signal):
    handled.append(signal.action)
    return {"success": True, "ticket": 1, "price": 1.0, "volume": 0.1}

  proc.handler = fake_handler(handle=handle)
  return handled


def test_a_worker_the_broker_refused_does_nothing_that_is_not_its_own(_timers):
  """Its key may belong to another account, whose signals it then receives. On an
  exchange a FLAT closes whatever is open on the symbol."""
  proc = _connected_proc()
  proc._live_positions_carry_strategy = False
  handled = _handled(proc)
  proc.publisher = FakePublisher([_REFUSED])
  proc._announce_worker_connected()

  assert len(proc.publisher.requests) == 1 and len(_timers) == 1
  exits = (SignalActionEnum.FLAT, SignalActionEnum.SL)
  for action in (SignalActionEnum.LONG, *exits):
    proc._process_signal(make_signal(action))
  # Left unrecorded, so that a replay may still execute them.
  assert handled == [] and proc.db.logged == []

  signal = make_signal(SignalActionEnum.LONG)
  proc.db.open_positions = [{"strategy": signal.strategy, "symbol": signal.symbol}]
  for action in (SignalActionEnum.LONG, *exits):
    proc._process_signal(make_signal(action))
  assert handled == list(exits)


def test_a_refused_worker_told_apart_by_magic_numbers_waits_for_them(_timers):
  proc = _connected_proc()
  handled = _handled(proc)
  proc.publisher = FakePublisher([_REFUSED])
  proc._announce_worker_connected()
  signal = make_signal(SignalActionEnum.FLAT)
  proc.db.open_positions = [{"strategy": signal.strategy, "symbol": signal.symbol}]

  proc._process_signal(signal)
  assert handled == [] and proc.db.logged == [] and proc.mgmt_notifications == []


def test_a_refused_worker_asks_again_and_trades_once_accepted(_timers, monkeypatch):
  proc = _connected_proc()
  handled = _handled(proc)
  said = []
  monkeypatch.setattr(
    system_module.log, "error", lambda msg, *a: said.append(("error", msg % a))
  )
  monkeypatch.setattr(
    system_module.log, "warning", lambda msg, *a: said.append(("warning", msg % a))
  )
  proc.publisher = FakePublisher([_REFUSED, _REFUSED, "not json", _ACCEPTED])
  proc._announce_worker_connected()
  for attempt in range(3):
    assert len(_timers) == attempt + 1
    _timers[attempt].function()

  assert len(proc.publisher.requests) == 4 and len(_timers) == 3
  proc._process_signal(make_signal(SignalActionEnum.LONG))
  assert handled == [SignalActionEnum.LONG]
  # ERROR lines reach the operator's chat: one per reason, not one per attempt.
  assert [level for level, text in said if "key in use" in text] == ["error", "warning"]


def test_a_worker_configured_before_keeps_trading_while_it_asks_again(_timers):
  proc = _connected_proc()
  handled = _handled(proc)
  proc.publisher = FakePublisher([_ACCEPTED, _REFUSED])
  proc._announce_worker_connected()
  proc._announce_worker_connected()  # a reconnect

  assert len(_timers) == 1
  proc._process_signal(make_signal(SignalActionEnum.LONG))
  assert handled == [SignalActionEnum.LONG]


def test_jobs_wait_until_the_broker_accepts_the_worker(monkeypatch):
  """The reconciler of a worker without magic numbers books live positions as
  closed, and the broker drops the reports of a key it refused."""
  proc = _connected_proc()
  started = []
  monkeypatch.setattr(proc, "_start_jobs", started.append)
  proc.publisher = FakePublisher([_REFUSED, _ACCEPTED, _ACCEPTED])
  proc._announce_worker_connected()
  proc.start_market_jobs("stop")
  assert started == []

  proc._announce_worker_connected()
  proc._announce_worker_connected()  # a later reconnect starts nothing twice
  assert started == ["stop"]


def test_jobs_start_at_once_for_an_accepted_worker(monkeypatch):
  proc = _connected_proc()
  started = []
  monkeypatch.setattr(proc, "_start_jobs", started.append)
  proc.publisher = FakePublisher([_ACCEPTED])
  proc._announce_worker_connected()
  proc.start_market_jobs("stop")

  assert started == ["stop"]


def test_an_answer_that_fails_half_way_is_asked_for_again(monkeypatch, _timers):
  """Jobs started without the magic numbers would book live positions as closed."""
  proc = _connected_proc()
  started = []
  monkeypatch.setattr(proc, "_start_jobs", started.append)
  proc.start_market_jobs("stop")
  footers = iter([RuntimeError("terminal busy"), "FOOTER"])

  def footer():
    answer = next(footers)
    if isinstance(answer, Exception):
      raise answer
    return answer

  proc._account_footer = footer
  answer = _ack_payload(settings={"signal_blocked": True}, strategy_magic_map={"A": 1})
  proc.publisher = FakePublisher([answer, answer])
  proc._announce_worker_connected()
  assert started == [] and proc._configured is False
  assert "strategy_magic_map" not in proc.settings

  _timers[-1].function()
  assert started == ["stop"] and len(_timers) == 1
  assert proc.settings["strategy_magic_map"] == {"A": 1}


def test_an_answer_without_magic_numbers_leaves_those_of_open_positions():
  proc = _magic_map_proc()
  proc.db.open_positions = [_magic_row("MT5_GOLD", 1)]
  proc.publisher = FakePublisher([_ACCEPTED])
  proc._announce_worker_connected()

  assert proc._configured and proc.executor_magic_maps == [{"MT5_GOLD": 1}]


def test_jobs_that_cannot_start_end_the_worker(monkeypatch):
  """The watchdog then starts a new one; untracked trading is the alternative."""
  proc = _connected_proc()

  def fail(stop_event):
    raise RuntimeError("can't start new thread")

  monkeypatch.setattr(proc, "_start_jobs", fail)
  closed = []
  proc.start_market_jobs("stop")
  proc.publisher = FakePublisher([_ACCEPTED])
  proc.subscriber = SimpleNamespace(
    wait_subscribed=lambda timeout: True, close=lambda: closed.append(True)
  )
  proc._announce_worker_connected()

  assert closed == [True]


def test_stopping_the_worker_stops_the_asking(_timers):
  proc = _connected_proc()
  proc.publisher = FakePublisher([_REFUSED])
  proc._announce_worker_connected()
  proc.publisher = None
  proc.shutdown()

  assert _timers[0].cancelled


def test_announce_worker_connected_retries_with_backoff_on_timeout(monkeypatch):
  sleeps = []
  monkeypatch.setattr(time, "sleep", lambda s: sleeps.append(s))
  proc = _connected_proc()
  proc.publisher = FakePublisher(
    [
      TimeoutError("no reply"),
      TimeoutError("no reply"),
      '{"action":"WORKER_CONNECTED_ACK","timestamp":"2026-06-30T00:00:00+00:00",'
      '"account_id":"FAKE_MKT-FAKE_GW-acct-1"}',
    ]
  )
  proc._announce_worker_connected()

  assert len(proc.publisher.requests) == 3
  assert sleeps == [0, 5, 10]  # leading 0 = jitter (pinned), then backoff schedule


def test_announce_worker_connected_retries_indefinitely_until_success(monkeypatch):
  sleeps = []
  monkeypatch.setattr(time, "sleep", lambda s: sleeps.append(s))
  proc = _connected_proc()
  proc.publisher = FakePublisher(
    [
      TimeoutError("no reply"),
      TimeoutError("no reply"),
      TimeoutError("no reply"),
      TimeoutError("no reply"),
      '{"action":"WORKER_CONNECTED_ACK","timestamp":"2026-06-30T00:00:00+00:00",'
      '"account_id":"FAKE_MKT-FAKE_GW-acct-1"}',
    ]
  )
  proc._announce_worker_connected()

  assert len(proc.publisher.requests) == 5
  # Leading 0 = jitter (pinned); backoff caps at its last configured value
  # rather than growing unbounded.
  assert sleeps == [0, 5, 10, 20, 20]


def test_announce_worker_connected_escalates_to_error_after_threshold(monkeypatch):
  monkeypatch.setattr(time, "sleep", lambda s: None)
  levels = []
  monkeypatch.setattr(
    processor_module.log, "warning", lambda *a, **k: levels.append("WARNING")
  )
  monkeypatch.setattr(
    processor_module.log, "error", lambda *a, **k: levels.append("ERROR")
  )
  proc = _connected_proc()
  proc.publisher = FakePublisher(
    [
      TimeoutError("no reply"),
      TimeoutError("no reply"),
      TimeoutError("no reply"),
      '{"action":"WORKER_CONNECTED_ACK","timestamp":"2026-06-30T00:00:00+00:00",'
      '"account_id":"FAKE_MKT-FAKE_GW-acct-1"}',
    ]
  )
  proc._announce_worker_connected()

  # First two timeouts stay WARNING; from _HANDSHAKE_ALERT_THRESHOLD (3) onward
  # they escalate to ERROR so TelegramLogHandler forwards an operator alert.
  assert levels == ["WARNING", "WARNING", "ERROR"]


def test_invalid_signal_notifies_operator_and_skips_execution():
  """A signal that fails validation must not silently vanish: it never reaches
  the handler/DB, and the operator is told *which* field was wrong via the
  management channel (never the community channel or the raw payload)."""
  proc = FakeProcessor({"success": True})
  # Broker's nested-`position` format → `action` is missing at the top level.
  raw = (
    '{"strategy":"S","symbol":"X","timestamp":"2026-01-01T00:00:00",'
    '"position":{"action":"LONG"}}'
  )
  proc._process_message(NatsSubjectEnum.SIGNAL, raw)

  # Never executed / persisted.
  assert proc.db.logged == []
  assert proc.db.inserted == []
  # Nothing leaked to the community channel.
  assert proc.notifications == []
  # Operator alerted on the management channel, naming the offending field.
  assert len(proc.mgmt_notifications) == 1
  assert proc.mgmt_notifications[0].startswith("rejected:")
  assert "action" in proc.mgmt_notifications[0]


def test_malformed_json_signal_is_dropped_without_notification():
  """Non-JSON payloads are logged and dropped — no notification path is taken
  (only the ValidationError branch was wired for alerts)."""
  proc = FakeProcessor({"success": True})
  proc._process_message(NatsSubjectEnum.SIGNAL, "not-json{")
  assert proc.db.logged == []
  assert proc.mgmt_notifications == []
  assert proc.notifications == []


def test_an_entry_while_disconnected_is_rejected_by_name():
  """It used to vanish: no row, no TRADE report, and a notice that named nothing."""
  proc = FakeProcessor({"success": True}, connected=False)
  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, signal_id="sig-1").model_dump_json(),
  )
  assert proc.db.inserted == []
  (row,) = proc.db.rejected
  assert row["signal_id"] == "sig-1" and "not connected" in row["comment"]
  # FAILED: the broker may send it again while it is still fresh.
  assert [r["attempt_outcome"] for r in proc.db.logged] == ["FAILED"]
  (message,) = proc.notifications
  assert message.startswith("order_rejected:LONG:XAUUSD LONG rejected")


def test_malformed_json_ignored():
  proc = FakeProcessor({"success": True})
  proc._process_message(NatsSubjectEnum.SIGNAL, "not json {{")
  assert proc.db.logged == []


# ── Scale-in (averaging) adjustment ────────────────────────────────────────── #


def _capture_signal_processor():
  """A FakeProcessor whose handler records the (possibly scaled) signal it sees."""
  result = {"success": True, "ticket": 1, "price": 66000.0, "volume": 0.5}
  proc = FakeProcessor(result)
  seen = []
  proc.handler = fake_handler(handle=lambda sig: seen.append(sig) or result)
  return proc, seen


def test_scale_position_signal_passed_to_handler_verbatim():
  # The broker already scaled SL/TP/quantity; the processor must NOT re-scale —
  # the handler sees the payload values unchanged.
  proc, seen = _capture_signal_processor()
  raw = make_signal(
    SignalActionEnum.LONG,
    quantity=0.5,
    sl=64000.0,
    tp1=65000.0,
    tp2=67000.0,
    is_scale_position=True,
    scaling={"tp": 1.1, "sl": 0.9, "quantity": 2.0},
  ).model_dump_json()
  proc._process_message(NatsSubjectEnum.SIGNAL, raw)

  assert len(seen) == 1
  sig = seen[0]
  assert sig.tp1 == 65000.0
  assert sig.tp2 == 67000.0
  assert sig.sl == 64000.0
  assert sig.quantity == 0.5
  # The scaling metadata is preserved for the executor's self-sizing path.
  assert sig.is_scale_position is True
  assert sig.scale_quantity_factor() == 2.0


def test_non_scale_position_signal_is_untouched():
  proc, seen = _capture_signal_processor()
  raw = make_signal(
    SignalActionEnum.LONG, tp1=65000.0, scaling={"tp": 1.1}
  ).model_dump_json()
  proc._process_message(NatsSubjectEnum.SIGNAL, raw)

  assert seen[0].tp1 == 65000.0  # scaling ignored without is_scale_position=True
  assert seen[0].scale_quantity_factor() == 1.0


# ── WORKER_CONNECTED ───────────────────────────────────────────────────────── #


def test_worker_connected_leaves_the_strategies_to_the_broker():
  proc = FakeProcessor({"success": True})
  proc.settings = {"account_id": "FAKE_MKT-FAKE_GW-acct-1", "gw_key": "FAKE_GW"}
  proc._gateway_setting_key = "gw_key"

  import json as _json

  assert "strategies" not in _json.loads(proc._worker_connected_payload())


# ── WORKER_CONNECTED_ACK payload ───────────────────────────────────────────── #
#
# Both connect-time config sections (magic map + signal replay) now ride inside
# the single ACK: a NATS request inbox resolves on the first message and
# unsubscribes, so anything the broker sent after it was silently dropped.


def _ack_payload(
  *,
  account_id="FAKE_MKT-FAKE_GW-acct-1",
  settings=None,
  strategy_magic_map=None,
  crypto_leverage_init=None,
  retry_signals=None,
):
  """Serialise a WORKER_CONNECTED_ACK. A section left as ``None`` is omitted from
  the JSON entirely (the broker has nothing to push for it)."""
  import json as _json

  payload = {
    "action": SystemActionEnum.WORKER_CONNECTED_ACK.value,
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "account_id": account_id,
  }
  if settings is not None:
    payload["settings"] = settings
  if strategy_magic_map is not None:
    payload["strategy_magic_map"] = strategy_magic_map
  if crypto_leverage_init is not None:
    payload["crypto_leverage_init"] = crypto_leverage_init
  if retry_signals is not None:
    payload["retry_signals"] = [s.model_dump(mode="json") for s in retry_signals]
  return _json.dumps(payload)


def _fresh_signal(action=SignalActionEnum.LONG, **overrides):
  """A signal whose ``timestamp`` is well within MAX_RETRY_TIMEOUT so it is
  eligible for replay unless the test overrides ``timestamp`` explicitly."""
  overrides.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
  return make_signal(action, **overrides)


# ── ACK: retry_signals replay ──────────────────────────────────────────────── #


def _retry_proc():
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.settings = {"account_id": "FAKE_MKT-FAKE_GW-acct-1", "gw_key": "FAKE_GW"}
  proc._gateway_setting_key = "gw_key"
  proc.subscriber = None
  return proc


def _replay(proc, signals):
  """Deliver *signals* the way the broker does — as the ACK's replay section."""
  proc.publisher = FakePublisher([_ack_payload(retry_signals=signals)])
  proc._announce_worker_connected()


def test_retry_signals_executes_fresh_signal_via_process_signal():
  proc = _retry_proc()
  sig = _fresh_signal(SignalActionEnum.LONG, signal_id="sig-fresh", symbol="AAA")

  _replay(proc, [sig])

  # The eligible signal went through the normal pipeline: it was persisted as
  # an OPENED position and a fill notification was sent to the channel.
  assert len(proc.db.inserted) == 1
  assert proc.db.inserted[0]["symbol"] == "AAA"
  assert proc.notifications == ["filled:LONG:1"]


def test_retry_signals_skips_signal_already_processed():
  proc = _retry_proc()
  proc.db.known_signal_ids.add("dup-1")
  sig = _fresh_signal(SignalActionEnum.LONG, signal_id="dup-1", symbol="AAA")

  _replay(proc, [sig])

  # A signal we've already processed must not be re-executed — no DB writes,
  # no channel notification.
  assert proc.db.inserted == []
  assert proc.db.logged == []
  assert proc.notifications == []


def test_retry_signals_skips_signal_older_than_max_retry_timeout():
  proc = _retry_proc()
  # Stamp the signal well past MAX_RETRY_TIMEOUT so the age-gate drops it.
  stale_ts = datetime.now(timezone.utc) - timedelta(seconds=MAX_RETRY_TIMEOUT + 30)
  sig = _fresh_signal(
    SignalActionEnum.LONG,
    signal_id="stale-1",
    symbol="AAA",
    timestamp=stale_ts.isoformat(),
  )

  _replay(proc, [sig])

  assert proc.db.inserted == []
  assert proc.notifications == []


def test_retry_signals_mixed_batch_only_executes_eligible():
  proc = _retry_proc()
  proc.db.known_signal_ids.add("dup")
  fresh = _fresh_signal(SignalActionEnum.LONG, signal_id="fresh", symbol="AAA")
  duplicate = _fresh_signal(SignalActionEnum.LONG, signal_id="dup", symbol="BBB")
  stale = _fresh_signal(
    SignalActionEnum.LONG,
    signal_id="stale",
    symbol="CCC",
    timestamp=(
      datetime.now(timezone.utc) - timedelta(seconds=MAX_RETRY_TIMEOUT + 5)
    ).isoformat(),
  )

  _replay(proc, [fresh, duplicate, stale])

  # Only the fresh (non-dup, in-window) signal reaches the broker path.
  assert [row["symbol"] for row in proc.db.inserted] == ["AAA"]
  assert proc.notifications == ["filled:LONG:1"]


def test_retry_signals_empty_batch_is_a_no_op():
  proc = _retry_proc()

  _replay(proc, [])

  assert proc.db.inserted == []
  assert proc.notifications == []


def test_ack_without_retry_signals_section_is_a_no_op():
  """An ACK that omits ``retry_signals`` entirely (the common case — nothing to
  catch up on) completes the handshake without touching the signal pipeline."""
  proc = _retry_proc()
  proc.publisher = FakePublisher([_ack_payload()])

  proc._announce_worker_connected()

  assert proc.db.inserted == []
  assert proc.notifications == []


def test_retry_signals_marks_executed_signal_id_in_db():
  """The processed signal_id is stored in position_logs + positions so a
  subsequent replay carrying the same id dedups against it."""
  proc = _retry_proc()
  sig = _fresh_signal(SignalActionEnum.LONG, signal_id="sig-persist", symbol="AAA")

  _replay(proc, [sig])

  assert proc.db.logged[0]["signal_id"] == "sig-persist"
  assert proc.db.inserted[0]["signal_id"] == "sig-persist"


def test_retry_signals_handles_batch_of_ten_mixed_signals():
  """A realistic-size replay batch (10 signals) mixes executable, duplicate,
  stale, and broker-failure entries. The whole batch must be drained in one
  pass — no early abort, no cross-signal interference — with each signal
  landing in the correct bucket."""
  proc = _retry_proc()
  proc.db.known_signal_ids.update({"dup-1", "dup-2"})

  fresh = [
    _fresh_signal(SignalActionEnum.LONG, signal_id=f"fresh-{i}", symbol=f"SYM{i}")
    for i in range(5)
  ]
  duplicates = [
    _fresh_signal(SignalActionEnum.LONG, signal_id="dup-1", symbol="DUPA"),
    _fresh_signal(SignalActionEnum.LONG, signal_id="dup-2", symbol="DUPB"),
  ]
  stale_ts = (
    datetime.now(timezone.utc) - timedelta(seconds=MAX_RETRY_TIMEOUT + 30)
  ).isoformat()
  stale = [
    _fresh_signal(
      SignalActionEnum.LONG, signal_id="stale-1", symbol="STA", timestamp=stale_ts
    ),
    _fresh_signal(
      SignalActionEnum.LONG, signal_id="stale-2", symbol="STB", timestamp=stale_ts
    ),
  ]
  failing = _fresh_signal(SignalActionEnum.LONG, signal_id="boom", symbol="BOOM")

  signals = fresh + duplicates + stale + [failing]
  assert len(signals) == 10

  # Every signal shares the same fake handler; make only "boom" raise so the
  # rest of the batch proves it isn't affected by one broker-side failure.
  def handle(sig):
    if sig.signal_id == "boom":
      raise RuntimeError("broker unreachable")
    return {"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1}

  proc.handler = fake_handler(handle=handle)

  _replay(proc, signals)

  # The 5 fresh, eligible entries all executed and were persisted + notified.
  assert sorted(row["symbol"] for row in proc.db.inserted) == [
    f"SYM{i}" for i in range(5)
  ]
  assert len(proc.notifications) == 5
  # Duplicates, stale entries, and the failing signal never reach persistence.
  assert not any(
    row["symbol"] in ("DUPA", "DUPB", "STA", "STB", "BOOM") for row in proc.db.inserted
  )


# ── ACK: strategy_magic_map ────────────────────────────────────────────────── #


def _magic_map_proc():
  """A connected FakeProcessor that records every executor-refresh call."""
  proc = FakeProcessor({"success": True})
  proc.settings = {
    "account_id": "FAKE_MKT-FAKE_GW-acct-1",
    "gw_key": "FAKE_GW",
  }
  proc._gateway_setting_key = "gw_key"
  proc.subscriber = None
  proc.executor_magic_maps = []
  proc._set_executor_magic_map = lambda mapping: proc.executor_magic_maps.append(
    mapping
  )
  return proc


def _push_magic_map(proc, mapping):
  """Deliver *mapping* the way the broker does — as the ACK's magic-map section."""
  proc.publisher = FakePublisher([_ack_payload(strategy_magic_map=mapping)])
  proc._announce_worker_connected()


def test_strategy_magic_map_stored_in_settings_and_propagated_to_executor():
  # A subscribed-strategy map is stored under the same settings key the legacy
  # .env value used, and pushed to the already-built executor.
  proc = _magic_map_proc()

  _push_magic_map(proc, {"MT5_GOLD": 20260409, "MT5_FX": 20260410})

  assert proc.settings["strategy_magic_map"] == {
    "MT5_GOLD": 20260409,
    "MT5_FX": 20260410,
  }
  assert proc.executor_magic_maps == [{"MT5_GOLD": 20260409, "MT5_FX": 20260410}]


def _strategies_update(strategies, magic_map=None, account="FAKE_MKT-FAKE_GW-acct-1"):
  import json as _json

  body = {
    "action": "WORKER_STRATEGIES_UPDATE",
    "account_id": account,
    "strategies": strategies,
  }
  if magic_map is not None:
    body["strategy_magic_map"] = magic_map
  return _json.dumps(body)


@pytest.mark.parametrize(
  ("strategies", "magic_map"),
  [
    (["MT5_GOLD", "MT5_FX"], {"MT5_GOLD": 1, "MT5_FX": 2}),  # one more
    (["MT5_FX"], {"MT5_FX": 2}),  # another one
    ([], {}),  # none left
    (None, {"MT5_GOLD": 1, "MT5_FX": 2, "MT5_NEW": 3}),  # all of them
  ],
)
def test_strategies_can_change_while_the_worker_runs(strategies, magic_map):
  proc = _magic_map_proc()
  _push_magic_map(proc, {"MT5_GOLD": 1})
  live = proc.settings["strategy_magic_map"]

  proc._process_message(
    NatsSubjectEnum.SYSTEM, _strategies_update(strategies, magic_map)
  )

  # The same dict: PositionCDC was given it before the change.
  assert live is proc.settings["strategy_magic_map"] and live == magic_map
  assert proc.executor_magic_maps[-1] == magic_map


def test_new_magic_numbers_alone_are_not_announced_as_new_strategies():
  proc = _magic_map_proc()
  proc._process_message(
    NatsSubjectEnum.SYSTEM, _strategies_update(["MT5_GOLD"], {"MT5_GOLD": 1})
  )
  told = len(proc.notifications)
  proc._process_message(
    NatsSubjectEnum.SYSTEM, _strategies_update(["MT5_GOLD"], {"MT5_GOLD": 5})
  )

  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 5}
  assert told == 1 and len(proc.notifications) == told


def _magic_row(strategy, magic):
  return {"id": 1, "strategy": strategy, "strategy_code": magic}


@pytest.mark.parametrize(
  "pushed", [{}, {"MT5_GOLD": 5}], ids=["strategy taken away", "another number"]
)
@pytest.mark.parametrize("restarted", [False, True])
def test_an_open_position_keeps_the_magic_it_was_opened_under(pushed, restarted):
  proc = _magic_map_proc()
  if not restarted:
    _push_magic_map(proc, {"MT5_GOLD": 1, "MT5_FX": 2})
  proc.db.open_positions = [_magic_row("MT5_GOLD", 1)]

  proc._process_message(NatsSubjectEnum.SYSTEM, _strategies_update([], pushed))
  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 1}
  assert proc.executor_magic_maps[-1] == {"MT5_GOLD": 1}

  # Closed meanwhile: the broker's map is in force before the next signal runs.
  proc.db.open_positions = []
  proc._process_signal(make_signal(SignalActionEnum.LONG))
  assert proc.settings["strategy_magic_map"] == pushed


def test_a_magic_still_in_use_is_not_given_to_another_strategy():
  """They could close each other's positions."""
  proc = _magic_map_proc()
  _push_magic_map(proc, {"MT5_GOLD": 1})
  proc.db.open_positions = [_magic_row("MT5_GOLD", 1)]
  swapped = {"MT5_GOLD": 2, "MT5_FX": 1}

  proc._process_message(NatsSubjectEnum.SYSTEM, _strategies_update(None, swapped))
  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 1}
  # Whoever reads the alert must not go looking for a missing map entry.
  why = proc._unknown_strategy_reason("MT5_FX")
  assert "magic number 1" in why and "MT5_GOLD" in why
  assert "no strategy_magic_map entry" in proc._unknown_strategy_reason("MT5_NEW")

  proc.db.open_positions = []
  proc._process_signal(make_signal(SignalActionEnum.LONG))
  assert proc.settings["strategy_magic_map"] == swapped


def test_a_strategies_update_for_another_worker_changes_nothing():
  proc = _magic_map_proc()
  _push_magic_map(proc, {"MT5_GOLD": 1})
  proc._process_message(
    NatsSubjectEnum.SYSTEM, _strategies_update([], {}, account="FAKE_MKT-FAKE_GW-other")
  )
  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 1}


def test_a_broken_strategies_update_keeps_the_magics():
  proc = _magic_map_proc()
  _push_magic_map(proc, {"MT5_GOLD": 1})
  proc._process_message(
    NatsSubjectEnum.SYSTEM, _strategies_update("MT5_FX", {"MT5_FX": "x"})
  )
  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 1}


def test_strategy_magic_map_empty_clears():
  # An explicit empty map clears the worker's magics (still propagated to the
  # executor) — distinct from omitting the section, which leaves them untouched.
  proc = _magic_map_proc()

  _push_magic_map(proc, {})

  assert proc.settings["strategy_magic_map"] == {}
  assert proc.executor_magic_maps == [{}]


def test_ack_without_magic_map_section_leaves_existing_map_untouched():
  """Omitting ``strategy_magic_map`` means "nothing to push", not "clear it" —
  a reconnect ACK that arrives without the section must not wipe the magics the
  worker is already trading under."""
  proc = _magic_map_proc()
  proc.settings["strategy_magic_map"] = {"MT5_GOLD": 20260409}
  proc.publisher = FakePublisher([_ack_payload()])

  proc._announce_worker_connected()

  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 20260409}
  assert proc.executor_magic_maps == []


def test_strategy_magic_map_unparseable_leaves_settings_untouched():
  # Nothing salvageable in the push → the section is skipped entirely rather
  # than stored as an empty map, so settings and the executor stay untouched
  # (and the handshake never crashes).
  proc = _magic_map_proc()

  _push_magic_map(proc, {"MT5_GOLD": "not-an-int"})

  assert "strategy_magic_map" not in proc.settings
  assert proc.executor_magic_maps == []


# ── ACK: both sections in one payload ──────────────────────────────────────── #


def test_ack_applies_every_config_section_before_replaying_signals():
  """Ordering is load-bearing: a replayed FOREX entry is routed by its strategy's
  magic and a replayed CRYPTO entry is sized against the exchange's leverage, so
  both config sections must land before the replay runs — otherwise the replay
  fires orders against config that hasn't been applied yet."""
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.settings = {
    "account_id": "FAKE_MKT-FAKE_GW-acct-1",
    "gw_key": "FAKE_GW",
  }
  proc._gateway_setting_key = "gw_key"
  proc.subscriber = None

  order = []
  proc._set_executor_magic_map = lambda mapping: order.append(("magic_map", mapping))
  proc._apply_market_init = lambda ack: order.append(
    ("market_init", ack.crypto_leverage_init.default_leverage)
  )
  original_process_signal = proc._process_signal

  def tracking_process_signal(signal):
    order.append(("signal", signal.signal_id))
    return original_process_signal(signal)

  proc._process_signal = tracking_process_signal

  sig = _fresh_signal(
    SignalActionEnum.LONG, signal_id="ack-all", symbol="AAA", strategy="MT5_GOLD"
  )
  proc.publisher = FakePublisher(
    [
      _ack_payload(
        strategy_magic_map={"MT5_GOLD": 20260409},
        crypto_leverage_init={"symbols": ["BTC"], "default_leverage": 10},
        retry_signals=[sig],
      )
    ]
  )

  proc._announce_worker_connected()

  assert order == [
    ("magic_map", {"MT5_GOLD": 20260409}),
    ("market_init", 10),
    ("signal", "ack-all"),
  ]
  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 20260409}
  assert proc.db.inserted[0]["symbol"] == "AAA"


# ── ACK: the settings section restores runtime toggles ─────────────────────── #


def _settings_proc():
  """A connected FakeProcessor with the signal gate at its post-restart default
  (unblocked) — the state a worker always boots into, since the toggles the ADMIN
  actions flip live in memory only."""
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.settings = {"account_id": "FAKE_MKT-FAKE_GW-acct-1", "gw_key": "FAKE_GW"}
  proc._gateway_setting_key = "gw_key"
  proc.subscriber = None
  proc._signals_blocked = False
  return proc


def test_ack_settings_restore_the_signal_block_set_before_the_restart():
  """A worker restarting under an ADMIN BLOCK_SIGNAL comes back unblocked — the
  gate is in-memory only. The broker owns that state and re-pushes it in the ACK,
  so the worker must land back in the blocked state it was left in rather than
  quietly resuming trading on an account an operator had stopped."""
  proc = _settings_proc()
  proc.publisher = FakePublisher([_ack_payload(settings={"signal_blocked": True})])

  proc._announce_worker_connected()

  assert proc._signals_blocked is True
  # Restoring goes through the ADMIN setter, so the operator gets the same alert
  # they would have for a live BLOCK_SIGNAL.
  assert proc.notifications == ["signals_blocked"]


def test_ack_settings_signal_blocked_false_leaves_a_fresh_worker_alone():
  """``false`` matches the state a fresh worker already boots into, so the shared
  ADMIN setter treats it as the no-op it is: no flip, no duplicate alert."""
  proc = _settings_proc()
  proc.publisher = FakePublisher([_ack_payload(settings={"signal_blocked": False})])

  proc._announce_worker_connected()

  assert proc._signals_blocked is False
  assert proc.notifications == []


def test_ack_settings_signal_blocked_false_clears_a_block_still_in_effect():
  """A reconnect (not a restart) keeps the in-memory gate, so an explicit
  ``false`` from the broker is a real change and must lift the block — same path,
  same alert, as an ADMIN ALLOW_SIGNAL."""
  proc = _settings_proc()
  proc._signals_blocked = True
  proc.publisher = FakePublisher([_ack_payload(settings={"signal_blocked": False})])

  proc._announce_worker_connected()

  assert proc._signals_blocked is False
  assert proc.notifications == ["signals_allowed"]


def test_ack_without_settings_section_leaves_the_toggles_untouched():
  """Omitting the section says nothing about the toggles — a worker mid-session
  keeps whatever ADMIN last set rather than being reset to the defaults."""
  proc = _settings_proc()
  proc._signals_blocked = True
  proc.publisher = FakePublisher([_ack_payload(strategy_magic_map={})])

  proc._announce_worker_connected()

  assert proc._signals_blocked is True
  assert proc.notifications == []


def test_ack_settings_restore_the_block_before_the_replay_runs():
  """The replay shares ``_process_signal`` with live traffic, so a restored block
  has to land first: applying it afterwards would let the batch fire the very
  orders the block exists to prevent."""
  proc = _settings_proc()
  sig = _fresh_signal(SignalActionEnum.LONG, signal_id="blocked-replay", symbol="AAA")
  proc.publisher = FakePublisher(
    [_ack_payload(settings={"signal_blocked": True}, retry_signals=[sig])]
  )

  proc._announce_worker_connected()

  assert proc._signals_blocked is True
  assert proc.db.inserted == []
  assert proc.notifications == ["signals_blocked"]


# ── max_open_orders: the broker owns the exposure cap ─────────────────────── #
#
# MAX_OPEN_ORDERS is no longer an .env setting. The value in force arrives in the
# ACK's settings block (and as a runtime WORKER_SETTINGS_UPDATE), and lands in
# the flat settings dict, which is exactly where guard.max_open_orders_rejection
# reads it — so the guard needs no knowledge of where the number came from.


def test_ack_settings_apply_the_brokers_max_open_orders():
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5
  proc.publisher = FakePublisher([_ack_payload(settings={"max_open_orders": 2})])

  proc._announce_worker_connected()

  assert proc.settings["max_open_orders"] == 2


def test_ack_settings_max_open_orders_zero_disables_the_cap():
  """0 is a value, not an absence — the broker's way of saying "no cap"."""
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5
  proc.publisher = FakePublisher([_ack_payload(settings={"max_open_orders": 0})])

  proc._announce_worker_connected()

  assert proc.settings["max_open_orders"] == 0


def test_ack_without_max_open_orders_keeps_the_workers_backfill():
  """A broker too old to send the field says nothing about the cap, so the
  worker's own default stands rather than being reset to no-cap."""
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5
  proc.publisher = FakePublisher([_ack_payload(settings={"signal_blocked": False})])

  proc._announce_worker_connected()

  assert proc.settings["max_open_orders"] == 5


def test_ack_negative_max_open_orders_is_dropped_on_its_own():
  """``ge=0`` — a negative cap is a broker-side bug, and salvaging it per field
  means it costs only itself: the signal block in the same push still lands."""
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5
  proc.publisher = FakePublisher(
    [_ack_payload(settings={"max_open_orders": -1, "signal_blocked": True})]
  )

  proc._announce_worker_connected()

  assert proc.settings["max_open_orders"] == 5
  assert proc._signals_blocked is True


def test_the_cap_from_the_ack_is_what_the_entry_guard_enforces():
  """End to end: the broker's number reaches the guard, not just the dict."""
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5
  proc.publisher = FakePublisher([_ack_payload(settings={"max_open_orders": 1})])
  proc._announce_worker_connected()

  proc.db.open_positions = [_open_row("other", "BBB")]
  proc._process_signal(_fresh_signal(SignalActionEnum.LONG, symbol="AAA"))

  assert proc.db.inserted == []
  assert len(proc.db.rejected) == 1
  # 1/1, not the 5/5 the worker's own backfill would have allowed.
  assert "Max open orders reached (1/1)" in proc.db.rejected[0]["comment"]


# ── WORKER_SETTINGS_UPDATE: the runtime half of the same block ────────────── #


def _settings_update_payload(settings, *, account_id="FAKE_MKT-FAKE_GW-acct-1"):
  import json as _json

  return _json.dumps(
    {
      "action": SystemActionEnum.WORKER_SETTINGS_UPDATE.value,
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "account_id": account_id,
      "settings": settings,
    }
  )


def test_system_dispatches_even_while_the_platform_is_disconnected():
  """A disconnected platform must not cost the worker a SYSTEM push.

  The settings this subject carries are in-memory state that never touches the
  platform, and the broker does not re-send until the next handshake — so a
  subject-wide connection gate would leave the worker on the old cap, or
  trading under a block an operator had set, for as long as the platform was
  down. An action that *does* reach the broker checks the connection itself
  (CRYPTO_LEVERAGE_INIT; see CryptoSignalProcessor._handle_system_action).
  """
  proc = FakeProcessor({"success": True}, connected=False)
  proc.settings = {"account_id": "FAKE_MKT-FAKE_GW-acct-1", "max_open_orders": 5}

  proc._handle_system_message(_settings_update_payload({"max_open_orders": 7}))

  assert [action for action, _ in proc.system_calls] == [
    SystemActionEnum.WORKER_SETTINGS_UPDATE
  ]
  assert proc.settings["max_open_orders"] == 7


def test_settings_update_applies_a_new_cap_without_a_reconnect():
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5

  proc._handle_system_message(_settings_update_payload({"max_open_orders": 2}))

  assert proc.settings["max_open_orders"] == 2


def test_settings_update_goes_through_the_same_setter_as_the_ack():
  """A block arriving live is indistinguishable from one restored on connect —
  same helper, so the same operator alert."""
  proc = _settings_proc()

  proc._handle_system_message(_settings_update_payload({"signal_blocked": True}))

  assert proc._signals_blocked is True
  assert proc.notifications == ["signals_blocked"]


def test_settings_update_for_another_worker_is_ignored():
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5

  proc._handle_system_message(
    _settings_update_payload({"max_open_orders": 2}, account_id="OTHER-GW-acct-9")
  )

  assert proc.settings["max_open_orders"] == 5


def test_settings_update_with_an_unusable_block_changes_nothing():
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5
  proc._signals_blocked = True

  proc._handle_system_message(
    _settings_update_payload({"max_open_orders": "lots", "signal_blocked": "maybe"})
  )

  assert proc.settings["max_open_orders"] == 5
  assert proc._signals_blocked is True


def test_settings_update_salvages_field_by_field():
  """One malformed value must not cost the other settings in the same push."""
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5

  proc._handle_system_message(
    _settings_update_payload({"max_open_orders": 3, "signal_blocked": "maybe"})
  )

  assert proc.settings["max_open_orders"] == 3
  assert proc._signals_blocked is False


def test_settings_update_omitting_a_field_leaves_it_alone():
  proc = _settings_proc()
  proc.settings["max_open_orders"] = 5
  proc._signals_blocked = True

  proc._handle_system_message(_settings_update_payload({"max_open_orders": 3}))

  assert proc.settings["max_open_orders"] == 3
  assert proc._signals_blocked is True


def test_ack_unparseable_setting_does_not_cost_the_other_sections():
  """Settings are salvaged like every other section — a malformed value is
  dropped on its own while the rest of the payload still applies."""
  proc = _magic_map_proc()
  proc._signals_blocked = False
  proc.publisher = FakePublisher(
    [
      _ack_payload(
        settings={"signal_blocked": "not-a-bool"},
        strategy_magic_map={"MT5_GOLD": 20260409},
      )
    ]
  )

  proc._announce_worker_connected()

  assert proc._signals_blocked is False
  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 20260409}


def test_ack_unknown_setting_is_reported_but_costs_nothing():
  """A newer broker pushing a toggle this worker has no field for keeps the known
  ones working; the unknown key is recorded so the version skew is visible."""
  proc = _settings_proc()
  proc.publisher = FakePublisher(
    [_ack_payload(settings={"signal_blocked": True, "future_toggle": 1})]
  )

  proc._announce_worker_connected()

  assert proc._signals_blocked is True
  from worker.schemas.inbox_schema import WorkerConnectedAckSchema

  ack = WorkerConnectedAckSchema(
    **{
      "action": SystemActionEnum.WORKER_CONNECTED_ACK.value,
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "account_id": "FAKE_MKT-FAKE_GW-acct-1",
      "settings": {"signal_blocked": True, "future_toggle": 1},
    }
  )
  assert ack.settings.signal_blocked is True
  assert any("future_toggle" in reason for reason in ack.dropped)


# ── ACK: the replay is gated on the config it depends on ───────────────────── #


def _gated_proc(blocked_reason):
  """A processor whose market blocks (or allows) the replay — standing in for
  ForexSignalProcessor._replay_blocked_reason without the MT5 stack."""
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.settings = {
    "account_id": "FAKE_MKT-FAKE_GW-acct-1",
    "gw_key": "FAKE_GW",
  }
  proc._gateway_setting_key = "gw_key"
  proc.subscriber = None
  proc._replay_blocked_reason = lambda: blocked_reason
  return proc


def test_replay_skipped_when_the_market_has_no_usable_config():
  """Ordering alone doesn't guarantee the magic map *landed*: an ACK that omits it
  (or whose map was dropped by the salvage pass) leaves a first-connect FOREX
  worker with an empty map, and every replayed entry would then be rejected as an
  unknown strategy. Skip the batch instead, so the operator gets one line naming
  the root cause."""
  proc = _gated_proc("no strategy_magic_map")
  sig = _fresh_signal(SignalActionEnum.LONG, signal_id="gated", symbol="AAA")

  proc.publisher = FakePublisher([_ack_payload(retry_signals=[sig])])
  proc._announce_worker_connected()

  assert proc.db.inserted == []  # nothing executed
  assert proc.notifications == []  # and no per-signal rejection spam


def test_replay_runs_once_the_market_reports_its_config_is_ready():
  # Same ACK, nothing blocking → the batch replays as usual.
  proc = _gated_proc(None)
  sig = _fresh_signal(SignalActionEnum.LONG, signal_id="ungated", symbol="AAA")

  proc.publisher = FakePublisher([_ack_payload(retry_signals=[sig])])
  proc._announce_worker_connected()

  assert [p["symbol"] for p in proc.db.inserted] == ["AAA"]


def test_replay_gate_is_checked_after_every_config_section_is_applied():
  """The gate asks "did the config land?", so it must run *after* the sections —
  checking it earlier would block a replay whose magic map is in the very same
  ACK."""
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.settings = {
    "account_id": "FAKE_MKT-FAKE_GW-acct-1",
    "gw_key": "FAKE_GW",
  }
  proc._gateway_setting_key = "gw_key"
  proc.subscriber = None
  # Mirrors ForexSignalProcessor._replay_blocked_reason: ready once the map is in
  # settings — which only the ACK's own magic-map section puts there.
  proc._replay_blocked_reason = lambda: (
    None if proc.settings.get("strategy_magic_map") else "no strategy_magic_map"
  )

  sig = _fresh_signal(
    SignalActionEnum.LONG, signal_id="same-ack", symbol="AAA", strategy="MT5_GOLD"
  )
  proc.publisher = FakePublisher(
    [_ack_payload(strategy_magic_map={"MT5_GOLD": 20260409}, retry_signals=[sig])]
  )

  proc._announce_worker_connected()

  assert [p["symbol"] for p in proc.db.inserted] == ["AAA"]


def test_worker_connected_reply_payload_logged_before_parsing(monkeypatch):
  """A handshake reply lands on the request's private inbox, so it never passes
  through the subscriber's "Received NATS message" DEBUG line. Log the raw bytes
  here instead — and *before* parsing, so a payload that doesn't parse at all is
  still visible rather than leaving only an exception."""
  debug_lines = []
  monkeypatch.setattr(
    processor_module.log,
    "debug",
    lambda msg, *a, **k: debug_lines.append(msg % a if a else msg),
  )
  proc = _connected_proc()
  proc.publisher = FakePublisher(["not-json{"])

  proc._announce_worker_connected()

  assert any("reply payload: not-json{" in line for line in debug_lines)


def test_worker_connected_request_payload_logged_before_sending(monkeypatch):
  """The outbound handshake rides ``publisher.request``, not ``publisher.publish``,
  so it never passes through the subscriber's "Received NATS message" DEBUG line
  either. Log the raw JSON here so ``market``/``gateway``/``strategies`` are
  visible without inferring them from the account_id-only INFO summary."""
  debug_lines = []
  monkeypatch.setattr(
    processor_module.log,
    "debug",
    lambda msg, *a, **k: debug_lines.append(msg % a if a else msg),
  )
  proc = _connected_proc()
  proc.publisher = FakePublisher([_ack_payload()])

  proc._announce_worker_connected()

  assert any(
    "request payload: " in line and '"action":"WORKER_CONNECTED"' in line
    for line in debug_lines
  )


def test_ack_crypto_leverage_init_section_reaches_the_market_hook():
  """The leverage-init pass is now an ACK section rather than a standalone SYSTEM
  action; the base parses it and hands the typed section to the market hook."""
  proc = _connected_proc()
  seen = []
  proc._apply_market_init = lambda ack: seen.append(ack.crypto_leverage_init)
  proc.publisher = FakePublisher(
    [_ack_payload(crypto_leverage_init={"symbols": ["BTC"], "default_leverage": 10})]
  )

  proc._announce_worker_connected()

  assert len(seen) == 1
  assert seen[0].symbols == ["BTC"]
  assert seen[0].default_leverage == 10


def test_ack_without_leverage_section_hands_the_hook_nothing():
  """Omitting the section skips the leverage pass — it is the only trigger, so a
  worker that wasn't asked must not re-initialise anything on its own."""
  proc = _connected_proc()
  seen = []
  proc._apply_market_init = lambda ack: seen.append(ack.crypto_leverage_init)
  proc.publisher = FakePublisher([_ack_payload(strategy_magic_map={})])

  proc._announce_worker_connected()

  assert seen == [None]


def test_ack_invalid_leverage_section_does_not_cost_the_other_sections():
  """Sections are salvaged independently — a malformed leverage block is dropped
  on its own while the magic map in the same payload still applies."""
  proc = _magic_map_proc()
  seen = []
  proc._apply_market_init = lambda ack: seen.append(ack.crypto_leverage_init)
  proc.publisher = FakePublisher(
    [
      _ack_payload(
        strategy_magic_map={"MT5_GOLD": 20260409},
        crypto_leverage_init={"default_leverage": "not-an-int"},
      )
    ]
  )

  proc._announce_worker_connected()

  assert seen == [None]
  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 20260409}


def test_ack_invalid_signal_does_not_cost_the_magic_map():
  """Sections are salvaged independently: a malformed signal in the replay must
  not stop the magic map from landing. Without the map a FOREX worker rejects
  *every* signal as an unknown strategy, so letting one bad replay entry take it
  down would turn a cosmetic broker bug into a full trading outage."""
  proc = _magic_map_proc()
  import json as _json

  raw = _json.dumps(
    {
      "action": SystemActionEnum.WORKER_CONNECTED_ACK.value,
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "account_id": "FAKE_MKT-FAKE_GW-acct-1",
      "strategy_magic_map": {"MT5_GOLD": 20260409},
      "retry_signals": [
        {"strategy": "MT5_GOLD", "symbol": "AAA"}
      ],  # no action/timestamp
    }
  )
  proc.publisher = FakePublisher([raw])

  proc._announce_worker_connected()

  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 20260409}
  assert proc.executor_magic_maps == [{"MT5_GOLD": 20260409}]
  # The unparseable signal itself is still dropped — never executed.
  assert proc.db.inserted == []


def test_ack_drops_only_the_bad_signal_and_replays_the_rest():
  """One malformed entry must not cancel the gap-fill the rest of the batch
  provides — each signal is validated on its own."""
  proc = _retry_proc()
  good = _fresh_signal(SignalActionEnum.LONG, signal_id="good", symbol="AAA")
  import json as _json

  raw = _json.dumps(
    {
      "action": SystemActionEnum.WORKER_CONNECTED_ACK.value,
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "account_id": "FAKE_MKT-FAKE_GW-acct-1",
      "retry_signals": [
        {"strategy": "S", "symbol": "BAD"},  # no action/timestamp
        good.model_dump(mode="json"),
      ],
    }
  )
  proc.publisher = FakePublisher([raw])

  proc._announce_worker_connected()

  assert [row["symbol"] for row in proc.db.inserted] == ["AAA"]
  assert proc.notifications == ["filled:LONG:1"]


def test_ack_magic_map_keeps_the_parseable_entries():
  """A corrupt magic for one strategy costs that strategy only. Its own signals
  are then rejected loudly by the unknown-strategy guard, which is a far better
  failure than every strategy losing its magic at once."""
  proc = _magic_map_proc()

  _push_magic_map(proc, {"MT5_GOLD": 20260409, "MT5_FX": "not-an-int"})

  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 20260409}
  assert proc.executor_magic_maps == [{"MT5_GOLD": 20260409}]


def test_ack_wholly_unparseable_magic_map_is_not_read_as_a_clear():
  """Salvaging nothing from a non-empty push leaves the current map alone rather
  than storing ``{}`` — an empty map is the broker's explicit "clear my magics"
  instruction, and a parse failure must never be mistaken for one."""
  proc = _magic_map_proc()
  proc.settings["strategy_magic_map"] = {"MT5_GOLD": 20260409}

  _push_magic_map(proc, {"MT5_GOLD": "not-an-int"})

  assert proc.settings["strategy_magic_map"] == {"MT5_GOLD": 20260409}
  assert proc.executor_magic_maps == []


def test_ack_envelope_error_still_drops_everything():
  """Section salvage does not extend to the envelope: an ACK with no account_id
  addresses nobody, so there is nothing to apply it to."""
  proc = _magic_map_proc()
  import json as _json

  raw = _json.dumps(
    {
      "action": SystemActionEnum.WORKER_CONNECTED_ACK.value,
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "strategy_magic_map": {"MT5_GOLD": 20260409},
    }
  )
  proc.publisher = FakePublisher([raw])

  proc._announce_worker_connected()

  assert "strategy_magic_map" not in proc.settings
  assert proc.executor_magic_maps == []


@pytest.mark.parametrize("action", ["RETRY_SIGNALS", "STRATEGY_MAGIC_MAP"])
def test_removed_system_actions_are_no_longer_recognised(action):
  """Neither survives as a standalone SYSTEM action — both are connect-time only
  and the broker delivers them as sections of the ACK. A stale broker still
  publishing them fails envelope validation and is ignored, never executed.
  (``CRYPTO_LEVERAGE_INIT`` deliberately remains: it is the one piece of config
  that also changes at runtime, so it needs the always-live SYSTEM broadcast.)"""
  assert not hasattr(SystemActionEnum, action)

  proc = _magic_map_proc()
  import json as _json

  raw = _json.dumps(
    {
      "action": action,
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "account_id": "FAKE_MKT-FAKE_GW-acct-1",
      "strategy_magic_map": {"MT5_GOLD": 20260409},
    }
  )
  proc._process_message(NatsSubjectEnum.SYSTEM, raw)

  assert "strategy_magic_map" not in proc.settings
  assert proc.executor_magic_maps == []


def test_leverage_init_reaches_the_same_pass_from_both_delivery_paths():
  """The ACK section and the runtime SYSTEM broadcast carry the same payload and
  must converge on one leverage-init pass — the connect-time and runtime paths
  differ only in how the message got here."""
  from worker.gateways.crypto.signal_processor import CryptoSignalProcessor
  from worker.schemas.inbox_schema import WorkerConnectedAckSchema
  from worker.schemas.system_schema import SystemCryptoLeverageInitSchema

  runs = []
  proc = CryptoSignalProcessor.__new__(CryptoSignalProcessor)
  proc._run_leverage_init = lambda symbols=None, max_leverage_cap=None: runs.append(
    (symbols, max_leverage_cap)
  )

  ack = WorkerConnectedAckSchema(
    account_id="CRYPTO-BINANCE-1",
    crypto_leverage_init={"symbols": ["BTC"], "default_leverage": 10},
  )
  proc._apply_market_init(ack)

  proc._handle_system_action(
    SystemActionEnum.CRYPTO_LEVERAGE_INIT,
    SystemCryptoLeverageInitSchema(
      account_id="CRYPTO-BINANCE-1", symbols=["BTC"], default_leverage=10
    ).model_dump(mode="json"),
  )

  assert runs == [(["BTC"], 10), (["BTC"], 10)]


# ── Signal-cycle notifications ────────────────────────────────────────────── #
#
# Every action of one trade folds into a single channel message keyed by
# signal_uxid. The per-action message stays the fallback for anything the cycle
# cannot own, so exactly one of the two fires — never both, never neither.


def _cycle_proc(handle_result, **kwargs):
  proc = FakeProcessor(handle_result, **kwargs)
  proc.settings = {"volume_decision_enabled": True, "position_tp1_percent": 50.0}
  return proc


def _uxid_signal(action=SignalActionEnum.LONG, **overrides):
  overrides.setdefault("signal_uxid", "9f2c4b7e18a3d605")
  return make_signal(action=action, **overrides)


def test_a_fill_is_recorded_on_the_cycle_instead_of_its_own_message():
  proc = _cycle_proc({"success": True, "ticket": "1", "price": 2000.0, "volume": 0.5})
  proc._process_signal(_uxid_signal())
  assert proc.notifications == []  # no standalone message
  (uxid, strategy, symbol, event, status) = proc.cycle.recorded[0]
  assert uxid == "9f2c4b7e18a3d605"
  assert (strategy, symbol) == ("strat-1", "XAUUSD")
  assert event.action == "LONG"
  assert event.outcome == CycleOutcomeEnum.FILLED
  assert status is CycleStatusEnum.OPENED


def test_a_signal_without_a_uxid_still_sends_its_own_message():
  proc = _cycle_proc({"success": True, "ticket": "1", "price": 2000.0, "volume": 0.5})
  proc._process_signal(make_signal())
  assert proc.cycle.recorded == []
  assert proc.notifications == ["filled:LONG:1"]


def test_a_declined_cycle_falls_back_to_the_standalone_message():
  # A failed cycle write must not swallow the action.
  proc = _cycle_proc({"success": True, "ticket": "1", "price": 2000.0, "volume": 0.5})
  proc.cycle.accept = False
  proc._process_signal(_uxid_signal())
  assert proc.notifications == ["filled:LONG:1"]


def test_a_failed_order_joins_the_cycle_without_closing_the_position():
  proc = _cycle_proc({"success": False, "comment": "Market closed", "retcode": 10018})
  proc._process_signal(_uxid_signal(action=SignalActionEnum.TP1))
  (_, _, _, event, status) = proc.cycle.recorded[0]
  assert event.outcome == CycleOutcomeEnum.FAILED
  assert event.reason == "Market closed"
  # FAILED describes the action; merge_status keeps it off an open position.
  assert status is CycleStatusEnum.FAILED


def test_a_policy_rejection_joins_the_cycle():
  proc = _cycle_proc({"success": True})
  proc._reject_signal(_uxid_signal(), "MAX_OPEN_ORDERS reached")
  assert proc.notifications == []
  (_, _, _, event, status) = proc.cycle.recorded[0]
  assert event.outcome == CycleOutcomeEnum.REJECTED
  assert event.reason == "MAX_OPEN_ORDERS reached"
  assert status is CycleStatusEnum.REJECTED


def test_an_exit_carries_the_status_its_action_implies():
  proc = _cycle_proc({"success": True, "ticket": "2", "price": 2050.0, "volume": 0.5})
  proc._process_signal(_uxid_signal(action=SignalActionEnum.TP2))
  assert proc.cycle.recorded[0][4] is CycleStatusEnum.TP2


def test_a_force_closed_position_is_its_own_action_on_the_cycle():
  proc = _cycle_proc(
    {
      "success": True,
      "ticket": "1",
      "price": 2000.0,
      "volume": 0.5,
      "forced_closed": [{"price": 1995.0, "volume": 0.3, "ref_id": "9"}],
    }
  )
  proc._process_signal(_uxid_signal())
  outcomes = [event.outcome for (_, _, _, event, _) in proc.cycle.recorded]
  assert outcomes == [CycleOutcomeEnum.FORCE_CLOSED, CycleOutcomeEnum.FILLED]
  assert proc.notifications == []


def test_an_unprotected_position_closed_after_a_failed_breakeven_sl():
  proc = _cycle_proc(
    {
      "success": True,
      "ticket": "1",
      "price": 2000.0,
      "volume": 0.5,
      "sl_failsafe_close": {"success": True, "price": 1999.0, "volume": 0.5},
    }
  )
  proc._process_signal(_uxid_signal(action=SignalActionEnum.TP1))
  (_, _, _, event, status) = proc.cycle.recorded[0]
  assert event.outcome == CycleOutcomeEnum.UNPROTECTED_CLOSED
  assert status is CycleStatusEnum.FORCED_CLOSED


def test_a_failed_failsafe_close_leaves_the_position_at_its_action_status():
  # The emergency close itself failed, so the position is still live at TP1.
  proc = _cycle_proc(
    {
      "success": True,
      "ticket": "1",
      "price": 2000.0,
      "volume": 0.5,
      "sl_failsafe_close": {"success": False, "comment": "close failed"},
    }
  )
  proc._process_signal(_uxid_signal(action=SignalActionEnum.TP1))
  assert proc.cycle.recorded[0][4] is CycleStatusEnum.TP1


def test_tp1_records_the_percent_the_executor_actually_used():
  proc = _cycle_proc({"success": True, "ticket": "2", "price": 2020.0, "volume": 0.25})
  proc._process_signal(_uxid_signal(action=SignalActionEnum.TP1, tp1_percent=30.0))
  assert proc.cycle.recorded[0][3].tp1_percent == 30.0


def test_tp1_falls_back_to_the_configured_percent_when_the_signal_has_none():
  proc = _cycle_proc({"success": True, "ticket": "2", "price": 2020.0, "volume": 0.25})
  proc._process_signal(_uxid_signal(action=SignalActionEnum.TP1))
  assert proc.cycle.recorded[0][3].tp1_percent == 50.0


def test_only_tp1_carries_a_close_percent():
  proc = _cycle_proc({"success": True, "ticket": "1", "price": 2000.0, "volume": 0.5})
  proc._process_signal(_uxid_signal())
  assert proc.cycle.recorded[0][3].tp1_percent is None


def test_the_uxid_is_persisted_alongside_the_position():
  proc = _cycle_proc({"success": True, "ticket": "1", "price": 2000.0, "volume": 0.5})
  proc._process_signal(_uxid_signal())
  assert proc.db.inserted[0]["signal_uxid"] == "9f2c4b7e18a3d605"
  assert proc.db.logged[0]["signal_uxid"] == "9f2c4b7e18a3d605"


def test_an_exit_carries_the_pnl_it_booked_onto_the_cycle():
  proc = _cycle_proc(
    {"success": True, "ticket": "2", "price": 2050.0, "volume": 0.5, "profit": 87.5}
  )
  proc._process_signal(_uxid_signal(action=SignalActionEnum.TP2))
  assert proc.cycle.recorded[0][3].profit == 87.5


def test_an_entry_records_no_pnl_even_when_the_broker_reports_one():
  # An entry has booked nothing; a figure here would read as a closed result.
  proc = _cycle_proc(
    {"success": True, "ticket": "1", "price": 2000.0, "volume": 0.5, "profit": 0.0}
  )
  proc._process_signal(_uxid_signal())
  assert proc.cycle.recorded[0][3].profit is None


def test_a_force_close_carries_its_own_pnl():
  proc = _cycle_proc(
    {
      "success": True,
      "ticket": "1",
      "price": 2000.0,
      "volume": 0.5,
      "forced_closed": [
        {"price": 1995.0, "volume": 0.3, "ref_id": "9", "profit": -12.0}
      ],
    }
  )
  proc._process_signal(_uxid_signal())
  assert proc.cycle.recorded[0][3].profit == -12.0


# ── FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL (symbol+strategy+signal_uxid) ───── #
#
# With the toggle on, a position is addressed by all three key components, so a
# second *signal* may enter a symbol this same strategy already holds. The
# exposure cap is untouched: it stays account-wide.


def _multi_positions_market():
  return SimpleNamespace(
    allows_multi_strategy_per_symbol=False,
    allows_multi_positions_per_symbol=True,
  )


def test_second_signal_may_enter_a_symbol_the_same_strategy_holds():
  proc = FakeProcessor({"success": True, "ticket": 1, "price": 2000.0, "volume": 0.1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD", signal_uxid="uxid-A")]
  seen = _capturing_handler(proc, {"success": True, "ticket": 1})
  proc.handler.strategy = _multi_positions_market()

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG,
      symbol="XAUUSD",
      strategy="strat-1",
      signal_uxid="uxid-B",
    ).model_dump_json(),
  )

  assert len(seen) == 1
  assert proc.db.rejected == []


def test_same_signal_uxid_still_blocked_on_a_symbol_it_already_holds():
  """The toggle separates *signals*, not re-entries of one signal."""
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD", signal_uxid="uxid-A")]
  seen = _capturing_handler(proc, {"success": True})
  proc.handler.strategy = _multi_positions_market()

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG,
      symbol="XAUUSD",
      strategy="strat-1",
      signal_uxid="uxid-A",
    ).model_dump_json(),
  )

  assert seen == []
  assert len(proc.db.rejected) == 1
  assert "uxid-A" in proc.db.rejected[0]["comment"]


def test_entry_without_a_uxid_is_still_blocked_when_multi_positions_on():
  """Nothing tells it apart from the open rows, so the strict rule applies."""
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD", signal_uxid="uxid-A")]
  seen = _capturing_handler(proc, {"success": True})
  proc.handler.strategy = _multi_positions_market()

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG, symbol="XAUUSD", strategy="strat-1"
    ).model_dump_json(),
  )

  assert seen == []
  assert len(proc.db.rejected) == 1


def test_max_open_orders_counts_concurrent_signals_on_one_symbol():
  """MAX_OPEN_ORDERS=5 caps the ACCOUNT: five signals on one symbol+strategy
  fill the same five slots as five signals on five symbols."""
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.settings = {"max_open_orders": 5}
  proc.db.open_positions = [
    _open_row("strat-1", "XAUUSD", signal_uxid=f"uxid-{i}") for i in range(5)
  ]
  seen = _capturing_handler(proc, {"success": True})
  proc.handler.strategy = _multi_positions_market()

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG,
      symbol="XAUUSD",
      strategy="strat-1",
      signal_uxid="uxid-6",
    ).model_dump_json(),
  )

  assert seen == []
  assert "Max open orders reached (5/5)" in proc.db.rejected[0]["comment"]


def test_max_open_orders_counts_a_mixed_book_of_symbols_and_strategies():
  """The same cap covers five positions spread across strategies and symbols."""
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.settings = {"max_open_orders": 5}
  proc.db.open_positions = [
    _open_row("strat-1", "XAUUSD", signal_uxid="uxid-1"),
    _open_row("strat-1", "EURUSD", signal_uxid="uxid-2"),
    _open_row("strat-2", "XAUUSD", signal_uxid="uxid-3"),
    _open_row("strat-2", "GBPUSD", signal_uxid="uxid-4"),
    _open_row("strat-3", "USDJPY", signal_uxid="uxid-5"),
  ]
  seen = _capturing_handler(proc, {"success": True})
  proc.handler.strategy = SimpleNamespace(
    allows_multi_strategy_per_symbol=True,
    allows_multi_positions_per_symbol=True,
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG,
      symbol="AUDUSD",
      strategy="strat-1",
      signal_uxid="uxid-6",
    ).model_dump_json(),
  )

  assert seen == []
  assert "Max open orders reached (5/5)" in proc.db.rejected[0]["comment"]


def test_multi_positions_does_not_switch_off_the_cross_strategy_guard():
  """Regression: the two toggles exempt along different axes. With
  multi-positions ON and multi-strategy OFF, another strategy's position on the
  symbol must still block, whatever signal_uxid it carries."""
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD", signal_uxid="uxid-A")]
  seen = _capturing_handler(proc, {"success": True})
  proc.handler.strategy = _multi_positions_market()

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG,
      symbol="XAUUSD",
      strategy="strat-2",
      signal_uxid="uxid-B",
    ).model_dump_json(),
  )

  assert seen == []
  assert len(proc.db.rejected) == 1
  assert "strat-1" in proc.db.rejected[0]["comment"]


def test_a_uxid_less_entry_is_still_counted_against_the_cap():
  """Regression: a signal with no uxid opens an additional ticket rather than
  replacing the uxid-carrying row, so it must not inherit that row's
  MAX_OPEN_ORDERS exemption."""
  proc = FakeProcessor({"success": True, "ticket": 1})
  proc.settings = {"max_open_orders": 1}
  proc.db.open_positions = [_open_row("strat-1", "XAUUSD", signal_uxid="uxid-A")]
  seen = _capturing_handler(proc, {"success": True})
  proc.handler.strategy = _multi_positions_market()

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(
      SignalActionEnum.LONG, symbol="EURUSD", strategy="strat-1"
    ).model_dump_json(),
  )

  assert seen == []
  assert "Max open orders reached (1/1)" in proc.db.rejected[0]["comment"]


# ── Serialising the pipeline (live dedup, ACK under the lock, single-flight) ── #


def test_a_signal_executed_once_is_not_executed_again():
  """signal_id is unique per action: delivered again (live after the ACK replay
  ran it, or twice live) it must not place a second order."""
  proc = FakeProcessor({"success": True, "ticket": 555, "price": 1.0, "volume": 1})
  raw = make_signal(SignalActionEnum.LONG, signal_id="sig-1").model_dump_json()

  proc._process_message(NatsSubjectEnum.SIGNAL, raw)
  proc._process_message(NatsSubjectEnum.SIGNAL, raw)

  assert len(proc.db.logged) == 1
  assert len(proc.db.inserted) == 1


def test_a_failed_signal_stays_retryable():
  """A failure is not remembered: the broker resending the same signal_id (an SL
  that hit a terminal blip) must be executed, not dropped as a duplicate."""
  proc = FakeProcessor({"success": False, "comment": "requote"})
  raw = make_signal(SignalActionEnum.SL, signal_id="sig-2").model_dump_json()

  proc._process_message(NatsSubjectEnum.SIGNAL, raw)
  proc.handler = fake_handler(
    handle=lambda sig: {"success": True, "ticket": 9, "source_ticket": 5}
  )
  proc._process_message(NatsSubjectEnum.SIGNAL, raw)

  assert len(proc.db.logged) == 2
  assert len(proc.db.updated) == 1


def test_worker_connected_ack_is_applied_under_the_pipeline_lock():
  """The reconnect thread applies the ACK (and its replay) while the listener
  may be executing a signal; both must go through the same lock."""
  import threading as _threading

  proc = _connected_proc()
  proc._pipeline_lock = _threading.RLock()
  proc.publisher = FakePublisher(['{"action":"WORKER_CONNECTED_ACK"}'])
  held = []

  def _probe(raw):
    # Another thread cannot take the lock while the ACK is being applied.
    result = []
    t = _threading.Thread(
      target=lambda: result.append(proc._pipeline_lock.acquire(blocking=False))
    )
    t.start()
    t.join()
    held.append(not result[0])

  proc._handle_worker_connected_response = _probe
  proc._announce_worker_connected()

  assert held == [True]


def test_announce_while_one_is_in_flight_reruns_it_once(monkeypatch):
  """A reconnect during a handshake must not start a second forever-retrying
  one; it makes the running handshake announce once more when it finishes."""
  proc = _connected_proc()
  calls = []

  def _once():
    calls.append(len(calls))
    if len(calls) == 1:
      # A reconnect fires while the first handshake is still running.
      proc._announce_worker_connected()

  monkeypatch.setattr(proc, "_announce_once", _once)
  proc._announce_worker_connected()

  assert calls == [0, 1]
  assert proc._announce_running is False
  assert proc._announce_pending is False


def test_signal_with_positions_unavailable_is_reported_failed_not_guessed():
  """The broker could not say what is live: the signal is recorded and reported
  as failed rather than executed on a guess, and nothing is persisted as closed."""
  from worker.gateways.errors import PositionsUnavailableError

  proc = FakeProcessor({"success": True})

  def _raise(signal):
    raise PositionsUnavailableError("terminal offline")

  proc.handler = fake_handler(handle=_raise)
  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.SL).model_dump_json()
  )

  assert proc.db.updated == []
  assert proc.db.logged[0]["comment"].startswith("Broker positions unavailable")
  assert proc.notifications == ["failed:SL"]


def test_a_failed_handshake_still_honours_a_reconnect_that_arrived_meanwhile(
  monkeypatch,
):
  proc = _connected_proc()
  calls = []

  def _once():
    calls.append(len(calls))
    if len(calls) == 1:
      proc._announce_worker_connected()  # reconnect during the first run
      raise RuntimeError("ACK apply failed")

  monkeypatch.setattr(proc, "_announce_once", _once)
  proc._announce_worker_connected()

  assert calls == [0, 1]
  assert proc._announce_running is False


def test_a_failed_handshake_with_nothing_pending_still_raises(monkeypatch):
  proc = _connected_proc()

  def _once():
    raise RuntimeError("ACK apply failed")

  monkeypatch.setattr(proc, "_announce_once", _once)
  with pytest.raises(RuntimeError):
    proc._announce_worker_connected()
  assert proc._announce_running is False


def test_serialized_background_handlers_run_under_the_pipeline_lock():
  """A reconciler / push-stream handler that writes positions must queue behind
  the signal being processed, or it can slip between the entry guards' read and
  the order."""
  import threading as _threading

  proc = FakeProcessor({"success": True})
  proc._pipeline_lock = _threading.RLock()
  seen = []

  def _handler(row):
    result = []
    t = _threading.Thread(
      target=lambda: result.append(proc._pipeline_lock.acquire(blocking=False))
    )
    t.start()
    t.join()
    seen.append((row, not result[0]))

  proc._serialized(_handler)({"ref_source_id": "1"})

  assert seen == [({"ref_source_id": "1"}, True)]


# ── Position store unavailable: entries fail closed ───────────────────────── #


def _unreadable(*args, **kwargs):
  raise PositionStoreUnavailableError("database is locked")


def test_entry_fails_closed_when_the_guards_cannot_read_the_store():
  """A failed read used to come back as ``[]`` — "nothing is open" — so the
  one-order-per-symbol and MAX_OPEN_ORDERS guards waved the entry through. It
  must now be a plain failure: nothing sent, nothing rejected on policy, and the
  signal recorded as FAILED so it stays retryable."""
  sent = []
  proc = FakeProcessor({"success": True, "ticket": 555})
  proc.handler = fake_handler(handle=lambda sig: sent.append(sig))
  proc.db.get_open_positions_for_flat = _unreadable
  signal = make_signal(SignalActionEnum.LONG)

  proc._process_message(NatsSubjectEnum.SIGNAL, signal.model_dump_json())

  assert sent == []
  assert proc.db.inserted == [] and proc.db.rejected == []
  assert "Position store unavailable" in proc.db.logged[0]["comment"]
  assert proc.notifications == ["failed:LONG"]
  assert proc.db.logged[0]["attempt_outcome"] == AttemptOutcomeEnum.FAILED.value
  assert proc.db.signal_exists(signal.signal_id) is False


def test_signal_fails_when_the_handler_cannot_read_the_store():
  """The handler's own reads (netting, stale cleanup, the row an exit resolves
  to) run before any order: a store error there is a failure too, not an
  unhandled exception."""

  def handle(sig):
    raise PositionStoreUnavailableError("database is locked")

  proc = FakeProcessor({"success": True})
  proc.handler = fake_handler(handle=handle)

  proc._process_message(
    NatsSubjectEnum.SIGNAL, make_signal(SignalActionEnum.SL).model_dump_json()
  )

  assert proc.db.updated == []
  assert "Position store unavailable" in proc.db.logged[0]["comment"]
  assert proc.notifications == ["failed:SL"]


# ── The write-ahead attempt record ───────────────────────────────────────── #


def test_the_attempt_is_recorded_before_the_broker_is_called():
  """The order used to be placed first and logged after, so a worker that died
  in between came back with no record and the broker's replay placed the
  position twice. The row must already exist when the handler runs."""
  seen = []
  proc = FakeProcessor({"success": True, "ticket": 555})
  proc.handler = fake_handler(
    handle=lambda sig: (
      seen.append([r["attempt_outcome"] for r in proc.db.logged]),
      {"success": True, "ticket": 555},
    )[1]
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, signal_id="sig-wa").model_dump_json(),
  )

  assert seen == [[AttemptOutcomeEnum.ATTEMPTING.value]]
  assert proc.db.logged[0]["attempt_outcome"] == AttemptOutcomeEnum.EXECUTED.value


def test_nothing_is_sent_when_the_attempt_cannot_be_recorded():
  """No row means no dedup key, so a redelivery could not be caught — the order
  must not go out at all."""
  sent = []
  proc = FakeProcessor({"success": True, "ticket": 555})
  proc.handler = fake_handler(handle=lambda sig: sent.append(sig))
  proc.db.begin_signal_attempt = _unreadable

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG).model_dump_json(),
  )

  assert sent == []
  assert proc.db.inserted == []
  assert "Signal store unavailable" in proc.db.logged[0]["comment"]
  assert proc.db.logged[0]["attempt_outcome"] == AttemptOutcomeEnum.FAILED.value


def test_an_unknown_outcome_leaves_the_attempt_unresolved():
  """Neither conclusion is safe: re-sending could double a live position, and
  recording a refusal would leave a real one untracked. So the row stays
  ATTEMPTING and blocks its own replay until someone looks."""
  proc = FakeProcessor(
    {
      "success": False,
      "comment": "Order outcome unknown (timeout)",
      "failure": TradeFailureEnum.OUTCOME_UNKNOWN,
    }
  )

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, signal_id="sig-unk").model_dump_json(),
  )

  assert proc.db.logged[0]["attempt_outcome"] == AttemptOutcomeEnum.ATTEMPTING.value
  assert proc.db.signal_exists("sig-unk") is True
  # Not persisted as an open position either — nothing is known to be live.
  assert proc.db.inserted == []


def test_a_signal_is_not_re_executed_after_a_restart():
  """The regression test for the in-memory dedup: the set lived in the process,
  so a watchdog restart wiped it and the next delivery of the same signal_id
  placed a second order. The record is in the store now, which survives."""
  store = FakeDb()
  first = FakeProcessor({"success": True, "ticket": 555}, db=store)
  raw = make_signal(SignalActionEnum.LONG, signal_id="sig-restart").model_dump_json()
  first._process_message(NatsSubjectEnum.SIGNAL, raw)

  # A brand-new processor over the same store is what a restart looks like.
  sent = []
  after_restart = FakeProcessor({"success": True, "ticket": 777}, db=store)
  after_restart.handler = fake_handler(handle=lambda sig: sent.append(sig))
  after_restart._process_message(NatsSubjectEnum.SIGNAL, raw)

  assert sent == []
  assert len(store.inserted) == 1


def test_a_policy_rejection_stays_replayable():
  """MAX_OPEN_ORDERS and the one-per-symbol rule turn on conditions that clear
  with time, and nothing is live to duplicate, so the broker may resend."""
  proc = FakeProcessor({"success": True, "ticket": 555})
  proc.db.open_positions = [{"strategy": "strat-1", "symbol": "XAUUSD"}]

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, signal_id="sig-rej").model_dump_json(),
  )

  assert proc.db.rejected  # recorded as a REJECTED row
  assert proc.db.logged[0]["attempt_outcome"] == AttemptOutcomeEnum.FAILED.value
  assert proc.db.signal_exists("sig-rej") is False


def test_a_dedup_lookup_failure_does_not_block_an_exit():
  """Fail-open here on purpose: an unreadable store must never stop a position
  being closed, and an entry still fails closed at the guards."""
  proc = FakeProcessor({"success": True, "ticket": 9, "source_ticket": 5})
  proc.db.signal_exists = _unreadable

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.SL, signal_id="sig-exit").model_dump_json(),
  )

  assert proc.db.updated  # the close went through


# ── The replay acts on the attempt's verdict ─────────────────────────────── #


def test_the_replay_resends_a_failed_signal_but_not_an_executed_one():
  """A failed attempt is the gap a replay exists to fill. Checking mere row
  existence meant a signal that failed was never retried."""
  proc = _retry_proc()
  failed = _fresh_signal(SignalActionEnum.LONG, signal_id="sig-failed", symbol="AAA")
  done = _fresh_signal(SignalActionEnum.LONG, signal_id="sig-done", symbol="BBB")
  proc.db.logged.extend(
    [
      {
        "signal_id": "sig-failed",
        "attempt_outcome": AttemptOutcomeEnum.FAILED.value,
      },
      {
        "signal_id": "sig-done",
        "attempt_outcome": AttemptOutcomeEnum.EXECUTED.value,
      },
    ]
  )
  executed = []
  proc._process_signal = lambda sig: executed.append(sig.signal_id)

  proc._apply_retry_signals([failed, done])

  assert executed == ["sig-failed"]


def test_the_replay_skips_a_signal_whose_outcome_is_unknown():
  proc = _retry_proc()
  signal = _fresh_signal(SignalActionEnum.LONG, signal_id="sig-unk", symbol="AAA")
  proc.db.logged.append(
    {"signal_id": "sig-unk", "attempt_outcome": AttemptOutcomeEnum.ATTEMPTING.value}
  )
  executed = []
  proc._process_signal = lambda sig: executed.append(sig.signal_id)

  proc._apply_retry_signals([signal])

  assert executed == []


def test_the_replay_skips_rather_than_guesses_when_the_lookup_fails():
  """Opposite disposition to the live path: this signal may already have
  executed, and re-sending would double the position. Loud, because the gap
  then stays unfilled."""
  proc = _retry_proc()
  proc.db.signal_exists = _unreadable
  executed = []
  proc._process_signal = lambda sig: executed.append(sig.signal_id)

  proc._apply_retry_signals(
    [_fresh_signal(SignalActionEnum.LONG, signal_id="sig-x", symbol="AAA")]
  )

  assert executed == []


def test_an_unsettled_exit_is_retryable_but_an_unsettled_entry_is_not():
  """The asymmetry is the point. A duplicate entry opens a second position, so
  an unsettled one blocks. A duplicate close resolves against the tracked row,
  while refusing to retry would leave a live position with no stop and no exit
  anyone will attempt again — so an unsettled exit must go through."""
  store = FakeDb()
  store.logged.extend(
    [
      {
        "signal_id": "entry-unk",
        "attempt_outcome": AttemptOutcomeEnum.ATTEMPTING.value,
      },
      {
        "signal_id": "exit-unk",
        "attempt_outcome": AttemptOutcomeEnum.ATTEMPTING.value,
      },
    ]
  )
  proc = FakeProcessor({"success": True, "ticket": 9, "source_ticket": 5}, db=store)

  assert (
    proc._already_attempted(make_signal(SignalActionEnum.LONG, signal_id="entry-unk"))
    is True
  )
  assert (
    proc._already_attempted(make_signal(SignalActionEnum.SL, signal_id="exit-unk"))
    is False
  )


def test_an_exit_that_already_executed_is_still_a_duplicate():
  """Opting exits out of the unsettled rule must not open the door to replaying
  a close that demonstrably happened."""
  store = FakeDb()
  store.logged.append(
    {"signal_id": "exit-done", "attempt_outcome": AttemptOutcomeEnum.EXECUTED.value}
  )
  proc = FakeProcessor({"success": True}, db=store)

  assert (
    proc._already_attempted(make_signal(SignalActionEnum.SL, signal_id="exit-done"))
    is True
  )


def test_a_timed_out_close_is_re_sent_rather_than_left_open():
  """End to end over the skip gate: the SL whose outcome was never settled is
  the one signal that must still be able to close the position."""
  store = FakeDb()
  store.logged.append(
    {"signal_id": "sl-unk", "attempt_outcome": AttemptOutcomeEnum.ATTEMPTING.value}
  )
  proc = FakeProcessor({"success": True, "ticket": 9, "source_ticket": 5}, db=store)

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.SL, signal_id="sl-unk").model_dump_json(),
  )

  assert store.updated  # the close ran


def test_an_entry_fails_closed_when_the_dedup_lookup_is_unreadable():
  """The exit relaxation must not extend to entries. If the lookup cannot say
  whether this entry already ran, placing it could double a position — and the
  guards do not always catch it, since a first position that has since closed
  leaves nothing for them to see."""
  sent = []
  proc = FakeProcessor({"success": True, "ticket": 555})
  proc.handler = fake_handler(handle=lambda sig: sent.append(sig))
  proc.db.signal_exists = _unreadable

  proc._process_message(
    NatsSubjectEnum.SIGNAL,
    make_signal(SignalActionEnum.LONG, signal_id="sig-entry").model_dump_json(),
  )

  assert sent == []
  assert proc.db.inserted == []
  # Recorded as FAILED so the broker may resend it: nothing was sent.
  assert proc.db.logged[0]["attempt_outcome"] == AttemptOutcomeEnum.FAILED.value
  assert "Dedup lookup unavailable" in proc.db.logged[0]["comment"]
  assert proc.mgmt_notifications  # the operator is told


def test_both_nats_connections_repeat_the_handshake_when_replaced(monkeypatch):
  """The broker replays what a worker missed only when it announces itself."""
  built = {}

  def connection(name):
    def build(**kwargs):
      built[name] = kwargs
      return SimpleNamespace(connect=lambda: None)

    return build

  monkeypatch.setattr(processor_module, "NATSSubscriber", connection("subscriber"))
  monkeypatch.setattr(processor_module, "NATSPublisher", connection("publisher"))
  proc = FakeProcessor({"success": True})
  proc.settings = {
    "nats_url": "nats://x",
    "nats_user": "w1",
    "nats_token": SimpleNamespace(get_secret_value=lambda: "key"),
  }
  proc.ctx.nats_enqueue = None
  proc.cycle.bind_footer = lambda footer: None
  monkeypatch.setattr(proc, "_announce_worker_connected", lambda: None)

  assert proc.connect()
  assert built["subscriber"]["on_resubscribed"] is proc._announce_worker_connected
  assert built["publisher"]["on_reconnect"] is proc._announce_worker_connected


# ── risk_level: the owner's /risk, pushed by the broker ───────────────────── #


def _risk_levels():
  return {
    "1": {"quantity": 5, "sl": 1995.0, "tp1": 2010.0, "tp2": 2025.0, "risk_percent": 1}
  }


def test_risk_level_from_the_ack_and_back_to_default():
  proc = _settings_proc()
  proc.publisher = FakePublisher([_ack_payload(settings={"risk_level": 2})])
  proc._announce_worker_connected()
  assert proc.settings["risk_level"] == 2
  # The startup message is about to say it, so no second message.
  assert proc.notifications == []

  proc._startup_announced = True
  proc._handle_system_message(_settings_update_payload({"risk_level": 0}))
  assert proc.settings["risk_level"] == 0
  assert proc.notifications == ["risk_changed:0"]

  proc._handle_system_message(_settings_update_payload({"risk_level": 0}))
  assert len(proc.notifications) == 1


@pytest.mark.parametrize("bad", [6, -1, "high", 1.5])
def test_an_invalid_risk_level_costs_only_itself(bad):
  proc = _settings_proc()
  proc.settings["risk_level"] = 2
  proc._handle_system_message(
    _settings_update_payload({"risk_level": bad, "max_open_orders": 3})
  )
  assert proc.settings["risk_level"] == 2
  assert proc.settings["max_open_orders"] == 3


def test_a_push_without_risk_level_leaves_it_as_it_is():
  proc = _settings_proc()
  proc.settings["risk_level"] = 2
  proc._handle_system_message(_settings_update_payload({"max_open_orders": 3}))
  assert proc.settings["risk_level"] == 2


def test_the_chosen_level_reaches_guards_handler_database_and_message():
  proc = _settings_proc()
  proc.settings["risk_level"] = 1
  handled, judged = [], []
  proc.handler = fake_handler(
    handle=lambda sig: (
      handled.append(sig) or {"success": True, "ticket": 9, "price": 2000.0}
    )
  )
  proc._entry_rejection = lambda sig: judged.append(sig)
  proc._process_signal(
    _fresh_signal(
      SignalActionEnum.LONG,
      signal_uxid="9F2C4B7E18A3D605",
      risk_percent=4.0,
      risk_levels=_risk_levels(),
    )
  )

  assert judged[0].sl == handled[0].sl == 1995.0
  assert '"sl":1995.0' in proc.db.inserted[0]["message"]
  event = proc.cycle.recorded[0][3]
  assert (event.sl, event.risk_percent, event.risk_level) == (1995.0, 1, 1)
  assert (event.risk_source, event.risk_book_percent) == ("BROKER", 4.0)


def test_an_exit_is_not_touched_by_the_risk_level():
  proc = _settings_proc()
  proc.settings["risk_level"] = 1
  handled = []
  proc.handler = fake_handler(
    handle=lambda sig: handled.append(sig) or {"success": True, "ticket": 9}
  )
  signal = _fresh_signal(SignalActionEnum.TP1, signal_uxid="9F2C4B7E18A3D605")
  proc._process_signal(signal)
  assert handled == [signal]
  assert proc.cycle.recorded[0][3].risk_source is None


def test_a_level_that_arrives_after_the_startup_message_is_announced():
  """The broker refused the first handshake: the startup message went out with
  the default, and only the retry brought the level."""
  proc = _settings_proc()
  proc._footer = "footer"
  proc.presenter = type(
    "Presenter",
    (type(proc).presenter,),
    {"startup": staticmethod(lambda settings, footer: "startup")},
  )
  proc.send_startup_notification()
  proc.notifications.clear()

  proc.publisher = FakePublisher([_ack_payload(settings={"risk_level": 5})])
  proc._announce_worker_connected()

  assert "risk_changed:5" in proc.notifications


def test_the_stored_position_carries_the_scale_of_its_entry():
  proc = _settings_proc()
  proc.settings["risk_level"] = 1
  proc.handler = fake_handler(
    handle=lambda sig: {"success": True, "ticket": 9, "price": 2000.0}
  )
  proc._entry_rejection = lambda sig: None
  proc._process_signal(
    _fresh_signal(
      SignalActionEnum.LONG,
      signal_uxid="9F2C4B7E18A3D605",
      quantity=9,
      risk_percent=4.0,
      risk_levels=_risk_levels(),
    ),
    lambda: True,
  )
  (row,) = proc.ctx.db_service.inserted
  assert row["quantity_scale"] == pytest.approx(5 / 9)
