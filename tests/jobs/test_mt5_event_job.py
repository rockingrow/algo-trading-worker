"""Tests for MT5EventJob — the 5 s poll that reports terminal-side closes.

These pin the two properties that made it silently miss a manual close on a live
account: it must keep polling through the FOREX weekend window (24/7 instruments
trade then), and it must resolve the worker's magics per scan rather than hold a
snapshot taken when the job was built.
"""

import threading

import pytest

from worker.gateways.forex.executor import ForexExecutor
from worker.gateways.forex.mt5.close_detector import (
  TerminalClosedEvent,
  TerminalCloseReason,
)
from worker.jobs import mt5_event_job
from worker.jobs.mt5_event_job import (
  MT5EventJob,
  entry_is_single_target,
  stopped_at_entry,
  terminal_close_status,
)
from worker.schemas.position_schema import PositionStatusEnum
from worker.settings import MT5_HEALTH_INTERVAL_WEEKEND


class _OneShotEvent(threading.Event):
  """Lets exactly one loop iteration run, then stops the job."""

  def wait(self, timeout=None):
    self.set()
    return True


class _Notifier:
  def __init__(self):
    self.sent = []

  def send_message(self, msg, *_args, **_kwargs):
    self.sent.append(msg)


class _FakeDb:
  """Records the DB writes MT5EventJob makes for a terminal close."""

  def __init__(self, position=None):
    self._position = position
    self.statuses = []

  def get_position(self, ref_source_id):
    return self._position

  def log_position(self, **kwargs):
    pass

  def update_position_status(self, ref_source_id, status, **kwargs):
    self.statuses.append((ref_source_id, status))


def _job(magics, *, connected=True, db=None, notifier=None):
  return MT5EventJob(
    magic_numbers=magics,
    db_service=db,
    notifier=notifier or _Notifier(),
    is_connected=(None if connected is None else (lambda: connected)),
  )


def _event(
  ticket="555",
  *,
  sl=1890.0,
  tp=1950.0,
  profit=None,
  reason=TerminalCloseReason.MANUAL,
  close_price=1920.123456,
):
  return TerminalClosedEvent(
    source_ticket=ticket,
    deal_ticket=f"d{ticket}",
    symbol="XAUUSDm",
    close_reason=reason,
    deal_reason=0,
    close_price=close_price,
    close_volume=0.01,
    close_time=None,
    entry_price=1900.0,
    sl=sl,
    tp=tp,
    account=None,
    profit=profit,
  )


def _run_once(job, monkeypatch, *, market_closed):
  """Drive exactly one iteration of the poll loop, returning the magics the scan
  was called with (or None when the scan was skipped)."""
  seen = []
  monkeypatch.setattr(mt5_event_job, "is_market_closed", lambda: market_closed)
  monkeypatch.setattr(
    mt5_event_job,
    "scan_terminal_closed_positions",
    lambda magics, tickets: seen.append(set(magics)) or [],
  )
  job._stop_event = _OneShotEvent()
  job._run()
  return seen[0] if seen else None


# ── weekend gating (the reported bug) ───────────────────────────────────────── #


def test_keeps_polling_over_the_weekend_while_connected(monkeypatch):
  # A crypto CFD (BTCUSD) trades straight through the FOREX weekend window with
  # the terminal connected. Skipping the scan on the calendar meant a manual
  # close there was never detected at all.
  job = _job({101}, connected=True)
  assert _run_once(job, monkeypatch, market_closed=True) == {101}


def test_skips_scan_while_the_terminal_is_parked(monkeypatch):
  # Once the health thread closes the connection, positions_get() returns None
  # and every scan would warn — skip quietly instead.
  job = _job({101}, connected=False)
  assert _run_once(job, monkeypatch, market_closed=True) is None


def test_scans_when_no_connection_probe_is_wired(monkeypatch):
  job = _job({101}, connected=None)
  assert _run_once(job, monkeypatch, market_closed=True) == {101}


def test_weekend_trading_keeps_the_normal_cadence_while_offline(monkeypatch):
  # FOREX_WEEKEND_TRADING: nothing parks the connection, so a weekend disconnect
  # is an outage and polling must resume as soon as it is over.
  job = MT5EventJob(
    magic_numbers={1},
    db_service=None,
    notifier=_Notifier(),
    is_connected=lambda: False,
    weekend_trading=True,
  )
  monkeypatch.setattr(mt5_event_job, "is_market_closed", lambda: True)
  assert job._offline_interval() == job._poll_interval


def test_offline_backoff_is_slow_only_over_the_weekend(monkeypatch):
  job = _job({101}, connected=False)

  monkeypatch.setattr(mt5_event_job, "is_market_closed", lambda: True)
  assert job._offline_interval() == MT5_HEALTH_INTERVAL_WEEKEND

  # A weekday disconnect keeps the fast cadence so polling resumes on reconnect.
  monkeypatch.setattr(mt5_event_job, "is_market_closed", lambda: False)
  assert job._offline_interval() == job._poll_interval


# ── live magic map ──────────────────────────────────────────────────────────── #


def test_magics_are_resolved_per_scan_not_snapshotted(monkeypatch, config):
  # The broker re-pushes strategy_magic_map on every WORKER_CONNECTED_ACK — a
  # NATS reconnect re-runs the handshake. A snapshot taken at build time would
  # stop matching this worker's own tickets and blind close detection.
  executor = ForexExecutor(
    gateway=None, config=config, strategy_magic_map={"strat-a": 101}
  )
  job = _job(executor.owned_magics, connected=True)

  assert _run_once(job, monkeypatch, market_closed=False) == {101}

  executor.set_strategy_magic_map({"strat-a": 101, "strat-b": 202})
  assert _run_once(job, monkeypatch, market_closed=False) == {101, 202}


def test_a_plain_set_is_still_accepted_and_frozen(monkeypatch):
  magics = {101}
  job = _job(magics, connected=True)
  magics.add(202)  # mutating the caller's set must not leak into the job
  assert _run_once(job, monkeypatch, market_closed=False) == {101}


def test_empty_magic_map_warns_once(monkeypatch):
  # No magics means no ticket is ever tracked and the job is a silent no-op —
  # exactly the state a dropped strategy_magic_map leaves the worker in.
  # (The app logger does not propagate to root, so caplog cannot see it.)
  warnings: list = []
  monkeypatch.setattr(
    mt5_event_job.log, "warning", lambda msg, *a: warnings.append(msg % a if a else msg)
  )
  job = _job(set(), connected=True)

  assert _run_once(job, monkeypatch, market_closed=False) == set()
  assert _run_once(job, monkeypatch, market_closed=False) == set()

  assert len([w for w in warnings if "No owned magics" in w]) == 1


def test_warning_rearms_after_magics_come_back(monkeypatch):
  magics: set = set()
  job = _job(lambda: magics, connected=True)

  _run_once(job, monkeypatch, market_closed=False)
  assert job._warned_no_magics is True

  magics.add(101)
  _run_once(job, monkeypatch, market_closed=False)
  assert job._warned_no_magics is False


# ── loop resilience ─────────────────────────────────────────────────────────── #


def test_scan_error_does_not_kill_the_loop(monkeypatch):
  job = _job({101}, connected=True)
  monkeypatch.setattr(mt5_event_job, "is_market_closed", lambda: False)

  def _boom(magics, tickets):
    raise RuntimeError("history unavailable")

  monkeypatch.setattr(mt5_event_job, "scan_terminal_closed_positions", _boom)
  job._stop_event = _OneShotEvent()
  job._run()  # swallowed and retried next interval, not propagated


def test_one_failing_event_does_not_drop_the_rest_of_the_batch(monkeypatch):
  # scan_terminal_closed_positions has already advanced seen_tickets past the
  # whole batch, so an exception escaping the per-event loop would lose every
  # remaining close permanently — their tickets never look "disappeared" again.
  handled = []
  monkeypatch.setattr(mt5_event_job, "is_market_closed", lambda: False)
  monkeypatch.setattr(
    mt5_event_job,
    "scan_terminal_closed_positions",
    lambda magics, tickets: [_event("111"), _event("222"), _event("333")],
  )

  def _handle(event):
    if event.source_ticket == "111":
      raise RuntimeError("notification failed")
    handled.append(event.source_ticket)

  job = _job({101}, connected=True)
  monkeypatch.setattr(job, "_handle", _handle)
  job._stop_event = _OneShotEvent()
  job._run()

  assert handled == ["222", "333"]


# ── notification rendering ──────────────────────────────────────────────────── #


def test_missing_sl_tp_still_notifies_and_closes_the_row():
  # history_orders_get can return no opening order (pruned broker history, or a
  # position opened outside the worker), leaving sl/tp None. round(None, 2) used
  # to raise *after* the DB write, costing the notification and the rest of the
  # batch.
  db = _FakeDb(position={"strategy": "strat-a"})
  notifier = _Notifier()
  job = _job({101}, db=db, notifier=notifier)

  job._handle(_event("555", sl=None, tp=None))

  assert db.statuses == [("555", mt5_event_job.PositionStatusEnum.TERMINAL_CLOSED)]
  assert len(notifier.sent) == 1
  assert "SL: <b>—</b>" in notifier.sent[0]
  assert "TP: <b>—</b>" in notifier.sent[0]
  assert "Close Price: <b>1920.12</b>" in notifier.sent[0]


def test_present_sl_tp_are_rounded():
  db = _FakeDb(position={"strategy": "strat-a"})
  notifier = _Notifier()
  job = _job({101}, db=db, notifier=notifier)

  job._handle(_event("555"))

  assert "SL: <b>1890.0</b>" in notifier.sent[0]
  assert "TP: <b>1950.0</b>" in notifier.sent[0]


def test_unknown_position_is_skipped_without_writing():
  db = _FakeDb(position=None)
  notifier = _Notifier()
  job = _job({101}, db=db, notifier=notifier)

  job._handle(_event("999"))

  assert db.statuses == [] and notifier.sent == []


def test_terminal_close_reports_what_the_deal_booked():
  # A broker-side SL/TP/stop-out/manual close is still a close: the deal that
  # flattened the position carries the money it made or lost, and the operator
  # reads it off this message.
  db = _FakeDb(position={"strategy": "strat-a"})
  notifier = _Notifier()
  job = _job({101}, db=db, notifier=notifier)

  job._handle(_event("555", profit=-12.5))

  assert "PnL: <b>-12.50</b>" in notifier.sent[0]


def test_terminal_close_without_a_pnl_reports_it_as_unknown():
  # Never silently dropped — a missing line would read as a break-even close.
  db = _FakeDb(position={"strategy": "strat-a"})
  notifier = _Notifier()
  job = _job({101}, db=db, notifier=notifier)

  job._handle(_event("555"))

  assert "PnL: <b>n/a</b>" in notifier.sent[0]


# ── status recorded for a terminal close ────────────────────────────────────── #
#
# The broker shows any status other than TP2 / SL / R_SL as FLAT once the last
# account leaves a cycle, so a stop or target hit on MT5 must be recorded as the
# action it was — not as TERMINAL_CLOSED, which read as a FLAT nobody sent.


# A long entered at 1900 with its original stop at 1890: after a TP1 with the
# break-even move on, the stop rests at 1900 instead.
_ENTRY = 1900.0
_ORIGINAL_SL = 1890.0
_AT_ENTRY = 1899.8  # a break-even stop, filled a little worse than the entry
_AT_ORIGINAL_SL = 1889.7  # the original stop, filled with some slippage


@pytest.mark.parametrize(
  ("reason", "current_status", "close_price", "expected"),
  [
    (TerminalCloseReason.TP, "OPENED", 1950.0, PositionStatusEnum.TP2),
    (TerminalCloseReason.TP, "TP1", 1950.0, PositionStatusEnum.TP2),
    (TerminalCloseReason.SL, "OPENED", _AT_ORIGINAL_SL, PositionStatusEnum.SL),
    (TerminalCloseReason.SL, None, _AT_ORIGINAL_SL, PositionStatusEnum.SL),
    (TerminalCloseReason.SL, "TP1", _AT_ENTRY, PositionStatusEnum.R_SL),
    # TP1 with the break-even move off: the original stop is still the one
    # resting, and hitting it is a stop-loss, not a break-even exit.
    (TerminalCloseReason.SL, "TP1", _AT_ORIGINAL_SL, PositionStatusEnum.SL),
    # Before TP1 the stop cannot have moved, wherever the fill lands.
    (TerminalCloseReason.SL, "OPENED", _AT_ENTRY, PositionStatusEnum.SL),
    (
      TerminalCloseReason.STOP_OUT,
      "TP1",
      _AT_ENTRY,
      PositionStatusEnum.TERMINAL_CLOSED,
    ),
    (TerminalCloseReason.MANUAL, "OPENED", 1920.0, PositionStatusEnum.TERMINAL_CLOSED),
  ],
)
def test_terminal_close_status_names_what_happened(
  reason, current_status, close_price, expected
):
  status = terminal_close_status(
    reason,
    current_status,
    close_price=close_price,
    entry_price=_ENTRY,
    original_sl=_ORIGINAL_SL,
  )

  assert status is expected


@pytest.mark.parametrize(
  ("gateway_message", "expected"),
  [
    ('{"tp": 1950.0}', True),
    ('{"tp": 1950.0, "tp2": null}', True),
    ('{"tp1": 1930.0, "tp2": 1950.0}', False),
    ('{"tp": 1950.0, "tp2": 1960.0}', False),  # both shapes: tp2 is what rested
    ('{"tp": null, "tp2": null}', False),
    ("not json", False),
    ("", False),
    (None, False),
  ],
)
def test_a_single_target_entry_is_read_off_its_stored_signal(gateway_message, expected):
  assert entry_is_single_target({"gateway_message": gateway_message}) is expected


def test_a_single_target_entrys_take_profit_fill_is_booked_as_tp():
  # The level resting on the order was the entry's own `tp`, so the fill is the
  # one target of the trade — TP, as the CRYPTO path books it too.
  db = _FakeDb(
    position={
      "strategy": "strat-a",
      "status": "OPENED",
      "gateway_message": '{"tp": 1950.0}',
    }
  )
  job = _job({101}, db=db)

  job._handle(_event("555", reason=TerminalCloseReason.TP, close_price=1950.0))

  assert db.statuses == [("555", PositionStatusEnum.TP)]


def test_a_short_break_even_stop_is_told_apart_from_its_original_stop():
  # Mirror of the long case: a short's stops sit above the entry.
  assert stopped_at_entry(4300.2, entry_price=4300.0, original_sl=4320.0)
  assert not stopped_at_entry(4320.4, entry_price=4300.0, original_sl=4320.0)


@pytest.mark.parametrize(
  ("close_price", "entry_price", "original_sl"),
  [
    (None, _ENTRY, _ORIGINAL_SL),  # no fill price
    (_AT_ENTRY, 0.0, _ORIGINAL_SL),  # opening deal missing from history
    (_AT_ENTRY, None, _ORIGINAL_SL),
    (_AT_ENTRY, _ENTRY, None),  # opening order missing: original stop unknown
    (_ENTRY, _ENTRY, _ENTRY),  # both levels the same: nothing to tell apart
  ],
)
def test_without_evidence_a_tp1_stop_stays_a_stop_loss(
  close_price, entry_price, original_sl
):
  assert not stopped_at_entry(close_price, entry_price, original_sl)
  status = terminal_close_status(
    TerminalCloseReason.SL,
    "TP1",
    close_price=close_price,
    entry_price=entry_price,
    original_sl=original_sl,
  )
  assert status is PositionStatusEnum.SL


@pytest.mark.parametrize(
  ("reason", "row_status", "close_price", "expected"),
  [
    (TerminalCloseReason.SL, "OPENED", _AT_ORIGINAL_SL, PositionStatusEnum.SL),
    (TerminalCloseReason.SL, "TP1", _AT_ENTRY, PositionStatusEnum.R_SL),
    (TerminalCloseReason.SL, "TP1", _AT_ORIGINAL_SL, PositionStatusEnum.SL),
    (TerminalCloseReason.TP, "OPENED", 1950.0, PositionStatusEnum.TP2),
    (TerminalCloseReason.MANUAL, "OPENED", 1920.0, PositionStatusEnum.TERMINAL_CLOSED),
  ],
)
def test_handle_writes_the_status_of_the_close(
  reason, row_status, close_price, expected
):
  # _event() carries the entry (1900) and the opening order's stop (1890).
  db = _FakeDb(position={"strategy": "strat-a", "status": row_status})
  job = _job({101}, db=db)

  job._handle(_event("555", reason=reason, close_price=close_price))

  assert db.statuses == [("555", expected)]


def test_handle_keeps_the_reason_in_the_comment_and_the_log_action():
  # The status now carries the action; the comment and the position_logs row
  # still say it came from the terminal, and why.
  logged = []

  class _RecordingDb(_FakeDb):
    def log_position(self, **kwargs):
      logged.append(kwargs)

    def update_position_status(self, ref_source_id, status, **kwargs):
      super().update_position_status(ref_source_id, status, **kwargs)
      logged.append(kwargs)

  db = _RecordingDb(position={"strategy": "strat-a", "status": "OPENED"})
  job = _job({101}, db=db)

  job._handle(_event("555", reason=TerminalCloseReason.SL))

  log_row, status_update = logged
  assert log_row["action"] == "SL"
  assert log_row["author"] == "terminal"
  assert log_row["comment"] == "Terminal close [SL]"
  assert status_update["comment"] == "Terminal close [SL]"
