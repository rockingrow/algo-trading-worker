"""Tests for the daily-loss kill switch (worker.gateways.kill_switch)."""

from datetime import datetime, timezone

import pytest

from worker.db.connection import connect
from worker.db.repository import KillSwitchRepository
from worker.db.schema import _create_tables
from worker.gateways.kill_switch import DailyLossKillSwitch

DAY1 = datetime(2026, 5, 29, 8, 0, tzinfo=timezone.utc)
DAY2 = datetime(2026, 5, 30, 0, 5, tzinfo=timezone.utc)


@pytest.fixture
def store(tmp_path):
  db_file = str(tmp_path / "ks.sqlite")
  with connect(db_file) as conn:
    _create_tables(conn)
    conn.commit()
  return KillSwitchRepository(db_file)


def _switch(store, clock=DAY1, **settings):
  values = {"kill_switch_enabled": True, **settings}
  return DailyLossKillSwitch(store, values, clock=lambda: clock)


class _Equity:
  """An equity reader that counts its calls."""

  def __init__(self, value):
    self.value = value
    self.calls = 0

  def __call__(self):
    self.calls += 1
    return self.value


def test_disabled_switch_never_reads_equity(store):
  switch = DailyLossKillSwitch(
    store, {"kill_switch_enabled": False, "kill_switch_max_daily_loss": 1}
  )
  equity = _Equity(1.0)
  assert switch.rejection(equity) is None
  assert equity.calls == 0
  assert store.get_day("2026-05-29") is None


def test_enabled_without_limits_is_inactive(store):
  switch = _switch(store)
  assert switch.active is False
  assert switch.rejection(_Equity(100.0)) is None


def test_first_check_records_the_baseline(store):
  switch = _switch(store, kill_switch_max_daily_loss=50)
  assert switch.rejection(_Equity(1000.0)) is None
  assert store.get_day("2026-05-29")["start_equity"] == 1000.0


def test_baseline_is_never_moved_by_a_later_equity(store):
  switch = _switch(store, kill_switch_max_daily_loss=50)
  switch.rejection(_Equity(1000.0))
  assert switch.rejection(_Equity(960.0)) is None
  assert store.get_day("2026-05-29")["start_equity"] == 1000.0


def test_amount_limit_trips(store):
  switch = _switch(store, kill_switch_max_daily_loss=50)
  switch.rejection(_Equity(1000.0))
  reason = switch.rejection(_Equity(950.0))
  assert reason is not None
  assert "kill switch tripped" in reason
  assert "KILL_SWITCH_MAX_DAILY_LOSS 50" in reason
  assert store.get_day("2026-05-29")["tripped_equity"] == 950.0


def test_percent_limit_trips(store):
  switch = _switch(store, kill_switch_max_daily_loss_percent=5)
  switch.rejection(_Equity(2000.0))
  assert switch.rejection(_Equity(1901.0)) is None
  reason = switch.rejection(_Equity(1900.0))
  assert "KILL_SWITCH_MAX_DAILY_LOSS_PERCENT 5%" in reason


def test_whichever_limit_is_hit_first_trips(store):
  switch = _switch(
    store, kill_switch_max_daily_loss=500, kill_switch_max_daily_loss_percent=2
  )
  switch.rejection(_Equity(1000.0))
  assert "PERCENT" in switch.rejection(_Equity(980.0))


def test_a_tripped_day_stays_tripped_even_after_equity_recovers(store):
  switch = _switch(store, kill_switch_max_daily_loss=50)
  switch.rejection(_Equity(1000.0))
  switch.rejection(_Equity(900.0))
  recovered = _Equity(1200.0)
  assert switch.rejection(recovered) is not None
  # No platform read once the day is tripped: the database answers alone.
  assert recovered.calls == 0


def test_tripped_state_survives_a_new_switch_instance(store):
  _switch(store, kill_switch_max_daily_loss=50).rejection(_Equity(1000.0))
  _switch(store, kill_switch_max_daily_loss=50).rejection(_Equity(900.0))
  # A restart builds a fresh switch over the same database.
  assert _switch(store, kill_switch_max_daily_loss=50).rejection(_Equity(1000.0))


def test_next_utc_day_starts_from_a_fresh_baseline(store):
  _switch(store, kill_switch_max_daily_loss=50).rejection(_Equity(1000.0))
  _switch(store, kill_switch_max_daily_loss=50).rejection(_Equity(900.0))
  next_day = _switch(store, clock=DAY2, kill_switch_max_daily_loss=50)
  assert next_day.rejection(_Equity(900.0)) is None
  assert store.get_day("2026-05-30")["start_equity"] == 900.0


def test_unavailable_equity_skips_the_check(store):
  switch = _switch(store, kill_switch_max_daily_loss=50)
  assert switch.rejection(_Equity(None)) is None
  assert store.get_day("2026-05-29") is None


def test_profit_never_trips(store):
  switch = _switch(store, kill_switch_max_daily_loss=1)
  switch.rejection(_Equity(1000.0))
  assert switch.rejection(_Equity(1500.0)) is None
