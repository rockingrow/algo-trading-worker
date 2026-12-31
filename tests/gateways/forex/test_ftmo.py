"""Account-wide FTMO checks at preflight and at the last lot before sending."""

from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace

import pytest
from helpers import FakePlatformGateway, make_platform_position, make_signal

from worker.gateways.forex.executor import ForexExecutor
from worker.gateways.forex.ftmo import PRAGUE, FtmoGuard, Snapshot, start_of_day
from worker.schemas.signal_schema import SignalActionEnum


def protected(config):
  return replace(
    config,
    prop_enabled=True,
    prop_firm="ftmo",
    balance=100000,
    risk_percentage=0.02,
    max_daily_loss=1.0,
    order_loss_limit=1000,
    total_equity_floor=90000,
    entry_equity_floor=90500,
    ftmo_currency="USD",
  )


@pytest.fixture
def book(config):
  gateway = FakePlatformGateway(
    account={"balance": 100000, "equity": 100000, "margin_free": 50000},
    margin_per_lot=1000,
  )
  gateway.snapshot = Snapshot(100000, 100000, 100000, "USD", [])
  gateway.ftmo_snapshot = lambda *args: gateway.snapshot
  gateway.stop_loss_amount = lambda sym, side, vol, mark, stop: (
    abs(mark - stop) * vol * 100
  )
  db = SimpleNamespace(has_unsettled_entry=lambda market: False)
  executor = ForexExecutor(gateway, protected(config), db, {"strat-1": 42})
  executor._ftmo._clock = lambda: 1800000000.0
  return executor, gateway, make_signal(signal_id="s1")


@pytest.mark.parametrize("action", [SignalActionEnum.LONG, SignalActionEnum.SHORT])
def test_same_lot_when_enabled(config, book, action):
  executor, gw, signal = book
  signal = make_signal(
    action, signal_id="s1", sl=1990 if action == SignalActionEnum.LONG else 2009.5
  )
  assert executor.entry_risk_rejection(signal) is None
  normal = ForexExecutor(gw, config, strategy_magic_map={"strat-1": 42})
  assert (
    executor.open_position(signal).volume == normal.open_position(signal).volume == 0.02
  )


@pytest.mark.parametrize(
  "values",
  [
    {"equity": 99000},
    {"balance": 99200, "equity": 99200},
    {"opening_balance": 100990},
    {"opening_balance": 92000, "balance": 90500, "equity": 90500},
    {"balance": 101000},
    {"equity": float("nan")},
    {"currency": "EUR"},
    {"positions": [make_platform_position(sl=0, magic=None)]},
    {"positions": [make_platform_position(sl=1990, magic=999)]},
    {"positions": [make_platform_position(side="SHORT", sl=2010, magic=None)]},
    {"positions": [make_platform_position(sl=1999.5)]},
  ],
)
def test_whole_account_and_next_reset(book, values):
  executor, gw, signal = book
  gw.snapshot = replace(gw.snapshot, **values)
  assert executor.entry_risk_rejection(signal)
  assert not executor.open_position(signal).success
  assert not gw.placed and not gw.closed


def test_recheck_changed_equity_before_submit(book):
  executor, gw, signal = book
  assert executor.entry_risk_rejection(signal) is None
  gw.snapshot = replace(gw.snapshot, equity=99000)
  assert not executor.open_position(signal).success
  assert not gw.placed


def test_missing_history_or_unresolved_order_stops_entries(book):
  executor, gw, signal = book
  executor._db.has_unsettled_entry = lambda market: True
  assert "reconciled" in executor.entry_risk_rejection(signal)
  executor._db.has_unsettled_entry = lambda market: False
  gw.ftmo_snapshot = lambda *a: None
  assert executor.entry_risk_rejection(signal)
  assert not executor.open_position(signal).success
  assert not gw.placed


@pytest.mark.parametrize(
  "overrides",
  [
    {"signal_id": None},
    {"sl": None},
    {"sl": 2001},
    {"use_equity_sizing": True, "risk_percent": 1},
    {"use_equity_sizing": False, "quantity": 100, "risk_percent": 2},
  ],
)
def test_unsafe_inputs_and_overrides(book, overrides):
  executor, gw, signal = book
  signal = signal.model_copy(update=overrides)
  assert executor.entry_risk_rejection(signal)
  assert not executor.open_position(signal).success
  assert not gw.placed


def test_ambiguous_margin_and_minimum_lot(book):
  executor, gw, signal = book
  gw._margin_per_lot = None
  assert executor.entry_risk_rejection(signal)
  gw._margin_per_lot = 1000
  gw._spec.volume_min = 1
  assert executor.entry_risk_rejection(signal)
  assert not executor.open_position(signal).success
  assert not gw.placed


def test_no_auto_cleanup_and_exits_still_use_full_live_volume(book):
  executor, gw, signal = book
  gw._positions = [make_platform_position(volume=0.57)]
  gw.ftmo_snapshot = lambda *args: None
  assert not executor.close_all_positions("XAUUSD", reason="STALE_CLEANUP").success
  assert not gw.closed
  assert executor.close_all_positions(
    "XAUUSD", reason="SL", position_ticket=111
  ).success
  assert gw.closed[0]["volume"] == 0.57


@pytest.mark.parametrize("month,day,hours", [(3, 29, 23), (10, 25, 25)])
def test_prague_clock_dst(month, day, hours):
  noon = datetime(2026, month, day, 12, tzinfo=PRAGUE).timestamp()
  assert start_of_day(noon + 86400) - start_of_day(noon) == hours * 3600


def test_reject_rollover_and_changing_history(book):
  executor, gw, signal = book
  before = datetime(2026, 3, 29, 23, 59, 56, tzinfo=PRAGUE).timestamp()
  executor._ftmo._clock = lambda: before
  assert "expired" in executor.entry_risk_rejection(signal)
  executor._ftmo._clock = lambda: before + 120
  gw.snapshot = replace(gw.snapshot, opening_balance=100100)
  assert executor.entry_risk_rejection(signal) is None
  gw.snapshot = replace(gw.snapshot, opening_balance=100000)
  assert executor.entry_risk_rejection(signal)


def test_invalid_firm_cannot_construct_guard(config):
  with pytest.raises(ValueError):
    FtmoGuard(config, None, None)


@pytest.mark.parametrize("live,expected", [(True, 0.5), (False, 0.05)])
def test_selected_base_wins_over_signal_quantity_and_account_capital(
  config, book, live, expected
):
  _, gw, _ = book
  cfg = replace(
    protected(config),
    use_account_equity=live,
    balance=10000,
    capital=9,
    max_daily_loss=3,
    risk_percentage=0.5,
  )
  executor = ForexExecutor(gw, cfg, strategy_magic_map={"strat-1": 42})
  executor._ftmo._clock = lambda: 1800000000.0
  signal = make_signal(signal_id="balance", quantity=9999, use_equity_sizing=not live)
  result = executor.open_position(signal)
  assert result.success and result.volume == expected
  assert result.get("sizing_base") == (100000 if live else 10000)


@pytest.mark.parametrize("live", [True, False])
def test_remaining_headroom_counts_floating_only_once(config, book, live):
  _, gw, _ = book
  config = replace(
    protected(config),
    balance=25000,
    use_account_equity=live,
    max_daily_loss=4 if not live else 1,
  )
  guard = FtmoGuard(config, gw, None)
  # 100 booked loss, 100 floating loss. Another 200 to the open SL.
  snap = Snapshot(
    99900,
    99800,
    100000,
    "USD",
    [make_platform_position(volume=1, sl=1997.5, magic=None)],
  )

  def check(lots):
    return guard._limits(snap, "XAUUSD", "LONG", lots, 2000, 1990)

  assert check(0.28) is None
  assert "remaining" in check(0.53)
  if live:
    assert "remaining" in check(0.30)
    assert "1%" in check(0.998)
  else:
    assert check(0.30) is None
    assert "1%" in check(1.0)


def test_low_daily_limit_applies_even_when_order_is_below_one_percent(config, book):
  _, gw, _ = book
  guard = FtmoGuard(
    replace(protected(config), balance=10000, max_daily_loss=2), gw, None
  )
  assert "max_daily_loss" in guard._limits(
    gw.snapshot, "XAUUSD", "LONG", 0.2, 2000, 1990
  )


def test_volatile_equity_rechecks_the_cash_limit_before_submission(config, book):
  _, gw, _ = book
  cfg = replace(
    protected(config),
    use_account_equity=True,
    balance=1,
    max_daily_loss=5,
    risk_percentage=0.95,
  )
  executor = ForexExecutor(
    gw, cfg, SimpleNamespace(has_unsettled_entry=lambda _: False), {"strat-1": 42}
  )
  executor._ftmo._clock = lambda: 1800000000.0
  signal = make_signal(signal_id="equity", use_equity_sizing=False)
  gw.snapshot = Snapshot(94000, 100000, 94000, "USD", [])
  assert executor.entry_risk_rejection(signal) is None
  # The sizing read is still 100k. The more recent snapshot allows only 940.
  gw.snapshot = replace(gw.snapshot, equity=94000)
  assert not executor.open_position(signal).success
  assert not gw.placed


def test_protected_entry_without_live_equity_never_uses_fixed_balance(config, book):
  _, gw, _ = book
  cfg = replace(protected(config), use_account_equity=True)
  executor = ForexExecutor(gw, cfg, strategy_magic_map={"strat-1": 42})
  gw._account["equity"] = None
  assert executor.entry_risk_rejection(make_signal(signal_id="missing"))
  assert not gw.placed
