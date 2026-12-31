"""Tests for CryptoExecutor against a fake exchange gateway."""

import re
from dataclasses import replace

import pytest
from helpers import make_signal

from worker.gateways.crypto.base import (
  SIDE_LONG,
  SIDE_SHORT,
  ExchangePosition,
  SymbolFilter,
)
from worker.gateways.crypto.executor import CryptoExecutor
from worker.schemas.signal_schema import SignalActionEnum


class FakeGateway:
  def __init__(
    self,
    positions=None,
    mark_price=30000.0,
    step=0.001,
    sl_ok=True,
    order_pnl=None,
  ):
    self._positions = positions if positions is not None else []
    self._mark = mark_price
    self._order_pnl = order_pnl
    self.pnl_lookups = []
    self._filter = SymbolFilter(step_size=step, min_qty=step, tick_size=0.1)
    self._sl_ok = sl_ok
    self.orders = []
    self.client_order_ids = []
    self.stops = []
    self.takes = []
    self.cancelled = []

  def get_symbol_filter(self, symbol):
    return self._filter

  def get_mark_price(self, symbol):
    return self._mark

  def get_positions(self, symbol=None):
    return list(self._positions)

  def place_market_order(
    self, symbol, side, quantity, reduce_only=False, client_order_id=None
  ):
    self.orders.append((symbol, side, quantity, reduce_only))
    self.client_order_ids.append(client_order_id)
    return {
      "success": True,
      "retcode": 0,
      "ticket": 99,
      "price": self._mark,
      "volume": quantity,
    }

  def set_stop_loss(self, symbol, position_side, stop_price, quantity):
    self.stops.append((symbol, position_side, stop_price, quantity))
    if not self._sl_ok:
      return {"success": False, "retcode": -2021, "comment": "SL rejected"}
    return {"success": True, "retcode": 0, "ticket": 100}

  def set_take_profit(self, symbol, position_side, tp_price, quantity):
    self.takes.append((symbol, position_side, tp_price, quantity))
    return {"success": True, "retcode": 0, "ticket": 101}

  def cancel_all_orders(self, symbol):
    self.cancelled.append(symbol)

  def get_order_realized_pnl(self, symbol, order_id):
    self.pnl_lookups.append((symbol, order_id))
    return self._order_pnl

  def get_account(self):
    return {"balance": 1000.0, "equity": 5000.0}


def _long_pos(qty=0.02, entry=30000.0):
  return ExchangePosition(
    symbol="BTCUSDT", side=SIDE_LONG, quantity=qty, entry_price=entry, ticket=7
  )


def test_get_symbol_appends_quote():
  ex = CryptoExecutor(FakeGateway(), None, quote_asset="USDT")
  assert ex.get_symbol("BTCUSD") == "BTCUSDT"
  assert ex.get_symbol("BTCUSDT") == "BTCUSDT"
  assert ex.get_symbol("eth") == "ETHUSDT"


def test_get_symbol_strips_perpetual_suffix():
  ex = CryptoExecutor(FakeGateway(), None, quote_asset="USDT")
  assert ex.get_symbol("BTCUSDT.P") == "BTCUSDT"
  assert ex.get_symbol("BTCUSD.P") == "BTCUSDT"


def test_get_symbol_strips_exchange_prefix():
  ex = CryptoExecutor(FakeGateway(), None, quote_asset="USDT")
  assert ex.get_symbol("BINANCE:BTCUSDT.P") == "BTCUSDT"
  assert ex.get_symbol("BINANCE:BTCUSDT") == "BTCUSDT"
  assert ex.get_symbol("OANDA:XAUUSD") == "XAUUSDT"


def test_get_symbol_respects_quote_asset():
  ex = CryptoExecutor(FakeGateway(), None, quote_asset="USDC")
  assert ex.get_symbol("BTCUSD") == "BTCUSDC"
  assert ex.get_symbol("BTCUSDC") == "BTCUSDC"
  assert ex.get_symbol("BINANCE:ETHUSDC.P") == "ETHUSDC"


def test_normalize_volume_floors_to_step():
  ex = CryptoExecutor(FakeGateway(step=0.001), None)
  assert ex.normalize_volume("BTCUSD", 0.0239) == 0.023


def test_normalize_volume_no_float_underfloor():
  # 0.3 / 0.1 == 2.9999… in IEEE-754; must floor to 3, not 2.
  ex = CryptoExecutor(FakeGateway(step=0.1), None)
  assert ex.normalize_volume("BTCUSD", 0.3) == 0.3
  # 0.24 / 0.04 is another classic case.
  ex4 = CryptoExecutor(FakeGateway(step=0.04), None)
  assert ex4.normalize_volume("BTCUSD", 0.24) == 0.24


def test_calculate_quantity_risk_based(config):
  ex = CryptoExecutor(FakeGateway(step=0.001), config)
  # capital=1000, risk=2% → $20 risk; |30000-29000|=1000 → 0.02
  assert ex.calculate_quantity("BTCUSD", 30000, 29000, 2.0, 1000) == 0.02


# ── Stops actually placed are reported back ────────────────────────────────── #


def test_entry_reports_the_stops_it_registered(config):
  # Same contract as the forex executor, so the DB and the notification read one
  # field regardless of market. An exchange takes the signal's levels verbatim.
  ex = CryptoExecutor(FakeGateway(), config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0, tp2=32000.0)
  )
  assert res["success"] is True
  assert res.get("sl") == 29000.0
  assert res.get("tp") == 32000.0


def test_entry_reports_no_tp_when_its_placement_failed(config):
  # The entry and SL succeeded but the resting TP did not, so the position runs
  # without a target — result["tp"] must stay None rather than claim the level.
  gw = FakeGateway()
  gw.set_take_profit = lambda *a: {"success": False, "comment": "TP rejected"}
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0, tp2=32000.0)
  )
  assert res["success"] is True
  assert res.get("sl") == 29000.0
  # Read with .get(), as the processor and presenter do: a stop that was never
  # registered is simply absent from the result.
  assert res.get("tp") is None


def test_entry_reports_no_stops_when_the_signal_carried_none(config):
  ex = CryptoExecutor(FakeGateway(), config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=None, tp2=None)
  )
  assert res["success"] is True
  assert res.get("sl") is None
  assert res.get("tp") is None


# ── Live entry quote (feeds the staleness guard) ───────────────────────────── #


def test_get_entry_price_returns_mark_price(config):
  ex = CryptoExecutor(FakeGateway(mark_price=30500.0), config)
  # A CEX quotes one mark price, so both sides read the same number.
  assert (
    ex.get_entry_price(make_signal(SignalActionEnum.LONG, symbol="BTCUSD")) == 30500.0
  )
  assert (
    ex.get_entry_price(make_signal(SignalActionEnum.SHORT, symbol="BTCUSD")) == 30500.0
  )


def test_get_entry_price_resolves_the_exchange_symbol(config):
  gw = FakeGateway()
  seen = []
  gw.get_mark_price = lambda symbol: seen.append(symbol) or 30000.0
  ex = CryptoExecutor(gw, config)
  ex.get_entry_price(make_signal(SignalActionEnum.LONG, symbol="BINANCE:BTCUSD.P"))
  assert seen == ["BTCUSDT"]


def test_get_entry_price_is_none_when_the_exchange_raises(config):
  gw = FakeGateway()

  def _boom(symbol):
    raise RuntimeError("exchange unreachable")

  gw.get_mark_price = _boom
  ex = CryptoExecutor(gw, config)
  # Swallowed, not raised: a missing quote must not stop the entry path.
  assert ex.get_entry_price(make_signal(SignalActionEnum.LONG, symbol="BTCUSD")) is None


def test_get_entry_price_is_none_for_a_non_positive_price(config):
  ex = CryptoExecutor(FakeGateway(mark_price=0.0), config)
  assert ex.get_entry_price(make_signal(SignalActionEnum.LONG, symbol="BTCUSD")) is None


def test_open_position_risk_mode_places_order_and_stop(config):
  gw = FakeGateway()
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0)
  )
  assert res["success"] is True
  assert gw.orders == [("BTCUSDT", "LONG", 0.02, False)]
  assert gw.stops and gw.stops[0][2] == 29000.0


def test_open_position_sizes_against_account_equity_when_enabled(config):
  """USE_ACCOUNT_EQUITY=true sizes off live equity, not the fixed CAPITAL."""
  cfg = replace(config, use_account_equity=True)
  gw = FakeGateway()  # equity = 5000
  ex = CryptoExecutor(gw, cfg)
  # equity=5000, risk=2% → $100 risk; |30000-29000|=1000 → 0.1 (vs 0.02 on CAPITAL=1000)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0)
  )
  assert res["success"] is True
  assert gw.orders == [("BTCUSDT", "LONG", 0.1, False)]


def test_open_position_account_equity_unavailable_falls_back_to_min_qty(config):
  """When equity can't be read, fall back to min qty rather than the wrong base."""
  cfg = replace(config, use_account_equity=True)
  gw = FakeGateway(step=0.001)
  gw.get_account = lambda: None
  ex = CryptoExecutor(gw, cfg)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0)
  )
  assert res["success"] is True
  assert gw.orders[0][2] == 0.001  # min_qty


def test_open_position_rolls_back_when_sl_fails(config):
  """A filled entry whose protective stop fails must be closed, not persisted."""
  gw = FakeGateway(sl_ok=False)
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0)
  )

  assert res["success"] is False
  assert "stop-loss failed" in res["comment"]
  # Entry opened (reduce_only=False) then rolled back (reduce_only=True).
  assert gw.orders == [
    ("BTCUSDT", "LONG", 0.02, False),
    ("BTCUSDT", "LONG", 0.02, True),
  ]
  assert res["sl_update"]["success"] is False


def test_open_position_payload_quantity_mode(config):
  cfg = replace(config, volume_decision_enabled=False)
  gw = FakeGateway()
  ex = CryptoExecutor(gw, cfg)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", quantity=0.05, sl=None)
  )
  assert res["success"] is True
  assert gw.orders[0][2] == 0.05  # quantity used directly


def test_open_position_risk_mode_applies_scale_in_factor(config):
  """VOLUME_DECISION sizes from risk, so the scale-in quantity factor must be
  re-applied to the computed qty (the broker's pre-scaled qty is ignored here)."""
  gw = FakeGateway()
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(
      SignalActionEnum.LONG,
      symbol="BTCUSD",
      sl=29000.0,
      is_scale_position=True,
      scaling={"quantity": 0.5},
    )
  )
  assert res["success"] is True
  # Base risk qty is 0.02 (risk=2%); scale factor 0.5 halves it to 0.01.
  assert gw.orders == [("BTCUSDT", "LONG", 0.01, False)]


def test_open_position_payload_mode_ignores_scale_factor(config):
  """In payload-quantity mode the broker's scaled quantity is used verbatim — the
  scale factor must NOT be re-applied (that would double-scale)."""
  cfg = replace(config, volume_decision_enabled=False)
  gw = FakeGateway()
  ex = CryptoExecutor(gw, cfg)
  res = ex.open_position(
    make_signal(
      SignalActionEnum.LONG,
      symbol="BTCUSD",
      quantity=0.05,
      sl=None,
      is_scale_position=True,
      scaling={"quantity": 0.5},
    )
  )
  assert res["success"] is True
  assert gw.orders[0][2] == 0.05  # broker-scaled quantity used as-is, not 0.025


def test_open_position_places_tp_from_signal_tp2(config):
  """When the entry signal carries TP2, a resting take-profit is placed alongside SL."""
  gw = FakeGateway()
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0, tp2=31000.0)
  )
  assert res["success"] is True
  assert gw.stops and gw.stops[0][2] == 29000.0
  assert gw.takes == [("BTCUSDT", "LONG", 31000.0, 0.02)]
  assert res["tp_update"]["success"] is True


def test_open_position_places_tp_from_a_single_target_entry(config):
  """A single-target entry rests its ``tp`` as the take-profit order."""
  gw = FakeGateway()
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(
      SignalActionEnum.LONG,
      symbol="BTCUSD",
      sl=29000.0,
      tp1=None,
      tp2=None,
      tp=31000.0,
    )
  )
  assert res["success"] is True
  assert gw.takes == [("BTCUSDT", "LONG", 31000.0, 0.02)]
  assert res["tp"] == 31000.0


def test_open_position_no_tp_when_signal_has_no_tp2(config):
  """No TP2 in the signal → no take-profit order placed (SL still set)."""
  gw = FakeGateway()
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0, tp2=None)
  )
  assert res["success"] is True
  assert gw.takes == []


def test_open_position_tolerates_tp_failure(config):
  """A failed TP placement is logged but does not roll back the SL-protected entry."""
  gw = FakeGateway()
  gw.set_take_profit = lambda *a, **k: {
    "success": False,
    "retcode": -1,
    "comment": "TP rejected",
  }
  ex = CryptoExecutor(gw, config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0, tp2=31000.0)
  )
  assert res["success"] is True  # entry stands; SL is set, TP best-effort
  assert res["tp_update"]["success"] is False
  # The entry was NOT rolled back (no reduce-only counter-order).
  assert gw.orders == [("BTCUSDT", "LONG", 0.02, False)]


class _FakeDB:
  """Minimal PositionStore stub exposing only the lookup the executor needs."""

  def __init__(self, rows):
    self._rows = rows

  def get_open_positions_by_strategy(self, strategy, symbol, signal_uxid=None):
    return list(self._rows)


def test_update_sl_replaces_tp2_from_persisted_entry_signal(config):
  """Breakeven SL cancels resting orders, then re-places TP2 from the entry signal."""
  import json

  gw = FakeGateway(positions=[_long_pos()])
  db = _FakeDB([{"gateway_message": json.dumps({"tp2": 31000.0})}])
  ex = CryptoExecutor(gw, config, db=db)
  res = ex.update_position_sl(
    "BTCUSD", new_sl=30000.0, position_ticket=7, strategy="strat-1"
  )
  assert res["success"] is True
  assert gw.cancelled == ["BTCUSDT"]  # old SL + old TP cleared
  assert gw.stops[0][2] == 30000.0  # breakeven stop re-placed
  assert gw.takes == [("BTCUSDT", "LONG", 31000.0, 0.02)]  # TP2 re-established


def test_update_sl_replaces_a_single_target_tp_from_the_entry_signal(config):
  """The entry's ``tp`` is re-established like a TP2 when the stop moves."""
  import json

  gw = FakeGateway(positions=[_long_pos()])
  db = _FakeDB([{"gateway_message": json.dumps({"tp": 31500.0, "tp2": None})}])
  ex = CryptoExecutor(gw, config, db=db)
  res = ex.update_position_sl(
    "BTCUSD", new_sl=30000.0, position_ticket=7, strategy="strat-1"
  )
  assert res["success"] is True
  assert gw.takes == [("BTCUSDT", "LONG", 31500.0, 0.02)]


def test_update_sl_re_places_tp2_when_the_entry_carried_both_shapes(config):
  """TP2 is the level that rested, so it is the level put back."""
  import json

  gw = FakeGateway(positions=[_long_pos()])
  db = _FakeDB([{"gateway_message": json.dumps({"tp": 31500.0, "tp2": 31000.0})}])
  ex = CryptoExecutor(gw, config, db=db)
  res = ex.update_position_sl(
    "BTCUSD", new_sl=30000.0, position_ticket=7, strategy="strat-1"
  )
  assert res["success"] is True
  assert gw.takes == [("BTCUSDT", "LONG", 31000.0, 0.02)]


def test_update_sl_no_tp_replace_when_unavailable(config):
  """No DB / no recoverable TP2 → breakeven SL still set, no TP re-placed."""
  gw = FakeGateway(positions=[_long_pos()])
  ex = CryptoExecutor(gw, config)  # db=None
  res = ex.update_position_sl(
    "BTCUSD", new_sl=30000.0, position_ticket=7, strategy="strat-1"
  )
  assert res["success"] is True
  assert gw.stops[0][2] == 30000.0
  assert gw.takes == []


def test_partial_close_uses_reduce_only(config):
  gw = FakeGateway(positions=[_long_pos(qty=0.02)])
  ex = CryptoExecutor(gw, config)
  res = ex.partial_close_position("BTCUSD", close_volume=0.006, position_ticket=7)
  assert res["success"] is True
  assert gw.orders == [("BTCUSDT", "LONG", 0.006, True)]
  assert res["source_ticket"] == "7"


def test_update_sl_cancels_then_sets(config):
  gw = FakeGateway(positions=[_long_pos()])
  ex = CryptoExecutor(gw, config)
  res = ex.update_position_sl("BTCUSD", new_sl=30000.0, position_ticket=7)
  assert res["success"] is True
  assert gw.cancelled == ["BTCUSDT"]
  assert gw.stops[0][2] == 30000.0


def test_close_all_positions_reduce_only(config):
  gw = FakeGateway(positions=[_long_pos(qty=0.02)])
  ex = CryptoExecutor(gw, config)
  res = ex.close_all_positions("BTCUSD", reason="SL")
  assert res["success"] is True
  assert gw.orders == [("BTCUSDT", "LONG", 0.02, True)]
  assert "SL" in res["comment"]


def test_close_orders_carry_worker_marker(config):
  # Reduce-only closes must tag their clientOrderId with WORKER_ORDER_PREFIX so
  # the exchange event stream can tell them apart from an external manual close.
  from worker.gateways.crypto.base import WORKER_ORDER_PREFIX

  gw = FakeGateway(positions=[_long_pos(qty=0.02)])
  ex = CryptoExecutor(gw, config)
  ex.partial_close_position("BTCUSD", close_volume=0.006, position_ticket=7)
  ex.close_all_positions("BTCUSD", reason="SL")

  assert gw.client_order_ids  # both closes recorded an id
  assert all(cid and cid.startswith(WORKER_ORDER_PREFIX) for cid in gw.client_order_ids)


def test_close_all_no_positions(config):
  ex = CryptoExecutor(FakeGateway(positions=[]), config)
  res = ex.close_all_positions("BTCUSD")
  assert res["success"] is False


def test_owned_magics_empty(config):
  assert CryptoExecutor(FakeGateway(), config).owned_magics() == set()


# ── Realized PnL of a close ─────────────────────────────────────────────────── #
#
# The order response carries no realizedPnl and the user-data stream skips the
# worker's own reduce-only fills, so a close derives its result from the
# position's average entry against the fill — the same product the exchange uses
# to compute the ``rp`` it reports for exchange-side closes.


def _short_pos(qty=0.02, entry=30000.0):
  return ExchangePosition(
    symbol="BTCUSDT", side=SIDE_SHORT, quantity=qty, entry_price=entry, ticket=7
  )


def test_partial_close_reports_what_it_booked(config):
  gw = FakeGateway(positions=[_long_pos(qty=0.02, entry=30000.0)], mark_price=31000.0)
  res = CryptoExecutor(gw, config).partial_close_position(
    "BTCUSD", close_volume=0.006, position_ticket=7
  )
  # 0.006 BTC bought at 30,000 and sold at 31,000.
  assert res["profit"] == pytest.approx(6.0)


def test_full_close_reports_what_it_booked(config):
  gw = FakeGateway(positions=[_long_pos(qty=0.02, entry=30000.0)], mark_price=32000.0)
  res = CryptoExecutor(gw, config).close_all_positions("BTCUSD", reason="TP2")
  assert res["profit"] == pytest.approx(40.0)


def test_a_short_close_inverts_the_sign(config):
  # A short that closes *below* its entry made money; getting this sign wrong
  # would report a profitable trade as a loss.
  gw = FakeGateway(positions=[_short_pos(qty=0.02, entry=30000.0)], mark_price=29000.0)
  res = CryptoExecutor(gw, config).close_all_positions("BTCUSD", reason="TP2")
  assert res["profit"] == pytest.approx(20.0)


def test_a_long_closed_below_entry_reports_a_loss(config):
  gw = FakeGateway(positions=[_long_pos(qty=0.02, entry=30000.0)], mark_price=29500.0)
  res = CryptoExecutor(gw, config).close_all_positions("BTCUSD", reason="SL")
  assert res["profit"] == pytest.approx(-10.0)


def test_close_all_sums_the_pnl_of_every_position_it_closed(config):
  # One logical exit, several broker closes: the notification reports one figure,
  # so it must cover the whole exit rather than just the last fill.
  gw = FakeGateway(
    positions=[_long_pos(qty=0.02, entry=30000.0), _long_pos(qty=0.01, entry=31000.0)],
    mark_price=32000.0,
  )
  res = CryptoExecutor(gw, config).close_all_positions("BTCUSD", reason="FLAT")
  assert res["profit"] == pytest.approx(40.0 + 10.0)


def test_close_single_position_reports_what_it_booked(config):
  # The ADMIN FLAT path.
  gw = FakeGateway(mark_price=31000.0)
  res = CryptoExecutor(gw, config).close_single_position(
    _long_pos(qty=0.02, entry=30000.0), reason="FLAT"
  )
  assert res["profit"] == pytest.approx(20.0)


def test_pnl_falls_back_to_the_exchange_when_there_is_no_fill_price(config):
  # Binance answers a filled MARKET order with avgPrice=0 *and* cumQuote=0
  # routinely on testnet and occasionally live, leaving nothing to measure the
  # entry against. The processor repairs the displayed *price* one layer up, but
  # only after this point — so without this fallback every crypto close reported
  # "PnL: n/a" while showing a perfectly normal price beside it.
  gw = FakeGateway(
    positions=[_long_pos(qty=0.02, entry=30000.0)], mark_price=0.0, order_pnl=19.87
  )
  res = CryptoExecutor(gw, config).close_all_positions("BTCUSD", reason="SL")

  assert res["profit"] == pytest.approx(19.87)
  # Asked for the order that actually closed it, on the resolved symbol.
  assert gw.pnl_lookups == [("BTCUSDT", 99)]


def test_the_exchange_is_not_asked_when_the_fill_price_was_usable(config):
  # The local computation is exact and free; the round-trip is only for the gap.
  gw = FakeGateway(
    positions=[_long_pos(qty=0.02, entry=30000.0)], mark_price=31000.0, order_pnl=99.0
  )
  res = CryptoExecutor(gw, config).close_all_positions("BTCUSD", reason="TP2")

  assert res["profit"] == pytest.approx(20.0)
  assert gw.pnl_lookups == []


def test_pnl_is_unknown_when_the_exchange_cannot_answer_either(config):
  # Both sources exhausted → unknown, never a fabricated 0.00.
  gw = FakeGateway(positions=[_long_pos(qty=0.02, entry=30000.0)], mark_price=0.0)
  res = CryptoExecutor(gw, config).close_all_positions("BTCUSD", reason="SL")
  assert res["profit"] is None


def test_partial_close_also_falls_back_to_the_exchange(config):
  gw = FakeGateway(
    positions=[_long_pos(qty=0.02, entry=30000.0)], mark_price=0.0, order_pnl=5.5
  )
  res = CryptoExecutor(gw, config).partial_close_position(
    "BTCUSD", close_volume=0.006, position_ticket=7
  )
  assert res["profit"] == pytest.approx(5.5)


class _FakeDbEntry:
  """Minimal DB double exposing the one row a close values its entry against."""

  def __init__(self, opened_price):
    self._opened_price = opened_price

  def get_open_positions_by_strategy(self, strategy, symbol, signal_uxid=None):
    return [{"opened_price": self._opened_price, "symbol": symbol}]


def test_pnl_uses_the_signal_price_and_stored_entry_when_fill_price_is_zero(config):
  # avgPrice=0 close (mark_price=0), but the caller passes the signal's price and
  # the DB holds the entry the notification also shows. PnL is valued off those —
  # (close - entry) x qty — so it matches the open/close prices on the message,
  # and the exchange is never asked (order_pnl would be a different number).
  gw = FakeGateway(
    positions=[_long_pos(qty=0.1, entry=95000.0)], mark_price=0.0, order_pnl=123.0
  )
  ex = CryptoExecutor(gw, config, _FakeDbEntry(opened_price=64100.5))
  res = ex.close_all_positions(
    "BTCUSD", reason="TP2", strategy="strat-1", fallback_close_price=60100.0
  )

  # (60100.0 - 64100.5) * 0.1, from the stored entry — not the live 95000 entry.
  assert res["profit"] == pytest.approx(-400.05)
  assert gw.pnl_lookups == []


def test_signal_price_fallback_is_skipped_when_the_fill_price_is_real(config):
  # A usable fill price is exact; the signal-price estimate must not override it.
  gw = FakeGateway(positions=[_long_pos(qty=0.1, entry=64000.0)], mark_price=64500.0)
  ex = CryptoExecutor(gw, config, _FakeDbEntry(opened_price=64100.5))
  res = ex.close_all_positions(
    "BTCUSD", reason="TP2", strategy="strat-1", fallback_close_price=60100.0
  )

  # (64500 - 64000) * 0.1 from the real fill, not the signal's 60100.
  assert res["profit"] == pytest.approx(50.0)


def test_open_position_signal_equity_sizing_overrides_payload_quantity(config):
  """position.use_equity_sizing=true sizes off live equity and ignores the
  payload quantity, even with VOLUME_DECISION_ENABLED off."""
  cfg = replace(config, use_account_equity=None, volume_decision_enabled=False)
  gw = FakeGateway()  # equity = 5000
  ex = CryptoExecutor(gw, cfg)
  res = ex.open_position(
    make_signal(
      SignalActionEnum.LONG,
      symbol="BTCUSD",
      sl=29000.0,
      quantity=1,
      use_equity_sizing=True,
    )
  )
  assert res["success"] is True
  assert gw.orders == [("BTCUSDT", "LONG", 0.1, False)]


def test_open_position_signal_equity_sizing_false_uses_payload_quantity(config):
  """position.use_equity_sizing=false sizes from the payload quantity even with
  VOLUME_DECISION_ENABLED on."""
  cfg = replace(config, use_account_equity=None, volume_decision_enabled=True)
  gw = FakeGateway()
  ex = CryptoExecutor(gw, cfg)
  res = ex.open_position(
    make_signal(
      SignalActionEnum.LONG,
      symbol="BTCUSD",
      sl=29000.0,
      quantity=1,
      use_equity_sizing=False,
    )
  )
  assert res["success"] is True
  assert gw.orders == [("BTCUSDT", "LONG", 1.0, False)]


def test_open_position_env_flag_beats_signal_equity_sizing(config):
  """USE_ACCOUNT_EQUITY=false in .env wins over use_equity_sizing=true."""
  cfg = replace(config, use_account_equity=False, volume_decision_enabled=True)
  gw = FakeGateway()
  ex = CryptoExecutor(gw, cfg)
  res = ex.open_position(
    make_signal(
      SignalActionEnum.LONG,
      symbol="BTCUSD",
      sl=29000.0,
      quantity=1,
      use_equity_sizing=True,
    )
  )
  assert res["success"] is True
  assert gw.orders == [("BTCUSDT", "LONG", 1.0, False)]


def test_open_position_missing_quantity_in_payload_quantity_mode(config):
  """No quantity and equity sizing explicitly off → fail cleanly."""
  cfg = replace(config, use_account_equity=False, volume_decision_enabled=True)
  ex = CryptoExecutor(FakeGateway(), cfg)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0, quantity=None)
  )
  assert res["success"] is False
  assert "Missing quantity" in (res.get("comment") or res.get("message") or "")


def test_partial_close_never_falls_back_to_another_position(config):
  """A named ticket that is not live must fail, not reduce whichever position
  is listed first (in hedge mode that can be the opposite side)."""
  gw = FakeGateway(positions=[_long_pos(qty=0.02)])
  res = CryptoExecutor(gw, config).partial_close_position(
    "BTCUSD", close_volume=0.006, position_ticket=999
  )
  assert res["success"] is False
  assert res["failure"].value == "TICKET_NOT_FOUND"
  assert gw.orders == []


def test_partial_close_matches_a_text_ticket(config):
  gw = FakeGateway(positions=[_long_pos(qty=0.02)])
  res = CryptoExecutor(gw, config).partial_close_position(
    "BTCUSD", close_volume=0.006, position_ticket="7"
  )
  assert res["success"] is True


# ── The entry clientOrderId is an idempotency key ────────────────────────── #
#
# Two things lean on it: the unknown-outcome lookup finds the order by it, and
# the exchange itself refuses a duplicate id while the first order still works.
# Both only hold if the id identifies exactly one signal.

_ID_CHARSET = re.compile(r"^[\.A-Z\:/a-z0-9_-]{1,36}$")


def test_two_signals_of_one_strategy_get_different_entry_ids():
  """The old form took only the last 6 characters of signal_id, so two signals
  of one strategy could collide — and a stale order could then be read as the
  fill for a later one."""
  first = CryptoExecutor._client_order_id(
    make_signal(SignalActionEnum.LONG, signal_id="aaaaaa-111111")
  )
  second = CryptoExecutor._client_order_id(
    make_signal(SignalActionEnum.LONG, signal_id="bbbbbb-111111")
  )

  assert first != second


def test_the_entry_id_is_stable_for_the_same_signal():
  """Deterministic on purpose: a replay reuses the id, so the exchange's own
  duplicate-id refusal becomes a second line of defence."""
  signal = make_signal(SignalActionEnum.LONG, signal_id="sig-1")

  assert CryptoExecutor._client_order_id(signal) == CryptoExecutor._client_order_id(
    signal
  )


def test_entry_ids_differ_without_a_signal_id():
  """A missing signal_id used to collapse the id to the strategy name alone —
  one id shared by every signal that strategy ever sent."""
  long_btc = CryptoExecutor._client_order_id(
    make_signal(SignalActionEnum.LONG, signal_id=None, symbol="BTCUSD")
  )
  short_btc = CryptoExecutor._client_order_id(
    make_signal(SignalActionEnum.SHORT, signal_id=None, symbol="BTCUSD")
  )
  long_eth = CryptoExecutor._client_order_id(
    make_signal(SignalActionEnum.LONG, signal_id=None, symbol="ETHUSD")
  )

  assert len({long_btc, short_btc, long_eth}) == 3


def test_an_entry_id_is_never_mistaken_for_a_worker_close():
  """WORKER_ORDER_PREFIX means "a reduce-only close the worker placed", which
  the event stream drops. An entry id must never carry it."""
  from worker.gateways.crypto.base import ENTRY_ORDER_PREFIX, WORKER_ORDER_PREFIX

  cid = CryptoExecutor._client_order_id(
    make_signal(SignalActionEnum.LONG, strategy=f"{WORKER_ORDER_PREFIX}sneaky")
  )

  assert not cid.startswith(WORKER_ORDER_PREFIX)
  assert cid.startswith(ENTRY_ORDER_PREFIX)


@pytest.mark.parametrize(
  "strategy",
  ["strat-1", "a" * 60, "chiến-lược-vàng", "sp/500:eu", ""],
)
def test_entry_ids_satisfy_the_exchange_charset_and_length(strategy):
  r"""Binance refuses the order outright on either count. A non-ASCII name used
  to survive sanitisation, because ``\w`` is Unicode-aware under Python 3."""
  cid = CryptoExecutor._client_order_id(
    make_signal(SignalActionEnum.LONG, strategy=strategy)
  )

  assert _ID_CHARSET.match(cid), cid
  assert len(cid) <= 36


def test_the_entry_order_carries_the_id(config):
  gw = FakeGateway()
  ex = CryptoExecutor(gw, config)
  signal = make_signal(SignalActionEnum.LONG, symbol="BTCUSD", sl=29000.0)

  assert ex.open_position(signal)["success"] is True

  assert gw.client_order_ids[0] == CryptoExecutor._client_order_id(signal)


@pytest.mark.parametrize("live,qty", [(True, 0.1), (False, 0.04)])
def test_account_file_base_always_wins_over_payload(config, live, qty):
  cfg = replace(config, use_account_equity=live, balance=2000, capital=99)
  gw = FakeGateway()
  result = CryptoExecutor(gw, cfg).open_position(
    make_signal(symbol="BTCUSD", sl=29000, quantity=50, use_equity_sizing=not live)
  )
  assert result["success"] and gw.orders[0][2] == qty
  assert result.get("sizing_base") == (5000 if live else 2000)
