"""Regression tests for ForexExecutor entry sizing."""

from dataclasses import replace

import pytest
from helpers import (
  FakePlatformGateway,
  make_platform_position,
  make_signal,
  make_symbol_spec,
)

from worker.gateways.forex.base import Tick
from worker.gateways.forex.executor import ForexExecutor
from worker.schemas.signal_schema import SignalActionEnum
from worker.schemas.trade_result import TradeFailureEnum, TradeResult


def _executor(cfg, gateway=None):
  return ForexExecutor(
    gateway=gateway if gateway is not None else FakePlatformGateway(),
    config=cfg,
    strategy_magic_map={"strat-1": 12345},
  )


def test_open_position_custom_risk_does_not_crash(config):
  """USE_CUSTOM_RISK_PERCENTAGE=True must size a VOLUME_DECISION entry without
  raising.

  Regression: the risk-source log line referenced ``use_signal_risk``, a local
  only assigned in the non-custom branch, so a custom-risk entry raised
  ``UnboundLocalError`` after the lot was calculated.
  """
  cfg = replace(config, volume_decision_enabled=True, use_custom_risk_percentage=True)
  ex = _executor(cfg)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0, risk_percent=None)
  )
  assert res["success"] is True


def test_open_position_signal_risk_does_not_crash(config):
  """The default (non-custom) path still sizes and logs without error."""
  cfg = replace(config, volume_decision_enabled=True, use_custom_risk_percentage=False)
  ex = _executor(cfg)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0, risk_percent=1.5)
  )
  assert res["success"] is True


# ── Entry lot is sized on the stop that is actually placed ─────────────────── #
#
# StopValidator widens a stop that violates the broker's minimum stop distance,
# so the order can carry a wider SL than the signal asked for. Risk sizing spreads
# risk_cash over the SL distance, so sizing on the signal's narrower stop and then
# submitting the widened one makes the position risk MORE than RISK_PERCENTAGE.


def _sizing_executor(config, **spec_overrides):
  """Executor whose broker enforces a 10-point (0.10) minimum stop distance,
  quoting bid=1999.5 / ask=2000.0."""
  return ForexExecutor(
    gateway=FakePlatformGateway(
      spec=make_symbol_spec(stops_level=10, point=0.01, digits=2, **spec_overrides),
      tick=Tick(bid=1999.5, ask=2000.0),
    ),
    config=config,
    strategy_magic_map={"strat-1": 12345},
  )


def test_entry_lot_is_sized_on_the_widened_stop(config):
  """Regression: the lot used to be computed from ``signal.sl`` before
  StopValidator ran, so a widened stop shipped a lot sized for a tighter one.

  LONG at ask 2000.0 with sl=1999.45: the broker's 0.10 minimum stop distance
  pushes the stop to 1999.39, widening the risk from 55 to 61 points. With
  capital=1000 and risk=2% ($20) and a point value of 1.0, the correct lot is
  20 / 61 = 0.33 — not the 0.36 that 20 / 55 would give.
  """
  ex = _sizing_executor(config)
  res = ex.open_position(make_signal(SignalActionEnum.LONG, sl=1999.45))

  assert res["success"] is True
  placed = ex._gateway.placed[0]
  assert placed["sl"] == 1999.39, "order must carry the widened stop"
  assert placed["volume"] == 0.33, "lot must be sized on the widened stop, not 0.36"


def test_entry_lot_unchanged_when_the_stop_needs_no_adjustment(config):
  # sl=1990.0 clears the minimum distance, so nothing is widened and the lot is
  # sized on the signal's own stop: 20 / ((2000.0 - 1990.0) / 0.01) = 0.02.
  ex = _sizing_executor(config)
  res = ex.open_position(make_signal(SignalActionEnum.LONG, sl=1990.0))

  assert res["success"] is True
  placed = ex._gateway.placed[0]
  assert placed["sl"] == 1990.0
  assert placed["volume"] == 0.02


def test_short_entry_lot_is_sized_on_the_widened_stop(config):
  # SHORT at bid 1999.5; min_sl = ask + 0.10 = 2000.1, so sl=2000.05 is pushed
  # out to 2000.11. Risk distance from the 1999.5 entry: 61 points → 20/61 = 0.33.
  ex = _sizing_executor(config)
  res = ex.open_position(make_signal(SignalActionEnum.SHORT, sl=2000.05))

  assert res["success"] is True
  placed = ex._gateway.placed[0]
  assert placed["sl"] == 2000.11
  assert placed["volume"] == 0.33


def test_payload_quantity_mode_is_unaffected_by_stop_adjustment(config):
  # With VOLUME_DECISION off the lot comes from signal.quantity, so a widened
  # stop must not change it: 100 units / 100 contract size = 1.0 lot.
  cfg = replace(config, volume_decision_enabled=False)
  ex = _sizing_executor(cfg)
  res = ex.open_position(make_signal(SignalActionEnum.LONG, sl=1999.45, quantity=100))

  assert res["success"] is True
  placed = ex._gateway.placed[0]
  assert placed["sl"] == 1999.39
  assert placed["volume"] == 1.0


def test_entry_without_sl_still_falls_back_to_min_lot(config):
  # No stop to widen and none to size from — the conservative min-lot path holds.
  ex = _sizing_executor(config)
  res = ex.open_position(make_signal(SignalActionEnum.LONG, sl=None))

  assert res["success"] is True
  placed = ex._gateway.placed[0]
  assert placed["sl"] is None
  assert placed["volume"] == 0.01


# ── Stops actually placed are reported back ────────────────────────────────── #


def test_result_reports_the_stops_actually_placed(config):
  # The caller (DB + notification) must see what the position really carries,
  # not what the signal asked for.
  ex = _sizing_executor(config)
  res = ex.open_position(make_signal(SignalActionEnum.LONG, sl=1999.45, tp2=2000.05))

  assert res["success"] is True
  assert res["sl"] == 1999.39, "widened stop, not the signal's 1999.45"
  assert res["tp"] == 2000.11, "widened target, not the signal's 2000.05"


def test_single_target_entry_rests_tp_as_the_take_profit(config):
  # A single-target entry names its one target ``tp`` and carries no tp1/tp2;
  # that level is what rests on the MT5 order.
  ex = _executor(config)
  res = ex.open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0, tp1=None, tp2=None, tp=2050.0)
  )

  assert res["success"] is True
  assert ex._gateway.placed[0]["tp"] == 2050.0


# ── Live entry quote (feeds the staleness guard) ───────────────────────────── #


def test_get_entry_price_returns_ask_for_long(config):
  # Must match the side open_position actually pays, so the guard judges the
  # signal against the real fill price rather than a mid the broker never quotes.
  ex = ForexExecutor(
    gateway=FakePlatformGateway(tick=Tick(bid=1999.5, ask=2000.0)),
    config=config,
    strategy_magic_map={"strat-1": 12345},
  )
  assert ex.get_entry_price(make_signal(SignalActionEnum.LONG)) == 2000.0


def test_get_entry_price_returns_bid_for_short(config):
  ex = ForexExecutor(
    gateway=FakePlatformGateway(tick=Tick(bid=1999.5, ask=2000.0)),
    config=config,
    strategy_magic_map={"strat-1": 12345},
  )
  assert ex.get_entry_price(make_signal(SignalActionEnum.SHORT)) == 1999.5


def test_get_entry_price_is_none_without_a_tick(config):
  gateway = FakePlatformGateway()
  gateway.get_tick = lambda symbol: None
  ex = ForexExecutor(
    gateway=gateway, config=config, strategy_magic_map={"strat-1": 12345}
  )
  assert ex.get_entry_price(make_signal(SignalActionEnum.LONG)) is None


def test_get_entry_price_is_none_for_a_non_entry_action(config):
  ex = _executor(config)
  assert ex.get_entry_price(make_signal(SignalActionEnum.TP1)) is None


# ── Entry pricing guard ────────────────────────────────────────────────────── #


def test_open_position_refuses_a_zeroed_quote(config):
  """Regression (XPTUSD, retcode 10016): a gateway that hands back a bid=ask=0.0
  tick must not get an order out of the executor.

  Priced off zero, the SL distance became 172,686 points (flooring the lot to the
  minimum) and the stop validator turned SL into -0.01, so the broker rejected
  the entry with 'Invalid stops'."""
  gw = FakePlatformGateway(tick=Tick(bid=0.0, ask=0.0))
  ex = ForexExecutor(gateway=gw, config=config, strategy_magic_map={"strat-1": 12345})

  res = ex.open_position(make_signal(SignalActionEnum.LONG, sl=1726.86528))

  assert res["success"] is False
  assert gw.placed == []


def test_open_position_refuses_a_half_populated_quote(config):
  """A SHORT prices off the bid, so a zero bid is just as unusable."""
  gw = FakePlatformGateway(tick=Tick(bid=0.0, ask=1732.83))
  ex = ForexExecutor(gateway=gw, config=config, strategy_magic_map={"strat-1": 12345})

  res = ex.open_position(make_signal(SignalActionEnum.SHORT, sl=1745.38981))

  assert res["success"] is False
  assert gw.placed == []


def test_open_position_prices_a_healthy_quote(config):
  """The guard doesn't get in the way of a normal entry."""
  gw = FakePlatformGateway(tick=Tick(bid=1999.5, ask=2000.0))
  ex = ForexExecutor(gateway=gw, config=config, strategy_magic_map={"strat-1": 12345})

  res = ex.open_position(make_signal(SignalActionEnum.LONG, sl=1990.0))

  assert res["success"] is True
  assert gw.placed[0]["price"] == 2000.0  # LONG fills at the ask
  assert gw.placed[0]["sl"] == 1990.0


# ── Multi-strategy-per-symbol isolation (FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL) ── #
#
# The toggle relies entirely on native MT5 magic-number isolation inside
# ForexExecutor — two strategies sharing a symbol must never see, size against,
# or accidentally touch each other's ticket. FakeStrategy-level tests
# (test_signal_handler.py) and capability tests (test_market_strategy.py) cover
# the surrounding guard logic, but stub out the executor entirely, so neither
# exercises the actual magic-scoped filtering below.


def _multi_strategy_executor(config, positions=None):
  return ForexExecutor(
    gateway=FakePlatformGateway(positions=positions),
    config=config,
    strategy_magic_map={"strat-A": 111, "strat-B": 222},
  )


def test_two_strategies_open_independent_positions_on_same_symbol(config):
  """Each strategy's entry carries its own magic number, so the broker keeps
  both as separate tickets on the same symbol instead of merging them."""
  ex = _multi_strategy_executor(config)
  res_a = ex.open_position(make_signal(SignalActionEnum.LONG, strategy="strat-A"))
  res_b = ex.open_position(make_signal(SignalActionEnum.LONG, strategy="strat-B"))

  assert res_a["success"] is True
  assert res_b["success"] is True
  placed = ex._gateway.placed
  assert [order["magic"] for order in placed] == [111, 222]
  assert {order["symbol"] for order in placed} == {"XAUUSD"}  # same resolved symbol


def test_get_open_positions_scopes_to_the_requesting_strategy(config):
  """Querying one strategy's positions must never surface the other's ticket,
  even though both sit on the same symbol."""
  pos_a = make_platform_position(ticket=201, magic=111, volume=1.0)
  pos_b = make_platform_position(ticket=202, magic=222, volume=2.0)
  ex = _multi_strategy_executor(config, positions=[pos_a, pos_b])

  assert [p.ticket for p in ex.get_open_positions("XAUUSD", strategy="strat-A")] == [
    201
  ]
  assert [p.ticket for p in ex.get_open_positions("XAUUSD", strategy="strat-B")] == [
    202
  ]


def test_partial_close_only_touches_the_requesting_strategys_ticket(config):
  pos_a = make_platform_position(ticket=201, magic=111, volume=1.0)
  pos_b = make_platform_position(ticket=202, magic=222, volume=2.0)
  ex = _multi_strategy_executor(config, positions=[pos_a, pos_b])

  res = ex.partial_close_position("XAUUSD", close_volume=0.5, strategy="strat-A")

  assert res["success"] is True
  assert [c["position"].ticket for c in ex._gateway.closed] == [201]


def test_update_sl_only_touches_the_requesting_strategys_ticket(config):
  pos_a = make_platform_position(ticket=201, magic=111, volume=1.0)
  pos_b = make_platform_position(ticket=202, magic=222, volume=2.0)
  ex = _multi_strategy_executor(config, positions=[pos_a, pos_b])

  res = ex.update_position_sl("XAUUSD", new_sl=1234.5, strategy="strat-B")

  assert res["success"] is True
  assert [m["position"].ticket for m in ex._gateway.modified] == [202]


def test_close_all_for_one_strategy_leaves_the_others_position_open(config):
  """The core isolation guarantee: flattening strat-A must never close, or
  even touch, strat-B's live position on the same symbol."""
  pos_a = make_platform_position(ticket=201, magic=111, volume=1.0)
  pos_b = make_platform_position(ticket=202, magic=222, volume=2.0)
  ex = _multi_strategy_executor(config, positions=[pos_a, pos_b])

  res = ex.close_all_positions("XAUUSD", reason="FLAT", strategy="strat-A")

  assert res["success"] is True
  closed_tickets = [c["position"].ticket for c in ex._gateway.closed]
  assert closed_tickets == [201]
  assert 202 not in closed_tickets


def test_set_strategy_magic_map_replaces_resolution_and_owned_magics(config):
  """The broker pushes the magic map at runtime via SYSTEM STRATEGY_MAGIC_MAP, so
  ``set_strategy_magic_map`` must repoint both ``_magic_for`` and
  ``owned_magics`` at the new mapping."""
  ex = _executor(config)
  assert ex._magic_for("strat-1") == 12345
  assert ex.owned_magics() == {12345}

  ex.set_strategy_magic_map({"strat-2": 999, "strat-3": 111})
  assert ex._magic_for("strat-2") == 999
  assert ex.owned_magics() == {999, 111}
  # The previous strategy is gone — resolving it now raises (unmapped strategy).
  with pytest.raises(KeyError):
    ex._magic_for("strat-1")


def test_set_strategy_magic_map_none_clears(config):
  """A ``None``/empty push clears the worker's magics rather than crashing."""
  ex = _executor(config)
  ex.set_strategy_magic_map(None)
  assert ex.owned_magics() == set()


def test_set_strategy_magic_map_copies_input(config):
  """The executor stores a copy so a later mutation of the caller's dict — the
  live settings entry — can't silently change the executor's map."""
  ex = _executor(config)
  source = {"strat-9": 42}
  ex.set_strategy_magic_map(source)
  source["strat-9"] = 0
  assert ex._magic_for("strat-9") == 42


# ── Realized PnL of a close ─────────────────────────────────────────────────── #


def test_close_all_sums_the_pnl_of_every_ticket_it_closed(config):
  # A symbol can be held as several tickets, and FLAT/TP2 closes them all in one
  # logical exit. The notification reports one figure, so it must cover them all
  # rather than the last fill's alone (which is what price/volume report).
  gateway = FakePlatformGateway(
    positions=[
      make_platform_position(ticket=201, magic=12345, volume=0.5),
      make_platform_position(ticket=202, magic=12345, volume=0.3),
    ],
    close_results=[
      TradeResult.ok(retcode=10009, ticket="1", price=1999.5, volume=0.5, profit=11.5),
      TradeResult.ok(retcode=10009, ticket="2", price=1999.5, volume=0.3, profit=-4.25),
    ],
  )
  ex = ForexExecutor(
    gateway=gateway, config=config, strategy_magic_map={"strat-1": 12345}
  )

  res = ex.close_all_positions("XAUUSD", reason="TP2", strategy="strat-1")

  assert res["profit"] == pytest.approx(7.25)


def test_close_all_counts_only_the_tickets_that_actually_closed(config):
  # A failed close booked nothing, so it must not drag the reported figure.
  gateway = FakePlatformGateway(
    positions=[
      make_platform_position(ticket=201, magic=12345, volume=0.5),
      make_platform_position(ticket=202, magic=12345, volume=0.3),
    ],
    close_results=[
      TradeResult.ok(retcode=10009, ticket="1", price=1999.5, volume=0.5, profit=11.5),
      TradeResult.fail("Close Failed", profit=None),
    ],
  )
  ex = ForexExecutor(
    gateway=gateway, config=config, strategy_magic_map={"strat-1": 12345}
  )

  assert ex.close_all_positions("XAUUSD", reason="TP2", strategy="strat-1")[
    "profit"
  ] == pytest.approx(11.5)


def test_close_all_pnl_is_unknown_when_no_close_reported_one(config):
  # A gateway that cannot read the amount leaves it unknown rather than claiming
  # the exit broke even.
  gateway = FakePlatformGateway(
    positions=[make_platform_position(ticket=201, magic=12345, volume=0.5)]
  )
  ex = ForexExecutor(
    gateway=gateway, config=config, strategy_magic_map={"strat-1": 12345}
  )

  assert (
    ex.close_all_positions("XAUUSD", reason="SL", strategy="strat-1")["profit"] is None
  )


def test_partial_close_passes_the_gateway_pnl_through(config):
  gateway = FakePlatformGateway(
    positions=[make_platform_position(ticket=201, magic=12345, volume=0.5)],
    close_results=[
      TradeResult.ok(retcode=10009, ticket="1", price=1999.5, volume=0.15, profit=3.4)
    ],
  )
  ex = ForexExecutor(
    gateway=gateway, config=config, strategy_magic_map={"strat-1": 12345}
  )

  res = ex.partial_close_position("XAUUSD", close_volume=0.15, strategy="strat-1")
  assert res["profit"] == pytest.approx(3.4)


# ── Margin pre-flight before the order is sent ─────────────────────────────── #
#
# Risk sizing knows nothing about margin: it spreads RISK_PERCENTAGE of the
# capital base over the SL distance and clamps only against volume_min/max. With
# CAPITAL larger than the money actually in the account (the 1000 default on an
# account funded with 40), every entry is sized beyond what the account can
# margin and the broker rejects it with retcode 10019 "No money". The executor
# prices the lot against free margin first: it shrinks the lot to what fits, or
# refuses the entry with the figures rather than collecting the rejection.
#
# The fixtures below size a 0.02 lot (capital 1000 × 2% = 20 risk over a 1000-point
# stop on a 1.0/point symbol), so margin_per_lot=3000 makes that lot cost 60.


def _margin_gateway(margin_per_lot=None, free_margin=42.0, **overrides):
  account = {"balance": 42.0, "equity": 42.0}
  if free_margin is not None:
    account["margin_free"] = free_margin
  return FakePlatformGateway(
    account=account, margin_per_lot=margin_per_lot, **overrides
  )


def test_entry_lot_is_reduced_to_the_lot_free_margin_can_carry(config):
  """0.02 lots need 60.00; 42.00 free (95% usable = 39.90) carries only 0.01."""
  gw = _margin_gateway(margin_per_lot=3000.0)
  res = _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0)
  )
  assert res["success"] is True
  assert gw.placed[0]["volume"] == 0.01


def test_a_reduced_lot_is_reported_on_the_result(config):
  """The cut has to reach the trade's notification: the lot that filled is not
  the lot risk sizing asked for, and only the result carries that fact."""
  gw = _margin_gateway(margin_per_lot=3000.0)
  res = _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0)
  )
  assert res["requested_volume"] == 0.02
  assert res["volume"] == 0.01


def test_an_untouched_lot_reports_no_reduction(config):
  gw = _margin_gateway(margin_per_lot=3000.0, free_margin=5000.0)
  res = _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0)
  )
  assert res.get("requested_volume") is None


def test_entry_is_refused_when_even_the_minimum_lot_is_unaffordable(config):
  """No order is sent at all: 0.01 (the broker minimum) already needs 60.00.

  The refusal names the symbol and carries the volume, so the handler's
  ``Entry FAILED`` line says what could not be afforded.
  """
  gw = _margin_gateway(margin_per_lot=6000.0)
  res = _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0)
  )
  assert res["success"] is False
  assert "margin" in res["comment"].lower()
  assert res["volume"] == 0.02
  assert gw.placed == []


def test_an_affordable_entry_is_sent_untouched(config):
  gw = _margin_gateway(margin_per_lot=3000.0, free_margin=5000.0)
  res = _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0)
  )
  assert res["success"] is True
  assert gw.placed[0]["volume"] == 0.02


def test_margin_preflight_is_skipped_when_the_platform_cannot_price_margin(config):
  """A platform with no margin support (calc_margin → None) trades as before."""
  gw = _margin_gateway(margin_per_lot=None, free_margin=1.0)
  res = _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0)
  )
  assert res["success"] is True
  assert gw.placed[0]["volume"] == 0.02


def test_margin_preflight_is_skipped_without_a_free_margin_figure(config):
  """The pre-flight is a safety net, not a gate: an account snapshot that does
  not report free margin must not block entries."""
  gw = _margin_gateway(margin_per_lot=6000.0, free_margin=None)
  res = _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0)
  )
  assert res["success"] is True
  assert gw.placed[0]["volume"] == 0.02


def test_margin_is_priced_on_the_side_and_quote_the_order_will_use(config):
  """A SHORT fills at the bid, so its margin must be priced there too."""
  gw = _margin_gateway(margin_per_lot=100.0, free_margin=5000.0)
  _executor(config, gw).open_position(make_signal(SignalActionEnum.SHORT, sl=2010.0))
  first = gw.margin_calls[0]
  assert first["side"] == "SHORT"
  assert first["price"] == 1999.5


def test_payload_quantity_entries_are_margin_checked_too(config):
  """Sizing mode changes where the lot comes from, not whether it can be paid
  for: a payload-quantity entry goes through the same pre-flight."""
  cfg = replace(config, volume_decision_enabled=False)
  gw = _margin_gateway(margin_per_lot=6000.0)
  res = _executor(cfg, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0, quantity=100)
  )
  assert res["success"] is False
  assert gw.placed == []


# ── Ticket-scoped full close (FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL) ────── #
#
# When one strategy holds several positions on a symbol — one per signal_uxid —
# every exit carries the ticket the signal's own DB row tracks. close_all must
# honour it, or a TP2 on one signal would flatten its siblings.


def test_close_all_honours_the_requested_ticket(config):
  """Two positions of ONE strategy; only the named ticket is closed."""
  pos_a = make_platform_position(ticket=301, magic=111, volume=1.0)
  pos_b = make_platform_position(ticket=302, magic=111, volume=2.0)
  ex = _multi_strategy_executor(config, positions=[pos_a, pos_b])

  res = ex.close_all_positions("XAUUSD", strategy="strat-A", position_ticket="301")

  assert res["success"] is True
  assert [c["position"].ticket for c in ex._gateway.closed] == [301]


def test_close_all_without_a_ticket_still_closes_everything(config):
  """Unchanged default: no ticket means the strategy's whole book on the symbol."""
  pos_a = make_platform_position(ticket=301, magic=111, volume=1.0)
  pos_b = make_platform_position(ticket=302, magic=111, volume=2.0)
  ex = _multi_strategy_executor(config, positions=[pos_a, pos_b])

  res = ex.close_all_positions("XAUUSD", strategy="strat-A")

  assert res["success"] is True
  assert sorted(c["position"].ticket for c in ex._gateway.closed) == [301, 302]


def test_close_all_fails_cleanly_when_the_ticket_is_gone(config):
  """Better a clean failure the caller reports than closing the wrong position."""
  pos_a = make_platform_position(ticket=301, magic=111, volume=1.0)
  ex = _multi_strategy_executor(config, positions=[pos_a])

  res = ex.close_all_positions("XAUUSD", strategy="strat-A", position_ticket="999")

  assert res["success"] is False
  assert ex._gateway.closed == []


def test_close_all_that_leaves_a_ticket_open_is_a_failure(config):
  """One of two tickets refused: the exit did not happen, so it must not be
  reported as one (the caller would mark the tracked row closed)."""
  gateway = FakePlatformGateway(
    positions=[
      make_platform_position(ticket=201, magic=12345, volume=0.5),
      make_platform_position(ticket=202, magic=12345, volume=0.3),
    ],
    close_results=[
      TradeResult.ok(retcode=10009, ticket="1", price=1999.5, volume=0.5),
      TradeResult.fail("Close Failed"),
    ],
  )
  ex = ForexExecutor(
    gateway=gateway, config=config, strategy_magic_map={"strat-1": 12345}
  )

  res = ex.close_all_positions("XAUUSD", reason="TP2", strategy="strat-1")

  assert res["success"] is False
  assert res["failure"] is TradeFailureEnum.PARTIAL_CLOSE
  assert "1 of 2" in res["comment"]
  # The refusal's code, not the fill's DONE: a failed exit must not read as one.
  assert res["retcode"] == -1
  assert res["price"] == 1999.5  # what the closed ticket did is still reported


def test_close_all_with_nothing_open_reports_no_position(config):
  ex = _multi_strategy_executor(config, positions=[])

  res = ex.close_all_positions("XAUUSD", strategy="strat-A")

  assert res.is_no_position


def test_partial_close_never_falls_back_to_another_ticket(config):
  """A named ticket that is gone must not turn into a close of a sibling."""
  pos_a = make_platform_position(ticket=301, magic=111, volume=1.0)
  ex = _multi_strategy_executor(config, positions=[pos_a])

  res = ex.partial_close_position(
    "XAUUSD", close_volume=0.5, position_ticket=999, strategy="strat-A"
  )

  assert res["success"] is False
  assert res["failure"] is TradeFailureEnum.TICKET_NOT_FOUND
  assert ex._gateway.closed == []


def test_update_sl_matches_a_text_ticket_from_the_db(config):
  """The DB hands tickets back as TEXT; an int MT5 ticket must still match."""
  pos_a = make_platform_position(ticket=301, magic=111, volume=1.0)
  pos_b = make_platform_position(ticket=302, magic=111, volume=1.0)
  ex = _multi_strategy_executor(config, positions=[pos_a, pos_b])

  ex.update_position_sl("XAUUSD", 1990.0, position_ticket="302", strategy="strat-A")

  assert [m["position"].ticket for m in ex._gateway.modified] == [302]


# ── The entry comment is the signal_uxid, fitted to the gateway's budget ───── #
#
# MT5 refuses a request whose comment reaches 30 characters (see
# ``MT5Gateway``). The comment carries only the cycle's ``signal_uxid``; one too
# long for the budget keeps its head and tail around an ellipsis.

_UXID = "9F2C4B7E18A3D605"  # what the broker issues: 16 hex characters
_LONG_UXID = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"  # 36 chars: over the budget


def _entry_comment_of(config, **overrides):
  gw = FakePlatformGateway()
  _executor(config, gw).open_position(
    make_signal(SignalActionEnum.LONG, sl=1990.0, **overrides)
  )
  return gw, gw.placed[0]["comment"]


def test_entry_comment_is_the_signal_uxid_alone(config):
  _, comment = _entry_comment_of(config, signal_uxid=_UXID, signal_id="a-04")

  assert comment == _UXID


def test_entry_comment_over_budget_keeps_head_and_tail(config):
  gw, comment = _entry_comment_of(config, signal_uxid=_LONG_UXID)

  assert len(comment) == gw.order_comment_max
  assert comment == (_LONG_UXID[:13] + "...." + _LONG_UXID[-12:])


def test_entry_comment_exactly_at_budget_is_unchanged(config):
  uxid = "A" * 29
  _, comment = _entry_comment_of(config, signal_uxid=uxid)

  assert comment == uxid


def test_entry_comment_without_a_uxid_is_empty(config):
  """No uxid means no comment — never the strategy or the signal_id."""
  _, comment = _entry_comment_of(config, signal_uxid=None, signal_id="a-04")

  assert comment == ""


# ── Risk ceiling (FOREX_MAX_RISK_RATIO) ───────────────────────────────────── #
#
# Sizing cannot go below the broker's minimum lot, so on a small account the lot
# is lifted to it and the entry risks a multiple of the configured percentage.
#
# On the default spec one lot loses 100 per 1.00 of price. A LONG fills at the
# 2000.0 ask, so the 1990.0 stop costs 1000 per lot and 2% of CAPITAL allows
# capital * 0.02 / 1000 lots: 0.02 at 1000, 0.005 at 250.


def _capped(config, capital=1000.0, ratio=1.5, **overrides):
  return replace(config, capital=capital, forex_max_risk_ratio=ratio, **overrides)


def test_an_entry_lifted_to_the_minimum_lot_is_refused_over_the_ceiling(config):
  gw = FakePlatformGateway()
  reason = _executor(_capped(config, capital=250.0), gw).entry_risk_rejection(
    make_signal(SignalActionEnum.LONG)
  )
  assert "2.0x the risk asked for" in reason
  assert "FOREX_MAX_RISK_RATIO" in reason
  assert gw.placed == []


def test_the_refusal_fits_the_brokers_comment_column(config):
  """The reason is published as the position's comment, and brokers up to 1.4.0
  lose a TRADE report whose comment is over 255 characters."""
  reason = _executor(
    _capped(config, capital=0.123456789, ratio=1.23456789)
  ).entry_risk_rejection(make_signal(SignalActionEnum.SHORT, symbol="X" * 20, sl=2010))
  assert len(reason) <= 255


def test_a_normally_sized_entry_passes_the_ceiling(config):
  ex = _executor(_capped(config))
  assert ex.entry_risk_rejection(make_signal(SignalActionEnum.LONG)) is None


def test_a_ratio_exactly_at_the_ceiling_passes(config):
  """0.005 lots intended, 0.01 placed: exactly 2x."""
  signal = make_signal(SignalActionEnum.LONG)
  at_limit = _executor(_capped(config, capital=250.0, ratio=2.0))
  below = _executor(_capped(config, capital=250.0, ratio=1.99))
  assert at_limit.entry_risk_rejection(signal) is None
  assert below.entry_risk_rejection(signal) is not None


def test_the_ceiling_is_off_by_default_and_reads_nothing(config):
  class _Unreadable(FakePlatformGateway):
    def get_symbol_spec(self, symbol):
      raise AssertionError("the broker must not be read while the ceiling is off")

  ex = _executor(replace(config, capital=1.0), _Unreadable())
  assert ex.entry_risk_rejection(make_signal(SignalActionEnum.LONG)) is None


def test_the_ceiling_covers_a_lot_converted_from_the_payload_quantity(config):
  """100 units per lot: 0.1 units is 0.001 lots, lifted ten times to 0.01."""
  ex = _executor(_capped(config, use_account_equity=False))
  lifted = make_signal(SignalActionEnum.LONG, quantity=0.1)
  normal = make_signal(SignalActionEnum.LONG, quantity=5)
  assert "10.0x" in ex.entry_risk_rejection(lifted)
  assert ex.entry_risk_rejection(normal) is None


def test_the_ceiling_uses_the_live_equity_when_equity_sizing_is_on(config):
  gw = FakePlatformGateway(account={"balance": 250.0, "equity": 250.0})
  ex = _executor(_capped(config, use_account_equity=True), gw)
  assert "2.0x" in ex.entry_risk_rejection(make_signal(SignalActionEnum.LONG))


def test_the_ceiling_applies_the_scale_in_factor(config):
  """Half of a 0.02 lot is still a whole 0.01; half of a 0.01 lot is not."""
  half = {"is_scale_position": True, "scaling": {"quantity": 0.5}}
  signal = make_signal(SignalActionEnum.LONG, **half)
  assert _executor(_capped(config)).entry_risk_rejection(signal) is None
  small = _executor(_capped(config, capital=500.0))
  assert "2.0x" in small.entry_risk_rejection(signal)


def test_the_ceiling_measures_the_stop_the_broker_will_place(config):
  """A stop widened to the broker's minimum distance costs more per lot, so the
  lot that fits the risk is smaller than the signal's own stop suggests."""
  signal = make_signal(SignalActionEnum.LONG, sl=1999.0)
  cfg = _capped(config, capital=100.0)
  near = FakePlatformGateway(spec=make_symbol_spec(stops_level=10))
  far = FakePlatformGateway(spec=make_symbol_spec(stops_level=1000))
  assert _executor(cfg, near).entry_risk_rejection(signal) is None
  assert _executor(cfg, far).entry_risk_rejection(signal) is not None


@pytest.mark.parametrize(
  "gateway",
  [
    FakePlatformGateway(account={}),
    FakePlatformGateway(account={"equity": 0.0}),
    FakePlatformGateway(spec=make_symbol_spec(tick_value=0.0)),
  ],
  ids=["no-equity", "zero-equity", "no-tick-value"],
)
def test_an_entry_whose_risk_cannot_be_worked_out_is_refused(config, gateway):
  """Sizing falls back to a minimum lot here, of a risk nobody knows."""
  ex = _executor(_capped(config, use_account_equity=True), gateway)
  reason = ex.entry_risk_rejection(make_signal(SignalActionEnum.LONG))
  assert "cannot be worked out" in reason


def test_an_entry_without_a_symbol_spec_is_refused(config):
  gw = FakePlatformGateway()
  gw._spec = None
  reason = _executor(_capped(config), gw).entry_risk_rejection(
    make_signal(SignalActionEnum.LONG)
  )
  assert "no symbol specification" in reason


def test_the_ceiling_leaves_a_missing_quote_and_a_missing_stop_to_the_order(config):
  no_quote = FakePlatformGateway(tick=Tick(bid=0.0, ask=0.0))
  cfg = _capped(config, capital=1.0)
  assert (
    _executor(cfg, no_quote).entry_risk_rejection(make_signal(SignalActionEnum.LONG))
    is None
  )
  no_stop = make_signal(SignalActionEnum.LONG, sl=None)
  assert _executor(cfg).entry_risk_rejection(no_stop) is None


def test_a_payload_entry_without_a_quantity_is_refused_with_a_reason(config):
  ex = _executor(_capped(config, use_account_equity=False))
  reason = ex.entry_risk_rejection(make_signal(SignalActionEnum.LONG, quantity=None))
  assert "cannot be worked out" in reason


# The entry guard and the order each read the quote and the equity, so the order
# applies the ceiling again to the lot it is about to send.


class _ScriptedGateway(FakePlatformGateway):
  """Answers successive equity and quote reads from a list, repeating the last."""

  def __init__(self, equities=(1000.0,), ticks=None):
    super().__init__()
    self._equities = list(equities)
    self._ticks = list(ticks or [self._tick])

  @staticmethod
  def _next(values):
    return values.pop(0) if len(values) > 1 else values[0]

  def get_account(self):
    equity = self._next(self._equities)
    return None if equity is None else {"equity": equity}

  def get_tick(self, symbol):
    return self._next(self._ticks)


def _guard_then_open(config, gateway):
  ex = _executor(_capped(config, use_account_equity=True), gateway)
  signal = make_signal(SignalActionEnum.LONG)
  assert ex.entry_risk_rejection(signal) is None
  return ex.open_position(signal)


@pytest.mark.parametrize(
  "gateway, reason",
  [
    (_ScriptedGateway(equities=[1000.0, 1000.0, None]), "cannot be worked out"),
    (_ScriptedGateway(equities=[1000.0, 1000.0, 250.0]), "2.0x"),
    # 100 of stop distance instead of 10: a tenth of the lot fits the risk.
    (
      _ScriptedGateway(
        ticks=[Tick(bid=1999.5, ask=2000.0), Tick(bid=2089.5, ask=2090.0)]
      ),
      "5.0x",
    ),
    # Sizing loses the equity and falls back to 0.01 lot; the check reads it.
    (_ScriptedGateway(equities=[1000.0, 1000.0, None, 250.0]), "2.0x"),
  ],
  ids=["equity-lost", "equity-dropped", "price-jumped", "sizing-fell-back"],
)
def test_the_order_is_refused_when_the_risk_changed_after_the_guard(
  config, gateway, reason
):
  result = _guard_then_open(config, gateway)
  assert result["success"] is False
  assert reason in result["comment"]
  assert gateway.placed == []


def test_an_order_still_within_the_ceiling_is_placed(config):
  gateway = _ScriptedGateway()
  assert _guard_then_open(config, gateway)["success"] is True
  assert [o["volume"] for o in gateway.placed] == [0.02]


def test_the_order_ignores_the_ceiling_while_it_is_off(config):
  gateway = _ScriptedGateway(equities=[None])
  ex = _executor(replace(config, use_account_equity=True), gateway)
  assert ex.open_position(make_signal(SignalActionEnum.LONG))["success"] is True
