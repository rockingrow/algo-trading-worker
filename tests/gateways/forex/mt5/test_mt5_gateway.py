"""Regression tests for MT5Gateway market-data reads.

``worker.gateways.forex.mt5.bridge`` imports the MetaTrader5 native extension at
module scope and it only ships for Windows, so an empty stand-in is registered
when the real extension is absent — nothing here touches the bridge, which only
reaches for ``mt5.*`` inside its connection methods. The real module is preferred
whenever it imports, so this never shadows it on Windows.
"""

import sys
from types import ModuleType, SimpleNamespace

import pytest

try:  # pragma: no cover - the native extension exists only on Windows
  import MetaTrader5  # noqa: F401
except ModuleNotFoundError:  # pragma: no cover - every non-Windows run
  sys.modules["MetaTrader5"] = ModuleType("MetaTrader5")

from helpers import (  # noqa: E402
  FakeMt5,
  make_deal,
  make_order_result,
  make_platform_position,
  make_position,
  make_tick,
)

from worker.gateways.forex.mt5 import gateway as gateway_module  # noqa: E402
from worker.gateways.forex.mt5.gateway import MT5Gateway  # noqa: E402


def _gateway(mt5):
  return MT5Gateway(server="TestServer", login=1000, password="pw", mt5_api=mt5)


def test_get_tick_returns_the_live_quote():
  gw = _gateway(FakeMt5(tick=make_tick(ask=2000.0, bid=1999.5)))
  tick = gw.get_tick("XAUUSDc")
  assert (tick.bid, tick.ask) == (1999.5, 2000.0)


def test_get_tick_rejects_a_zeroed_quote():
  """The terminal reports bid=ask=0.0 for a symbol it has no price for (freshly
  added to Market Watch, or outside its session).

  ``symbol_info_tick`` returns a namedtuple, which is truthy even when every
  field is zero, so a plain falsiness check let that tick through: the entry was
  then priced at 0.0 and the stop math pushed SL to -0.01, which the broker
  rejected with retcode 10016 (Invalid stops).
  """
  gw = _gateway(FakeMt5(tick=make_tick(ask=0.0, bid=0.0)))
  assert gw.get_tick("XPTUSDm") is None


def test_get_tick_rejects_a_half_populated_quote():
  gw = _gateway(FakeMt5(tick=make_tick(ask=0.0, bid=1732.55)))
  assert gw.get_tick("XPTUSDm") is None


def test_get_tick_returns_none_when_the_terminal_has_no_tick():
  gw = _gateway(FakeMt5(tick=None))
  # FakeMt5 substitutes a default tick for None, so blank the read directly.
  gw._mt5.symbol_info_tick = lambda name: None
  assert gw.get_tick("XAUUSDc") is None


def test_close_position_refuses_to_price_off_a_zeroed_quote():
  """A close is priced from the same tick — it must not send price=0.0 either."""
  mt5 = FakeMt5(tick=make_tick(ask=0.0, bid=0.0))
  gw = _gateway(mt5)
  result = gw.close_position(make_platform_position(symbol="XPTUSDm"))
  assert result["success"] is False
  assert mt5.sent_requests == []


def test_place_order_sends_the_resolved_stops():
  """Guard-rail check: a healthy quote still produces a normal order request."""
  mt5 = FakeMt5(tick=make_tick(ask=2000.0, bid=1999.5))
  gw = _gateway(mt5)
  gw.place_order(
    symbol="XAUUSDc",
    side="LONG",
    volume=0.01,
    price=2000.0,
    sl=1990.0,
    tp=2050.0,
    magic=42,
    comment="strat-1 04",
  )
  sent = mt5.sent_requests[0]
  assert (sent["price"], sent["sl"], sent["tp"]) == (2000.0, 1990.0, 2050.0)
  assert isinstance(sent["symbol"], str)


def test_symbol_spec_maps_broker_rules():
  gw = _gateway(FakeMt5())
  spec = gw.get_symbol_spec("XAUUSDc")
  assert (spec.point, spec.digits, spec.stops_level) == (0.01, 2, 10)


def test_symbol_spec_is_none_for_an_unknown_symbol():
  mt5 = FakeMt5()
  mt5.symbol_info = lambda name: None
  assert _gateway(mt5).get_symbol_spec("NOPE") is None


def test_positions_are_mapped_to_platform_positions():
  raw = SimpleNamespace(
    ticket=201,
    type=FakeMt5.ORDER_TYPE_BUY,
    volume=0.5,
    price_open=1999.0,
    sl=1990.0,
    tp=2050.0,
    magic=42,
    symbol="XAUUSDc",
  )
  positions = _gateway(FakeMt5(positions=[raw])).get_positions("XAUUSDc")
  assert [(p.ticket, p.side, p.volume) for p in positions] == [(201, "LONG", 0.5)]


# ── Realized PnL of a close ─────────────────────────────────────────────────── #
#
# ``order_send`` reports what happened to the *order* and carries no money
# figure, so the amount a close booked is read back out of deal history.
# Without it every worker-initiated FOREX close reports its PnL as "n/a".


def test_close_position_reports_what_the_deal_booked():
  mt5 = FakeMt5(
    order_results=[make_order_result(order=999, deal=777)],
    deals=[
      make_deal(
        ticket=777,
        order=999,
        position_id=111,
        profit=12.5,
        commission=-0.7,
        swap=-0.3,
      )
    ],
  )
  result = _gateway(mt5).close_position(make_platform_position(ticket=111))

  assert result["success"] is True
  assert result["profit"] == 11.5


def test_close_position_reads_history_by_position_and_narrows_to_its_own_order():
  """Regression, in two layers, for a close that reported ``PnL: n/a``.

  ``history_deals_get(ticket=…)`` filters on ``DEAL_ORDER``, never on a deal's own
  ticket, so the original lookup by ``OrderSendResult.deal`` matched nothing. But
  asking the terminal by order did not answer either on a live account, for a
  position the reconciler then read in full through ``position=``. So the query
  uses the position filter — the one with evidence behind it — and picks this
  close's own deals out of the result here.
  """
  mt5 = FakeMt5(
    order_results=[make_order_result(order=999, deal=777)],
    deals=[make_deal(ticket=777, order=999, position_id=111, profit=12.5)],
  )
  assert (
    _gateway(mt5).close_position(make_platform_position(ticket=111))["profit"] == 12.5
  )
  assert mt5.deal_lookups == [{"ticket": None, "position": 111}]


def test_tp1_partial_that_takes_the_whole_position_reports_its_pnl():
  """The exact shape an operator reported as ``PnL: n/a``, tickets and all.

  A TP1 whose close volume equals the position's whole volume — routine when the
  entry was already at the broker's minimum lot — is an ordinary partial close as
  far as the gateway is concerned (``ForexExecutor.partial_close_position`` passes
  it straight through), so it took the same broken lookup as every other
  worker-placed close. The reconciler that later picked the position up reported
  its total fine, which is what pointed at the lookup rather than the history.
  """
  mt5 = FakeMt5(
    order_results=[make_order_result(order=4911373684, deal=4911373999)],
    deals=[
      make_deal(
        ticket=4911373999,
        order=4911373684,
        position_id=4911373104,
        profit=8.4,
        commission=-0.9,
      )
    ],
  )
  position = make_platform_position(ticket=4911373104, volume=0.1, symbol="BTCUSD")
  result = _gateway(mt5).close_position(
    position, volume=0.1, comment="Partial Close TP1"
  )

  assert result["success"] is True
  assert result["profit"] == pytest.approx(7.5)


def test_close_position_reports_this_close_not_the_positions_running_total():
  """The position's other deals share the result the position filter returns.

  Reading by position is what makes the lookup work at all, so the narrowing that
  keeps an entry's commission — and any earlier TP1 — off *this* close's PnL line
  is done in Python. Without it a partial close would report the position total
  under a plain ``PnL:`` label, which is a different (and wrong) number.
  """
  mt5 = FakeMt5(
    order_results=[make_order_result(order=999, deal=777)],
    deals=[
      make_deal(ticket=1, order=500, position_id=111, commission=-0.35),  # entry
      make_deal(ticket=2, order=600, position_id=111, profit=6.0),  # earlier TP1
      make_deal(ticket=777, order=999, position_id=111, profit=3.0, commission=-0.2),
    ],
  )
  result = _gateway(mt5).close_position(make_platform_position(ticket=111))
  assert result["profit"] == pytest.approx(2.8)


def test_close_position_sums_a_close_the_broker_filled_in_several_deals():
  # One close order can be filled against several counter-orders. The
  # notification reports one close, so it reports their sum.
  mt5 = FakeMt5(
    order_results=[make_order_result(order=999, deal=777)],
    deals=[
      make_deal(ticket=777, order=999, position_id=111, profit=4.0, commission=-0.2),
      make_deal(ticket=778, order=999, position_id=111, profit=6.0, commission=-0.3),
      make_deal(ticket=900, order=1000, position_id=111, profit=99.0),  # not ours
    ],
  )
  result = _gateway(mt5).close_position(make_platform_position(ticket=111))
  assert result["profit"] == pytest.approx(9.5)


def test_close_position_pnl_is_unknown_when_history_has_nothing():
  # Reported as unknown rather than 0.0: a close whose amount we could not read
  # must not be shown as a break-even trade.
  mt5 = FakeMt5(order_results=[make_order_result(order=999, deal=777)], deals=[])
  assert _gateway(mt5).close_position(make_platform_position())["profit"] is None


def test_close_position_retries_a_history_read_that_has_not_landed_yet(monkeypatch):
  # The deal is registered server-side before order_send returns its ticket, but
  # the terminal's own history trails it — by long enough that a live close read
  # 0.3s later still found nothing, which is why the window is now ~1.25s.
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(order_results=[make_order_result(order=999, deal=777)], deals=[])
  landed = make_deal(ticket=777, order=999, position_id=111, profit=4.0)
  responses = [[], [], [], [], [landed]]
  mt5.history_deals_get = lambda ticket=None, position=None: responses.pop(0)

  result = _gateway(mt5).close_position(make_platform_position(ticket=111))
  assert result["profit"] == 4.0


def test_close_position_keeps_retrying_while_only_the_entry_deal_is_there(monkeypatch):
  """History holding the position's *older* deals is not this close having landed.

  Stopping at the first non-empty read would report the entry's commission as the
  close's result — a plausible-looking wrong number, which is worse than n/a.
  """
  waits = []
  monkeypatch.setattr(gateway_module.time, "sleep", waits.append)
  mt5 = FakeMt5(order_results=[make_order_result(order=999, deal=777)])
  entry = make_deal(ticket=1, order=500, position_id=111, commission=-0.35)
  closed = make_deal(ticket=777, order=999, position_id=111, profit=7.0)
  responses = [[entry], [entry], [entry, closed]]
  mt5.history_deals_get = lambda ticket=None, position=None: responses.pop(0)

  result = _gateway(mt5).close_position(make_platform_position(ticket=111))

  assert result["profit"] == pytest.approx(7.0)
  assert len(waits) == 2  # waited past both entry-only reads


def test_close_position_pnl_is_unknown_without_an_order_ticket():
  mt5 = FakeMt5(
    order_results=[make_order_result(order=0)], deals=[make_deal(profit=9.0)]
  )
  result = _gateway(mt5).close_position(make_platform_position())

  assert result["profit"] is None
  assert mt5.deal_lookups == []  # nothing to look up


def test_close_position_survives_a_failing_history_read():
  # The close already succeeded; a terminal that cannot answer costs the PnL
  # line, never the trade result.
  mt5 = FakeMt5(order_results=[make_order_result(order=999, deal=777)])

  def _boom(ticket=None, position=None):
    raise RuntimeError("terminal busy")

  mt5.history_deals_get = _boom
  result = _gateway(mt5).close_position(make_platform_position())

  assert result["success"] is True and result["profit"] is None


def test_position_realized_pnl_sums_every_deal_of_the_position():
  # What the reconciler reads: it never saw the close, only the ticket, so the
  # figure spans the position's whole life.
  mt5 = FakeMt5(
    deals=[
      make_deal(ticket=1, position_id=4587420656, profit=0.0, commission=-0.35),
      make_deal(ticket=2, position_id=4587420656, profit=6.0, commission=-0.35),
      make_deal(
        ticket=3, position_id=4587420656, profit=9.0, commission=-0.35, swap=-0.1
      ),
      make_deal(ticket=4, position_id=999, profit=50.0),  # another position
    ]
  )
  assert _gateway(mt5).get_position_realized_pnl(4587420656) == pytest.approx(13.85)
  assert mt5.deal_lookups == [{"ticket": None, "position": 4587420656}]


def test_position_realized_pnl_accepts_the_tickets_text_form():
  """Regression: the reconciler's ticket comes out of the DB, where it is TEXT.

  ``history_deals_get`` is a native extension whose ``position`` argument must be
  an integer — a string raised inside the lookup, so every ``Position
  Reconciled`` notification reported ``PnL (position total): n/a``.
  """
  mt5 = FakeMt5(
    deals=[make_deal(ticket=1, position_id=798267992, profit=2.4, commission=-0.1)]
  )
  assert _gateway(mt5).get_position_realized_pnl("798267992") == pytest.approx(2.3)
  assert mt5.deal_lookups == [{"ticket": None, "position": 798267992}]


def test_position_realized_pnl_is_unknown_for_a_ticket_that_is_not_a_number():
  # A row whose reference is not a ticket at all (never seen in practice) must
  # leave the PnL unknown, not raise on the reconcile path.
  mt5 = FakeMt5(deals=[make_deal(position_id=111, profit=5.0)])
  assert _gateway(mt5).get_position_realized_pnl("not-a-ticket") is None
  assert mt5.deal_lookups == []  # never reached the terminal


def test_position_realized_pnl_is_unknown_when_history_is_empty():
  mt5 = FakeMt5(deals=[])
  assert _gateway(mt5).get_position_realized_pnl(111) is None


# ── Margin pricing (the entry pre-flight's data source) ────────────────────── #


def test_calc_margin_asks_the_terminal_for_the_order_it_will_send():
  mt5 = FakeMt5(margin_per_lot=1200.0)
  gw = _gateway(mt5)
  assert gw.calc_margin("XAUUSDc", "LONG", 0.05, 2000.0) == 60.0
  call = mt5.margin_calls[0]
  assert call["order_type"] == mt5.ORDER_TYPE_BUY
  assert (call["symbol"], call["volume"], call["price"]) == ("XAUUSDc", 0.05, 2000.0)


def test_calc_margin_prices_a_short_as_a_sell():
  mt5 = FakeMt5(margin_per_lot=1200.0)
  assert _gateway(mt5).calc_margin("XAUUSDc", "SHORT", 0.01, 2000.0) == 12.0
  assert mt5.margin_calls[0]["order_type"] == mt5.ORDER_TYPE_SELL


def test_calc_margin_is_none_when_the_terminal_cannot_price_it():
  """No figure means "unknown", never "zero": the caller must skip its pre-flight
  rather than conclude the order is free."""
  assert _gateway(FakeMt5()).calc_margin("XAUUSDc", "LONG", 0.01, 2000.0) is None


def test_calc_margin_is_none_when_the_extension_raises():
  """order_calc_margin raises on a symbol the terminal does not know. A pre-flight
  that cannot run must not take the entry down with it."""

  def _raise(*args):
    raise RuntimeError("unknown symbol")

  mt5 = FakeMt5(margin_per_lot=1200.0)
  mt5.order_calc_margin = _raise
  assert _gateway(mt5).calc_margin("NOPE", "LONG", 0.01, 2000.0) is None


def test_a_rejected_order_reports_the_volume_it_was_rejected_for():
  """Retcode 10019 ("No money") is a verdict on the volume, and the handler's
  failure line is all the operator sees of it."""
  mt5 = FakeMt5(
    order_results=[make_order_result(retcode=10019, comment="No money")],
  )
  result = _gateway(mt5).place_order(
    symbol="XAUUSDc",
    side="LONG",
    volume=0.07,
    price=2000.0,
    sl=1990.0,
    tp=2050.0,
    magic=42,
    comment="strat-1 04",
  )
  assert result["success"] is False
  assert result["retcode"] == 10019
  assert result["volume"] == 0.07


# ── Order comments are fitted to what the wrapper accepts ──────────────────── #
#
# The MetaTrader5 Python wrapper refuses a request whose comment reaches 30
# characters with ``(-2, 'Invalid "comment" argument')`` — client-side, before
# the terminal sees it — so an overlong comment does not cost the label, it
# costs the order. A 29-character strategy name produced exactly that and both
# live entries were lost with it (``retcode=-2 comment=Send Failed``).


def test_place_order_fits_a_comment_the_wrapper_would_refuse():
  mt5 = FakeMt5(tick=make_tick(ask=2000.0, bid=1999.5))
  _gateway(mt5).place_order(
    symbol="XAUUSDc",
    side="LONG",
    volume=0.01,
    price=2000.0,
    sl=1990.0,
    tp=2050.0,
    magic=42,
    comment="SIGNAL_SIMULATOR_LIFECYCLE_V1 fe",
  )
  sent = mt5.sent_requests[0]["comment"]
  assert len(sent) <= gateway_module._MT5_COMMENT_MAX
  # And the cut never leaves a dangling separator behind.
  assert sent == "SIGNAL_SIMULATOR_LIFECYCLE_V1"


def test_place_order_keeps_a_comment_that_already_fits():
  mt5 = FakeMt5(tick=make_tick(ask=2000.0, bid=1999.5))
  _gateway(mt5).place_order(
    symbol="XAUUSDc",
    side="LONG",
    volume=0.01,
    price=2000.0,
    sl=1990.0,
    tp=2050.0,
    magic=42,
    comment="strat-1 04",
  )
  assert mt5.sent_requests[0]["comment"] == "strat-1 04"


def test_close_position_fits_its_comment_too():
  """A close carries a composed comment as well (``Full Close <reason>``), and a
  refused close is worse than a refused entry: the position stays open with
  nothing tracking the attempt."""
  mt5 = FakeMt5(order_results=[make_order_result(order=999, deal=777)])
  _gateway(mt5).close_position(
    make_platform_position(ticket=111),
    comment="Full Close A_REASON_LONGER_THAN_THE_BUDGET",
  )
  assert len(mt5.sent_requests[0]["comment"]) <= gateway_module._MT5_COMMENT_MAX


# ── Busy trade context ──────────────────────────────────────────────────────── #


def _place(gw):
  return gw.place_order(
    symbol="XAUUSDc",
    side="LONG",
    volume=0.05,
    price=2000.0,
    sl=1990.0,
    tp=2050.0,
    magic=42,
    comment="strat-1 04",
  )


def test_place_order_retries_a_busy_trade_context_and_fills(monkeypatch):
  """The terminal serialises trade requests: one that arrives while another is in
  flight is refused with "Trade context is busy", and the identical request works
  a moment later. Reporting it as a failed trade loses the entry for nothing."""
  waits = []
  monkeypatch.setattr(gateway_module.time, "sleep", waits.append)
  mt5 = FakeMt5(
    order_results=[
      make_order_result(retcode=10027, comment="Trade context is busy"),
      make_order_result(retcode=10027, comment="Trade context is busy"),
      make_order_result(retcode=10009, order=777, price=2001.0, volume=0.05),
    ]
  )

  result = _place(_gateway(mt5))

  assert result["success"] is True
  assert result["ticket"] == "777"
  assert len(mt5.sent_requests) == 3
  assert waits == [0.3, 0.6]  # slept between attempts, doubling


def test_place_order_retries_too_many_requests(monkeypatch):
  """Retcode 10024 is the server-side sibling of a busy context — transient, and
  cleared by the same wait."""
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(
    order_results=[
      make_order_result(retcode=10024, comment="Too many requests"),
      make_order_result(retcode=10009, order=778),
    ]
  )

  assert _place(_gateway(mt5))["success"] is True
  assert len(mt5.sent_requests) == 2


def test_place_order_gives_up_on_a_permanently_busy_context(monkeypatch):
  """The retry budget is bounded: an entry is a market order, so retrying for
  seconds would fill it at a price the signal never meant."""
  waits = []
  monkeypatch.setattr(gateway_module.time, "sleep", waits.append)
  mt5 = FakeMt5(
    order_results=[
      make_order_result(retcode=10027, comment="Trade context is busy")
      for _ in range(6)
    ]
  )

  result = _place(_gateway(mt5))

  assert result["success"] is False
  assert result["retcode"] == 10027
  assert len(mt5.sent_requests) == 4
  assert len(waits) == 3  # no sleep after the final attempt


def test_place_order_does_not_retry_a_real_rejection(monkeypatch):
  """ "No money" is a verdict, not a collision — retrying it only delays the
  failure line the operator needs."""
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(order_results=[make_order_result(retcode=10019, comment="No money")])

  assert _place(_gateway(mt5))["success"] is False
  assert len(mt5.sent_requests) == 1


def test_place_order_retries_when_the_request_was_never_sent(monkeypatch):
  """A busy context can also refuse the send outright: order_send returns None and
  the reason is only in last_error()."""
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(
    order_results=[None, make_order_result(retcode=10009, order=779)],
    error=(-10004, "Trade context is busy"),
  )

  assert _place(_gateway(mt5))["success"] is True
  assert len(mt5.sent_requests) == 2


def test_close_position_retries_a_busy_trade_context(monkeypatch):
  """An exit is the request that must not be lost to a collision: the position
  stays open and only the reconciler would notice."""
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(
    order_results=[
      make_order_result(retcode=10027, comment="Trade context is busy"),
      make_order_result(retcode=10009, order=888, volume=0.05),
    ]
  )
  position = make_platform_position(ticket=123, side="LONG", volume=0.05)

  result = _gateway(mt5).close_position(position, comment="TP2")

  assert result["success"] is True
  assert len(mt5.sent_requests) == 2


def test_modify_sl_retries_a_busy_trade_context(monkeypatch):
  """The SL move follows a TP1 partial on the same signal, so it is the request
  most likely to collide with one still in flight."""
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(
    order_results=[
      make_order_result(retcode=10027, comment="Trade context is busy"),
      make_order_result(retcode=10009, order=999),
    ]
  )
  position = make_platform_position(ticket=123, side="LONG", volume=0.05, tp=2050.0)

  result = _gateway(mt5).modify_sl(position, new_sl=2000.0)

  assert result["success"] is True
  assert result["new_sl"] == 2000.0
  assert len(mt5.sent_requests) == 2


def test_get_positions_raises_when_the_terminal_cannot_answer(fake_mt5):
  """positions_get() → None is an error, not a flat book: it must not reach a
  caller as [] (an ADMIN FLAT would then mark every tracked row FLATTED)."""
  from worker.gateways.errors import PositionsUnavailableError

  fake_mt5.positions_get = lambda symbol=None: None
  with pytest.raises(PositionsUnavailableError):
    _gateway(fake_mt5).get_positions()


def test_get_positions_returns_empty_for_a_flat_book(fake_mt5):
  fake_mt5.positions_get = lambda symbol=None: ()
  assert _gateway(fake_mt5).get_positions() == []


# ── Reconnect is serialised between the listener and the health thread ───── #


class _Bridge:
  def __init__(self, connected: bool) -> None:
    self.connected = connected
    self.reconnects: list[tuple[int, float]] = []

  def is_connected(self) -> bool:
    return self.connected

  def reconnect(self, max_attempts: int = 0, delay_seconds: float = 10.0) -> bool:
    self.reconnects.append((max_attempts, delay_seconds))
    self.connected = True
    return True


def test_reconnect_skips_when_another_thread_already_restored_the_session():
  """Two threads reconnect: the listener before a message, the health thread on
  its timer. The second one in must not shutdown() the session the first just
  brought back."""
  gw = _gateway(FakeMt5())
  gw._bridge = _Bridge(connected=True)

  assert gw.reconnect(max_attempts=3, delay_seconds=5.0) is True
  assert gw._bridge.reconnects == []


def test_reconnect_delegates_when_disconnected():
  gw = _gateway(FakeMt5())
  gw._bridge = _Bridge(connected=False)

  assert gw.reconnect(max_attempts=3, delay_seconds=5.0) is True
  assert gw._bridge.reconnects == [(3, 5.0)]


def test_reconnect_gives_up_instead_of_queueing_behind_another_session_change(
  monkeypatch,
):
  """The listener holds the pipeline lock while it waits: it must not sit out
  the health thread's whole reconnect run (15 attempts, ~150 s)."""
  monkeypatch.setattr(gateway_module, "_SESSION_LOCK_WAIT", 0.01)
  gw = _gateway(FakeMt5())
  gw._bridge = _Bridge(connected=False)
  gw._reconnect_lock.acquire()  # another thread is mid-reconnect
  try:
    assert gw.reconnect(max_attempts=3, delay_seconds=5.0) is False
  finally:
    gw._reconnect_lock.release()
  assert gw._bridge.reconnects == []


# ── Orders whose outcome the terminal never settled ─────────────────────────── #
#
# MT5 accepts no client-side order id, so an order that times out cannot be
# looked up by anything the worker chose. What settles it is the position book
# before and after the send.


def _unknown_gateway(monkeypatch, books, *, order_results, error=(1, "ok")):
  """A gateway whose position book answers *books* in turn (one list per read)."""
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(order_results=order_results, error=error)
  reads = []
  mt5.positions_get = lambda symbol=None: (
    reads.append(symbol),
    books[min(len(reads) - 1, len(books) - 1)],
  )[1]
  return _gateway(mt5), mt5


def test_a_timed_out_entry_that_landed_is_reported_as_the_fill(monkeypatch):
  """retcode 10012 is "cancelled by timeout" — it says what the terminal stopped
  waiting for, not what the server did. Reporting it as failed left a live
  position with no stop and no DB row."""
  landed = make_position(ticket=4321, volume=0.05, price_open=2001.0, magic=42)
  gw, _ = _unknown_gateway(
    monkeypatch,
    [[], [landed]],
    order_results=[make_order_result(retcode=10012, comment="Request timeout")],
  )

  result = _place(gw)

  assert result["success"] is True
  assert result["ticket"] == "4321"
  assert result["volume"] == 0.05 and result["price"] == 2001.0


def test_a_timed_out_entry_that_never_landed_stays_unknown(monkeypatch):
  """Nothing appeared, but "probably not placed" is not knowledge: a late fill
  would be unprotected, so it is neither replayed nor written off."""
  gw, _ = _unknown_gateway(
    monkeypatch,
    [[]],
    order_results=[make_order_result(retcode=10012, comment="Request timeout")],
  )

  result = _place(gw)

  assert result["success"] is False
  assert result["failure"] is gateway_module.TradeFailureEnum.OUTCOME_UNKNOWN


def test_two_new_positions_cannot_be_told_apart(monkeypatch):
  """One order was sent. Picking one of two could attach the stop to the wrong
  ticket, so this is reported rather than resolved."""
  gw, _ = _unknown_gateway(
    monkeypatch,
    [[], [make_position(ticket=1), make_position(ticket=2)]],
    order_results=[make_order_result(retcode=10012, comment="Request timeout")],
  )

  result = _place(gw)

  assert result["success"] is False
  assert result["failure"] is gateway_module.TradeFailureEnum.OUTCOME_UNKNOWN


def test_a_position_already_open_before_the_send_is_not_mistaken_for_the_fill(
  monkeypatch,
):
  """The snapshot is what makes this safe: a position this strategy already held
  on the symbol must not be reported as the order that just timed out."""
  held = make_position(ticket=111, magic=42)
  gw, _ = _unknown_gateway(
    monkeypatch,
    [[held]],
    order_results=[make_order_result(retcode=10012, comment="Request timeout")],
  )

  result = _place(gw)

  assert result["success"] is False
  assert result["failure"] is gateway_module.TradeFailureEnum.OUTCOME_UNKNOWN


def test_an_unsent_request_is_a_plain_failure_not_an_unknown_one(monkeypatch):
  """RES_E_INTERNAL_FAIL_SEND means the request never reached the trade server,
  so the outcome *is* known. Calling it unknown would block the replay of a
  signal that definitely never executed."""
  gw, _ = _unknown_gateway(
    monkeypatch,
    [[]],
    order_results=[None],
    error=(-10001, "Failed to send request"),
  )

  result = _place(gw)

  assert result["success"] is False
  assert result["failure"] is None
  assert result["comment"] == "Send Failed"


def test_a_lost_answer_is_resolved_from_the_book(monkeypatch):
  """RES_E_INTERNAL_FAIL_RECEIVE: the request went out and the answer was lost.
  That is the clearest unknown outcome there is."""
  landed = make_position(ticket=777, volume=0.05, magic=42)
  gw, _ = _unknown_gateway(
    monkeypatch,
    [[], [landed]],
    order_results=[None],
    error=(-10002, "Failed to receive answer"),
  )

  result = _place(gw)

  assert result["success"] is True and result["ticket"] == "777"


def test_a_rejected_order_is_still_reported_as_rejected(monkeypatch):
  """Unchanged behaviour: a verdict from the server is a verdict."""
  gw, mt5 = _unknown_gateway(
    monkeypatch,
    [[]],
    order_results=[make_order_result(retcode=10019, comment="No money")],
  )

  result = _place(gw)

  assert result["success"] is False
  assert result["comment"] == "No money" and result["failure"] is None


def test_a_timed_out_close_whose_position_is_gone_succeeded(monkeypatch):
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(
    order_results=[make_order_result(retcode=10012, comment="Request timeout")],
    tick=make_tick(),
    deals=[make_deal(ticket=1, position_id=111, profit=7.5)],
  )
  mt5.positions_get = lambda symbol=None: []
  gw = _gateway(mt5)

  result = gw.close_position(make_platform_position(ticket=111, magic=42))

  assert result["success"] is True
  assert result["profit"] == 7.5


def test_a_timed_out_close_whose_position_is_still_live_stays_unknown(monkeypatch):
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(
    order_results=[make_order_result(retcode=10012, comment="Request timeout")],
    tick=make_tick(),
  )
  mt5.positions_get = lambda symbol=None: [make_position(ticket=111, magic=42)]
  gw = _gateway(mt5)

  result = gw.close_position(make_platform_position(ticket=111, magic=42, volume=1.0))

  assert result["success"] is False
  assert result["failure"] is gateway_module.TradeFailureEnum.OUTCOME_UNKNOWN


def test_a_timed_out_close_reports_the_volume_that_actually_went(monkeypatch):
  """A partial fill landed: the tracked row must reflect what the broker did,
  not what was asked for."""
  monkeypatch.setattr(gateway_module.time, "sleep", lambda _s: None)
  mt5 = FakeMt5(
    order_results=[make_order_result(retcode=10012, comment="Request timeout")],
    tick=make_tick(),
    deals=[make_deal(ticket=1, position_id=111, profit=2.0)],
  )
  mt5.positions_get = lambda symbol=None: [
    make_position(ticket=111, magic=42, volume=0.4)
  ]
  gw = _gateway(mt5)

  result = gw.close_position(make_platform_position(ticket=111, magic=42, volume=1.0))

  assert result["success"] is True
  assert result["volume"] == pytest.approx(0.6)


@pytest.fixture
def protected_mt5(monkeypatch):
  from worker.gateways.forex.mt5 import ftmo

  now = 1800000000
  monkeypatch.setattr(ftmo.time, "time", lambda: now)
  api = FakeMt5(margin_per_lot=1000)
  api._tick.time = now + 7200
  api._account = SimpleNamespace(
    login=1000,
    server="TestServer",
    credit=0,
    trade_expert=True,
    trade_allowed=True,
    margin_mode=2,
    balance=99500,
    equity=99300,
    margin_free=90000,
    currency="USD",
  )
  terminal = SimpleNamespace(
    connected=True, trade_allowed=True, tradeapi_disabled=False
  )
  api.terminal_info = lambda: terminal
  api.orders_get = lambda: ()
  api.DEAL_TYPE_BUY = 0
  api.DEAL_TYPE_SELL = 1
  api.history_deals_get = lambda start, end: [
    SimpleNamespace(
      ticket=1, time=end - 10, type=0, profit=-480, commission=-10, swap=-9, fee=-1
    )
  ]
  api.history_deals_total = lambda start, end: 1
  api.order_calc_profit = lambda side, symbol, vol, price, stop: -123.0
  gw = MT5Gateway(
    "TestServer", 1000, "pw", mt5_api=api, ftmo_enabled=True, utc_offset_minutes=120
  )
  monkeypatch.setattr(gw._bridge, "get_account_status", lambda: vars(api._account))
  return gw, api, terminal, now


def test_ftmo_mt5_verifies_history_permissions_clock_and_account(protected_mt5):
  from worker.gateways.errors import PositionsUnavailableError

  gw, api, terminal, now = protected_mt5

  def snapshot():
    return gw.ftmo_snapshot(now - 1000, now, "XAUUSDc")

  assert snapshot().opening_balance == 100000
  assert gw.stop_loss_amount("XAUUSDc", "LONG", 0.2, 2000, 1990) == 123
  api._tick.time -= 90
  with pytest.raises(ValueError):
    snapshot()
  api._tick.time += 90
  api.history_deals_total = lambda *args: 2
  with pytest.raises(ValueError):
    snapshot()
  terminal.trade_allowed = False
  assert not gw.is_ready()
  with pytest.raises(PositionsUnavailableError):
    _place(gw)
  terminal.trade_allowed = True
  api._account.login = 123
  assert not _place(gw).success
  with pytest.raises(PositionsUnavailableError):
    gw.get_positions()
  assert not api.sent_requests


def test_mt5_stop_exposure_can_reject_a_previously_accepted_lot(protected_mt5, config):
  from dataclasses import replace

  from helpers import make_signal

  from worker.gateways.forex.executor import ForexExecutor

  gw, api, _, now = protected_mt5
  config = replace(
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
  db = SimpleNamespace(has_unsettled_entry=lambda market: False)
  executor = ForexExecutor(gw, config, db, {"strat-1": 42})
  executor._ftmo._clock = lambda: now
  signal = make_signal(signal_id="demo-mt5-1")
  api._account.equity = 99500
  assert executor.entry_risk_rejection(signal) is None
  api._account.equity = 99300
  assert not executor.open_position(signal).success
  assert not api.sent_requests
  api._account.equity = 99500
  assert executor.open_position(signal).success
  assert len(api.sent_requests) == 1
  assert api.sent_requests[0]["volume"] == 0.02


def test_partial_full_close_is_not_reported_as_flat(protected_mt5):
  gw, api, _, _ = protected_mt5
  api._order_results = [make_order_result(retcode=10010)]
  api._positions = [make_position(magic=42, ticket=123, volume=0.4)]
  result = gw.close_position(make_platform_position(ticket=123, volume=1.0))
  assert not result.success and result.failure.value == "OUTCOME_UNKNOWN"


@pytest.mark.parametrize("retcode", [10008, 10010])
def test_unconfirmed_mt5_entry_never_recorded_as_a_refusal(retcode, monkeypatch):
  monkeypatch.setattr(gateway_module.time, "sleep", lambda delay: None)
  api = FakeMt5(order_results=[make_order_result(retcode=retcode)])
  result = _place(_gateway(api))
  assert not result.success and result.failure.value == "OUTCOME_UNKNOWN"
  assert len(api.sent_requests) == 1
