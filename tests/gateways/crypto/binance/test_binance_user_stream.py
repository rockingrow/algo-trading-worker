"""Tests for the pure Binance user-data-stream event parser."""

import asyncio

from worker.gateways.crypto.binance.user_data_stream import (
  _KEEPALIVE_INTERVAL,
  _KEEPALIVE_RETRY,
  BinanceUserDataStream,
  ExchangeCloseReason,
  parse_order_trade_update,
)


def _frame(order: dict) -> dict:
  return {"e": "ORDER_TRADE_UPDATE", "o": order}


def test_ignores_non_order_events():
  assert parse_order_trade_update({"e": "ACCOUNT_UPDATE"}) is None


def test_ignores_unfilled_orders():
  assert parse_order_trade_update(_frame({"X": "NEW", "ot": "STOP_MARKET"})) is None


def test_ignores_worker_market_close():
  # A reduce-only MARKET fill the worker placed itself carries the worker marker
  # on its clientOrderId — it is already handled by the signal flow, so dropped.
  assert (
    parse_order_trade_update(
      _frame(
        {
          "s": "BTCUSDT",
          "X": "FILLED",
          "ot": "MARKET",
          "R": True,
          "ap": "29000",
          "z": "0.5",
          "c": "awkr_deadbeefcafe0001",
        }
      )
    )
    is None
  )


def test_parses_external_manual_close():
  # A reduce-only MARKET fill WITHOUT the worker marker = an external close
  # (web UI / mobile / third-party API), reported as MANUAL.
  event = parse_order_trade_update(
    _frame(
      {
        "s": "BTCUSDT",
        "X": "FILLED",
        "ot": "MARKET",
        "R": True,
        "ap": "66153.99",
        "z": "0.5",
        "i": 7,
        "c": "web_abc123",
        "rp": "12.3",
      }
    )
  )
  assert event is not None
  assert event.reason == ExchangeCloseReason.MANUAL
  assert event.symbol == "BTCUSDT"
  assert event.close_price == 66153.99
  assert event.close_volume == 0.5
  assert event.realized_pnl == 12.3


def test_non_reduce_only_market_is_ignored():
  # An opening MARKET fill (reduce-only false) is an entry, never a close.
  assert (
    parse_order_trade_update(
      _frame({"s": "BTCUSDT", "X": "FILLED", "ot": "MARKET", "ap": "29000", "z": "0.5"})
    )
    is None
  )


def test_market_autoclose_prefix_is_liquidation():
  # A reduce-only MARKET fill with a Binance auto-exit prefix is a liquidation,
  # not a discretionary manual close.
  event = parse_order_trade_update(
    _frame(
      {
        "s": "BTCUSDT",
        "X": "FILLED",
        "ot": "MARKET",
        "R": True,
        "ap": "100",
        "z": "1",
        "c": "autoclose-123",
      }
    )
  )
  assert event is not None
  assert event.reason == ExchangeCloseReason.LIQUIDATION


def test_parses_stop_loss():
  event = parse_order_trade_update(
    _frame(
      {
        "s": "BTCUSDT",
        "X": "FILLED",
        "ot": "STOP_MARKET",
        "ap": "29000",
        "z": "0.5",
        "i": 42,
        "c": "x-strat-1",
        "rp": "-10.5",
      }
    )
  )
  assert event is not None
  assert event.reason == ExchangeCloseReason.SL
  assert event.symbol == "BTCUSDT"
  assert event.close_price == 29000.0
  assert event.close_volume == 0.5
  assert event.order_id == "42"
  assert event.realized_pnl == -10.5


def test_parses_take_profit():
  event = parse_order_trade_update(
    _frame(
      {
        "s": "ETHUSDT",
        "X": "FILLED",
        "ot": "TAKE_PROFIT_MARKET",
        "ap": "2100",
        "z": "1",
      }
    )
  )
  assert event is not None
  assert event.reason == ExchangeCloseReason.TP


def test_parses_liquidation():
  event = parse_order_trade_update(
    _frame({"s": "BTCUSDT", "X": "FILLED", "ot": "LIQUIDATION", "ap": "1", "z": "1"})
  )
  assert event is not None
  assert event.reason == ExchangeCloseReason.LIQUIDATION


def test_ignores_fill_with_missing_symbol():
  assert (
    parse_order_trade_update(
      _frame({"X": "FILLED", "ot": "STOP_MARKET", "ap": "29000", "z": "0.5"})
    )
    is None
  )


def test_ignores_fill_with_zero_price():
  assert (
    parse_order_trade_update(
      _frame(
        {"s": "BTCUSDT", "X": "FILLED", "ot": "STOP_MARKET", "ap": "0", "z": "0.5"}
      )
    )
    is None
  )


def test_ignores_fill_with_zero_volume():
  assert (
    parse_order_trade_update(
      _frame(
        {"s": "BTCUSDT", "X": "FILLED", "ot": "STOP_MARKET", "ap": "29000", "z": "0"}
      )
    )
    is None
  )


# ── SDK event adapter (typed event → raw dict → dispatch) ──────────────────── #


class _FakeModel:
  """Stand-in for an SDK pydantic event model."""

  def __init__(self, payload):
    self._payload = payload

  def model_dump(self, by_alias=False, exclude_none=False):
    return self._payload


class _FakeWrapper:
  """Stand-in for the SDK's parsed wrapper that holds .actual_instance."""

  def __init__(self, payload):
    self.actual_instance = _FakeModel(payload)


def _stream(handler):
  return BinanceUserDataStream("k", "s", testnet=True, handler=handler)


def test_to_raw_dict_unwraps_actual_instance():
  payload = {"e": "ORDER_TRADE_UPDATE", "o": {"X": "FILLED"}}
  assert BinanceUserDataStream._to_raw_dict(_FakeWrapper(payload)) == payload


def test_to_raw_dict_passthrough_dict():
  payload = {"e": "ORDER_TRADE_UPDATE"}
  assert BinanceUserDataStream._to_raw_dict(payload) == payload


def test_on_message_dispatches_stop_loss():
  seen = []
  stream = _stream(seen.append)
  event = _FakeWrapper(
    {
      "e": "ORDER_TRADE_UPDATE",
      "o": {
        "s": "BTCUSDT",
        "X": "FILLED",
        "ot": "STOP_MARKET",
        "ap": "29000",
        "z": "0.5",
        "i": 42,
      },
    }
  )
  stream._on_message(event)
  assert len(seen) == 1
  assert seen[0].reason == ExchangeCloseReason.SL
  assert seen[0].symbol == "BTCUSDT"


def test_on_message_ignores_worker_market_close():
  seen = []
  stream = _stream(seen.append)
  stream._on_message(
    _FakeWrapper(
      {
        "e": "ORDER_TRADE_UPDATE",
        "o": {
          "s": "BTCUSDT",
          "X": "FILLED",
          "ot": "MARKET",
          "R": True,
          "ap": "29000",
          "z": "0.5",
          "c": "awkr_deadbeefcafe0001",
        },
      }
    )
  )
  assert seen == []


def test_on_message_dispatches_external_manual_close():
  seen = []
  stream = _stream(seen.append)
  stream._on_message(
    _FakeWrapper(
      {
        "e": "ORDER_TRADE_UPDATE",
        "o": {
          "s": "BTCUSDT",
          "X": "FILLED",
          "ot": "MARKET",
          "R": True,
          "ap": "66153.99",
          "z": "0.5",
          "i": 7,
          "c": "web_x",
        },
      }
    )
  )
  assert len(seen) == 1
  assert seen[0].reason == ExchangeCloseReason.MANUAL
  assert seen[0].symbol == "BTCUSDT"


# ── keepalive failure handling (listenKey renew / reconnect decision) ──────── #


class _FakeRestApi:
  """Stand-in for the SDK rest_api whose keepalive call may raise."""

  def __init__(self, exc=None):
    self._exc = exc
    self.calls = 0

  def keepalive_user_data_stream(self):
    self.calls += 1
    if self._exc is not None:
      raise self._exc


class _FakeClient:
  def __init__(self, exc=None):
    self.rest_api = _FakeRestApi(exc)


def test_keepalive_success_schedules_next_interval():
  stream = _stream(lambda e: None)
  client = _FakeClient()
  next_ka, ok = asyncio.run(stream._keepalive_check(client, now=100.0))
  assert ok is True
  assert next_ka == 100.0 + _KEEPALIVE_INTERVAL
  assert client.rest_api.calls == 1


def test_keepalive_expired_listenkey_signals_reconnect():
  # Binance -1125 (HTTP 400, body code -1125) → the listenKey is gone, so the
  # caller must reconnect; signalled by returning (None, False).
  from binance_common.errors import BadRequestError

  stream = _stream(lambda e: None)
  client = _FakeClient(
    BadRequestError(error_message="This listenKey does not exist.", status_code=-1125)
  )
  next_ka, ok = asyncio.run(stream._keepalive_check(client, now=100.0))
  assert next_ka is None
  assert ok is False


def test_keepalive_forbidden_backs_off_without_reconnect():
  # A 403 (status_code None, not -1125) should back off and retry, not reconnect.
  from binance_common.errors import ForbiddenError

  stream = _stream(lambda e: None)
  client = _FakeClient(
    ForbiddenError(error_message="Access ... forbidden.", status_code=None)
  )
  next_ka, ok = asyncio.run(stream._keepalive_check(client, now=100.0))
  assert next_ka == 100.0 + _KEEPALIVE_RETRY
  assert ok is False


def test_partial_order_profit_never_masquerades_as_the_total():
  frame = _frame(
    {
      "s": "BTCUSDT",
      "X": "FILLED",
      "ot": "STOP_MARKET",
      "ap": "60000",
      "z": "2",
      "l": "1",
      "rp": "100",
      "T": 1800000000000,
    }
  )
  event = parse_order_trade_update(frame)
  assert event.realized_pnl is None and event.filled_at == 1800000000
  frame["o"].pop("rp")
  assert parse_order_trade_update(frame).realized_pnl is None
