"""Exercise demo orders through the real executor against a scripted Open API peer."""

import time
from types import SimpleNamespace

import pytest
from helpers import make_signal
from pydantic import SecretStr

from worker.gateways.errors import PositionsUnavailableError
from worker.gateways.forex.ctrader.client import (
  AMEND,
  CLOSE,
  NEW_ORDER,
  Refused,
  Unavailable,
)
from worker.gateways.forex.ctrader.gateway import CTraderGateway
from worker.gateways.forex.ctrader.symbols import Symbols, units
from worker.gateways.forex.ctrader.tokens import Tokens
from worker.gateways.forex.executor import ForexExecutor
from worker.gateways.forex.reconcile_job import ForexReconcileJob
from worker.schemas.signal_schema import SignalActionEnum
from worker.schemas.trade_result import TradeFailureEnum

RAW = {
  "symbolId": 9,
  "digits": 2,
  "lotSize": "10000",
  "minVolume": "100",
  "maxVolume": "500000",
  "stepVolume": "100",
  "enableShortSelling": True,
}
SYMBOL = {
  "symbolId": "9",
  "symbolName": "XAU/USD",
  "enabled": True,
  "quoteAssetId": "1",
}
ACCOUNT = {"ctidTraderAccountId": "999", "traderLogin": "111", "isLive": False}
TRADER = {
  **ACCOUNT,
  "accountType": "HEDGED",
  "accessRights": 0,
  "depositAssetId": 1,
  "balance": "100000",
  "moneyDigits": 2,
}
GRANT = {
  "accessToken": "fake-access",
  "refreshToken": "fake-refresh",
  "expiresIn": 2600000,
}


class DemoPeer:
  def __init__(self, on_event):
    self.on_event = on_event
    self.maintenance_until = 0
    self.connected = False
    self.calls = []
    self.fail = {}
    self.positions = []
    self.scope = "SCOPE_TRADE"
    self.account = ACCOUNT.copy()
    self.trader = TRADER.copy()

  def connect(self):
    self.connected = True

  def close(self):
    self.connected = False

  def request(self, kind, **data):
    self.calls.append((kind, data))
    if kind in self.fail:
      raise self.fail[kind]
    if kind == 2127:
      self.on_event(
        2131,
        {
          "ctidTraderAccountId": 999,
          "symbolId": 9,
          "bid": "199950000",
          "ask": "200000000",
          "timestamp": time.time() * 1000,
        },
      )
      return {}
    if kind == 2139:
      return {
        "margin": [
          {"volume": data["volume"][0], "buyMargin": 10000, "sellMargin": 10000}
        ],
        "moneyDigits": 2,
      }
    if kind == NEW_ORDER:
      position = {
        "positionId": "12345",
        "positionStatus": 1,
        "tradeData": data,
        "price": 2000.0,
        "stopLoss": 1999.99,
        "takeProfit": 2050.0,
        "usedMargin": 1000,
      }
      self.positions = [position]
      return {"position": position}
    if kind == AMEND:
      self.positions[0].update(data)
      return {"position": self.positions[0]}
    if kind == CLOSE:
      pos = self.positions[0]
      pos["tradeData"] = {
        **pos["tradeData"],
        "volume": pos["tradeData"]["volume"] - data["volume"],
      }
      if not pos["tradeData"]["volume"]:
        pos["positionStatus"] = 2
        self.positions = []
      return {
        "position": pos,
        "deal": {
          "positionId": 12345,
          "dealId": 6,
          "executionPrice": 2020.0,
          "filledVolume": data["volume"],
          "closePositionDetail": {
            "grossProfit": "2500",
            "commission": "-40",
            "swap": "-10",
            "moneyDigits": 2,
          },
        },
      }
    return {
      2100: {},
      2149: {"permissionScope": self.scope, "ctidTraderAccount": [self.account]},
      2102: {},
      2121: {"trader": self.trader},
      2114: {"symbol": [SYMBOL]},
      2116: {"symbol": [RAW]},
      2124: {"position": self.positions},
      2173: {**GRANT, "accessToken": "new-access", "refreshToken": "new-refresh"},
      2187: {
        "positionUnrealizedPnL": [
          {"positionId": p["positionId"], "netUnrealizedPnL": "-1250"}
          for p in self.positions
        ],
        "moneyDigits": 2,
      },
    }[kind]


@pytest.fixture
def demo(tmp_path):
  path = tmp_path / "demo.token.json"
  cfg = SimpleNamespace(
    client_id="app",
    client_secret=SecretStr("demo-secret"),
    account_id=999,
    login=111,
    token_file=path,
    env="demo",
  )
  Tokens(path, 999).save(GRANT)
  gateway = CTraderGateway(cfg, DemoPeer)
  try:
    yield gateway, gateway._client
  finally:
    gateway.close()


@pytest.mark.parametrize(
  "where,key,value",
  [
    ("account", "isLive", True),
    ("account", "isLive", None),
    ("account", "traderLogin", 222),
    ("account", "ctidTraderAccountId", 1000),
    ("trader", "accountType", 1),
    ("trader", "isLimitedRisk", True),
    ("trader", "accessRights", "CLOSE_ONLY"),
    ("trader", "traderLogin", 112),
    ("trader", "ctidTraderAccountId", 1000),
  ],
)
def test_refuses_unsafe_account(demo, where, key, value):
  gateway, peer = demo
  getattr(peer, where)[key] = value
  assert not gateway.connect()
  assert not gateway.is_connected()
  assert not any(kind == NEW_ORDER for kind, _ in peer.calls)


def test_view_scope_is_not_accepted(demo):
  gateway, peer = demo
  peer.scope = 0
  assert not gateway.connect()
  assert not any(kind == 2102 for kind, _ in peer.calls)


def test_refresh_is_saved_before_auth_and_locked(demo):
  gateway, peer = demo
  tokens = Tokens(gateway.config.token_file, 999)
  tokens.save({**GRANT, "expiresIn": 1})
  peer.fail[2102] = Refused("No authorization")
  assert not gateway.connect()
  assert tokens.read()["refreshToken"] == "new-refresh"
  with pytest.raises(RuntimeError, match="already in use"), tokens.lock():
    pass
  peer.fail.clear()
  assert gateway.connect()
  assert sum(kind == 2173 for kind, _ in peer.calls) == 1


@pytest.mark.parametrize("side", [SignalActionEnum.LONG, SignalActionEnum.SHORT])
def test_real_executor_lots_protection_and_exits(config, demo, side):
  gateway, peer = demo
  assert gateway.connect()
  executor = ForexExecutor(gateway, config, strategy_magic_map={"strat-1": 42})
  long = side == SignalActionEnum.LONG
  signal = make_signal(
    side,
    price=2000 if long else 1999.5,
    sl=1990 if long else 2009.5,
    tp1=2020 if long else 1979.5,
    tp2=2050 if long else 1949.5,
    signal_uxid="cycle-7",
    use_equity_sizing=True,
  )
  result = executor.open_position(signal)
  assert result.success and result.ticket == "12345"
  assert result.volume == 0.02
  order = next(d for kind, d in peer.calls if kind == NEW_ORDER)
  assert order["tradeSide"] == (1 if long else 2)
  assert order["volume"] == 200 and order["relativeStopLoss"] == 1000000
  assert order["relativeTakeProfit"] == 5000000
  assert order["comment"] == "cycle-7" and order["label"] == "qte:42"
  assert result.sl == signal.sl and result.tp == signal.tp2
  assert gateway.get_account()["equity"] == 987.5
  assert executor.get_open_positions("XAUUSD", "strat-1")[0].signal_uxid == "cycle-7"
  partial = executor.partial_close_position("XAUUSD", 0.01, 12345, "strat-1")
  assert partial.success and partial.profit == 24.5
  assert executor.update_position_sl("XAUUSD", 2000, 12345, "strat-1").success
  assert peer.calls[-1][1]["takeProfit"] == signal.tp2
  closed = executor.close_all_positions(
    "XAUUSD", reason="TP2", strategy="strat-1", position_ticket=12345
  )
  assert closed.success and closed.source_ticket == "12345"
  assert [d["volume"] for kind, d in peer.calls if kind == CLOSE] == [100, 100]
  assert gateway.get_positions() == []


def enter(gateway):
  return gateway.place_order("XAUUSD", "LONG", 0.02, 2000, 1990, 2050, 42, "cycle")


@pytest.mark.parametrize(
  "failure, expected",
  [
    (Unavailable("timeout"), TradeFailureEnum.OUTCOME_UNKNOWN),
    (Refused("no funds"), None),
  ],
)
def test_trade_request_sent_once(demo, failure, expected):
  gateway, peer = demo
  assert gateway.connect()
  peer.fail[NEW_ORDER] = failure
  result = enter(gateway)
  assert not result.success and result.failure == expected
  assert sum(kind == NEW_ORDER for kind, _ in peer.calls) == 1


def test_amend_refused_keeps_real_fill(demo):
  gateway, peer = demo
  assert gateway.connect()
  peer.fail[AMEND] = Refused("bad protection")
  result = enter(gateway)
  assert result.success and result.sl == 1999.99
  assert sum(kind == NEW_ORDER for kind, _ in peer.calls) == 1


def test_unavailable_snapshot_never_means_flat(demo):
  gateway, peer = demo
  assert gateway.connect()
  peer.fail[2124] = Unavailable("offline")
  with pytest.raises(PositionsUnavailableError):
    gateway.get_positions()
  peer.close()
  with pytest.raises(PositionsUnavailableError):
    gateway.get_positions()


def test_privilege_change_blocks_entry_but_keeps_close(demo):
  gateway, peer = demo
  assert gateway.connect()
  assert enter(gateway).success
  peer.trader["accessRights"] = 1
  peer.on_event(2123, {"ctidTraderAccountId": 999, "trader": peer.trader})
  assert not gateway.is_ready() and gateway.is_connected()
  assert not enter(gateway).success
  assert gateway.close_position(gateway.get_positions()[0]).success


def test_reconcile_never_matches_a_sibling_ticket(demo):
  gateway, peer = demo
  assert gateway.connect()
  assert enter(gateway).success
  job = ForexReconcileJob(None, None, lambda _: None, gateway=gateway)
  live = job._live_keys(gateway.get_positions()[0])
  assert not live & job._db_keys(
    {"ref_source_id": "888", "ref_id": "12345", "symbol": "XAUUSD"}
  )


def test_conversion_volume_step_and_ambiguous_symbols():
  def request(kind, **kwargs):
    if kind == 2116:
      return {"symbol": [RAW]}
    if kind == 2118:
      return {"symbol": [{"symbolId": 1, "baseAssetId": 2, "quoteAssetId": 1}]}
    if kind == 2127:
      symbols.spot(
        {"symbolId": 1, "bid": 125000, "ask": 125100, "timestamp": time.time() * 1000}
      )
    return {}

  symbols = Symbols(request, [SYMBOL], 2)
  spec = symbols.spec("XAUUSD")
  assert spec.tick_value == pytest.approx(0.8)
  assert spec.contract_size == 100 and spec.volume_min == 0.01
  with pytest.raises(ValueError):
    units(0.015, RAW)
  duplicate = Symbols(request, [SYMBOL, {**SYMBOL, "symbolId": 11}], 2)
  with pytest.raises(Unavailable):
    duplicate.symbol_id("XAUUSD")


def test_tp1_rounding_does_not_require_conversion_quotes(demo, config):
  gateway, peer = demo
  assert gateway.connect()
  gateway._symbols.deposit = 2
  peer.fail[2118] = Unavailable("No conversion")
  executor = ForexExecutor(gateway, config, strategy_magic_map={"strat-1": 42})
  with pytest.raises(PositionsUnavailableError):
    executor.open_position(make_signal())
  assert executor.normalize_volume("XAUUSD", 0.027) == 0.02
  assert not any(kind == NEW_ORDER for kind, _ in peer.calls)


@pytest.mark.parametrize("price,status", [(2000, "R_SL"), (2050, "TP2")])
def test_server_close_updates_only_its_row_once(
  demo, tmp_path, monkeypatch, price, status
):
  from worker.db.repository import PositionRepository
  from worker.db.schema import db_init
  from worker.schemas.position_schema import PositionStatusEnum
  from worker.settings import settings

  monkeypatch.setattr(settings.database, "file", str(tmp_path / "demo.sqlite"))
  db_init()
  db = PositionRepository()
  db.insert_position(
    ref_id="12345",
    strategy="strat-1",
    symbol="XAUUSD",
    action="long",
    volume=0.02,
    opened_price=2000,
    gateway_return_code=0,
    message='{"sl":1990,"tp2":2050}',
    strategy_code=42,
  )
  db.update_position_status("12345", PositionStatusEnum.TP1)
  gateway, peer = demo
  assert gateway.connect()
  messages = []
  job = gateway.create_close_detection_job(
    lambda: {42}, db, SimpleNamespace(send_message=messages.append)
  )
  event = {
    "ctidTraderAccountId": 999,
    "order": {"orderType": 4},
    "position": {
      "positionId": 12345,
      "positionStatus": 2,
      "tradeData": {"label": "qte:42"},
      "stopLoss": 2000,
      "takeProfit": 2050,
    },
    "deal": {
      "positionId": 12345,
      "dealId": 777,
      "filledVolume": 100,
      "executionPrice": price,
      "executionTimestamp": 1700000000000,
    },
  }
  peer.on_event(2126, event)
  job.handle(job.events.get_nowait())
  job.handle(event)
  assert len(messages) == 1
  assert "Volume: <b>0.01</b>" in messages[0]
  row = db.get_position("12345")
  assert row["status"] == status and row["sync_status"] == "PENDING"


def test_ftmo_ctrader_real_executor_rejects_after_restart_and_keeps_exits(config, demo):
  from dataclasses import replace

  gateway, peer = demo
  peer.trader["balance"] = 10000000
  history = {"hasMore": False, "deal": []}
  original = peer.request

  def request(kind, **kwargs):
    if kind == 2112:
      return {"asset": [{"assetId": "1", "name": "USD"}]}
    if kind == 2143:
      return {"depositWithdraw": []}
    if kind == 2133:
      return history
    return original(kind, **kwargs)

  peer.request = request
  assert gateway.connect()
  db = SimpleNamespace(has_unsettled_entry=lambda m: False)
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
  executor = ForexExecutor(gateway, config, db, {"strat-1": 42})
  executor._ftmo._clock = lambda: 1800000000.0
  signal = make_signal(signal_id="123")
  assert executor.entry_risk_rejection(signal) is None
  assert executor.open_position(signal).success
  history["hasMore"] = True
  assert executor.entry_risk_rejection(signal)
  assert not executor.open_position(signal).success
  assert executor.close_all_positions(
    "XAUUSD", reason="TP2", position_ticket=12345
  ).success
  assert len([x for x in peer.calls if x[0] == NEW_ORDER]) == 1
  peer.trader["balance"] = 9900000
  history.update(
    hasMore=False,
    deal=[
      {
        "dealId": 1,
        "filledVolume": "100",
        "dealStatus": "FILLED",
        "executionTimestamp": "1799999990000",
        "closePositionDetail": {
          "grossProfit": -99000,
          "commission": -700,
          "swap": -300,
          "balance": 9900000,
          "moneyDigits": 2,
        },
      }
    ],
  )
  other = ForexExecutor(gateway, config, db, {"strat-1": 42})
  other._ftmo._clock = lambda: 1800000000.0
  assert "daily loss" in other.entry_risk_rejection(signal)
  history["deal"][0]["closePositionDetail"]["balance"] = 9500000
  assert "cannot verify" in other.entry_risk_rejection(signal)
