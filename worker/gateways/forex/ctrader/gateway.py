"""Demo-only cTrader gateway. Use confirmed snapshots and never resend an order.

A supervisor owns renewal and reconnect. The gateway serializes session changes
with trading calls, but the WebSocket reader never waits for the pipeline lock.
"""

import logging
import math
import queue
import random
import threading
import time
from contextlib import ExitStack, contextmanager
from decimal import Decimal
from uuid import uuid4

from worker.gateways.errors import PositionsUnavailableError
from worker.gateways.forex.base import SIDE_LONG, BasePlatformGateway
from worker.gateways.forex.ctrader.client import (
  AMEND,
  CLOSE,
  EXECUTION,
  NEW_ORDER,
  Client,
  Refused,
  Unavailable,
  matches,
)
from worker.gateways.forex.ctrader.symbols import (
  Symbols,
  canonical,
  close_profit,
  money,
  tradable,
  units,
)
from worker.gateways.forex.ctrader.tokens import Tokens
from worker.schemas.trade_result import TradeFailureEnum, TradeResult

log = logging.getLogger(__name__)
_ERRORS = (
  Unavailable,
  Refused,
  KeyError,
  TypeError,
  ValueError,
  ArithmeticError,
  OSError,
)
_REFRESH_WINDOW = 7 * 86400


def _unknown():
  return TradeResult.fail(
    "Unconfirmed cTrader execution. Reconcile before acting.",
    failure=TradeFailureEnum.OUTCOME_UNKNOWN,
  )


def _allowed(trader):
  return (
    matches(trader.get("accountType"), 0, "HEDGED")
    and matches(trader.get("accessRights"), 0, "FULL_ACCESS")
    and not trader.get("isLimitedRisk", False)
  )


class CTraderGateway(BasePlatformGateway):
  name = "CTRADER"
  order_comment_max = 100
  managed_session = True
  stable_tickets = True

  def __init__(self, config, client_factory=Client, logger=log):
    if config.env != "demo":
      raise ValueError("cTrader supports demo accounts only")
    self.config = config
    self._log = logger
    self._id = config.account_id
    self._client = client_factory(self._event)
    self._tokens = Tokens(config.token_file, self._id)
    self._resources = ExitStack()
    self._session = threading.RLock()
    self._stop = threading.Event()
    self._supervisor = None
    self._locked = self._ready = self._blocked = self._refresh = False
    self._can_trade = False
    self._expiry = 0
    self._symbols = None
    self._closes = queue.Queue()

  def _event(self, kind, payload):
    if kind == 2148:
      self._blocked = "block" in str(payload.get("reason", "")).lower()
      if self._blocked:
        self._log.critical("cTrader application blocked. Reconnect disabled.")
      return
    if kind == 2147:
      self._refresh = True
      return
    if int(payload.get("ctidTraderAccountId", 0)) != self._id:
      return
    if kind == 2131 and self._symbols:
      self._symbols.spot(payload)
    elif kind == 2120:
      # Refresh the entire name/id mapping as well as contract and quote caches.
      self._ready = False
    elif kind == 2123:
      self._can_trade = _allowed(payload["trader"])
      if not self._can_trade:
        self._log.error("cTrader account permissions changed. Entries blocked.")
    elif kind == EXECUTION and matches(
      payload.get("position", {}).get("positionStatus"), 2, "POSITION_STATUS_CLOSED"
    ):
      self._closes.put(payload)

  def _call(self, kind, **kwargs):
    return self._client.request(kind, ctidTraderAccountId=self._id, **kwargs)

  def _authenticate(self, grant):
    token = grant["accessToken"]
    listing = self._client.request(2149, accessToken=token)
    if not matches(listing.get("permissionScope"), 1, "SCOPE_TRADE"):
      raise Refused("Trade scope required")
    accounts = [
      a
      for a in listing["ctidTraderAccount"]
      if int(a["ctidTraderAccountId"]) == self._id
    ]
    if (
      len(accounts) != 1
      or accounts[0].get("isLive") is not False
      or int(accounts[0]["traderLogin"]) != self.config.login
    ):
      raise Refused("Demo account mismatch")
    self._call(2102, accessToken=token)
    trader = self._trader()
    if not _allowed(trader):
      raise Refused("Full access to a hedged account is required")
    self._can_trade = True
    self._symbols = Symbols(
      self._call, self._call(2114)["symbol"], trader["depositAssetId"]
    )
    self._positions()
    self._expiry = grant["expires_at"]

  def _trader(self):
    trader = self._call(2121)["trader"]
    if (
      int(trader["ctidTraderAccountId"]) != self._id
      or int(trader["traderLogin"]) != self.config.login
    ):
      raise Refused("Trader account mismatch")
    return trader

  def connect(self):
    with self._session:
      if (
        self._stop.is_set()
        or self._blocked
        or self._client.maintenance_until > time.time()
      ):
        return False
      self._ready = False
      try:
        if not self._locked:
          self._resources.enter_context(self._tokens.lock())
          self._locked = True
        grant = self._tokens.read()
        self._client.connect()
        self._client.request(
          2100,
          clientId=self.config.client_id,
          clientSecret=self.config.client_secret.get_secret_value(),
        )
        renew = self._refresh or grant["expires_at"] <= time.time() + _REFRESH_WINDOW
        if not renew:
          try:
            self._authenticate(grant)
          except Refused as exc:
            if str(exc) not in {
              "CH_ACCESS_TOKEN_INVALID",
              "CH_ACCESS_TOKEN_EXPIRED",
              "INVALID_ACCESS_TOKEN",
              "ACCESS_TOKEN_EXPIRED",
            }:
              raise
            renew = True
        if renew:
          response = self._client.request(2173, refreshToken=grant["refreshToken"])
          grant = self._tokens.save(response)
          self._refresh = False
          self._authenticate(grant)
        self._ready = True
        return True
      except _ERRORS as exc:
        self._log.error(
          "Demo session unavailable (%s). Check account permissions and OAuth grant.",
          type(exc).__name__,
        )
        self._client.close()
        return False

  def reconnect(self, max_attempts=0, delay_seconds=10.0):
    if not self.connect():
      return False
    if self._supervisor is None:
      self._supervisor = threading.Thread(
        target=self._monitor, name="ctrader-session", daemon=True
      )
      self._supervisor.start()
    return True

  def _monitor(self):
    delay = 2
    while not self._stop.wait(1):
      if self._blocked:
        return
      if self.is_connected() and self._expiry > time.time() + _REFRESH_WINDOW:
        continue
      if self.connect():
        delay = 2
      else:
        self._stop.wait(random.uniform(delay / 2, delay))
        delay = min(delay * 2, 300)

  def is_connected(self):
    return (
      self._ready
      and self._client.connected
      and not self._stop.is_set()
      and self._expiry > time.time()
    )

  def close(self):
    self._stop.set()
    with self._session:
      self._client.close()
      self._resources.close()
      self._locked = False

  def _require(self):
    if not self.is_connected():
      raise Unavailable("cTrader not authenticated")
    return self._symbols

  def _positions(self):
    response = self._call(2124)
    positions = response.get("position", [])
    if not isinstance(positions, list) or any(
      not matches(p["positionStatus"], 1, "POSITION_STATUS_OPEN") for p in positions
    ):
      raise Unavailable("Invalid open position snapshot")
    return positions

  @contextmanager
  def _snapshot(self):
    """A failed preflight read must reach the pipeline as NOT_SENT."""
    with self._session:
      try:
        yield self._require()
      except _ERRORS as exc:
        raise PositionsUnavailableError("Cannot confirm cTrader snapshot") from exc

  def get_account(self):
    with self._snapshot():
      trader = self._trader()
      self._can_trade = _allowed(trader)
      positions = self._positions()
      pnl = self._call(2187)
      entries = pnl.get("positionUnrealizedPnL", [])
      if len(entries) != len(positions) or {int(p["positionId"]) for p in entries} != {
        int(p["positionId"]) for p in positions
      }:
        raise Unavailable("Inconsistent equity snapshot")
      balance = money(trader, "balance")
      equity = balance + sum(
        money(
          {"moneyDigits": pnl["moneyDigits"], "net": item["netUnrealizedPnL"]}, "net"
        )
        for item in entries
      )
      if not math.isfinite(equity) or equity <= 0:
        raise Unavailable("Unusable equity")
      used = sum(money(p, "usedMargin") for p in positions)
      return {
        "balance": balance,
        "equity": equity,
        "margin_free": equity - used,
        "leverage": int(trader.get("leverageInCents", 0)) / 100,
        "hedged": matches(trader.get("accountType"), 0, "HEDGED"),
      }

  def get_account_footer(self):
    return f"\n<b>cTrader demo</b> · {self.config.login}"

  def ftmo_snapshot(self, day, now, symbol):
    from worker.gateways.forex.ctrader.ftmo import snapshot

    with self._snapshot() as symbols:
      return snapshot(self, symbols, day, now)

  def stop_loss_amount(self, symbol, side, volume, reference, stop):
    spec = self.get_symbol_spec(symbol)
    return abs(reference - stop) / spec.tick_size * spec.tick_value * volume

  def is_ready(self):
    return self.is_connected() and self._can_trade

  def resolve_symbol(self, base_symbol):
    return canonical(base_symbol)

  def get_symbol_spec(self, symbol):
    with self._snapshot() as symbols:
      return symbols.spec(symbol)

  def get_volume_spec(self, symbol):
    with self._snapshot() as symbols:
      return symbols.spec(symbol, volume_only=True)

  def get_tick(self, symbol):
    with self._session:
      try:
        symbols = self._require()
        return symbols.tick(symbols.symbol_id(symbol))
      except _ERRORS:
        return None

  def calc_margin(self, symbol, side, volume, price):
    with self._snapshot() as symbols:
      raw = units(volume, symbols.raw(symbol))
      reply = self._call(2139, symbolId=symbols.symbol_id(symbol), volume=[raw])
      (margin,) = reply["margin"]
      if int(margin["volume"]) != raw:
        raise Unavailable("Mismatched margin estimate")
      amount = money(
        {**margin, "moneyDigits": reply.get("moneyDigits", 2)},
        "buyMargin" if side == SIDE_LONG else "sellMargin",
      )
      if amount <= 0:
        raise Unavailable("Invalid margin estimate")
      return amount

  def get_positions(self, symbol=None):
    with self._session:
      try:
        symbols = self._require()
        if symbol is not None:
          symbols.symbol_id(symbol)
        positions = [symbols.position(p) for p in self._positions()]
        self._require()
        return [p for p in positions if symbol is None or p.symbol == canonical(symbol)]
      except _ERRORS as exc:
        raise PositionsUnavailableError("Cannot confirm cTrader positions") from exc

  def _order(self, symbols, symbol, side, volume, price, sl, tp, magic, comment):
    spec = symbols.raw(symbol)
    symbol_id = symbols.symbol_id(symbol)
    if (
      not self._can_trade
      or not _allowed(self._trader())
      or not symbols.by_id[symbol_id].get("enabled")
      or not tradable(spec, side)
      or not sl
      or not magic
      or not 0 < sl
      or not 0 < price
    ):
      raise Refused("Entry not allowed")
    size = units(volume, spec)
    order = {
      "symbolId": symbol_id,
      "orderType": 1,
      "tradeSide": 1 if side == SIDE_LONG else 2,
      "volume": size,
      "label": f"qte:{magic}",
      "comment": comment,
      "clientOrderId": uuid4().hex,
    }
    for key, target, direction in (
      ("relativeStopLoss", sl, -1),
      ("relativeTakeProfit", tp, 1),
    ):
      if target is None:
        continue
      distance = (
        (Decimal(str(target)) - Decimal(str(price)))
        * direction
        * (1 if side == SIDE_LONG else -1)
      )
      if target <= 0 or round(distance * 100000) <= 0:
        raise Refused("Invalid protection")
      order[key] = round(distance * 100000)
    return order

  def _confirmed_entry(self, pos, sl, tp):
    if pos.sl != sl or (tp is not None and pos.tp != tp):
      try:
        amended = self._amend(pos.ticket, sl, tp)
        pos.sl = float(amended["stopLoss"])
        pos.tp = float(amended.get("takeProfit", 0))
      except _ERRORS:
        # The fill is already real. Never turn an amend failure into a failed entry.
        self._log.critical(
          "Could not confirm exact protection on position %s. Check server stops.",
          pos.ticket,
        )
    if not pos.sl:
      self._log.critical("No stop confirmed on position %s", pos.ticket)
    return TradeResult.ok(
      ticket=str(pos.ticket),
      price=pos.price_open,
      volume=pos.volume,
      sl=pos.sl or None,
      tp=pos.tp or None,
    )

  def place_order(self, symbol, side, volume, price, sl, tp, magic, comment):
    with self._session:
      sent = False
      try:
        symbols = self._require()
        order = self._order(
          symbols, symbol, side, volume, price, sl, tp, magic, comment
        )
        self._require()
        sent = True
        event = self._call(NEW_ORDER, **order)
        pos = symbols.position(event["position"])
        if (
          pos.magic != magic
          or pos.side != side
          or pos.symbol != canonical(symbol)
          or not math.isclose(pos.volume, volume)
          or not matches(event["position"]["positionStatus"], 1, "POSITION_STATUS_OPEN")
        ):
          return _unknown()
        return self._confirmed_entry(pos, sl, tp)
      except Refused:
        return TradeResult.fail("cTrader entry refused")
      except _ERRORS:
        return (
          _unknown()
          if sent
          else TradeResult.fail(
            "No reliable cTrader entry data", failure=TradeFailureEnum.NOT_SENT
          )
        )

  def close_position(self, position, volume=None, comment="Close"):
    with self._session:
      sent = False
      try:
        spec = self._require().raw(position.symbol)
        lots = position.volume if volume is None else volume
        if not 0 < lots <= position.volume:
          raise Refused("Invalid close size")
        raw = units(lots, spec)
        sent = True
        event = self._call(CLOSE, positionId=position.ticket, volume=raw)
        remaining = event["position"]
        if int(remaining["positionId"]) != position.ticket:
          return _unknown()
        full = math.isclose(lots, position.volume)
        if full and not matches(
          remaining["positionStatus"], 2, "POSITION_STATUS_CLOSED"
        ):
          return _unknown()
        if not full and (
          not matches(remaining["positionStatus"], 1, "POSITION_STATUS_OPEN")
          or int(remaining["tradeData"]["volume"]) != units(position.volume, spec) - raw
        ):
          return _unknown()
        deals = {
          int(e["deal"]["dealId"]): e["deal"]
          for e in [*event.get("_partial_fills", []), event]
        }
        if (
          any(int(d["positionId"]) != position.ticket for d in deals.values())
          or sum(int(d["filledVolume"]) for d in deals.values()) != raw
        ):
          return _unknown()
        profits = [close_profit(d) for d in deals.values()]
        return TradeResult.ok(
          ticket=str(position.ticket),
          volume=lots,
          price=sum(
            int(d["filledVolume"]) * float(d["executionPrice"]) for d in deals.values()
          )
          / raw,
          profit=None if None in profits else sum(profits),
        )
      except Refused:
        return TradeResult.fail("cTrader close refused")
      except _ERRORS:
        return (
          _unknown()
          if sent
          else TradeResult.fail(
            "Cannot verify close size", failure=TradeFailureEnum.NOT_SENT
          )
        )

  def _amend(self, ticket, sl, tp):
    changes = {"positionId": ticket, "stopLoss": sl}
    if tp:
      changes["takeProfit"] = tp
    pos = self._call(AMEND, **changes)["position"]
    if (
      int(pos["positionId"]) != ticket
      or float(pos["stopLoss"]) != sl
      or (tp and float(pos["takeProfit"]) != tp)
    ):
      raise Unavailable("Protection not confirmed")
    return pos

  def modify_sl(self, position, new_sl):
    with self._session:
      try:
        self._require()
        self._amend(position.ticket, new_sl, position.tp)
        return TradeResult.ok(ticket=str(position.ticket), new_sl=new_sl)
      except Refused:
        return TradeResult.fail("cTrader stop update refused")
      except _ERRORS:
        return _unknown()

  def get_position_realized_pnl(self, position_ticket):
    with self._session:
      self._require()
      reply = self._call(2179, positionId=int(position_ticket))
      profits = [
        close_profit(d) for d in reply.get("deal", []) if d.get("closePositionDetail")
      ]
      if not profits or reply.get("hasMore") or None in profits:
        return None
      return sum(profits)

  def create_close_detection_job(
    self, magic_numbers, db_service, notifier, weekend_trading=False
  ):
    from worker.gateways.forex.ctrader.events import CloseJob

    return CloseJob(
      self._closes, magic_numbers, db_service, notifier, self.get_volume_spec
    )
