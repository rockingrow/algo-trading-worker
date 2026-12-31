"""Translate integer hundredths of units and streamed prices to FOREX lots.

Keep raw symbol metadata for exits. Only sizing depends on conversion quotes.
"""

import math
import threading
import time
from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from worker.gateways.forex.base import (
  SIDE_LONG,
  SIDE_SHORT,
  PlatformPosition,
  SymbolSpec,
  Tick,
)
from worker.gateways.forex.ctrader.client import Unavailable, matches


def money(data, key):
  digits = int(data.get("moneyDigits", 2))
  if not 0 <= digits <= 12:
    raise ValueError("Invalid money scale")
  return int(data[key]) / 10**digits


def close_profit(deal):
  detail = deal.get("closePositionDetail")
  if not detail:
    return None
  return sum(money(detail, key) for key in ("grossProfit", "swap", "commission")) - abs(
    money(detail, "pnlConversionFee") if "pnlConversionFee" in detail else 0
  )


def units(volume, spec):
  raw = Decimal(str(volume)) * int(spec["lotSize"])
  rounded = round(raw)
  if (
    abs(raw - rounded) > Decimal("0.000001")
    or not 0 < rounded <= int(spec["maxVolume"])
    or rounded < int(spec["minVolume"])
    or rounded % int(spec["stepVolume"])
  ):
    raise ValueError("Invalid volume or step")
  return rounded


def tradable(spec, side):
  if side not in (SIDE_LONG, SIDE_SHORT) or not matches(
    spec.get("tradingMode", 0), 0, "ENABLED"
  ):
    return False
  if side == SIDE_SHORT and spec.get("enableShortSelling") is not True:
    return False
  for holiday in spec.get("holiday", []):
    local = datetime.now(ZoneInfo(holiday["scheduleTimeZone"]))
    day = date(1970, 1, 1) + timedelta(days=int(holiday["holidayDate"]))
    if day == local.date() or (
      holiday["isRecurring"] and (day.month, day.day) == (local.month, local.day)
    ):
      if (
        int(holiday.get("startSecond", 0))
        <= local.hour * 3600 + local.minute * 60 + local.second
        < int(holiday.get("endSecond", 86400))
      ):
        return False
  return True


def canonical(name):
  return name.replace("/", "").upper()


class Symbols:
  def __init__(self, request, listing, deposit):
    self._request = request
    self.deposit = int(deposit)
    self.by_id = {int(s["symbolId"]): s for s in listing if s.get("symbolName")}
    self.by_name = {}
    for symbol_id, symbol in self.by_id.items():
      name = canonical(symbol["symbolName"])
      # An ambiguous symbol must never be selected by server ordering.
      self.by_name[name] = None if name in self.by_name else symbol_id
    self._specs = {}
    self._quotes = {}
    self._subscribed = set()
    self._changed = threading.Condition()

  def symbol_id(self, name):
    symbol_id = self.by_name.get(canonical(name))
    if symbol_id is None:
      raise Unavailable("Unknown or ambiguous cTrader symbol")
    return symbol_id

  def raw(self, name):
    symbol_id = self.symbol_id(name)
    if symbol_id not in self._specs:
      (spec,) = self._request(2116, symbolId=[symbol_id])["symbol"]
      if int(spec["symbolId"]) != symbol_id or int(spec["lotSize"]) <= 0:
        raise Unavailable("Invalid cTrader symbol details")
      self._specs[symbol_id] = spec
    return self._specs[symbol_id]

  def spot(self, data):
    symbol_id = int(data["symbolId"])
    with self._changed:
      quote = self._quotes.setdefault(symbol_id, {})
      stamp = int(data.get("timestamp", 0)) / 1000
      for key in ("bid", "ask"):
        if key in data and stamp >= quote.get(key, (0, 0))[1]:
          quote[key] = (int(data[key]) / 100000, stamp)
      self._changed.notify_all()

  def tick(self, symbol_id):
    if symbol_id not in self._subscribed:
      self._request(2127, symbolId=[symbol_id], subscribeToSpotTimestamp=True)
      self._subscribed.add(symbol_id)
    with self._changed:

      def fresh():
        quote = self._quotes.get(symbol_id, {})
        return all(
          key in quote and -3 <= time.time() - quote[key][1] <= 15
          for key in ("bid", "ask")
        )

      if not self._changed.wait_for(fresh, timeout=2):
        raise Unavailable("No fresh two-sided quote")
      quote = self._quotes[symbol_id]
      bid, ask = quote["bid"][0], quote["ask"][0]
      if not 0 < bid <= ask:
        raise Unavailable("Invalid quote")
      return Tick(bid=bid, ask=ask)

  def _loss_rate(self, asset):
    if asset == self.deposit:
      return 1.0
    chain = self._request(2118, firstAssetId=asset, lastAssetId=self.deposit)
    rate = 1.0
    for pair in chain["symbol"]:
      tick = self.tick(int(pair["symbolId"]))
      base, quote = int(pair["baseAssetId"]), int(pair["quoteAssetId"])
      # A loss is a liability in the quote currency. Price the cost to buy it.
      if base == asset:
        rate *= tick.ask
        asset = quote
      elif quote == asset:
        rate /= tick.bid
        asset = base
      else:
        raise Unavailable("Discontinuous currency conversion")
    if asset != self.deposit or not math.isfinite(rate) or rate <= 0:
      raise Unavailable("Missing currency conversion")
    return rate

  def spec(self, name, *, volume_only=False):
    raw = self.raw(name)
    info = self.by_id[self.symbol_id(name)]
    digits = int(raw["digits"])
    if not volume_only and (
      not 0 <= digits <= 5
      or not matches(raw.get("distanceSetIn", 1), 1, "SYMBOL_DISTANCE_IN_POINTS")
    ):
      raise Unavailable("Unsupported price precision or percentage stops")
    point = 10.0**-digits
    lot = int(raw["lotSize"])
    low, high, step = (
      int(raw[k]) / lot for k in ("minVolume", "maxVolume", "stepVolume")
    )
    if not 0 < step <= low <= high:
      raise Unavailable("Invalid volume specification")
    rate = 0 if volume_only else self._loss_rate(int(info["quoteAssetId"]))
    return SymbolSpec(
      resolved_name=name,
      point=point,
      digits=digits,
      volume_min=low,
      volume_step=step,
      volume_max=high,
      tick_value=point * lot / 100 * rate,
      tick_size=point,
      contract_size=lot / 100,
      stops_level=max(int(raw.get("slDistance", 0)), int(raw.get("tpDistance", 0))),
    )

  def position(self, data):
    trade = data["tradeData"]
    name = canonical(self.by_id[int(trade["symbolId"])]["symbolName"])
    label = trade.get("label", "")
    raw_magic = label.removeprefix("qte:")
    magic = (
      int(raw_magic) if label.startswith("qte:") and raw_magic.isdecimal() else None
    )
    side = trade["tradeSide"]
    if not (matches(side, 1, "BUY") or matches(side, 2, "SELL")):
      raise Unavailable("Unknown position side")
    return PlatformPosition(
      ticket=int(data["positionId"]),
      magic=magic,
      side=SIDE_LONG if matches(side, 1, "BUY") else SIDE_SHORT,
      volume=int(trade["volume"]) / int(self.raw(name)["lotSize"]),
      price_open=float(data["price"]),
      sl=float(data.get("stopLoss", 0)),
      tp=float(data.get("takeProfit", 0)),
      symbol=name,
      signal_uxid=trade.get("comment") or None,
    )
