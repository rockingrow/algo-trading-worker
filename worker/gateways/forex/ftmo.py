"""FTMO 2-Step Swing entry checks shared by both FOREX adapters.

Rebuild the Prague opening balance from server history on every check so a
restart cannot reset the loss allowance. Never size, amend or close an order.
"""

import logging
import math
import time
from dataclasses import dataclass
from datetime import datetime
from datetime import time as midnight
from zoneinfo import ZoneInfo

from worker.gateways.forex.base import SIDE_LONG, SIDE_SHORT, PlatformPosition

log = logging.getLogger(__name__)
PRAGUE = ZoneInfo("Europe/Prague")


@dataclass(frozen=True)
class Snapshot:
  balance: float
  equity: float
  opening_balance: float
  currency: str
  positions: list[PlatformPosition]


def start_of_day(now: float) -> int:
  date = datetime.fromtimestamp(now, PRAGUE).date()
  return int(datetime.combine(date, midnight.min, PRAGUE).timestamp())


def positive(value):
  if not math.isfinite(value) or value <= 0:
    raise ValueError("Missing or invalid price, balance or contract data")
  return value


def loss_at_stop(gateway, symbol, side, volume, reference, stop):
  if side not in (SIDE_LONG, SIDE_SHORT):
    raise ValueError("Unknown side")
  distance = (positive(reference) - positive(stop)) * (1 if side == SIDE_LONG else -1)
  if distance <= 0:
    raise ValueError("Stop is on the wrong side of the market")
  return positive(
    gateway.stop_loss_amount(symbol, side, positive(volume), reference, stop)
  )


def _quote(gateway, symbol, side, *, opening):
  tick = gateway.get_tick(symbol)
  if positive(tick.ask) < positive(tick.bid):
    raise ValueError("Crossed spread")
  # An existing long is marked at bid. A new long pays the ask.
  return tick.ask if (side == SIDE_LONG) == opening else tick.bid


class FtmoGuard:
  def __init__(self, config, gateway, db, clock=time.time):
    if config.prop_firm != "ftmo":
      raise ValueError("Unsupported firm")
    self._fixed = None if config.use_account_equity else positive(config.balance)
    self._order_limit = (
      None if config.use_account_equity else positive(config.order_loss_limit)
    )
    self._daily_percent = positive(config.max_daily_loss)
    self._total_floor = positive(config.total_equity_floor)
    self._entry_floor = positive(config.entry_equity_floor)
    self._currency = config.ftmo_currency
    self._gateway = gateway
    self._db = db
    self._clock = clock
    self._day = None
    self._opening = None

  def rejection(self, signal, symbol, side, volume, price, sl, *, final):
    if not signal.signal_id or not signal.signal_id.strip():
      return "FTMO requires a signal_id for deduplication."
    if not signal.sl or not sl:
      return "FTMO requires a protective stop."
    try:
      if not final and self._db.has_unsettled_entry("FOREX"):
        return "FTMO blocked until the previous entry outcome is reconciled."
      now = self._clock()
      day = start_of_day(now)
      snap = self._gateway.ftmo_snapshot(day, now, symbol)
      self._validate(snap, day)
      reason = self._limits(snap, symbol, side, volume, price, sl)
      end = self._clock()
      if start_of_day(end + 15) != day or not 0 <= end - now <= 15:
        return "FTMO snapshot expired during preflight."
      return reason
    except Exception as exc:
      # No fallback to a minimum lot, a local account balance or a previous day.
      log.error(
        "FTMO entry refused. Cannot verify account exposure (%s).", type(exc).__name__
      )
      return "FTMO cannot verify account, history, quotes or stops. Entry refused."

  def _validate(self, snap, day):
    positive(snap.balance)
    positive(snap.equity)
    positive(snap.opening_balance)
    if snap.currency != self._currency or not self._currency:
      raise ValueError("Account currency mismatch")
    if self._day == day and abs(snap.opening_balance - self._opening) > 0.00001:
      raise ValueError("Inconsistent daily history")
    if self._day is not None and day < self._day:
      raise ValueError("Clock moved backwards")
    self._day, self._opening = day, snap.opening_balance

  def _limits(self, snap, symbol, side, volume, price, sl):
    size = self._fixed if self._fixed is not None else snap.equity
    daily = positive(size * (self._daily_percent / 100))
    order_limit = self._order_limit or size * 0.01
    if snap.equity <= snap.opening_balance - daily:
      return f"FTMO Worker daily loss has reached {self._daily_percent:g}%."
    if snap.equity <= self._entry_floor:
      return "FTMO total loss reached 95% of the 10% allowance."
    if len(snap.positions) >= 200:
      return "FTMO position limit reached."
    running = 0.0
    for p in snap.positions:
      if not p.sl:
        return "FTMO cannot admit risk while a position has no stop."
      mark = _quote(self._gateway, p.symbol, p.side, opening=False)
      running += loss_at_stop(self._gateway, p.symbol, p.side, p.volume, mark, p.sl)

    current = _quote(self._gateway, symbol, side, opening=True)
    if (side == SIDE_LONG and current <= sl) or (side == SIDE_SHORT and current >= sl):
      return "FTMO market moved past the stop during preflight."
    adverse = max(price, current) if side == SIDE_LONG else min(price, current)
    new = loss_at_stop(self._gateway, symbol, side, volume, adverse, sl)
    if new >= order_limit or math.isclose(new, order_limit, rel_tol=1e-12):
      return "FTMO order risk must be strictly below the 1% stop limit."
    if new >= daily or math.isclose(new, daily, rel_tol=1e-12):
      return "FTMO stop loss reaches max_daily_loss."
    # Reserve for conversion on every loss. The extra buffer also covers some
    # slippage and commissions, but cannot guarantee fills through a gap.
    # Floating PnL is already in equity. Charge only mark-to-stop on open
    # positions. Never spend today's booked gain ahead of the next rollover.
    remaining = min(
      daily + (snap.equity - max(snap.opening_balance, snap.balance)),
      snap.equity - self._total_floor,
    )
    required = (running + new) * 1.007 + size * 0.003
    if required >= remaining or math.isclose(required, remaining, rel_tol=1e-12):
      return (
        f"FTMO insufficient remaining loss budget {remaining:.2f} {self._currency}. "
        f"Open stops {running:.2f}, new stop {new:.2f}, with reserves {required:.2f}."
      )
    return None
