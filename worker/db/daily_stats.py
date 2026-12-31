"""Accumulate tracked fills alongside their SQLite position transitions.

This is a report, never an input to entry authorization. Only booked PnL and
known execution prices belong here. A missing measurement invalidates its
daily total instead of silently reporting an estimate as a fill.
"""

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from worker.logger import get_logger

log = get_logger("worker.db.daily_stats")


@dataclass(frozen=True)
class ExitFill:
  price: float | None
  volume: float | None
  profit: float | None
  timestamp: float | None = None

  @classmethod
  def from_result(cls, result):
    if not result.get("success"):
      return cls(None, None, None)
    return cls(
      None if result.get("estimated_price") else result.get("price"),
      result.get("volume"),
      None if result.get("cumulative_profit") else result.get("profit"),
    )

  def multiple(self, row):
    entry, stop = row["opened_price"], row["initial_sl"]
    if (
      not all(
        v and math.isfinite(v) and v > 0
        for v in (entry, stop, self.price, self.volume, row["volume"])
      )
      or self.volume > row["volume"] + 1e-9
    ):
      return None
    sign = {"long": 1, "short": -1}.get(row["action"].lower())
    if not sign or sign * (entry - stop) <= 0:
      return None
    return (self.price - entry) / (entry - stop) * self.volume / row["volume"]


class DailyStats:
  def __init__(self, settings, clock=None):
    self.account_id = settings["account_id"]
    self.currency = settings["capital_currency"]
    self.fixed = None if settings.get("use_account_equity") else settings.get("balance")
    self.clock_offset = (
      (settings.get("ftmo_mt5_utc_offset_minutes") or 0) * 60
      if settings.get("forex_platform") == "MT5"
      else 0
    )
    self.zone = (
      ZoneInfo("Europe/Prague") if settings.get("prop_enabled") else timezone.utc
    )
    self._clock = clock or (lambda: datetime.now(timezone.utc).timestamp())

  def record(self, conn, *, base=None, row=None, fills=(), closed=False):
    # A reporting error must never undo the primary record of a live trade.
    try:
      conn.execute("SAVEPOINT daily_report")
      if row is None:
        self._add(conn, self.fixed or base, opened=1)
      else:
        fills = fills or (ExitFill(None, None, None),)
        for index, fill in enumerate(fills):
          self._add(
            conn,
            self.fixed or row["sizing_base"],
            fill=fill,
            closed=int(closed and index == len(fills) - 1),
            multiple=fill.multiple(row),
          )
      conn.execute("RELEASE daily_report")
    except Exception:
      if conn.in_transaction:
        conn.execute("ROLLBACK TO daily_report")
        conn.execute("RELEASE daily_report")
      log.exception("Daily statistics incomplete. Review position history.")

  def _add(self, conn, base, *, opened=0, closed=0, fill=None, multiple=0):
    stamp = fill.timestamp if fill is not None else None
    day = (
      datetime.fromtimestamp(
        stamp - self.clock_offset if stamp is not None else self._clock(), self.zone
      )
      .date()
      .isoformat()
    )
    profit = fill.profit if fill else 0
    known = profit is not None and math.isfinite(profit)
    gain = max(profit, 0) if known else None
    loss = max(-profit, 0) if known else None
    conn.execute(
      """INSERT INTO daily_stats(account_id, trading_day, currency, reference_balance)
         VALUES (?, ?, ?, ?) ON CONFLICT(account_id, trading_day) DO NOTHING""",
      (self.account_id, day, self.currency, base),
    )
    # SQLite evaluates every right-hand expression using the previous values.
    # NULL propagates for incomplete metrics across all later fills that day.
    conn.execute(
      """UPDATE daily_stats SET
          opened_count = opened_count + ?, closed_count = closed_count + ?,
          exit_count = exit_count + ?, gross_profit = gross_profit + ?,
          gross_loss = gross_loss + ?, net_pnl = net_pnl + ?, total_r = total_r + ?,
          total_loss_pct = (gross_loss + ?) * 100.0 / reference_balance,
          updated_at = CURRENT_TIMESTAMP
         WHERE account_id = ? AND trading_day = ?""",
      (
        opened,
        closed,
        int(fill is not None),
        gain,
        loss,
        profit if known else None,
        multiple,
        loss,
        self.account_id,
        day,
      ),
    )
