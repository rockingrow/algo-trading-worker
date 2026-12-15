"""
worker/gateways/kill_switch.py
──────────────────────────────
Daily-loss kill switch: stop opening positions once the day has lost enough.

The baseline is the account equity at the first check of each UTC day, kept in
SQLite (``kill_switch_days``) so a restart neither forgets it nor re-opens a day
that already tripped. Equity includes floating P/L, so an open position bleeding
past the limit trips the switch before it is closed.

Trade-offs, deliberately:

* **Entries only.** A tripped switch rejects LONG/SHORT; exits, TP1 and FLAT
  still run, and nothing is closed on the operator's behalf — closing at the
  worst moment of the day is a decision, not a safety default.
* **Fail open on a missing quote.** When equity cannot be read the check is
  skipped and logged, the same choice the staleness guard makes: an exchange
  blip must not halt trading. A day that already tripped stays tripped without
  any equity read, because that state comes from the database alone.
* **Baseline at first use.** Losses taken before the first entry of the day are
  not counted, and a deposit or withdrawal moves equity like a profit or loss.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable, Optional

from worker.logger import get_logger

log = get_logger("worker.gateways.kill_switch")


def _float_setting(settings: dict, key: str) -> float:
  try:
    value = float(settings.get(key) or 0)
  except (TypeError, ValueError):
    return 0.0
  return max(value, 0.0)


class DailyLossKillSwitch:
  """Decides whether today's losses forbid a new entry."""

  def __init__(
    self,
    store,
    settings: dict,
    *,
    clock: Optional[Callable[[], datetime]] = None,
  ) -> None:
    self._store = store
    self._settings = settings
    self._clock = clock or (lambda: datetime.now(timezone.utc))

  @property
  def max_loss(self) -> float:
    return _float_setting(self._settings, "kill_switch_max_daily_loss")

  @property
  def max_loss_percent(self) -> float:
    return _float_setting(self._settings, "kill_switch_max_daily_loss_percent")

  @property
  def active(self) -> bool:
    """Enabled with at least one non-zero limit."""
    return bool(self._settings.get("kill_switch_enabled")) and (
      self.max_loss > 0 or self.max_loss_percent > 0
    )

  def _today(self) -> str:
    return self._clock().astimezone(timezone.utc).date().isoformat()

  def rejection(self, equity_reader: Callable[[], Optional[float]]) -> Optional[str]:
    """A reason string when today's loss limit has been reached, else ``None``.

    *equity_reader* is only called when the day has not tripped yet, so a
    tripped day costs one database read and no platform round trip.
    """
    if not self.active:
      return None

    day = self._today()
    row = self._store.get_day(day)
    if row is not None and row.get("tripped_at"):
      return self._tripped_message(day, row)

    equity = equity_reader()
    if equity is None:
      log.warning(
        "[KillSwitch] Account equity unavailable — daily-loss check skipped for "
        "this entry."
      )
      return None

    if row is None:
      row = self._store.ensure_baseline(day, equity)
      log.info("[KillSwitch] %s baseline equity recorded: %s", day, row["start_equity"])
    baseline = float(row["start_equity"])

    loss = baseline - equity
    limit = self._limit_hit(baseline, loss)
    if limit is None:
      return None

    self._store.mark_tripped(day, equity, limit)
    log.critical(
      "[KillSwitch] TRIPPED for %s: equity %.2f vs baseline %.2f (loss %.2f) — %s. "
      "New entries are rejected until the next UTC day.",
      day,
      equity,
      baseline,
      loss,
      limit,
    )
    return self._tripped_message(
      day, {"start_equity": baseline, "tripped_equity": equity, "tripped_reason": limit}
    )

  def _limit_hit(self, baseline: float, loss: float) -> Optional[str]:
    if loss <= 0:
      return None
    if self.max_loss > 0 and loss >= self.max_loss:
      return f"loss {loss:.2f} >= KILL_SWITCH_MAX_DAILY_LOSS {self.max_loss:g}"
    if self.max_loss_percent > 0 and baseline > 0:
      percent = loss / baseline * 100
      if percent >= self.max_loss_percent:
        return (
          f"loss {percent:.2f}% >= KILL_SWITCH_MAX_DAILY_LOSS_PERCENT "
          f"{self.max_loss_percent:g}%"
        )
    return None

  @staticmethod
  def _tripped_message(day: str, row: dict) -> str:
    return (
      f"Daily-loss kill switch tripped for {day} (UTC): "
      f"{row.get('tripped_reason') or 'limit reached'} "
      f"(baseline equity {row.get('start_equity')}, equity at trip "
      f"{row.get('tripped_equity')}). Entry not placed; entries resume on the next "
      f"UTC day."
    )
