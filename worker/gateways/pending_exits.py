"""
worker/gateways/pending_exits.py
────────────────────────────────
Exits that must not be lost, for
:class:`~worker.gateways.processor.BaseSignalProcessor`.

A strategy sends each exit once and from then on takes the position for closed.
An exit the platform could not carry out would leave that position to its resting
stop alone, so every exit of a tracked position is written to ``pending_exits``
before it is tried and stays there until it is settled: carried out, or its
position is gone. What is left over runs when the platform is back, also after a
restart (:class:`~worker.jobs.pending_exit_job.PendingExitJob`).

There is no age limit. A late exit is still what the strategy wants, and it
cannot hit anything else, because it is bound to the ``positions`` row that was
open when it arrived. That a stale signal the *broker* replays is dropped after a
minute is a different case: nothing ties that one to a position.

The two kinds of exit differ once they were sent:

* a **full close** may be repeated. It closes what is left, and nothing if
  nothing is. So it is retried, ever less often, until the position is closed.
* **TP1** may not: each one takes another part off the position. It is sent once.
"""

from __future__ import annotations

from typing import Callable, Optional

from worker.db.errors import PositionStoreUnavailableError
from worker.logger import get_logger
from worker.schemas.signal_schema import SignalActionEnum, SignalSchema
from worker.schemas.trade_result import TradeFailureEnum, is_no_position

# Same logger as the processor: these methods are part of its pipeline,
# and operators filter its log lines by this one name.
log = get_logger("worker.gateways.processor")

# Pause after each failed attempt at a full close. It starts short for a refusal
# that passes, and ends long enough for a market that is closed for hours.
_RETRY_PAUSE = (15, 30, 60, 120, 240, 480, 600)  # seconds
# Pause after the platform could not even say what is open. Every such read may
# last until its timeout, with the pipeline lock held and live signals queueing.
_UNANSWERED_PAUSE = 30  # seconds

NOT_CONNECTED = "the trading platform is not connected"


class PendingExitsMixin:
  """Stores, runs and settles exits. All of it runs under the pipeline lock."""

  def _process_exit(self, signal: SignalSchema, connected: Callable[[], bool]) -> None:
    """Take in an exit: store it first, then try it.

    *connected* says whether the platform can be used, and may try to reconnect.
    """
    not_kept = "no open position is tracked for it"
    arriving = None
    try:
      if self._signals_blocked and not self._closes_tracked_position(signal):
        # Only when the store did not answer the gate, which let the exit pass.
        self._log_blocked(signal)
        return
      position = self.handler.tracked_position(signal)
      if position is not None:
        arriving = self.ctx.db_service.add_pending_exit(
          position_id=position["id"],
          market_type=self._market_type,
          signal_id=signal.signal_id or None,
          signal=signal.model_dump_json(),
        )
    except PositionStoreUnavailableError as exc:
      log.error(
        "[%s Process] Exit could not be stored, trying it once | %s | %s | %s",
        self.name,
        signal.symbol,
        signal.action.value,
        exc,
      )
      position = None
      not_kept = "the database could not store it"

    if position is not None:
      connected()
      self._run_pending_exits(position["id"], arriving)
      return
    if connected():
      attempt_id, result = self._execute_recorded(signal)
      self._report_outcome(signal, result, attempt_id)
      return
    reason = f"{NOT_CONNECTED}, and {not_kept}"
    self._record_attempt_outcome(signal, self._not_executed(signal, reason), None)
    self._notify_exit(
      signal, "Exit Not Executed", f"{reason}. If a position is open, close it by hand."
    )

  def _replay_pending_exits(self) -> None:
    """Run what is waiting. Called by the job, from its own thread."""
    if not self.ctx.db_service.get_pending_exits(self._market_type):
      return
    with self._pipeline_lock:
      self._run_pending_exits()

  def _run_pending_exits(
    self, position_id: Optional[int] = None, arriving: Optional[int] = None
  ) -> None:
    """Try the waiting exits in the order they arrived.

    One that keeps waiting holds back the later ones of its position. With
    *position_id* only that position's exits run, and at once: a new exit has
    arrived for it, so a pause between two attempts is cut short. *arriving* is
    the row of that new exit; every other one is late.
    """
    held_back: set = set()
    try:
      for row in self.ctx.db_service.get_pending_exits(self._market_type):
        position = row["position_id"]
        if position in held_back or position_id not in (None, position):
          continue
        try:
          settled = self._settle_exit(
            row, at_once=position_id is not None, late=row["id"] != arriving
          )
        except PositionStoreUnavailableError:
          raise
        except Exception:
          # One exit that cannot be handled must not keep the others waiting.
          log.exception(
            "[%s Process] Waiting exit id=%s could not be run", self.name, row["id"]
          )
          settled = False
        if not settled:
          held_back.add(position)
    except PositionStoreUnavailableError as exc:
      # Nothing was forgotten: the job comes back to them.
      log.error("[%s Process] Waiting exits not run: %s", self.name, exc)

  def _settle_exit(self, row: dict, *, at_once: bool, late: bool) -> bool:
    """Try one waiting exit. True when it is settled and off the table."""
    signal = SignalSchema.model_validate_json(row["signal"])
    if self._already_attempted(signal):
      self.ctx.db_service.delete_pending_exit(row["id"])
      return True
    position = self.handler.tracked_position(signal)
    if position is None or position["id"] != row["position_id"]:
      return self._drop_exit(row, signal, "Exit Not Needed", "Its position is closed.")
    is_tp1 = signal.action == SignalActionEnum.TP1
    if is_tp1 and row["attempts"]:
      return self._drop_exit(
        row,
        signal,
        "TP1 Outcome Unknown",
        "The worker stopped while it was being sent. It is not sent again, because "
        "that could close a second part. Check the position.",
      )
    if not self._is_connected():
      return self._keep_waiting(row, signal, NOT_CONNECTED)
    if not (at_once or row["due"]):
      return False

    if is_tp1 or late:
      # For TP1 this finds out that the platform does not answer before the only
      # attempt is spent. For a late exit it finds a position that was closed
      # meanwhile, by the platform or by a send the worker died in; without it a
      # FLAT would go on to close whatever else is open on the symbol.
      try:
        live = self.handler.position_is_live(signal, position)
      except Exception as exc:
        log.warning("[%s Process] Open positions unreadable: %s", self.name, exc)
        return self._postpone(row, signal, "the platform does not answer")
      if late and not live:
        return self._drop_exit(
          row,
          signal,
          "Exit Not Needed",
          "Its position is no longer open on the platform.",
        )

    return self._attempt_exit(row, signal, repeatable=not is_tp1)

  def _attempt_exit(self, row: dict, signal: SignalSchema, *, repeatable: bool) -> bool:
    attempts = row["attempts"]
    self.ctx.db_service.begin_exit_attempt(
      row["id"], _RETRY_PAUSE[min(attempts, len(_RETRY_PAUSE) - 1)]
    )
    try:
      attempt_id, result = self._execute_recorded(signal)
      settled = bool(result.get("success")) or is_no_position(result)
      not_sent = result.get("failure") is TradeFailureEnum.NOT_SENT
      # The first refusal is news, the tenth is not. Each is on the audit log.
      self._report_outcome(
        signal,
        result,
        attempt_id,
        notify=settled or (attempts == 0 and not not_sent),
      )
      reason = result.get("comment") or "the platform refused it"
      if not_sent:
        return self._postpone(row, signal, reason)
    except Exception as exc:
      log.exception(
        "[%s Process] Exit failed | %s | %s",
        self.name,
        signal.symbol,
        signal.action.value,
      )
      settled, reason = False, str(exc) or type(exc).__name__
      if not repeatable:
        return self._drop_exit(
          row,
          signal,
          "TP1 Outcome Unknown",
          f"{reason}. It is not sent again, because that could close a second "
          "part. Check the position.",
        )
    if settled or not repeatable:
      self.ctx.db_service.delete_pending_exit(row["id"])
      return True
    return self._keep_waiting(row, signal, reason)

  def _postpone(self, row: dict, signal: SignalSchema, reason: str) -> bool:
    """Keep an exit of which nothing was sent. That is no attempt, so a TP1 still
    has its one."""
    self.ctx.db_service.postpone_exit(row["id"], _UNANSWERED_PAUSE, row["attempts"])
    return self._keep_waiting(row, signal, reason)

  def _keep_waiting(self, row: dict, signal: SignalSchema, reason: str) -> bool:
    """Leave the exit on the table, and say so the first time."""
    if row["waiting_reason"] is None:
      self.ctx.db_service.set_exit_waiting(row["id"], reason)
      self._notify_exit(
        signal,
        "Exit Waiting",
        f"{reason}. The position stays open; the worker keeps trying until it is "
        "closed, also after a restart.",
      )
    return False

  def _drop_exit(self, row: dict, signal: SignalSchema, title: str, why: str) -> bool:
    """Take an exit off the table without sending it."""
    self.ctx.db_service.delete_pending_exit(row["id"])
    self._notify_exit(signal, title, why)
    return True

  def _notify_exit(self, signal: SignalSchema, title: str, reason: str) -> None:
    log.warning(
      "[%s Process] %s | %s | %s | %s | signal_id=%s | %s",
      self.name,
      title,
      signal.symbol,
      signal.strategy,
      signal.action.value,
      signal.signal_id,
      reason,
    )
    self.ctx.notifier.send_message(
      self.presenter.exit_notice(signal, title, reason, self._current_footer())
    )
