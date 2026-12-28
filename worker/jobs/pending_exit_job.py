"""
worker/jobs/pending_exit_job.py
───────────────────────────────
Daemon thread that comes back to the exits still waiting in ``pending_exits``
(see :mod:`worker.gateways.pending_exits`).

It polls instead of being woken by a reconnect, because the health thread, the
listener and a restart can each bring the platform back, and a market may have no
connection state at all. With nothing waiting, a poll is one SQLite read.
"""

from __future__ import annotations

import threading
from typing import Callable, Optional

from worker.logger import get_logger

log = get_logger("worker.jobs.pending_exit_job")

_POLL_INTERVAL = 5  # seconds


class PendingExitJob:
  """Calls *replay* every few seconds until *stop_event* is set."""

  def __init__(
    self, replay: Callable[[], None], poll_interval: Optional[float] = None
  ) -> None:
    self._replay = replay
    self._poll_interval = _POLL_INTERVAL if poll_interval is None else poll_interval

  def start(self, stop_event) -> threading.Thread:
    thread = threading.Thread(
      target=self._run, args=(stop_event,), name="pending-exits", daemon=True
    )
    thread.start()
    log.info("[PendingExits] Started (poll_interval=%ss)", self._poll_interval)
    return thread

  def _run(self, stop_event) -> None:
    while not stop_event.is_set():
      try:
        self._replay()
      except Exception as exc:
        log.exception("[PendingExits] Run failed: %s", exc)
      stop_event.wait(self._poll_interval)
