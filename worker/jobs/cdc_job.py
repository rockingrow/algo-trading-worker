"""
worker/jobs/position_cdc_job.py
────────────────────────────────────
Background polling thread that implements Change Data Capture on the SQLite
`positions` table. Watches for rows whose `sync_status` is PENDING (either
freshly inserted or just updated), publishes a PositionEvent to the NATS TRADE
subject, and marks the row as PUBLISHED. Update detection is row-scoped via
`sync_status`, so polling cost stays O(pending) instead of O(table).

Delivery is at-least-once, and both halves of that are enforced here:

* a row is marked only after the NATS server confirmed the publish
  (``publish_confirmed``), so a send that fails, or a process that stops with the
  message still queued, leaves the row PENDING for the next poll;
* the mark is conditional on the row's ``sync_version`` — the counter every state
  change bumps — so a change written between the read and the mark keeps the row
  PENDING and is published too. (``updated_at`` was compared before, but it has
  one-second resolution and missed a change landing in the same second.)
"""

from __future__ import annotations

import json
import threading
from typing import Any, Callable, Dict, Optional

from worker.interfaces.db_protocol import PositionSyncStoreProtocol
from worker.interfaces.publisher_protocol import MessagePublisherProtocol
from worker.logger import get_logger
from worker.schemas.nats_schema import NatsSubjectEnum
from worker.schemas.position_schema import PositionEvent, PositionEventType

log = get_logger("worker.jobs.position_cdc_job")

_POLL_INTERVAL = 2  # seconds

# Persist the next check with the position. A restart must neither forget a
# late deal nor republish a close with unknown PnL on every poll.
_NEXT_CHECK = {
  "PENDING": "PNL_RETRY",
  "PNL_RETRY": "PNL_RECHECK",
  "PNL_RECHECK": "PNL_FINAL",
  "PNL_FINAL": "PUBLISHED",
}

# Position-row columns that map 1-to-1 to PositionEvent fields.
_EVENT_FIELDS = {
  "id",
  "ref_source_id",
  "ref_id",
  "strategy",
  "symbol",
  "action",
  "volume",
  "opened_price",
  "closed_price",
  "status",
  "gateway_return_code",
  "comment",
  "message",
  "strategy_code",
  "created_at",
  "updated_at",
  "sync_status",
  "sync_time",
}


class PositionCDC:
  """Daemon thread that implements Change Data Capture on the SQLite positions table.

  Polls for rows with sync_status=PENDING, publishes a PositionEvent to the
  NATS TRADE subject, then marks the row as PUBLISHED. Provides at-least-once
  delivery semantics; the broker handler is expected to be idempotent.
  """

  def __init__(
    self,
    account_id: str,
    publisher: MessagePublisherProtocol,
    db_service: PositionSyncStoreProtocol,
    account_info_fn: Optional[Callable[[], Optional[Dict[str, Any]]]] = None,
    poll_interval: int = _POLL_INTERVAL,
    account_name: Optional[str] = None,
    market_type: Optional[str] = None,
    gateway: Optional[str] = None,
    strategy_magic_map: Optional[Dict[str, int]] = None,
    closed_pnl_fn: Optional[Callable[[str], Optional[float]]] = None,
  ) -> None:
    self._closed_pnl_fn = closed_pnl_fn
    self._account_id = account_id
    self._account_name = account_name
    self._market_type = market_type
    self._gateway = gateway or ""
    self._publisher = publisher
    self._db = db_service
    self._account_info_fn = account_info_fn
    self._poll_interval = poll_interval
    # The live dict, not a copy: the broker may change it while this job runs.
    self._strategy_magic_map: Dict[str, int] = (
      {} if strategy_magic_map is None else strategy_magic_map
    )
    self._stop_event = threading.Event()
    self._thread: threading.Thread | None = None
    # Whether the last publish failed — the outage is logged once rather than on
    # every poll while NATS stays down.
    self._publish_failing = False

  def _magic_for(self, strategy: Optional[str]) -> Optional[int]:
    if not strategy:
      return None
    return self._strategy_magic_map.get(strategy)

  def start(self, stop_event=None) -> None:
    if stop_event is not None:
      self._stop_event = stop_event
    self._thread = threading.Thread(
      target=self._run,
      name="position-cdc",
      daemon=True,
    )
    self._thread.start()
    log.info("[PositionCDC] Started (poll_interval=%ds)", self._poll_interval)

  def stop(self) -> None:
    self._stop_event.set()

  def _run(self) -> None:
    while not self._stop_event.is_set():
      try:
        self._poll()
      except Exception as exc:
        log.exception("[PositionCDC] Unexpected error during poll: %s", exc)
      self._stop_event.wait(self._poll_interval)

  def _position_result(self, row: Dict[str, Any]) -> tuple[Optional[float], str]:
    if (
      not self._closed_pnl_fn
      or not row.get("ref_source_id")
      or row.get("status")
      not in {"TP", "TP2", "SL", "R_SL", "FLATTED", "TERMINAL_CLOSED", "FORCED_CLOSED"}
    ):
      return None, "PUBLISHED"
    try:
      realized = self._closed_pnl_fn(row["ref_source_id"])
    except Exception:
      log.warning("Position history unavailable for TRADE", exc_info=True)
      realized = None
    if realized is None:
      return None, _NEXT_CHECK[row["sync_status"]]
    return realized, "PUBLISHED"

  def _advance(self, row: Dict[str, Any], following: str) -> None:
    marked = self._db.mark_position_synced(
      row["id"],
      row.get("sync_version", 0),
      current=row["sync_status"],
      following=following,
    )
    if not marked:
      log.debug("Position changed during CDC poll, leaving its newer version pending")

  def _poll(self) -> None:
    rows = self._db.get_pending_sync_positions()
    if not rows:
      return
    account_snapshot = self._snapshot_account()
    for row in rows:
      realized, following = self._position_result(row)
      rechecking = row["sync_status"] != "PENDING"
      if rechecking and realized is None:
        self._advance(row, following)
        continue
      event_type = (
        PositionEventType.CREATED
        if row.get("sync_time") is None
        else PositionEventType.UPDATED
      )
      payload = {k: row[k] for k in _EVENT_FIELDS if k in row}
      # DB stores the raw signal JSON in "gateway_message"; PositionEvent calls it "message".
      gateway_msg = row.get("gateway_message")
      if gateway_msg is not None:
        payload["message"] = gateway_msg
      payload.update(self._extract_signal_fields(gateway_msg, row.get("status")))
      strategy_code = payload.get("strategy_code")
      if strategy_code is None:
        magic = self._magic_for(row.get("strategy"))
        payload["strategy_code"] = str(magic) if magic is not None else None
      else:
        payload["strategy_code"] = str(strategy_code)
      # A later balance can include other trades. Preserve the original snapshot.
      if not rechecking:
        payload.update(account_snapshot)
      payload["sync_status"] = "PENDING"
      payload["realized_pnl"] = realized
      event = PositionEvent(
        event=event_type,
        account_id=self._account_id,
        account_name=self._account_name,
        market=self._market_type,
        gateway=self._gateway,
        **payload,
      )
      event_json = event.model_dump_json()
      log.info(
        "[PositionCDC] Publishing TRADE event | event=%s status=%s source_ticket=%s\n%s",
        event_type.value,
        row.get("status"),
        row.get("ref_source_id"),
        event_json,
      )
      try:
        self._publisher.publish_confirmed(NatsSubjectEnum.TRADE, event_json)
      except Exception as exc:
        # Not confirmed: leave this row — and every later one, so a position's
        # events keep their order — PENDING for the next poll.
        if not self._publish_failing:
          log.error(
            "[PositionCDC] Publish of row id=%s not confirmed (%s) — rows left "
            "PENDING, retrying every %ds.",
            row["id"],
            exc,
            self._poll_interval,
          )
        self._publish_failing = True
        return
      if self._publish_failing:
        log.info("[PositionCDC] Publishing recovered.")
        self._publish_failing = False
      # Publish-then-mark gives at-least-once delivery; the broker handler is
      # idempotent (upsert by market + gateway + account_id + ticket).
      self._advance(row, following)

  def _snapshot_account(self) -> Dict[str, Any]:
    if self._account_info_fn is None:
      return {}
    try:
      info = self._account_info_fn()
    except Exception as exc:
      log.warning("[PositionCDC] account_info_fn failed: %s", exc)
      return {}
    if not info:
      return {}
    snapshot: Dict[str, Any] = {}
    if info.get("leverage") is not None:
      snapshot["account_leverage"] = int(info["leverage"])
    if info.get("balance") is not None:
      snapshot["account_balance"] = float(info["balance"])
    return snapshot

  @staticmethod
  def _extract_signal_fields(
    message: Optional[str], status: Optional[str] = None
  ) -> Dict[str, Any]:
    """Parse the original signal JSON stored in positions.message and pull out
    the fields the broker needs to create a Trade row."""
    if not message:
      return {}
    try:
      data = json.loads(message)
    except (json.JSONDecodeError, TypeError):
      return {}
    extracted: Dict[str, Any] = {}
    # Terminal, admin and reconciliation closes can retain the previous TP1
    # message for its cycle id and levels. Its trigger did not close the rest.
    expected = "FLAT" if status == "FLATTED" else status
    if expected and data.get("action") == expected and data.get("exit_reason"):
      extracted["exit_reason"] = data["exit_reason"]
    for key in ("signal_id", "signal_uxid", "sl", "tp1", "tp2", "tp"):
      if data.get(key) is not None:
        extracted[key] = data[key]
    if data.get("risk_percent") is not None:
      extracted["risk_percent"] = data["risk_percent"]
    return extracted
