"""
worker/interfaces/db_protocol.py
────────────────────────────────
Segregated persistence interfaces.

The old single ``DBServiceProtocol`` forced every collaborator to depend on the
full database surface (positions *and* the notification outbox) even when it
only touched one of them. It is now split into role-specific protocols so each
client depends on the narrowest contract it needs (Interface Segregation):

  * :class:`PositionStoreProtocol`     — what ``SignalHandler`` needs.
  * :class:`PendingExitStoreProtocol`   — what the exit queue needs.
  * :class:`NotificationOutboxProtocol` — what the outbox enqueue path needs.
  * :class:`CycleRecordStoreProtocol`   — what the signal-cycle recorder writes.
  * :class:`CycleDispatchStoreProtocol` — what the cycle dispatcher drains.

``DBServiceProtocol`` is kept as the union for code that genuinely needs both.
"""

from typing import Any, Dict, Iterable, List, Optional, Protocol

from worker.db.daily_stats import ExitFill
from worker.schemas.cycle_schema import CycleStatusEnum
from worker.schemas.notification_schema import (
  NotificationChannelEnum,
  NotificationModeEnum,
  NotificationPlatformEnum,
)
from worker.schemas.position_schema import PositionStatusEnum


class PositionStoreProtocol(Protocol):
  """Position lookups + status updates used by SignalHandler and close jobs."""

  def has_unsettled_entry(self, market_type: str) -> bool: ...
  def get_open_positions_by_strategy(
    self, strategy: str, symbol: str, signal_uxid: Optional[str] = None
  ) -> List[Dict[str, Any]]: ...
  def get_open_positions_for_flat(
    self,
    strategy: Optional[str] = None,
    symbol: Optional[str] = None,
    ref_id: Optional[str] = None,
  ) -> List[Dict[str, Any]]: ...
  def update_position_status(
    self,
    ref_source_id: str,
    status: PositionStatusEnum,
    ref_id: Optional[str] = None,
    closed_price: Optional[float] = None,
    gateway_return_code: Optional[int] = None,
    comment: Optional[str] = None,
    message: Optional[str] = None,
    fills: tuple[ExitFill, ...] = (),
  ) -> bool: ...


class SignalAttemptStoreProtocol(Protocol):
  """The signal path's write-ahead attempt record and its dedup lookup.

  ``begin_signal_attempt`` runs before the broker call and raises if the attempt
  cannot be recorded; ``signal_exists`` raises when the lookup fails, so neither
  can be mistaken for "nothing was attempted"."""

  def begin_signal_attempt(self, **kwargs: Any) -> int: ...
  def finalize_signal_attempt(self, log_id: int, **kwargs: Any) -> bool: ...
  def signal_exists(
    self, signal_id: str, *, include_unsettled: bool = True
  ) -> bool: ...
  def stale_signal_attempts(
    self, older_than_seconds: int = 120
  ) -> List[Dict[str, Any]]: ...


class PendingExitStoreProtocol(Protocol):
  """Exits that wait for their position to be closed. Every method raises when
  the store cannot answer."""

  def add_pending_exit(
    self, *, position_id: int, market_type: str, signal_id: Optional[str], signal: str
  ) -> Optional[int]: ...
  def get_pending_exits(self, market_type: str) -> List[Dict[str, Any]]: ...
  def begin_exit_attempt(self, exit_id: int, retry_after: int) -> None: ...
  def postpone_exit(self, exit_id: int, retry_after: int, attempts: int) -> None: ...
  def set_exit_waiting(self, exit_id: int, reason: str) -> None: ...
  def delete_pending_exit(self, exit_id: int) -> None: ...


class PositionSyncStoreProtocol(Protocol):
  """Change-data-capture access used by PositionCDC."""

  def get_pending_sync_positions(self) -> List[Dict[str, Any]]: ...
  def mark_position_synced(self, position_id: int, sync_version: int) -> bool: ...


class TerminalCloseStoreProtocol(Protocol):
  """Position read + log + status update used by MT5EventJob."""

  def get_position(self, ref_source_id: str) -> Optional[Dict[str, Any]]: ...
  def update_position_status(
    self,
    ref_source_id: str,
    status: PositionStatusEnum,
    ref_id: Optional[str] = None,
    closed_price: Optional[float] = None,
    gateway_return_code: Optional[int] = None,
    comment: Optional[str] = None,
    message: Optional[str] = None,
    fills: tuple[ExitFill, ...] = (),
  ) -> bool: ...
  def log_position(
    self,
    strategy: str,
    ref_id: Optional[str],
    ref_source_id: Optional[str],
    symbol: str,
    action: str,
    volume: float,
    price: float,
    sl: Optional[float],
    tp1: Optional[float],
    gateway_return_code: int,
    comment: str = ...,
    message: Optional[str] = ...,
    author: str = ...,
  ) -> None: ...


class NotificationOutboxProtocol(Protocol):
  """Store-and-forward notification enqueue used by WorkerContext / NATS client."""

  def enqueue_notification(
    self,
    platform: NotificationPlatformEnum,
    channel: NotificationChannelEnum,
    message_text: str,
    category: Optional[str] = None,
    mode: NotificationModeEnum = NotificationModeEnum.VERBOSE,
  ) -> None: ...


class NotificationDispatchStoreProtocol(Protocol):
  """Outbox draining used by the NotificationJob dispatcher."""

  def get_due_notifications(self, limit: int = 20) -> List[Dict[str, Any]]: ...
  def claim_notification(
    self, notification_id: int, attempts: int, next_attempt_at: str
  ) -> bool: ...
  def delete_notification(self, notification_id: int) -> None: ...
  def mark_notification_failed(
    self, notification_id: int, error: str, next_attempt_at: str
  ) -> None: ...


class CycleRecordStoreProtocol(Protocol):
  """Cycle writes used by the signal-cycle recorder.

  ``append_event`` returns the cycle as it must now be rendered (``id``,
  ``revision``, ``events``, ``status``), or ``None`` when the write failed."""

  def append_cycle_event(
    self,
    *,
    strategy: str,
    signal_uxid: str,
    symbol: str,
    event: Dict[str, Any],
    status: Optional[CycleStatusEnum] = None,
  ) -> Optional[Dict[str, Any]]: ...
  def set_cycle_message_text(
    self, cycle_id: int, message_text: str, revision: int
  ) -> None: ...
  def ensure_cycle_chats(self, cycle_id: int, chat_ids: Iterable[str]) -> None: ...


class CycleDispatchStoreProtocol(Protocol):
  """Cycle delivery bookkeeping used by the CycleNotificationJob dispatcher."""

  def get_due_cycle_deliveries(self, limit: int = 20) -> List[Dict[str, Any]]: ...
  def mark_cycle_delivered(
    self, chat_row_id: int, message_id: Optional[str], revision: int
  ) -> None: ...
  def mark_cycle_delivery_failed(
    self, chat_row_id: int, error: str, next_attempt_at: str
  ) -> None: ...
  def clear_cycle_message_id(self, chat_row_id: int) -> None: ...


class DBServiceProtocol(PositionStoreProtocol, NotificationOutboxProtocol, Protocol):
  """Union interface for code that needs both position and outbox access."""
