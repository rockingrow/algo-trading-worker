"""
worker/db/repository.py
───────────────────────
SQLite persistence for positions, position logs, and the notification outbox.

The physical ``positions`` / ``position_logs`` columns are gateway-neutral
(``ref_id``, ``ref_source_id``, ``strategy_code``, ``gateway_return_code``,
``gateway_message`` — see :mod:`worker.db.schema`). Callers, the
``PositionEvent`` NATS contract, and the rest of the worker all speak these same
generic names, so there is no name translation here.

The one boundary concern this repository owns is id representation: ``ref_id`` /
``ref_source_id`` are stored as TEXT (so any gateway's id format fits) and
returned as strings; callers cast to their preferred numeric type as needed.

Four repositories live here, one per lifecycle:
:class:`PositionRepository` (trade state), :class:`PendingExitRepository` (exits
not carried out yet), :class:`NotificationOutboxRepository`
(send-once messages) and :class:`NotificationCycleRepository` (the one message
per trade that is edited in place as the trade progresses).
"""

import json
import sqlite3
from contextlib import contextmanager
from typing import Iterable, Iterator, Optional

from worker.db.connection import connect
from worker.db.daily_stats import DailyStats, ExitFill
from worker.db.errors import PositionStoreUnavailableError
from worker.logger import get_logger
from worker.schemas.cycle_schema import CycleStatusEnum, merge_status
from worker.schemas.job_schema import BLOCKING_ATTEMPT_OUTCOMES, AttemptOutcomeEnum
from worker.schemas.notification_schema import (
  NotificationChannelEnum,
  NotificationModeEnum,
  NotificationPlatformEnum,
)
from worker.schemas.position_schema import PositionStatusEnum

logger = get_logger("worker.db.repository")


class _SqliteRepository:
  """Shared connection handling for the repositories below.

  *db_file* is injectable so a repository can be pointed at a database without
  touching the global settings; ``None`` keeps the settings' file, resolved at
  connect time.
  """

  def __init__(self, db_file: Optional[str] = None) -> None:
    self._db_file = db_file

  def _connect(self):
    return connect(self._db_file)


class PositionRepository(_SqliteRepository):
  """Reads/writes trade positions and the append-only position log."""

  def __init__(
    self, db_file: Optional[str] = None, *, stats: Optional[DailyStats] = None
  ):
    super().__init__(db_file)
    self.stats = stats

  def verify_trading_store(self) -> None:
    """Refuse a damaged or incomplete account database before subscribing."""
    with self._connect() as conn:
      if conn.execute("PRAGMA quick_check").fetchone() != ("ok",):
        raise PositionStoreUnavailableError("SQLite quick_check failed")
      if conn.execute("PRAGMA journal_mode").fetchone() != ("wal",):
        raise PositionStoreUnavailableError("SQLite WAL unavailable")
      conn.execute(
        "SELECT ref_source_id, signal_uxid, sync_version FROM positions LIMIT 0"
      )
      conn.execute("SELECT account_id, trading_day FROM daily_stats LIMIT 0")
      conn.execute("SELECT attempt_outcome, signal_id FROM position_logs LIMIT 0")
      conn.execute("SELECT position_id, signal FROM pending_exits LIMIT 0")
      conn.execute("BEGIN IMMEDIATE")
      conn.rollback()

  @staticmethod
  def _row_to_dict(row: sqlite3.Row) -> dict:
    return dict(row)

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
    comment: str = "",
    message: Optional[str] = None,
    author: str = "broker",
    market_type: Optional[str] = None,
    signal_id: Optional[str] = None,
    signal_uxid: Optional[str] = None,
    attempt_outcome: str = AttemptOutcomeEnum.EXECUTED.value,
  ) -> Optional[int]:
    """Append one row to the audit log, returning its id (``None`` on failure).

    The default *attempt_outcome* records an event that already happened, which
    is what every caller outside the signal path logs. The signal path itself
    uses :meth:`begin_signal_attempt` / :meth:`finalize_signal_attempt` instead,
    because it must write the row *before* the broker call.
    """
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          """
                INSERT INTO position_logs (strategy, ref_id, ref_source_id, signal_id, signal_uxid, symbol, action, volume, price, sl, tp1, gateway_return_code, comment, gateway_message, author, market_type, attempt_outcome)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
          # Store the broker-native price as-is. Rounding to 2 decimals (a forex-era
          # assumption) corrupts low-priced crypto (e.g. SHIB → 0.00) and is
          # inconsistent with sl/tp1, which are already stored unrounded. The caller
          # supplies a price already quantized to the instrument's tick.
          (
            strategy,
            ref_id,
            ref_source_id,
            signal_id,
            signal_uxid,
            symbol,
            action,
            volume,
            price,
            sl,
            tp1,
            gateway_return_code,
            comment,
            message,
            author,
            market_type,
            attempt_outcome,
          ),
        )
        conn.commit()
        logger.debug(
          f"Order logged to DB: ref_id={ref_id}, code={gateway_return_code}, Author={author}"
        )
        return cursor.lastrowid
    except Exception as exc:
      logger.error(
        "log_position failed (strategy=%s symbol=%s action=%s): %s",
        strategy,
        symbol,
        action,
        exc,
      )
      return None

  def begin_signal_attempt(
    self,
    *,
    strategy: str,
    symbol: str,
    action: str,
    volume: Optional[float],
    price: Optional[float],
    sl: Optional[float],
    tp1: Optional[float],
    message: Optional[str],
    author: str,
    market_type: Optional[str],
    signal_id: Optional[str],
    signal_uxid: Optional[str],
  ) -> int:
    """Record the intent to execute *signal* and return the row's id.

    Written **before** the broker is called, which is the whole point: the only
    durable dedup key the worker has is ``position_logs.signal_id``, so a row
    written afterwards leaves a window where the order is live and nothing
    records it. A worker that dies in that window used to come back, find no
    row, and let the broker's replay place the position a second time.

    Unlike :meth:`log_position` this **raises** on failure, like
    :meth:`insert_position`: if the attempt cannot be recorded, the order must
    not be placed at all.
    """
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          """
                INSERT INTO position_logs (strategy, ref_id, ref_source_id, signal_id, signal_uxid, symbol, action, volume, price, sl, tp1, gateway_return_code, comment, gateway_message, author, market_type, attempt_outcome)
                VALUES (?, NULL, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?)
            """,
          (
            strategy,
            signal_id,
            signal_uxid,
            symbol,
            action,
            volume,
            price,
            sl,
            tp1,
            # Not an outcome yet: the broker has not answered. Overwritten by
            # finalize_signal_attempt with the real return code.
            -1,
            message,
            author,
            market_type,
            AttemptOutcomeEnum.ATTEMPTING.value,
          ),
        )
        conn.commit()
        return int(cursor.lastrowid)
    except Exception as exc:
      logger.exception(
        "begin_signal_attempt failed (strategy=%s symbol=%s action=%s): %s",
        strategy,
        symbol,
        action,
        exc,
      )
      raise PositionStoreUnavailableError(
        f"signal attempt for {strategy}/{symbol} {action} not recordable: {exc}"
      ) from exc

  def finalize_signal_attempt(
    self,
    log_id: int,
    *,
    attempt_outcome: str,
    ref_id: Optional[str] = None,
    ref_source_id: Optional[str] = None,
    volume: Optional[float] = None,
    price: Optional[float] = None,
    sl: Optional[float] = None,
    tp1: Optional[float] = None,
    gateway_return_code: int = -1,
    comment: str = "",
  ) -> bool:
    """Write the broker's answer onto the attempt row *log_id*.

    Guarded on the row still being ``ATTEMPTING``, so a late
    finalisation cannot overwrite an outcome already settled — the same shape as
    :meth:`set_message_text`.

    A failure here is logged, never raised: the broker call has already
    happened, and a row left ``ATTEMPTING`` is the correct conservative state
    (the signal is not re-sent, and the startup scan reports it). It is logged
    at CRITICAL because an entry left this way is not re-run until an operator
    looks (an exit still retries — see :meth:`signal_exists`).
    """
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          """
                UPDATE position_logs
                SET attempt_outcome = ?,
                    ref_id = ?,
                    ref_source_id = ?,
                    volume = COALESCE(?, volume),
                    price = COALESCE(?, price),
                    sl = COALESCE(?, sl),
                    tp1 = COALESCE(?, tp1),
                    gateway_return_code = ?,
                    comment = ?
                WHERE id = ? AND attempt_outcome = ?
            """,
          (
            attempt_outcome,
            ref_id,
            ref_source_id,
            volume,
            price,
            sl,
            tp1,
            gateway_return_code,
            comment,
            log_id,
            AttemptOutcomeEnum.ATTEMPTING.value,
          ),
        )
        conn.commit()
        if cursor.rowcount:
          return True
        logger.warning(
          "finalize_signal_attempt: row %s is no longer %s — outcome %s not written.",
          log_id,
          AttemptOutcomeEnum.ATTEMPTING.value,
          attempt_outcome,
        )
        return False
    except Exception as exc:
      logger.critical(
        "finalize_signal_attempt FAILED (id=%s outcome=%s): %s — the attempt "
        "stays %s and this signal will not be replayed until checked.",
        log_id,
        attempt_outcome,
        exc,
        AttemptOutcomeEnum.ATTEMPTING.value,
      )
      return False

  def has_unsettled_entry(self, market_type: str) -> bool:
    """Fail closed on read errors. A lost order response can still become a fill."""
    with self._connect() as conn:
      return (
        conn.execute(
          """SELECT 1 FROM position_logs WHERE market_type = ?
           AND attempt_outcome = ? AND upper(action) IN ('LONG', 'SHORT') LIMIT 1""",
          (market_type, AttemptOutcomeEnum.ATTEMPTING.value),
        ).fetchone()
        is not None
      )

  def stale_signal_attempts(
    self, older_than_seconds: int = 120, market_type: Optional[str] = None
  ) -> list:
    """Attempt rows still ``ATTEMPTING`` and older than *older_than_seconds*.

    One of these means a broker call whose answer was never recorded — the
    worker died mid-order, or the finalising write failed. The position may or
    may not be live, which is precisely why the signal is not replayed, so the
    operator has to be told to check the broker.

    *market_type* scopes the scan to one market. ``position_logs`` is shared by
    the FOREX and CRYPTO workers, so a starting worker must not report the other
    market's attempt as its own — only the owning market can say whether the
    order is live.
    """
    conditions = ["attempt_outcome = ?", "timestamp <= datetime('now', ?)"]
    params: list = [
      AttemptOutcomeEnum.ATTEMPTING.value,
      f"-{int(older_than_seconds)} seconds",
    ]
    if market_type:
      conditions.append("market_type = ?")
      params.append(market_type)
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute(
          f"SELECT * FROM position_logs WHERE {' AND '.join(conditions)} ORDER BY id",
          params,
        )
        return [self._row_to_dict(row) for row in cursor.fetchall()]
    except Exception as exc:
      logger.exception("stale_signal_attempts failed: %s", exc)
      return []

  def _insert_position_row(
    self,
    *,
    ref_id: str,
    strategy: str,
    symbol: str,
    action: str,
    volume: float,
    opened_price: float,
    status: str,
    gateway_return_code: Optional[int],
    comment: Optional[str],
    message: Optional[str],
    strategy_code: Optional[int],
    market_type: Optional[str],
    signal_id: Optional[str] = None,
    signal_uxid: Optional[str] = None,
    quantity_scale: Optional[float] = None,
    initial_sl: Optional[float] = None,
    sizing_base: Optional[float] = None,
  ) -> None:
    """Insert a single positions row at ``status``. ref_source_id is seeded from
    ref_id (they diverge later only when a partial close re-tickets the order).
    Shared by :meth:`insert_position` (OPENED) and :meth:`insert_rejected_position`
    (REJECTED); each owns its own error handling."""
    with self._connect() as conn:
      cursor = conn.cursor()
      cursor.execute(
        """
              INSERT INTO positions (ref_source_id, ref_id, signal_id, signal_uxid, strategy, symbol, action, volume, opened_price, status, gateway_return_code, comment, gateway_message, strategy_code, market_type, quantity_scale, initial_sl, sizing_base)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          """,
        # Broker-native price, no rounding — see log_position for the rationale.
        (
          ref_id,
          ref_id,
          signal_id,
          signal_uxid,
          strategy,
          symbol,
          action,
          volume,
          opened_price,
          status,
          gateway_return_code,
          comment,
          message,
          strategy_code,
          market_type,
          quantity_scale,
          initial_sl,
          sizing_base,
        ),
      )
      if self.stats and status == "OPENED":
        self.stats.record(conn, base=sizing_base)
      conn.commit()

  def insert_position(
    self,
    ref_id: str,
    strategy: str,
    symbol: str,
    action: str,
    volume: float,
    opened_price: float,
    gateway_return_code: Optional[int] = None,
    comment: Optional[str] = None,
    message: Optional[str] = None,
    strategy_code: Optional[int] = None,
    market_type: Optional[str] = None,
    signal_id: Optional[str] = None,
    signal_uxid: Optional[str] = None,
    quantity_scale: Optional[float] = None,
    initial_sl: Optional[float] = None,
    sizing_base: Optional[float] = None,
  ):
    try:
      self._insert_position_row(
        ref_id=ref_id,
        strategy=strategy,
        symbol=symbol,
        action=action,
        volume=volume,
        opened_price=opened_price,
        status="OPENED",
        gateway_return_code=gateway_return_code,
        comment=comment,
        message=message,
        strategy_code=strategy_code,
        market_type=market_type,
        signal_id=signal_id,
        signal_uxid=signal_uxid,
        quantity_scale=quantity_scale,
        initial_sl=initial_sl,
        sizing_base=sizing_base,
      )
      logger.debug(
        f"Position inserted: ref_source_id={ref_id}, symbol={symbol}, action={action}"
      )
    except Exception as exc:
      logger.critical(
        "insert_position FAILED (ref_id=%s strategy=%s symbol=%s): %s — "
        "position is open on exchange but NOT tracked in DB. Manual reconciliation required.",
        ref_id,
        strategy,
        symbol,
        exc,
      )
      raise

  def insert_rejected_position(
    self,
    ref_id: str,
    strategy: str,
    symbol: str,
    action: str,
    volume: float,
    opened_price: float,
    gateway_return_code: Optional[int] = None,
    comment: Optional[str] = None,
    message: Optional[str] = None,
    strategy_code: Optional[int] = None,
    market_type: Optional[str] = None,
    signal_id: Optional[str] = None,
    signal_uxid: Optional[str] = None,
  ):
    """Record an entry that a worker-side policy rejected (e.g. MAX_OPEN_ORDERS)
    as a REJECTED row, so it is auditable and picked up by :class:`PositionCDC` and
    forwarded to the broker on the TRADE subject with status REJECTED.

    Unlike :meth:`insert_position`, a failure here is logged but NOT re-raised: no
    live order exists to reconcile, and the rejection must not abort signal
    processing (the operator notification still needs to fire)."""
    try:
      self._insert_position_row(
        ref_id=ref_id,
        strategy=strategy,
        symbol=symbol,
        action=action,
        volume=volume,
        opened_price=opened_price,
        status=PositionStatusEnum.REJECTED.value,
        gateway_return_code=gateway_return_code,
        comment=comment,
        message=message,
        strategy_code=strategy_code,
        market_type=market_type,
        signal_id=signal_id,
        signal_uxid=signal_uxid,
      )
      logger.debug(
        f"Rejected entry recorded: ref_source_id={ref_id}, symbol={symbol}, action={action}"
      )
    except Exception as exc:
      logger.error(
        "insert_rejected_position failed (ref_id=%s strategy=%s symbol=%s): %s",
        ref_id,
        strategy,
        symbol,
        exc,
      )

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
  ) -> bool:
    """Move an active row to *status*. True when a row changed, False when no
    OPENED/TP1 row carries *ref_source_id* (already closed, or never tracked)."""
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        if self.stats:
          conn.execute("BEGIN IMMEDIATE")
          conn.row_factory = sqlite3.Row
          prior = conn.execute(
            """SELECT action, volume, opened_price, initial_sl, sizing_base, status
               FROM positions WHERE ref_source_id = ? AND status IN ('OPENED','TP1')""",
            (ref_source_id,),
          ).fetchall()
        cursor.execute(
          """
                UPDATE positions
                SET status = ?,
                    ref_id = COALESCE(?, ref_id),
                    closed_price = COALESCE(?, closed_price),
                    gateway_return_code = COALESCE(?, gateway_return_code),
                    comment = COALESCE(?, comment),
                    gateway_message = COALESCE(?, gateway_message),
                    sync_status = 'PENDING',
                    sync_version = sync_version + 1,
                    updated_at = CURRENT_TIMESTAMP
                WHERE ref_source_id = ?
                  AND status IN ('OPENED', 'TP1')
            """,
          # Broker-native close price, no rounding — see log_position for the rationale.
          (
            status.value,
            ref_id,
            closed_price,
            gateway_return_code,
            comment,
            message,
            ref_source_id,
          ),
        )
        if self.stats and cursor.rowcount == 1:
          previous = prior[0]
          if previous["status"] != status.value and status != PositionStatusEnum.OPENED:
            self.stats.record(
              conn, row=previous, fills=fills, closed=status != PositionStatusEnum.TP1
            )
        conn.commit()
        if cursor.rowcount == 0:
          # ref_source_id is not unique across the table's history, and a close
          # event can arrive after the row was already closed by another path.
          # Only an active row may change state, so a closed / REJECTED row is
          # never rewritten (and never re-published by the CDC).
          logger.warning(
            "update_position_status: no active row for ref_source_id=%s — "
            "%s not applied.",
            ref_source_id,
            status,
          )
          return False
        logger.debug(
          f"Position updated: ref_source_id={ref_source_id}, new ref_id={ref_id}, status={status}"
        )
        return True
    except Exception as exc:
      logger.critical(
        "update_position_status FAILED (ref_source_id=%s status=%s): %s — "
        "position status not updated in DB. Manual reconciliation may be required.",
        ref_source_id,
        status,
        exc,
      )
      raise

  def get_position(self, ref_source_id: str) -> Optional[dict]:
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute(
          "SELECT * FROM positions WHERE ref_source_id = ?", (ref_source_id,)
        )
        row = cursor.fetchone()
        return self._row_to_dict(row) if row else None
    except Exception as e:
      logger.exception(f"Failed to fetch position ref_source_id={ref_source_id}: {e}")
      return None

  def get_pending_sync_positions(self) -> list:
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        # Oldest first, so the CDC publishes events in the order they happened
        # and stops at the first one it cannot deliver.
        cursor.execute(
          "SELECT * FROM positions WHERE sync_status = 'PENDING' ORDER BY id"
        )
        rows = cursor.fetchall()
        return [self._row_to_dict(row) for row in rows]
    except Exception as e:
      logger.exception(f"Failed to fetch pending sync positions: {e}")
      return []

  def mark_position_synced(self, position_id: int, sync_version: int) -> bool:
    """Mark a row published, but only if it is still at *sync_version* — the
    version the CDC read and published. A row changed since then stays
    ``PENDING`` and is published again on the next poll."""
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          """
                UPDATE positions
                SET sync_status = 'PUBLISHED',
                    sync_time = CURRENT_TIMESTAMP
                WHERE id = ? AND sync_version = ? AND sync_status = 'PENDING'
            """,
          (position_id, sync_version),
        )
        changed = cursor.rowcount > 0
        conn.commit()
        return changed
    except Exception as exc:
      logger.error("mark_position_synced failed (id=%s): %s", position_id, exc)
      return False

  def get_open_positions_by_strategy(
    self, strategy: str, symbol: str, signal_uxid: Optional[str] = None
  ) -> list:
    """Active (OPENED/TP1) rows for *strategy* + *symbol*.

    *signal_uxid* narrows the result to the single signal that opened the
    position — the third component of the composite position key, used when
    FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL lets one strategy hold several
    positions on a symbol. ``None`` (the default) means "every signal", which
    is what a worker with the toggle off, or a payload carrying no uxid, wants.

    Raises :class:`PositionStoreUnavailableError` when the query fails — never
    an empty list, which callers would read as "nothing is open".
    """
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        sql = (
          "SELECT * FROM positions WHERE strategy = ? AND symbol = ? "
          "AND status IN ('OPENED', 'TP1')"
        )
        params: list = [strategy, symbol]
        if signal_uxid:
          sql += " AND signal_uxid = ?"
          params.append(signal_uxid)
        cursor.execute(sql, params)
        rows = cursor.fetchall()
        return [self._row_to_dict(row) for row in rows]
    except Exception as e:
      logger.exception(
        f"Failed to fetch open positions for strategy={strategy} symbol={symbol} "
        f"signal_uxid={signal_uxid}: {e}"
      )
      raise PositionStoreUnavailableError(
        f"open positions for {strategy}/{symbol} unreadable: {e}"
      ) from e

  def signal_exists(self, signal_id: str, *, include_unsettled: bool = True) -> bool:
    """True if this ``signal_id`` must not be sent to the broker again.

    The dedup key for both the live signal path and the ACK replay. It reads the
    attempt's verdict, not merely the row's existence:

    * ``EXECUTED`` — already done, a second delivery is a duplicate.
    * ``ATTEMPTING`` — the outcome was never settled, so re-sending could double
      a live position.
    * ``FAILED`` — definitively refused, nothing is live: replayable, which is
      the whole purpose of the broker's retry channel. Blocking these is what
      used to make a failed signal unretryable forever.

    *include_unsettled* is how an exit opts out of the middle rule. Blocking an
    unsettled attempt protects an entry, where a second order means a second
    position — but for an exit the asymmetry reverses: a duplicate close
    resolves against the tracked row and is harmless, while refusing to retry
    leaves a live position with no stop and no exit anyone will attempt again.
    So an exit blocks only on a settled ``EXECUTED``.

    An empty/None ``signal_id`` is treated as "not seen" — the caller decides
    what to do with a signal carrying no id (currently: pass it through).

    Raises :class:`PositionStoreUnavailableError` when the query fails, rather
    than guessing. The two callers need opposite dispositions: a replay skips
    (it must not risk a double order), while the live path proceeds (an exit
    must never be blocked by an unreadable DB, and an entry still fails closed
    at the guards moments later).
    """
    if not signal_id:
      return False
    blocking = (
      BLOCKING_ATTEMPT_OUTCOMES
      if include_unsettled
      else (AttemptOutcomeEnum.EXECUTED.value,)
    )
    placeholders = ", ".join("?" for _ in blocking)
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          "SELECT 1 FROM position_logs WHERE signal_id = ? "
          f"AND attempt_outcome IN ({placeholders}) LIMIT 1",
          (signal_id, *blocking),
        )
        return cursor.fetchone() is not None
    except Exception as exc:
      logger.exception("signal_exists failed (signal_id=%s): %s", signal_id, exc)
      raise PositionStoreUnavailableError(
        f"dedup lookup for signal_id={signal_id} failed: {exc}"
      ) from exc

  def get_open_positions_for_flat(
    self,
    strategy: Optional[str] = None,
    symbol: Optional[str] = None,
    ref_id: Optional[str] = None,
  ) -> list:
    """Fetch all OPENED/TP1 positions, optionally filtered by strategy, symbol and/or ref_id.

    Raises :class:`PositionStoreUnavailableError` when the query fails — never
    an empty list: the entry guards, ADMIN FLAT and the reconcile job all read
    an empty result as "nothing is open"."""
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        conditions = ["status IN ('OPENED', 'TP1')"]
        params: list = []
        if strategy:
          conditions.append("strategy = ?")
          params.append(strategy)
        if symbol:
          conditions.append("symbol = ?")
          params.append(symbol)
        if ref_id:
          conditions.append("ref_id = ?")
          params.append(ref_id)
        cursor.execute(
          f"SELECT * FROM positions WHERE {' AND '.join(conditions)}", params
        )
        rows = cursor.fetchall()
        return [self._row_to_dict(row) for row in rows]
    except Exception as e:
      logger.exception(
        f"Failed to fetch open positions for flat (strategy={strategy}, symbol={symbol}): {e}"
      )
      raise PositionStoreUnavailableError(
        f"open positions (strategy={strategy}, symbol={symbol}) unreadable: {e}"
      ) from e


class PendingExitRepository(_SqliteRepository):
  """Exit signals that still have to close (part of) an open position.

  Every method raises :class:`PositionStoreUnavailableError` when the store
  cannot answer. "No exit is waiting" read off a failed query would leave a
  position open that its strategy already gave up.
  """

  @contextmanager
  def _cursor(self, action: str) -> Iterator[sqlite3.Cursor]:
    """One committed transaction on the table."""
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        yield conn.cursor()
        conn.commit()
    except sqlite3.Error as exc:
      logger.error("pending_exits: %s failed: %s", action, exc)
      raise PositionStoreUnavailableError(f"pending exit: {action}: {exc}") from exc

  def add_pending_exit(
    self, *, position_id: int, market_type: str, signal_id: Optional[str], signal: str
  ) -> Optional[int]:
    """Store *signal* (JSON) and return its row id, or None when that signal is
    already waiting."""
    with self._cursor("add") as cursor:
      cursor.execute(
        """
              INSERT INTO pending_exits (position_id, market_type, signal_id, signal)
              VALUES (?, ?, ?, ?)
              ON CONFLICT (market_type, signal_id) DO NOTHING
          """,
        (position_id, market_type, signal_id, signal),
      )
      return cursor.lastrowid if cursor.rowcount else None

  def get_pending_exits(self, market_type: str) -> list:
    """This market's waiting exits in the order they arrived. ``due`` is false
    while one is pausing between two attempts."""
    with self._cursor("read") as cursor:
      cursor.execute(
        """
              SELECT *,
                     next_attempt_at IS NULL OR next_attempt_at <= datetime('now')
                       AS due
              FROM pending_exits
              WHERE market_type = ?
              ORDER BY id
          """,
        (market_type,),
      )
      return [dict(row) for row in cursor.fetchall()]

  def begin_exit_attempt(self, exit_id: int, retry_after: int) -> None:
    """Count an attempt before it is made, and set when the next one may follow."""
    with self._cursor("begin attempt") as cursor:
      cursor.execute(
        """
              UPDATE pending_exits
              SET attempts = attempts + 1,
                  next_attempt_at = datetime('now', ?)
              WHERE id = ?
          """,
        (f"+{int(retry_after)} seconds", exit_id),
      )

  def postpone_exit(self, exit_id: int, retry_after: int, attempts: int) -> None:
    """Pause an exit of which nothing was sent. *attempts* is the count to go
    back to, so that such a run does not use one up."""
    with self._cursor("postpone") as cursor:
      cursor.execute(
        """
              UPDATE pending_exits
              SET attempts = ?, next_attempt_at = datetime('now', ?)
              WHERE id = ?
          """,
        (attempts, f"+{int(retry_after)} seconds", exit_id),
      )

  def set_exit_waiting(self, exit_id: int, reason: str) -> None:
    """Record why the exit is still waiting, once the operator was told."""
    with self._cursor("set waiting") as cursor:
      cursor.execute(
        "UPDATE pending_exits SET waiting_reason = ? WHERE id = ?", (reason, exit_id)
      )

  def delete_pending_exit(self, exit_id: int) -> None:
    with self._cursor("delete") as cursor:
      cursor.execute("DELETE FROM pending_exits WHERE id = ?", (exit_id,))


class NotificationOutboxRepository(_SqliteRepository):
  """Enqueues, fetches, and retires rows in the notification outbox."""

  def enqueue_notification(
    self,
    platform: NotificationPlatformEnum,
    channel: NotificationChannelEnum,
    message_text: str,
    category: Optional[str] = None,
    mode: NotificationModeEnum = NotificationModeEnum.VERBOSE,
    max_attempts: int = 5,
  ) -> None:
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          """
                INSERT INTO notifications (platform, channel, category, message_text, mode, max_attempts)
                VALUES (?, ?, ?, ?, ?, ?)
            """,
          (
            platform.value,
            channel.value,
            category,
            message_text,
            mode.value,
            max_attempts,
          ),
        )
        conn.commit()
    except Exception as exc:
      logger.error("enqueue_notification failed (channel=%s): %s", channel, exc)

  def get_due_notifications(self, limit: int = 20) -> list:
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute(
          """
                  SELECT * FROM notifications
                  WHERE mode = 'VERBOSE'
                    AND attempts < max_attempts
                    AND (next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)
                  ORDER BY id ASC
                  LIMIT ?
              """,
          (limit,),
        )
        rows = cursor.fetchall()
        return [dict(row) for row in rows]
    except Exception as e:
      logger.exception(f"Failed to fetch due notifications: {e}")
      return []

  def claim_notification(
    self, notification_id: int, attempts: int, next_attempt_at: str
  ) -> bool:
    """Take ownership of a due row before sending it. True if this caller won.

    A compare-and-set on the ``attempts`` value the poll read, so the send is
    counted *before* it happens. The dispatcher used to send and then delete,
    which meant a crash in between re-sent the message on the next poll, for as
    long as it kept crashing: ``attempts`` counted only failures, so
    ``max_attempts`` never capped sends. Claiming first makes the counter bound
    sends and pushes the retry out by the backoff.

    Telegram offers no idempotency key, so a crash inside the send window can
    still duplicate one message; what this removes is the unbounded immediate
    resend.
    """
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          """
                UPDATE notifications
                SET attempts = attempts + 1,
                    next_attempt_at = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ? AND attempts = ?
            """,
          (next_attempt_at, notification_id, attempts),
        )
        conn.commit()
        return bool(cursor.rowcount)
    except Exception as exc:
      logger.error("claim_notification failed (id=%s): %s", notification_id, exc)
      return False

  def delete_notification(self, notification_id: int) -> None:
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM notifications WHERE id = ?", (notification_id,))
        conn.commit()
    except Exception as exc:
      logger.error("delete_notification failed (id=%s): %s", notification_id, exc)

  def mark_notification_failed(
    self, notification_id: int, error: str, next_attempt_at: str
  ) -> None:
    """Record why a claimed send failed, and when to try again.

    ``attempts`` is deliberately **not** incremented here: the claim that
    preceded the send already counted it (see :meth:`claim_notification`).
    Incrementing again would charge a failed send twice against
    ``max_attempts``.
    """
    try:
      with self._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(
          """
                UPDATE notifications
                SET last_error = ?,
                    next_attempt_at = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """,
          (error, next_attempt_at, notification_id),
        )
        conn.commit()
    except Exception as exc:
      logger.error("mark_notification_failed failed (id=%s): %s", notification_id, exc)


class NotificationCycleRepository(_SqliteRepository):
  """Stores one signal cycle per (strategy, signal_uxid) and its per-chat state.

  Split from :class:`NotificationOutboxRepository` because the two have opposite
  lifecycles: an outbox row is a *message* that is sent once and deleted, while a
  cycle row is a *conversation* that keeps growing and whose one Telegram message
  is rewritten in place. Sharing the outbox table would have meant either
  re-sending the whole trade on every action or teaching the outbox to update
  rows it is meant to hard-delete.

  Ordering safety comes from ``revision``: appending an action bumps it, and each
  chat records the highest revision it has actually been shown
  (``delivered_revision``), so a slow edit can never overwrite a newer body with
  an older one.
  """

  @staticmethod
  def _decode_events(raw: Optional[str]) -> list:
    """Parse the ``events`` JSON column, tolerating a corrupt value.

    A cycle whose JSON cannot be read is worth restarting from empty rather than
    aborting the trade notification: the message is a report, never the record.
    """
    if not raw:
      return []
    try:
      events = json.loads(raw)
    except (TypeError, ValueError):
      logger.warning("notification_cycles.events is not valid JSON — starting fresh")
      return []
    return events if isinstance(events, list) else []

  def append_event(
    self,
    *,
    strategy: str,
    signal_uxid: str,
    symbol: str,
    event: dict,
    status: Optional[CycleStatusEnum] = None,
  ) -> Optional[dict]:
    """Add *event* to the cycle's timeline, creating the cycle on first sight.

    Returns the cycle as the caller must render it — ``id``, ``revision``, the
    full ``events`` list and the merged ``status`` — or ``None`` when the write
    failed. The read-modify-write runs inside one IMMEDIATE transaction so two
    actions arriving back to back cannot lose each other's event.
    """
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        conn.isolation_level = None  # explicit transaction control below
        cursor = conn.cursor()
        cursor.execute("BEGIN IMMEDIATE")
        cursor.execute(
          "SELECT id, status, events, revision FROM notification_cycles "
          "WHERE strategy = ? AND signal_uxid = ?",
          (strategy, signal_uxid),
        )
        row = cursor.fetchone()

        events = self._decode_events(row["events"]) if row else []
        events.append(event)
        current = CycleStatusEnum(row["status"]) if row and row["status"] else None
        merged = merge_status(current, status)
        merged_value = merged.value if merged is not None else None

        if row is None:
          cursor.execute(
            "INSERT INTO notification_cycles (signal_uxid, strategy, symbol, status, events, revision) "
            "VALUES (?, ?, ?, ?, ?, 1)",
            (signal_uxid, strategy, symbol, merged_value, json.dumps(events)),
          )
          cycle_id = cursor.lastrowid
          revision = 1
        else:
          cycle_id = row["id"]
          revision = row["revision"] + 1
          cursor.execute(
            "UPDATE notification_cycles "
            "SET status = ?, events = ?, revision = ?, updated_at = CURRENT_TIMESTAMP "
            "WHERE id = ?",
            (merged_value, json.dumps(events), revision, cycle_id),
          )
        cursor.execute("COMMIT")
        return {
          "id": cycle_id,
          "signal_uxid": signal_uxid,
          "strategy": strategy,
          "symbol": symbol,
          "status": merged_value,
          "events": events,
          "revision": revision,
        }
    except Exception as exc:
      logger.error(
        "append_event failed (strategy=%s signal_uxid=%s): %s",
        strategy,
        signal_uxid,
        exc,
      )
      # No explicit ROLLBACK: connect() has already closed the connection, and
      # SQLite rolls back a transaction left open on close. (Referencing ``conn``
      # here would also fail when the connection itself could not be opened.)
      return None

  def set_message_text(self, cycle_id: int, message_text: str, revision: int) -> None:
    """Store the body rendered for *revision*.

    The ``revision <= ?`` guard makes a late render harmless: if a newer action
    has already re-rendered the cycle, the older text is dropped instead of
    replacing it.
    """
    try:
      with self._connect() as conn:
        conn.execute(
          "UPDATE notification_cycles SET message_text = ?, updated_at = CURRENT_TIMESTAMP "
          "WHERE id = ? AND revision <= ?",
          (message_text, cycle_id, revision),
        )
        conn.commit()
    except Exception as exc:
      logger.error("set_message_text failed (cycle_id=%s): %s", cycle_id, exc)

  def ensure_cycle_chats(self, cycle_id: int, chat_ids: Iterable[str]) -> None:
    """Make sure the cycle has a delivery row per chat.

    ``chat_ids`` are the raw setting entries (topic suffix included), which is
    what makes two topics of one group two separate deliveries.

    Called on every recorded action rather than only at creation, so a chat id
    added to the configuration mid-trade still picks the cycle up (it receives
    the whole story in its first message, since the body is always rendered in
    full).
    """
    try:
      with self._connect() as conn:
        conn.executemany(
          "INSERT OR IGNORE INTO notification_cycle_chats (cycle_id, chat_id) VALUES (?, ?)",
          [(cycle_id, str(chat_id)) for chat_id in chat_ids if chat_id],
        )
        conn.commit()
    except Exception as exc:
      logger.error("ensure_cycle_chats failed (cycle_id=%s): %s", cycle_id, exc)

  def get_due_cycle_deliveries(self, limit: int = 20) -> list:
    """Chat rows whose message is behind the cycle's current body.

    A row is due when its ``delivered_revision`` trails the cycle's ``revision``,
    its backoff has elapsed and it has attempts left. Rows that exhausted
    ``max_attempts`` stay in place as dead letters, exactly like the outbox.
    """
    try:
      with self._connect() as conn:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute(
          """
                  SELECT c.id           AS chat_row_id,
                         c.chat_id      AS chat_id,
                         c.message_id   AS message_id,
                         c.attempts     AS attempts,
                         m.id           AS cycle_id,
                         m.revision     AS revision,
                         m.message_text AS message_text,
                         m.signal_uxid  AS signal_uxid,
                         m.strategy     AS strategy
                  FROM notification_cycle_chats c
                  JOIN notification_cycles m ON m.id = c.cycle_id
                  WHERE c.delivered_revision < m.revision
                    AND m.message_text IS NOT NULL
                    AND c.attempts < c.max_attempts
                    AND (c.next_attempt_at IS NULL OR c.next_attempt_at <= CURRENT_TIMESTAMP)
                  ORDER BY m.id ASC, c.id ASC
                  LIMIT ?
              """,
          (limit,),
        )
        return [dict(row) for row in cursor.fetchall()]
    except Exception as exc:
      logger.exception("get_due_cycle_deliveries failed: %s", exc)
      return []

  def mark_cycle_delivered(
    self, chat_row_id: int, message_id: Optional[str], revision: int
  ) -> None:
    """Record that *chat_row_id* now shows the body rendered for *revision*.

    ``delivered_revision`` only ever moves forward (``MAX``), so a delivery that
    overtook a newer one is not undone by the slower of the two finishing last.
    """
    try:
      with self._connect() as conn:
        conn.execute(
          """
                UPDATE notification_cycle_chats
                SET message_id = COALESCE(?, message_id),
                    delivered_revision = MAX(delivered_revision, ?),
                    attempts = 0,
                    last_error = NULL,
                    next_attempt_at = NULL,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """,
          (message_id, revision, chat_row_id),
        )
        conn.commit()
    except Exception as exc:
      logger.error("mark_cycle_delivered failed (id=%s): %s", chat_row_id, exc)

  def mark_cycle_delivery_failed(
    self, chat_row_id: int, error: str, next_attempt_at: str
  ) -> None:
    try:
      with self._connect() as conn:
        conn.execute(
          """
                UPDATE notification_cycle_chats
                SET attempts = attempts + 1,
                    last_error = ?,
                    next_attempt_at = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """,
          (error, next_attempt_at, chat_row_id),
        )
        conn.commit()
    except Exception as exc:
      logger.error("mark_cycle_delivery_failed failed (id=%s): %s", chat_row_id, exc)

  def clear_cycle_message_id(self, chat_row_id: int) -> None:
    """Forget the Telegram message id after an edit found it gone.

    The row stays due, so the next pass posts a fresh message for the cycle
    instead of editing one the chat no longer has.
    """
    try:
      with self._connect() as conn:
        conn.execute(
          "UPDATE notification_cycle_chats "
          "SET message_id = NULL, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
          (chat_row_id,),
        )
        conn.commit()
    except Exception as exc:
      logger.error("clear_cycle_message_id failed (id=%s): %s", chat_row_id, exc)
