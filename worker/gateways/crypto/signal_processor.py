"""
worker/gateways/crypto/signal_processor.py
──────────────────────────────────────────
CRYPTO/CEX-specific signal processor.

Implements the broker-specific hooks of
:class:`~worker.gateways.processor.BaseSignalProcessor`: the exchange
gateway (built by :class:`~worker.gateways.crypto.factory.ExchangeFactory`), the
crypto executor, and the exchange user-data event stream. Everything
market-agnostic — the NATS loop, signal persistence, notifications, position CDC
— is inherited from the base.

This module imports **no** MetaTrader5 / ``worker.gateways.forex.mt5.*`` code, so the
CRYPTO path never initializes any Forex dependency.
"""

from __future__ import annotations

import json
import uuid
from typing import Any, Dict, Optional

from worker.db.daily_stats import ExitFill
from worker.gateways.crypto.base import linear_realized_pnl
from worker.gateways.crypto.binance.user_data_stream import (
  ExchangeCloseEvent,
  ExchangeCloseReason,
)
from worker.gateways.crypto.executor import CryptoExecutor
from worker.gateways.crypto.factory import ExchangeFactory
from worker.gateways.crypto.leverage_init_job import LeverageInitJob
from worker.gateways.crypto.message_presenter import CryptoMessagePresenter
from worker.gateways.processor import BaseSignalProcessor
from worker.logger import get_logger
from worker.schemas.inbox_schema import WorkerConnectedAckSchema
from worker.schemas.job_schema import LogAuthorEnum
from worker.schemas.position_schema import PositionStatusEnum
from worker.schemas.system_schema import (
  CryptoLeverageInitSchema,
  SystemActionEnum,
  SystemCryptoLeverageInitSchema,
)

log = get_logger("worker.gateways.crypto.signal_processor")

# Exchange-triggered close reason → DB status.
_EXCHANGE_CLOSE_STATUS = {
  ExchangeCloseReason.SL: PositionStatusEnum.SL,
  ExchangeCloseReason.TP: PositionStatusEnum.TP2,
  ExchangeCloseReason.LIQUIDATION: PositionStatusEnum.FORCED_CLOSED,
  ExchangeCloseReason.MANUAL: PositionStatusEnum.TERMINAL_CLOSED,
}


def _exchange_close_status(
  reason: ExchangeCloseReason, row: Dict[str, Any]
) -> PositionStatusEnum:
  """The DB status for an exchange-triggered close of *row*.

  The level that rested is TP2 when the entry carried it and the entry's ``tp``
  otherwise (``SignalSchema.take_profit``), so the fill is booked under the
  action that names it: ``TP`` only when the stored entry signal carried ``tp``
  and no ``tp2``, ``TP2`` in every other case.
  """
  status = _EXCHANGE_CLOSE_STATUS.get(reason, PositionStatusEnum.TERMINAL_CLOSED)
  if status is not PositionStatusEnum.TP2:
    return status
  try:
    entry = json.loads(row.get("gateway_message") or "{}")
  except (TypeError, ValueError):
    return status
  if (
    isinstance(entry, dict) and entry.get("tp2") is None and entry.get("tp") is not None
  ):
    return PositionStatusEnum.TP
  return status


class CryptoSignalProcessor(BaseSignalProcessor):
  """Exchange gateway + crypto executor + user-data stream over the shared skeleton."""

  name = "CRYPTO"
  presenter = CryptoMessagePresenter
  _gateway_setting_key = "crypto_exchange"

  # Synthetic strategy tag for positions opened directly on the exchange (no
  # originating worker signal) and imported by the reconciler.
  _MANUAL_STRATEGY = "MANUAL"
  # A CEX nets one position per symbol and tags it with no strategy, so the
  # executor's ``strategy`` argument filters nothing (see the base class).
  _live_positions_carry_strategy = False

  # ── Broker hooks ──────────────────────────────────────────────────────── #

  def _build_executor(self) -> CryptoExecutor:
    self.gateway = ExchangeFactory.create(self.settings)
    return CryptoExecutor(
      gateway=self.gateway,
      config=self.config,
      db=self.ctx.db_service,
      quote_asset=self.settings.get("crypto_quote_asset", "USDT"),
    )

  def _connect_broker(self) -> bool:
    if not self.gateway.connect():
      return False
    # Reconcile the exchange account's position mode to CRYPTO_HEDGE_MODE so the
    # account setting always matches the payload convention the gateway sends
    # (Hedge → explicit positionSide; One-way → reduceOnly). Generic across
    # exchanges: gateways without a switchable mode no-op. A failure here is not
    # fatal — it is logged inside the gateway and the worker proceeds on the
    # account's current mode (a mismatch then surfaces as -4061 on the first order).
    hedge_mode = bool(self.settings.get("crypto_hedge_mode", True))
    ok = self.gateway.set_position_mode(hedge_mode)
    log.info(
      "[CRYPTO Process] set_position_mode(%s) -> %s",
      "HEDGE" if hedge_mode else "ONE-WAY",
      "ok" if ok else "failed, keeping account's current mode",
    )
    return True

  def _run_leverage_init(
    self,
    symbols: Optional[list[str]] = None,
    max_leverage_cap: Optional[int] = None,
  ) -> None:
    """Run :class:`LeverageInitJob` once, triggered by either delivery path via
    :meth:`_leverage_init_from`.

    ``symbols`` / ``max_leverage_cap`` default to the configured values
    (``CRYPTO_LEVERAGE_INIT_SYMBOLS`` / ``MAX_LEVERAGE_CAP``); the payload
    may override either to re-initialise an ad-hoc set of symbols or cap. Failures
    inside the job are logged per symbol and never propagate — a missed leverage
    init is recoverable on the next re-trigger, but aborting over it would drop
    the message.
    """
    # When use_custom_leverage is on, the configured MAX_LEVERAGE_CAP always
    # wins: any per-call override (e.g. the ACK section's default_leverage) is
    # ignored so the worker forces its own cap instead of the broker/ad-hoc one.
    if self.settings.get("use_custom_leverage", False):
      log.info(
        "[CRYPTO Process] use_custom_leverage on — overriding requested cap=%s with MAX_LEVERAGE_CAP=%s",
        max_leverage_cap,
        self.settings.get("max_leverage_cap", 10),
      )
      max_leverage_cap = self.settings.get("max_leverage_cap", 10)
    log.info(
      "[CRYPTO Process] Running leverage init | symbols=%s cap=%s",
      symbols
      if symbols is not None
      else (self.settings.get("crypto_leverage_init_symbols") or []),
      max_leverage_cap
      if max_leverage_cap is not None
      else self.settings.get("max_leverage_cap", 10),
    )
    try:
      LeverageInitJob(
        gateway=self.gateway,
        symbols=symbols
        if symbols is not None
        else (self.settings.get("crypto_leverage_init_symbols") or []),
        max_leverage_cap=max_leverage_cap
        if max_leverage_cap is not None
        else self.settings.get("max_leverage_cap", 10),
        resolve_symbol=self.executor.get_symbol,
        min_leverage_cap=self.settings.get("min_leverage_cap", 5),
      ).run()
    except Exception:
      log.exception(
        "[CRYPTO Process] LeverageInitJob crashed — continuing; symbol leverages "
        "remain at their current exchange settings."
      )

  # ── Leverage init: connect-time (ACK section) + runtime (SYSTEM) ──────── #
  #
  # The broker reaches this pass two ways and both land on _run_leverage_init:
  # the WORKER_CONNECTED_ACK section on connect, and a SYSTEM broadcast when an
  # admin changes the account's leverage settings later.

  def _apply_market_init(self, ack: WorkerConnectedAckSchema) -> None:
    """Run the leverage-init pass the broker asked for in the handshake ACK.

    Omitting the section skips the connect-time pass — there is no startup pass,
    so nothing runs unless asked. It happens before the ACK's signal replay, so a
    replayed entry is sized against the leverage it was meant to trade at.
    """
    if ack.crypto_leverage_init is not None:
      self._leverage_init_from(ack.crypto_leverage_init, source="ACK")

  def _handle_system_action(self, action: SystemActionEnum, data: dict) -> None:
    """Re-run the leverage-init pass on a runtime ``CRYPTO_LEVERAGE_INIT``
    broadcast — the same payload the ACK carries, sent after the handshake when
    an admin edits a sub-account's leverage cap or onboards new symbols.

    This is the one SYSTEM action that talks to the exchange, so it is also the
    one that checks the connection; the base dispatches without checking, so an
    action that only changes in-memory settings is never lost to a disconnect.
    """
    if action == SystemActionEnum.CRYPTO_LEVERAGE_INIT:
      if not self._ensure_connected():
        return
      self._leverage_init_from(SystemCryptoLeverageInitSchema(**data), source="SYSTEM")
      return
    super()._handle_system_action(action, data)

  def _leverage_init_from(self, msg: CryptoLeverageInitSchema, *, source: str) -> None:
    """Shared entry point for both delivery paths: log which one triggered the
    pass (so an operator can tell a connect-time init from a runtime change),
    then run it."""
    log.info(
      "[CRYPTO Process] crypto_leverage_init via %s | symbols=%s default_leverage=%s",
      source,
      msg.symbols,
      msg.default_leverage,
    )
    # Either field omitted → fall back to the configured default for that field
    # (CRYPTO_LEVERAGE_INIT_SYMBOLS / MAX_LEVERAGE_CAP). default_leverage acts as
    # the cap: each symbol is set to min(exchange_max, default_leverage).
    self._run_leverage_init(
      symbols=msg.symbols,
      max_leverage_cap=msg.default_leverage,
    )

  def _disconnect_broker(self) -> None:
    self.gateway.close()

  def _account_footer(self) -> str:
    return self.gateway.get_account_footer(account_id=self._account_id)

  @property
  def _account_id(self) -> str:
    return self.settings.get("crypto_account_id")

  def _magic_for(self, strategy: str) -> Optional[int]:
    return None  # crypto exchanges have no magic-number equivalent

  def _position_cdc_kwargs(self) -> Dict[str, Any]:
    return {
      "account_info_fn": self._account_snapshot,
      "account_name": self.settings.get("crypto_account_id"),
      "strategy_magic_map": self.settings.setdefault("strategy_magic_map", {}),
    }

  def _account_snapshot(self) -> Optional[dict]:
    info = self.gateway.get_account()
    if not info:
      return None
    return {"balance": info.get("balance"), "leverage": None}

  def _start_broker_jobs(self, stop_event) -> None:
    # Exchange-side event ingestion (Binance → websocket user data stream).
    event_stream = self.gateway.create_event_stream(
      self._serialized(self._on_exchange_close)
    )
    if event_stream is not None:
      event_stream.start(stop_event=stop_event)
    else:
      log.info("[CRYPTO Process] Exchange has no push event stream; skipping.")

    # Durability backstop: the push stream above can miss a close (reconnect gap,
    # handler error, downtime). This periodic reconciler marks any DB-open
    # position that no longer exists on the exchange as closed, so a missed event
    # self-heals instead of leaving the row stuck OPEN forever.
    from worker.gateways.crypto.reconcile_job import CryptoReconcileJob

    CryptoReconcileJob(
      db_service=self.ctx.db_service,
      executor=self.executor,
      handler=self._serialized(self._on_missed_close),
      manual_handler=self._serialized(self._on_manual_position),
    ).start(stop_event=stop_event)

  # ── Exchange-triggered close handler (from the user data stream) ──────── #

  def _on_exchange_close(self, event: ExchangeCloseEvent) -> None:
    log.info(
      "[Crypto Event] Exchange close | symbol=%s reason=%s price=%s",
      event.symbol,
      event.reason.value,
      event.close_price,
    )

    # Match by resolved exchange symbol: the DB stores the original signal symbol
    # (e.g. BTCUSD) while the event carries the exchange symbol (e.g. BTCUSDT).
    open_rows = self.ctx.db_service.get_open_positions_for_flat()
    matched = [
      row
      for row in open_rows
      if self.executor.get_symbol(row["symbol"]) == event.symbol
    ]
    if not matched:
      log.warning("[Crypto Event] No open DB position for %s — ignoring.", event.symbol)
      return

    if len(matched) > 1:
      # Multiple strategies held the same symbol simultaneously in netting mode.
      # One exchange fill closes the shared net position; all matched rows are
      # marked closed with the same total fill volume.
      log.warning(
        "[Crypto Event] %d DB rows matched %s — netting mode: one exchange fill "
        "closes all. Check CRYPTO_ALLOW_MULTI_STRATEGY_PER_SYMBOL config.",
        len(matched),
        event.symbol,
      )

    close_comment = (
      f"Exchange close [{event.reason.value}] (shared fill — netting mode)"
      if len(matched) > 1
      else f"Exchange close [{event.reason.value}]"
    )
    for row in matched:
      self.ctx.db_service.log_position(
        strategy=row["strategy"],
        ref_id=event.order_id,
        ref_source_id=row["ref_source_id"],
        symbol=row["symbol"],
        action=event.reason.value,
        volume=event.close_volume,  # total exchange fill volume
        price=event.close_price,
        sl=None,
        tp1=None,
        gateway_return_code=0,
        comment=close_comment,
        author=LogAuthorEnum.EXCHANGE.value,
        market_type=self._market_type,
      )
      self.ctx.db_service.update_position_status(
        ref_source_id=row["ref_source_id"],
        status=_exchange_close_status(event.reason, row),
        ref_id=event.order_id,
        closed_price=event.close_price,
        fills=(
          ExitFill(
            event.close_price,
            event.close_volume,
            event.realized_pnl,
            getattr(event, "filled_at", None),
          ),
        )
        if len(matched) == 1
        else (),
        gateway_return_code=0,
        comment=close_comment,
      )
    self.ctx.channel_notifier.send_message(
      CryptoMessagePresenter.exchange_close(event, self.gateway.get_account_footer())
    )

  # ── Reconciler backstop (from CryptoReconcileJob) ─────────────────────── #

  def _on_missed_close(self, row: Dict[str, Any]) -> None:
    """Mark a DB-open position closed after the reconciler confirmed it no longer
    exists on the exchange (a fill event the user-data stream never delivered).

    The exact reason/price is unknown — the live event is what carries those — so
    the close is recorded as ``TERMINAL_CLOSED`` (the same status used for a
    CEX-side MANUAL close) with a best-effort mark price and a comment flagging it
    as reconciled. The CDC job then propagates the status downstream as usual.
    """
    resolved = self.executor.get_symbol(row["symbol"])
    close_price = self._best_effort_price(resolved)
    comment = "Reconciled: closed on exchange (fill event missed)"

    self.ctx.db_service.log_position(
      strategy=row.get("strategy"),
      ref_id=None,
      ref_source_id=row.get("ref_source_id"),
      symbol=row["symbol"],
      action=PositionStatusEnum.TERMINAL_CLOSED.value,
      volume=row.get("volume"),
      price=close_price,
      sl=None,
      tp1=None,
      gateway_return_code=0,
      comment=comment,
      author=LogAuthorEnum.EXCHANGE.value,
      market_type=self._market_type,
    )
    self.ctx.db_service.update_position_status(
      ref_source_id=row.get("ref_source_id"),
      status=PositionStatusEnum.TERMINAL_CLOSED,
      closed_price=close_price,
      gateway_return_code=0,
      comment=comment,
    )
    self.ctx.channel_notifier.send_message(
      CryptoMessagePresenter.position_reconciled_closed(
        row,
        close_price,
        self.gateway.get_account_footer(),
        profit=self._reconciled_pnl(row, close_price),
      )
    )

  @staticmethod
  def _reconciled_pnl(
    row: Dict[str, Any], close_price: Optional[float]
  ) -> Optional[float]:
    """Estimated PnL of a reconciled close, from the DB row against *close_price*.

    The fill this position really closed at is gone — the event that carried it
    was missed, which is why the reconciler is involved at all — so the figure is
    only ever as good as the mark price standing in for it, exactly like the
    "Approx Close" the same message already shows. That is why the notification
    labels it an estimate: it is worth reading (an operator wants to know roughly
    what a vanished position cost) but must not be mistaken for a booked amount.

    ``None`` whenever the row or the price cannot support the arithmetic, so an
    unknown result stays unknown.
    """
    side = str(row.get("action") or "").upper()
    return linear_realized_pnl(
      side=side,
      entry_price=row.get("opened_price"),
      close_price=close_price,
      volume=row.get("volume"),
    )

  # ── Manual-position import (from CryptoReconcileJob) ──────────────────── #

  def _on_manual_position(self, pos: Any) -> None:
    """Import a position opened directly on the exchange into the DB.

    The reconciler confirmed (two scans) that *pos* is live on the exchange but
    tracked by no DB row — a manual open via the exchange UI / app / a third
    party. It is persisted as an ``OPENED`` row under the synthetic ``MANUAL``
    strategy so the worker manages it like any other position: the CDC job
    publishes it as a CREATED TRADE event, and the close backstops (user-data
    stream / missed-close reconciler) later flatten it by resolved symbol.

    ``ref_source_id`` carries a uuid suffix so a symbol that is manually opened,
    closed, then re-opened yields a fresh id each time (never upserting the
    broker onto the prior, already-closed trade). Idempotency within the loop
    does not rely on that id — the reconciler only imports a symbol the DB is not
    already tracking — so a fresh id per import is safe.
    """
    ref_source_id = f"MANUAL-{pos.symbol}-{uuid.uuid4().hex[:8]}"
    comment = "Imported: opened manually on exchange"

    self.ctx.db_service.log_position(
      strategy=self._MANUAL_STRATEGY,
      ref_id=ref_source_id,
      ref_source_id=ref_source_id,
      symbol=pos.symbol,
      action=pos.side,  # LONG / SHORT
      volume=pos.volume,
      price=pos.price_open,
      sl=None,
      tp1=None,
      gateway_return_code=0,
      comment=comment,
      author=LogAuthorEnum.EXCHANGE.value,
      market_type=self._market_type,
    )
    self.ctx.db_service.insert_position(
      ref_id=ref_source_id,
      strategy=self._MANUAL_STRATEGY,
      symbol=pos.symbol,
      action=pos.side.lower(),  # long / short, mirroring the signal-entry flow
      volume=pos.volume,
      opened_price=pos.price_open,
      gateway_return_code=0,
      comment=comment,
      message=None,  # no originating signal JSON
      strategy_code=None,
      market_type=self._market_type,
    )
    self.ctx.channel_notifier.send_message(
      CryptoMessagePresenter.position_imported_manual(
        pos, ref_source_id, self.gateway.get_account_footer()
      )
    )

  def _best_effort_price(self, resolved_symbol: str) -> Optional[float]:
    """Mark price as an approximate close price; ``None`` if it can't be read."""
    try:
      return self.gateway.get_mark_price(resolved_symbol)
    except Exception as exc:  # pragma: no cover - best effort
      log.warning(
        "[Crypto Reconcile] mark price unavailable for %s: %s", resolved_symbol, exc
      )
      return None

  # ── ADMIN FLAT match keys (crypto reconciles by resolved symbol) ──────── #

  def _flat_match_key(self, pos: Any) -> Any:
    # ExchangePosition.symbol is already the resolved exchange symbol.
    return pos.symbol

  def _flat_db_match_keys(self, db_pos: dict) -> set:
    # The DB stores the original signal symbol; resolve it to the exchange form.
    return {self.executor.get_symbol(db_pos["symbol"])}
