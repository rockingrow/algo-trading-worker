"""Persist platform-side closes and enqueue notifications without a native SDK."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Dict, Optional

from worker.db.daily_stats import ExitFill
from worker.gateways.message_presenter import pnl_line
from worker.icons import MANUAL, STOP, SUCCESS, UNKNOWN, WARNING
from worker.interfaces.db_protocol import TerminalCloseStoreProtocol
from worker.interfaces.message_sender_protocol import MessageSenderProtocol
from worker.logger import get_logger
from worker.schemas.job_schema import LogAuthorEnum
from worker.schemas.position_schema import PositionStatusEnum
from worker.services.notification_service import _box

log = get_logger(__name__)


class TerminalCloseReason(str, Enum):
  """Reason codes for positions closed by the platform without a broker signal."""

  SL = "SL"
  TP = "TP"
  STOP_OUT = "STOP_OUT"
  MANUAL = "MANUAL"


@dataclass
class AccountSnapshot:
  """Point-in-time snapshot of MT5 account state captured at position-close detection."""

  login: int
  name: str
  balance: float
  equity: float
  leverage: int
  margin: float
  free_margin: float
  margin_level: float
  server: str


@dataclass
class TerminalClosedEvent:
  """Event emitted when the platform closes a position without a broker-side signal."""

  # Position identity
  source_ticket: str  # position ticket (= source_ticket in our system)
  deal_ticket: str  # the closing deal ticket
  symbol: str
  # Close details
  close_reason: TerminalCloseReason
  deal_reason: int  # platform reason code
  close_price: float
  close_volume: float
  close_time: datetime
  # Entry details
  entry_price: float
  # Order parameters captured at entry time
  sl: Optional[float]
  tp: Optional[float]  # server-side TP
  # Account snapshot at detection time
  account: Optional[AccountSnapshot]
  # Net realized PnL of the closing deal (price result minus commission/swap/fee),
  # as MT5 booked it. ``None`` only when the deal carried no such fields at all.
  profit: Optional[float] = None


_REASON_ICON = {
  TerminalCloseReason.SL: STOP,
  TerminalCloseReason.TP: SUCCESS,
  TerminalCloseReason.STOP_OUT: WARNING,
  TerminalCloseReason.MANUAL: MANUAL,
}

#: Rendered in place of a price the platform did not give us.
_NO_PRICE = "—"


def terminal_close_status(
  reason: TerminalCloseReason,
  current_status: Optional[str],
  *,
  close_price: Optional[float] = None,
  entry_price: Optional[float] = None,
  original_sl: Optional[float] = None,
  single_target: bool = False,
) -> PositionStatusEnum:
  """The status a terminal close leaves the row in, named after what happened.

  The broker reads the published ``status`` as the trade's last action and
  closes the broadcast cycle with it once every account is out — and any status
  that is not ``TP2`` / ``TP`` / ``SL`` / ``R_SL`` is shown there as ``FLAT``.
  Recording every terminal close as ``TERMINAL_CLOSED`` therefore told the
  channel that a stop or a target hit on MT5 was a FLAT nobody sent. The CRYPTO
  exchange-close path books its take-profit and stop fills the same way
  (``_exchange_close_status``):

  * a ``TP`` close is the level the entry rested — ``TP`` on a single-target
    entry (*single_target*), ``TP2`` on a split one;
  * a stop is ``R_SL`` only when it was the break-even stop a ``TP1`` left
    behind (:func:`stopped_at_entry`), and ``SL`` otherwise;
  * a stop-out or a manual close has no strategy action of its own and stays
    ``TERMINAL_CLOSED``.
  """
  if reason is TerminalCloseReason.TP:
    return PositionStatusEnum.TP if single_target else PositionStatusEnum.TP2
  if reason is TerminalCloseReason.SL:
    if current_status == PositionStatusEnum.TP1.value and stopped_at_entry(
      close_price, entry_price, original_sl
    ):
      return PositionStatusEnum.R_SL
    return PositionStatusEnum.SL
  return PositionStatusEnum.TERMINAL_CLOSED


def stopped_at_entry(
  close_price: Optional[float],
  entry_price: Optional[float],
  original_sl: Optional[float],
) -> bool:
  """Whether a stop fill was the break-even stop rather than the original one.

  After ``TP1`` the stop is moved to the position's open price only when the
  break-even move is on (``TP1_MOVE_SL_TO_BREAKEVEN``, else the TP1 signal's
  ``move_sl_to_be``, else off), so a row at ``TP1`` can still carry its
  original stop. Nothing on the row records which, and MT5's history cannot
  say either: a stop modification creates no order, and the opening order keeps
  the original ``sl``. The fill can: the stop rests at one of two levels, and
  the fill lands next to the one that triggered. Without the levels or the fill
  the answer is no — a stop-loss is never reported as a break-even exit
  without evidence.
  """
  if close_price is None or not entry_price or original_sl is None:
    return False
  return abs(close_price - entry_price) < abs(close_price - original_sl)


def entry_is_single_target(position: Dict[str, Any]) -> bool:
  """Whether the row's entry rested one ``tp`` instead of the ``tp1``/``tp2`` pair.

  Read from the entry signal the row stored (``gateway_message``), the same
  place the CRYPTO path reads it (``_exchange_close_status``), because the
  take-profit the order carries is ``tp2`` when the entry had one and ``tp``
  otherwise (``SignalSchema.take_profit``). An unreadable or absent entry
  signal answers no, which keeps the close on ``TP2``, the status every
  producer's split entry has always reported.
  """
  try:
    entry = json.loads(position.get("gateway_message") or "{}")
  except (TypeError, ValueError):
    return False
  return (
    isinstance(entry, dict) and entry.get("tp2") is None and entry.get("tp") is not None
  )


def _fmt_price(value: Optional[float]) -> str:
  """A price for display: rounded, or :data:`_NO_PRICE` when it is missing.

  ``sl``/``tp`` are read off the position's *opening order*, and
  ``history_orders_get`` can legitimately return nothing for it — pruned broker
  history, or a position opened outside the worker. They are ``Optional`` on
  :class:`TerminalClosedEvent` for exactly that reason, and ``round(None, 2)``
  raises, which used to abort the whole notification (and, before the per-event
  guard in :meth:`MT5EventJob._run`, every remaining close in the batch).
  """
  return _NO_PRICE if value is None else str(round(value, 2))


def record_close(
  event: TerminalClosedEvent,
  db: TerminalCloseStoreProtocol,
  notifier: MessageSenderProtocol,
) -> None:
  log.info(
    "[Terminal close] Handling terminal close | ticket=%s reason=%s",
    event.source_ticket,
    event.close_reason.value,
  )

  # Fetch position from DB to get strategy
  position = db.get_position(ref_source_id=event.source_ticket)
  if not position:
    log.warning(
      "[Terminal close] Position not found in DB | source_ticket=%s",
      event.source_ticket,
    )
    return
  strategy = position.get("strategy", "unknown")

  # 4.2 — Write to DB with author='terminal'
  db.log_position(
    strategy=strategy,
    ref_id=event.deal_ticket,
    ref_source_id=event.source_ticket,
    symbol=event.symbol,
    action=event.close_reason.value,
    volume=event.close_volume,
    price=event.close_price,
    sl=event.sl,
    tp1=event.tp,
    gateway_return_code=event.deal_reason,
    comment=f"Terminal close [{event.close_reason.value}]",
    author=LogAuthorEnum.TERMINAL.value,
  )
  db.update_position_status(
    ref_source_id=event.source_ticket,
    status=terminal_close_status(
      event.close_reason,
      position.get("status"),
      close_price=event.close_price,
      entry_price=event.entry_price,
      original_sl=event.sl,
      single_target=entry_is_single_target(position),
    ),
    ref_id=event.deal_ticket,
    closed_price=event.close_price,
    fills=(
      ExitFill(
        event.close_price,
        event.close_volume,
        event.profit,
        event.close_time.timestamp() if event.close_time else None,
      ),
    ),
    gateway_return_code=event.deal_reason,
    comment=f"Terminal close [{event.close_reason.value}]",
  )

  # 4.1 — Telegram
  acct = event.account
  acct_footer = (
    f"\n<b>Account:</b> {acct.login} ({acct.name})\n"
    f"<b>Balance:</b> {acct.balance:.2f}\n"
    f"<b>Equity:</b> {acct.equity:.2f}\n"
    f"<b>Leverage:</b> {acct.leverage}\n"
    f"<b>Margin:</b> {acct.margin:.2f}\n"
    f"<b>Free Margin:</b> {acct.free_margin:.2f}\n"
    f"<b>Margin Level:</b> {acct.margin_level:.2f}%\n"
    f"<b>Server:</b> {acct.server}\n"
    f"----------------------------------"
    if acct
    else ""
  )
  icon = _REASON_ICON.get(event.close_reason, UNKNOWN)
  msg = _box(
    f"{icon} <b>Terminal Close [{event.close_reason.value}]</b>\n\n"
    f"Symbol: <b>{event.symbol}</b>\n"
    f"Reason: <b>{event.close_reason.value}</b>\n"
    f"Close Price: <b>{_fmt_price(event.close_price)}</b>\n"
    f"Volume: <b>{event.close_volume}</b>\n"
    f"Position: <b>{event.source_ticket}</b>\n"
    f"Deal: <b>{event.deal_ticket}</b>\n"
    f"Entry Price: <b>{_fmt_price(event.entry_price)}</b>\n"
    f"SL: <b>{_fmt_price(event.sl)}</b>\n"
    f"TP: <b>{_fmt_price(event.tp)}</b>\n"
    f"{pnl_line(event.profit)}"
    f"----------------------------------\n"
    f"{acct_footer}"
  )
  notifier.send_message(msg)
