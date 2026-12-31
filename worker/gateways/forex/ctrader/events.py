"""Consume unsolicited closes off the WebSocket thread under the signal lock."""

import json
import queue
import threading
from datetime import datetime, timezone

from worker.gateways.forex.ctrader.client import matches
from worker.gateways.forex.ctrader.symbols import close_profit
from worker.gateways.forex.terminal_close import (
  TerminalClosedEvent,
  TerminalCloseReason,
  record_close,
)
from worker.logger import get_logger

log = get_logger(__name__)


class CloseJob:
  def __init__(self, events, magics, db, notifier, volume_spec):
    self.events = events
    self.magics = magics
    self.db = db
    self.notifier = notifier
    self.volume_spec = volume_spec

  def start(self, stop_event, serialize):
    handle = serialize(self.handle)

    def drain():
      while not stop_event.is_set():
        try:
          event = self.events.get(timeout=1)
        except queue.Empty:
          continue
        try:
          handle(event)
        except Exception:
          log.exception("Could not persist cTrader close. Reconciliation required.")

    threading.Thread(target=drain, name="ctrader-closes", daemon=True).start()

  def handle(self, event):
    position = event["position"]
    ticket = str(position["positionId"])
    if not matches(position["positionStatus"], 2, "POSITION_STATUS_CLOSED"):
      return
    row = self.db.get_position(ref_source_id=ticket)
    if not row or row["status"] not in {"OPENED", "TP1"}:
      return
    label = position["tradeData"].get("label")
    if label not in {f"qte:{magic}" for magic in self.magics()}:
      return
    order = event.get("order", {})
    deal = event["deal"]
    if str(deal["positionId"]) != ticket:
      return
    price = float(deal["executionPrice"])
    entry = float(row["opened_price"])
    sl, tp = position.get("stopLoss"), position.get("takeProfit")
    reason = TerminalCloseReason.MANUAL
    if order.get("isStopOut"):
      reason = TerminalCloseReason.STOP_OUT
    elif matches(order.get("orderType"), 4, "STOP_LOSS_TAKE_PROFIT"):
      if sl and (not tp or abs(price - sl) <= abs(price - tp)):
        reason = TerminalCloseReason.SL
      elif tp:
        reason = TerminalCloseReason.TP
    # A position event contains the last stop, whereas terminal_close_status
    # compares the fill against the original stop to distinguish R_SL.
    try:
      original_sl = float(json.loads(row.get("gateway_message") or "{}")["sl"])
    except (ValueError, TypeError, KeyError):
      original_sl = sl
    event = TerminalClosedEvent(
      source_ticket=ticket,
      deal_ticket=str(deal["dealId"]),
      symbol=row["symbol"],
      close_reason=reason,
      deal_reason=0,
      close_price=price,
      close_volume=int(deal["filledVolume"])
      / (100 * self.volume_spec(row["symbol"]).contract_size),
      close_time=datetime.fromtimestamp(
        int(deal["executionTimestamp"]) / 1000, tz=timezone.utc
      ),
      entry_price=entry,
      sl=original_sl,
      tp=tp,
      account=None,
      profit=close_profit(deal),
    )
    record_close(event, self.db, self.notifier)
