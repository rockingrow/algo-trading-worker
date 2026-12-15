"""
worker/gateways/signal_handler.py
──────────────────────────────────
Translates an incoming SignalSchema payload into the correct sequence of
market strategy calls, following the three-group logic defined in logic.md:

  Group 1  │ LONG / SHORT  → Open a fresh position (clear any stale one first)
  Group 2  │ TP1           → Partial close + move SL to breakeven (entry price)
  Group 3  │ TP2 / SL / R_SL / FLAT → Full close using ACTUAL volume (no signal qty)

SignalHandler queries SQLite first for exit signals to obtain the tracked
source_ticket, ensuring DB updates always target the correct record even
when the broker re-tickets a position after a partial close.
"""

from typing import Any, Callable, Dict, Optional

from worker.db.errors import PositionStoreUnavailableError
from worker.gateways.market_strategy import BaseMarketStrategy
from worker.interfaces.db_protocol import PositionStoreProtocol
from worker.logger import get_logger
from worker.schemas.position_schema import PositionStatusEnum
from worker.schemas.signal_schema import SignalActionEnum, SignalSchema
from worker.schemas.trade_result import TradeResult, is_no_position

logger = get_logger("worker.gateways.signal_handler")

# Actions that route to the shared "full close" handler. FLAT is intentionally
# NOT here — it has its own strategy-scoped handler (_handle_flat).
_FULL_CLOSE_ACTIONS = {
  SignalActionEnum.TP2,
  SignalActionEnum.SL,
  SignalActionEnum.R_SL,
}


class SignalHandler:
  """
  Orchestrates the correct market execution sequence for every incoming signal.

  Responsibilities:
  - Pre-flight checks (stale position cleanup for LONG/SHORT).
  - SQLite lookup for exit signals to resolve the tracked source_ticket.
  - Routing each SignalActionEnum to the appropriate BaseMarketStrategy method.
  - Returning a structured result dict so the caller can log/notify.
  """

  def __init__(
    self, strategy: BaseMarketStrategy, db_service: PositionStoreProtocol
  ) -> None:
    self.strategy = strategy
    self._db = db_service
    # Action → handler dispatch table. Adding a new action group means adding an
    # entry here (and to the relevant set) rather than editing handle()'s body
    # (Open/Closed).
    self._routes: Dict[SignalActionEnum, Callable[[SignalSchema], TradeResult]] = {
      SignalActionEnum.LONG: self._handle_entry,
      SignalActionEnum.SHORT: self._handle_entry,
      SignalActionEnum.TP1: self._handle_tp1,
      **dict.fromkeys(_FULL_CLOSE_ACTIONS, self._handle_full_close),
      SignalActionEnum.FLAT: self._handle_flat,
    }

  # ------------------------------------------------------------------ #
  #  Market capabilities                                                 #
  # ------------------------------------------------------------------ #

  @property
  def _multi_positions_allowed(self) -> bool:
    """True when the active market may hold several positions of ONE strategy
    on one symbol, told apart by ``signal_uxid``.

    ``getattr`` with a ``False`` default so a strategy implementation that
    predates the capability (or a lightweight test double) keeps the safe
    one-position-per-(strategy, symbol) behaviour.
    """
    return bool(getattr(self.strategy, "allows_multi_positions_per_symbol", False))

  def _uxid_scope(self, signal: SignalSchema) -> Optional[str]:
    """The ``signal_uxid`` to scope DB lookups by, or ``None`` for "any".

    Only when the market allows multiple positions per symbol *and* the payload
    actually carries a uxid is the third key component meaningful. A worker
    with the toggle off, or a payload from a broker that does not send one,
    keeps addressing positions by (strategy, symbol) alone.
    """
    if not self._multi_positions_allowed:
      return None
    return signal.signal_uxid or None

  @property
  def _multi_strategy_allowed(self) -> bool:
    """True when the active market may hold several strategies on one symbol.

    ``getattr`` with a ``False`` default so any strategy implementation that
    predates the capability (or a lightweight test double) keeps the safe
    one-strategy-per-symbol behaviour.
    """
    return bool(getattr(self.strategy, "allows_multi_strategy_per_symbol", False))

  # ------------------------------------------------------------------ #
  #  SQLite lookup helper                                                #
  # ------------------------------------------------------------------ #

  def _get_db_position(
    self, strategy_name: str, symbol: str, signal_uxid: Optional[str] = None
  ) -> Optional[Dict[str, Any]]:
    """Return the single open/TP1 position for this key from SQLite, or None.

    The key is (strategy, symbol) — plus *signal_uxid* when the market allows
    one strategy to hold several positions on a symbol, which is what tells
    them apart (see :meth:`_uxid_scope`).

    Invariant: at most one active position per key should exist at any time. If
    more than one is found (data inconsistency from a prior crash), keep the
    oldest row and mark the extras FORCED_CLOSED so the DB self-heals rather
    than silently ignoring the duplicates. Note the self-heal is scoped to the
    same key: with the uxid in play it never touches a sibling signal's
    legitimate position on the same symbol.
    """
    positions = self._db.get_open_positions_by_strategy(
      strategy_name, symbol, signal_uxid=signal_uxid
    )
    if not positions:
      return None
    if len(positions) > 1:
      logger.error(
        "[SignalHandler] Data inconsistency: %d active DB rows for strategy=%s "
        "symbol=%s signal_uxid=%s. Keeping source_ticket=%s, marking %d "
        "extra(s) FORCED_CLOSED.",
        len(positions),
        strategy_name,
        symbol,
        signal_uxid,
        positions[0]["ref_source_id"],
        len(positions) - 1,
      )
      for dup in positions[1:]:
        self._db.update_position_status(
          ref_source_id=dup["ref_source_id"],
          status=PositionStatusEnum.FORCED_CLOSED,
          comment="Duplicate active position — healed by signal handler",
        )
    return positions[0]

  @staticmethod
  def _foreign_cycle_reason(
    signal: SignalSchema, db_pos: Optional[Dict[str, Any]]
  ) -> Optional[str]:
    """Why *db_pos* must not be closed by *signal*, or ``None`` when it may be.

    With one position per (strategy, symbol) the tracked row is found without
    the ``signal_uxid``, so a late exit of an earlier cycle — an SL alert that
    arrives after the next cycle's entry already filled — would resolve to the
    *new* position and close it. When both the signal and the row carry a uxid
    they must agree; when either lacks one (a legacy row, a position imported by
    the reconciler) the old (strategy, symbol) behaviour is kept, because there
    is nothing to compare.
    """
    if not db_pos:
      return None
    signal_uxid = (signal.signal_uxid or "").strip().upper()
    row_uxid = str(db_pos.get("signal_uxid") or "").strip().upper()
    if not signal_uxid or not row_uxid or signal_uxid == row_uxid:
      return None
    return (
      f"{signal.action.value} for {signal.symbol} belongs to cycle {signal_uxid}, "
      f"but the tracked position is cycle {row_uxid} — not closed (late exit of an "
      f"earlier cycle)."
    )

  # ------------------------------------------------------------------ #
  #  Template: DB lookup + MT5 guard + inject source_ticket              #
  # ------------------------------------------------------------------ #

  def _execute_exit(
    self,
    signal: SignalSchema,
    strategy_fn: Callable[[SignalSchema, Optional[Any]], TradeResult],
    *,
    no_db_comment: str,
    no_mt5_comment: str,
  ) -> TradeResult:
    """
    Shared skeleton for all exit-type signals (TP1, full close).

    1. DB lookup — early return if no tracked position.
    2. Live broker guard — early return if position already gone.
    3. Execute *strategy_fn*, scoped to the tracked position's ticket.
    4. Inject source_ticket from DB into a successful result.

    Step 3 is what makes several positions on one symbol safe: the ticket comes
    from the row the signal's own composite key resolved to, so a TP1/TP2/SL
    never reaches a sibling signal's position. It is passed only when the
    market allows those siblings to exist — otherwise ``None`` keeps the
    original "the strategy's position on this symbol" behaviour, including the
    re-ticketing tolerance SQLite-as-source-of-truth relies on.
    """
    uxid = self._uxid_scope(signal)
    db_pos = self._get_db_position(signal.strategy, signal.symbol, signal_uxid=uxid)
    if not db_pos:
      logger.warning(
        f"[SignalHandler] No DB record for strategy={signal.strategy} "
        f"symbol={signal.symbol} signal_uxid={uxid} action={signal.action.value}. "
        "Position may have been closed already."
      )
      return TradeResult.fail(no_db_comment)

    foreign = self._foreign_cycle_reason(signal, db_pos)
    if foreign is not None:
      logger.warning(f"[SignalHandler] {foreign}")
      return TradeResult.fail(foreign)

    logger.info(
      f"[SignalHandler] DB position found | "
      f"ref_source_id={db_pos['ref_source_id']} ref_id={db_pos['ref_id']} "
      f"signal_uxid={uxid} status={db_pos['status']}"
    )

    position_ticket = db_pos["ref_source_id"] if uxid else None
    if not self.strategy.get_open_positions(
      signal.symbol, strategy=signal.strategy, position_ticket=position_ticket
    ):
      logger.warning(
        f"[SignalHandler] No live broker position for strategy={signal.strategy} "
        f"symbol={signal.symbol} ticket={position_ticket} "
        f"action={signal.action.value}. May have been closed already."
      )
      return TradeResult.no_position(no_mt5_comment)

    result = strategy_fn(signal, position_ticket)
    if result.get("success"):
      result["source_ticket"] = db_pos["ref_source_id"]
    return result

  # ------------------------------------------------------------------ #
  #  Public entry-point                                                  #
  # ------------------------------------------------------------------ #

  def handle(self, signal: SignalSchema) -> TradeResult:
    """
    Process one incoming webhook signal end-to-end.

    Returns a result dict with at minimum:
      { "success": bool, "retcode": int, "comment": str, ... }
    """
    action = signal.action
    symbol = signal.symbol

    logger.info(
      f"[SignalHandler] Handling signal | symbol={symbol} "
      f"action={action.value} | ts={signal.timestamp}"
    )

    route = self._routes.get(action)
    if route is None:
      # Unknown action — should never reach here given validated enum
      logger.error(f"[SignalHandler] Unknown action '{action.value}' — skipping.")
      return TradeResult.fail(f"Unknown action: {action.value}")
    return route(signal)

  # ------------------------------------------------------------------ #
  #  Group 1 — Open position (LONG / SHORT)                             #
  # ------------------------------------------------------------------ #

  def _force_close_stale(
    self, symbol: str, strategy: str, tickets: list
  ) -> TradeResult:
    """Force-close this strategy's stale position(s) on *symbol*.

    *tickets* is one entry per tracked position to close — ``[None]`` for the
    single unscoped close used when positions are keyed by (strategy, symbol)
    alone, or one ticket per tracked row when ``signal_uxid`` is in play. One
    close per ticket, so a duplicate row left by an earlier crash does not
    leave its live position open while the caller marks the row FORCED_CLOSED.

    The first failure aborts (the caller refuses the entry), and the PnL is
    summed across the closes because the caller reports them as one event.
    """
    price = None
    retcode = None
    profit = None
    for ticket in tickets:
      cleanup = self.strategy.close_all_positions(
        symbol,
        reason="STALE_CLEANUP",
        strategy=strategy,
        position_ticket=ticket,
      )
      if not cleanup.get("success"):
        return cleanup
      price = cleanup.get("price")
      retcode = cleanup.get("retcode")
      booked = cleanup.get("profit")
      if booked is not None:
        profit = (profit or 0.0) + booked
    return TradeResult.ok(retcode=retcode, price=price, profit=profit)

  def _handle_entry(self, signal: SignalSchema) -> TradeResult:
    """
    1. Reject if another strategy already holds this symbol (netting conflict),
       unless the market allows multiple strategies per symbol.
    2. Check for any stale position on this symbol and force-close it.
    3. Open a fresh position via strategy.entry (direction in signal.action).
    """
    symbol = signal.symbol
    strategy = signal.strategy
    # Third component of the position key when this market supports it: with a
    # uxid in play every step below is scoped to *this signal's* position, so a
    # sibling signal already running on the symbol is neither closed nor
    # reconciled away by this entry.
    uxid = self._uxid_scope(signal)

    # Guard: reject if another strategy already holds this symbol in the DB.
    # This MUST run before the stale-cleanup below because cancel_all_orders is
    # symbol-scoped, not strategy-scoped — proceeding while another strategy has
    # resting orders on the symbol would silently wipe their SL/TP.
    #
    # Skipped only when the market can really keep the two apart — FOREX with
    # FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL, where each strategy's magic isolates
    # its ticket/SL/TP: there the concurrent position is intended, not a
    # conflict. ``CryptoMarket`` never reports the capability, so the cleanup
    # below can't reach another strategy's orders on a CEX. This strategy's own
    # position is still replaced rather than stacked (step 1 below), so the
    # one-open-order-per-(strategy, symbol) rule holds either way.
    other_holders = {
      r["strategy"]
      for r in self._db.get_open_positions_for_flat(symbol=symbol)
      if r.get("strategy") != strategy
    }
    if other_holders:
      if not self._multi_strategy_allowed:
        logger.warning(
          "[SignalHandler._handle_entry] Netting conflict for %s: already held by "
          "%s — rejecting %s entry to protect their orders.",
          symbol,
          sorted(other_holders),
          strategy,
        )
        return TradeResult.fail(
          f"Netting conflict: {symbol} already held by {sorted(other_holders)}. "
          "Parallel strategies on one symbol are FOREX-only "
          "(FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL).",
          retcode=-1,
        )
      logger.info(
        "[SignalHandler._handle_entry] %s also held by %s — multi-strategy per "
        "symbol is enabled, opening %s alongside them.",
        symbol,
        sorted(other_holders),
        strategy,
      )

    # Step 1 — Pre-flight: close this strategy's stale position to start clean.
    # Scoped to signal.strategy so a concurrent strategy holding a position on
    # the same symbol is untouched (enforced by the guard above), and — when
    # several signals may share the (strategy, symbol) — further scoped to the
    # ticket tracked for this signal's own uxid, so re-sending one signal
    # replaces only its own position.
    forced_closed: list[dict] = []
    cleanup_price: Optional[float] = None
    cleanup_retcode: Optional[int] = None
    cleanup_profit: Optional[float] = None
    db_stale = self._db.get_open_positions_by_strategy(
      signal.strategy, symbol, signal_uxid=uxid
    )
    # One close per tracked ticket when the uxid is in play, so a duplicate row
    # left by an earlier crash does not leave its live position open while the
    # loop below marks the row FORCED_CLOSED. Without a uxid it stays a single
    # unscoped close, exactly as before.
    stale_tickets: list = (
      [r["ref_source_id"] for r in db_stale if r.get("ref_source_id")]
      if uxid
      else [None]
    )
    if uxid and not stale_tickets:
      # Several signals may share this (strategy, symbol) and none of the live
      # positions is tracked as this signal's. Every one of them belongs to a
      # sibling signal, so there is nothing for this entry to clean up — an
      # unscoped close here would flatten trades that are running as intended.
      stale = []
    else:
      stale = [
        pos
        for ticket in stale_tickets
        for pos in self.strategy.get_open_positions(
          symbol, strategy=strategy, position_ticket=ticket
        )
      ]
    if stale:
      logger.warning(
        f"[SignalHandler._handle_entry] Found {len(stale)} stale position(s) "
        f"for strategy={strategy} symbol={symbol} signal_uxid={uxid}. "
        "Force-closing before entering new trade."
      )
      cleanup = self._force_close_stale(symbol, strategy, stale_tickets)
      if not cleanup.get("success"):
        logger.error(
          f"[SignalHandler._handle_entry] Failed to clear stale positions: "
          f"{cleanup.get('comment')}. Aborting entry."
        )
        return TradeResult.fail(
          f"Stale position cleanup failed: {cleanup.get('comment')}",
          retcode=cleanup.get("retcode", -1),
        )
      cleanup_price = cleanup.get("price")
      cleanup_retcode = cleanup.get("retcode")
      # What flattening the stale position booked, so its "Force Closed"
      # notification reports a result like any other close. Stays None when the
      # broker held nothing (nothing was closed, so nothing was booked) — the
      # same condition that leaves price/retcode unset below.
      cleanup_profit = cleanup.get("profit")

    # Reconcile DB records for any active (OPENED/TP1) row on this (strategy,
    # symbol) — independently of whether the broker still had a live position.
    # A prior position may have been closed externally (SL/liquidation on the
    # exchange, manual close, or a missed close event), leaving an orphaned
    # OPENED row that the broker no longer reports. If we skip it here, the
    # fresh position below would violate the one-active-per-(strategy, symbol,
    # signal_uxid) unique index on insert, leaving the new trade live but
    # untracked. Read above, before the broker cleanup, because the ticket it
    # holds is what scopes that cleanup.
    if db_stale:
      comment = (
        "Force-closed by new entry signal"
        if stale
        else "Orphaned DB row cleared by new entry (not live on broker)"
      )
      for pos in db_stale:
        self._db.update_position_status(
          ref_source_id=pos["ref_source_id"],
          status=PositionStatusEnum.FORCED_CLOSED,
          closed_price=cleanup_price,
          gateway_return_code=cleanup_retcode,
          comment=comment,
        )
        forced_closed.append(
          {
            "ref_source_id": pos["ref_source_id"],
            "ref_id": pos["ref_id"],
            "price": cleanup_price,
            "volume": pos.get("volume"),
            "retcode": cleanup_retcode,
            "profit": cleanup_profit,
          }
        )
      logger.info(
        f"[SignalHandler._handle_entry] Cleared {len(db_stale)} active DB "
        f"record(s) for strategy={strategy} symbol={symbol} "
        f"(broker_had_position={bool(stale)})."
      )

    # Step 2 — Open new position
    result = self.strategy.entry(signal)

    if result.get("success"):
      logger.info(
        f"[SignalHandler._handle_entry] Entry OK | "
        f"action={signal.action.value} ticket={result.get('ticket')} "
        f"vol={result.get('volume')} price={result.get('price')}"
      )
    else:
      logger.error(
        f"[SignalHandler._handle_entry] Entry FAILED | "
        f"action={signal.action.value} strategy={strategy} symbol={symbol} "
        f"vol={result.get('volume')} retcode={result.get('retcode')} "
        f"comment={result.get('comment')}"
      )

    if forced_closed:
      result["forced_closed"] = forced_closed
    return result

  # ------------------------------------------------------------------ #
  #  Group 2 — Partial close + move SL to breakeven (TP1)               #
  # ------------------------------------------------------------------ #

  def _handle_tp1(self, signal: SignalSchema) -> TradeResult:
    result = self._execute_exit(
      signal,
      self.strategy.handle_tp1,
      no_db_comment=f"No tracked opening position in DB for {signal.symbol}",
      no_mt5_comment="No open position — likely SL already triggered.",
    )
    if result.get("success"):
      logger.info(
        f"[SignalHandler._handle_tp1] TP1 OK | "
        f"source_ticket={result.get('source_ticket')} "
        f"closed_vol={result.get('volume')} price={result.get('price')}"
      )
    else:
      logger.warning(f"[SignalHandler._handle_tp1] TP1 FAILED: {result.get('comment')}")
    return result

  # ------------------------------------------------------------------ #
  #  Group 3 — Full close by ACTUAL volume (TP2 / SL / R_SL / FLAT)    #
  # ------------------------------------------------------------------ #

  def _handle_full_close(self, signal: SignalSchema) -> TradeResult:
    result = self._execute_exit(
      signal,
      self.strategy.handle_full_close,
      no_db_comment=f"No tracked opening position in DB for {signal.symbol} [{signal.action.value}]",
      no_mt5_comment=f"No open positions to close [{signal.action.value}]",
    )
    if result.get("success"):
      logger.info(
        f"[SignalHandler._handle_full_close] Full close OK | "
        f"action={signal.action.value} source_ticket={result.get('source_ticket')} "
        f"vol={result.get('volume')} price={result.get('price')}"
      )
    else:
      logger.warning(
        f"[SignalHandler._handle_full_close] Full close FAILED | "
        f"action={signal.action.value} retcode={result.get('retcode')} comment={result.get('comment')}"
      )
    return result

  def _db_position_after_close(
    self, signal: SignalSchema, uxid: Optional[str]
  ) -> Optional[Dict[str, Any]]:
    """The tracked row for a FLAT, read after the broker already acted.

    By then the outcome is decided: a store error must not turn a close that
    succeeded into a reported failure, so the row is treated as unknown (the
    reconcile job syncs it once the store answers again).
    """
    try:
      return self._get_db_position(signal.strategy, signal.symbol, signal_uxid=uxid)
    except PositionStoreUnavailableError as exc:
      logger.error(
        "[SignalHandler._handle_flat] Close done but the tracked row is unreadable "
        "(%s) — DB left for the reconcile job | strategy=%s symbol=%s",
        exc,
        signal.strategy,
        signal.symbol,
      )
      return None

  def _flat_owned_position(
    self, signal: SignalSchema, uxid: Optional[str]
  ) -> tuple[Optional[dict], Optional[TradeResult]]:
    """The tracked row a FLAT acts on, and the refusal when it must not act.

    Returns ``(row, None)`` to proceed (``row`` may be None for an unscoped
    FLAT) or ``(row, refusal)`` when the uxid tracks nothing or the row belongs
    to an earlier cycle.
    """
    try:
      owned = self._get_db_position(signal.strategy, signal.symbol, signal_uxid=uxid)
    except PositionStoreUnavailableError:
      if uxid:
        # The tracked row is what scopes the close to this signal's ticket;
        # without it a close could reach a sibling signal's position.
        raise
      # FLAT is not gated on a DB record: the strategy-scoped close below needs
      # no row, and an unreadable store must not keep a position open.
      logger.error(
        "[SignalHandler._handle_flat] Tracked row unreadable — closing the "
        "strategy's %s positions without it.",
        signal.symbol,
      )
      owned = None
    if uxid and not owned:
      logger.warning(
        "[SignalHandler._handle_flat] No tracked position for strategy=%s "
        "symbol=%s signal_uxid=%s — closing nothing, because every live "
        "position on this symbol belongs to a sibling signal.",
        signal.strategy,
        signal.symbol,
        uxid,
      )
      return owned, TradeResult.fail(
        f"No tracked position for {signal.symbol} signal {uxid} [FLAT]"
      )
    foreign = self._foreign_cycle_reason(signal, owned)
    if foreign is not None:
      logger.warning("[SignalHandler._handle_flat] %s", foreign)
      return owned, TradeResult.fail(foreign)
    return owned, None

  def _handle_flat(self, signal: SignalSchema) -> TradeResult:
    """FLAT: close all MT5 positions regardless of DB state, then sync DB.

    Unlike TP2/SL/R_SL, FLAT must not be gated on a DB record. When the DB
    is out of sync (position exists in MT5 but not in DB), other full-close
    handlers would bail early and leave the position open. FLAT always
    attempts the MT5 close first, then reconciles the DB afterward.

    When one strategy may hold several positions on the symbol, a FLAT still
    belongs to the signal that sent it: the close is scoped to the ticket
    tracked for that ``signal_uxid`` so the siblings keep running. If no row
    resolves for the uxid there is nothing this signal owns, and the
    DB-out-of-sync fallback does NOT apply — a strategy-wide close would
    flatten every sibling signal's live position to clean up one that is
    already gone. The untracked position such a fallback exists for is left to
    the close detector / reconciler instead, which is the same trade-off the
    entry path and the unscoped-retry guard below already make.
    """
    uxid = self._uxid_scope(signal)
    owned, refusal = self._flat_owned_position(signal, uxid)
    if refusal is not None:
      return refusal
    position_ticket = owned["ref_source_id"] if (uxid and owned) else None
    result = self.strategy.close_all_positions(
      signal.symbol,
      reason="FLAT",
      strategy=signal.strategy,
      position_ticket=position_ticket,
    )

    if is_no_position(result):
      # Strategy-scoped lookup may have returned empty because the DB is out of
      # sync (positions exist in MT5 but have no DB record, so _filter_by_strategy
      # drops them). Retry without the strategy filter to catch those positions.
      # Only on "nothing to close": a close the broker *refused* found the
      # position fine, and widening the filter would only reach further.
      #
      # Not when multiple strategies may share the symbol: an unscoped close
      # there would flatten the *other* strategies' live positions to clean up
      # this one, which is far worse than leaving an untracked position open for
      # the terminal-close detector / reconciler to pick up.
      if self._multi_strategy_allowed or self._multi_positions_allowed:
        logger.warning(
          "[SignalHandler._handle_flat] Strategy-scoped close found no positions for "
          "strategy=%s symbol=%s — skipping the unscoped retry because other "
          "strategies or signals may hold %s (multi-strategy / multi-positions "
          "per symbol enabled).",
          signal.strategy,
          signal.symbol,
          signal.symbol,
        )
      else:
        logger.warning(
          "[SignalHandler._handle_flat] Strategy-scoped close found no positions for "
          "strategy=%s symbol=%s — retrying without strategy filter (DB may be out of sync)",
          signal.strategy,
          signal.symbol,
        )
        result = self.strategy.close_all_positions(
          signal.symbol, reason="FLAT", strategy=None
        )

    if result.get("success"):
      db_pos = owned or self._db_position_after_close(signal, uxid)
      if db_pos:
        result["source_ticket"] = db_pos["ref_source_id"]
      logger.info(
        "[SignalHandler._handle_flat] FLAT OK | source_ticket=%s vol=%s price=%s",
        result.get("source_ticket"),
        result.get("volume"),
        result.get("price"),
      )
      return result

    if not is_no_position(result):
      # The broker refused (or only partly completed) the close: the position is
      # still live, so the DB row stays open. Syncing it to FLATTED here would
      # publish a flat position to the broker while it keeps trading untracked.
      logger.error(
        "[SignalHandler._handle_flat] FLAT FAILED with a live position — DB row "
        "left open | strategy=%s symbol=%s retcode=%s comment=%s",
        signal.strategy,
        signal.symbol,
        result.get("retcode"),
        result.get("comment"),
      )
      return result

    # MT5 had no positions to close — check if DB has a stale open record
    db_pos = owned or self._db_position_after_close(signal, uxid)
    if db_pos:
      logger.warning(
        "[SignalHandler._handle_flat] No MT5 positions but DB has open record — "
        "marking ref_source_id=%s as FLATTED",
        db_pos["ref_source_id"],
      )
      self._db.update_position_status(
        ref_source_id=db_pos["ref_source_id"],
        status=PositionStatusEnum.FLATTED,
        comment="FLAT signal: position not found in MT5 — DB synced",
        message=signal.model_dump_json(),
      )

    logger.error(
      "[SignalHandler._handle_flat] FLAT FAILED | retcode=%s comment=%s",
      result.get("retcode"),
      result.get("comment"),
    )
    return result
