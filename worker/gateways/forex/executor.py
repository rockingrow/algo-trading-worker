"""
worker/gateways/forex/executor.py
─────────────────────────────────
Platform-agnostic FOREX order executor — the forex counterpart of
``CryptoExecutor``.

Implements :class:`~worker.interfaces.executor_protocol.TradeExecutorProtocol` so
:class:`~worker.gateways.market_strategy.ForexMarket` drives it exactly like the
crypto strategy drives ``CryptoExecutor``. All platform specifics are delegated to
an injected :class:`~worker.gateways.forex.base.BasePlatformGateway` (MetaTrader 5
today), so the executor is platform-agnostic and unit-testable with a fake gateway.

Magic-number strategy isolation is a forex concept (a CEX has none): each strategy
trades under its own MT5 magic via ``strategy_magic_map``, giving native
broker-level isolation without a DB lookup.
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Tuple

from worker.gateways.config import ExecutionConfig
from worker.gateways.forex.base import (
  SIDE_LONG,
  SIDE_SHORT,
  BasePlatformGateway,
  PlatformPosition,
  SymbolSpec,
)
from worker.gateways.forex.lot_sizing import LotSizer
from worker.gateways.forex.stop_validator import StopValidator
from worker.gateways.position_matching import filter_by_ticket, same_ticket
from worker.interfaces.db_protocol import PositionStoreProtocol
from worker.logger import get_logger
from worker.schemas.signal_schema import SignalSchema
from worker.schemas.trade_result import (
  TradeFailureEnum,
  TradeResult,
  close_batch_result,
)

logger = get_logger("worker.gateways.forex.executor")

_ACTION_SIDE = {"LONG": SIDE_LONG, "SHORT": SIDE_SHORT}

# Fraction of free margin a single entry may consume. The margin figure is a
# snapshot read microseconds before the order leaves: the price moves before it
# fills and commission is debited on top, so an entry sized to the last cent of
# free margin still comes back rejected. The headroom also keeps the account off
# its stop-out level the instant the position opens.
_MARGIN_USABLE_FRACTION = 0.95


_COMMENT_ELLIPSIS = "...."


def _entry_comment(signal_uxid: Optional[str], max_len: int) -> str:
  """The order comment for an entry: the trade cycle's *signal_uxid* and nothing
  else, fitted into the platform's *max_len*.

  The uxid is what ties the ticket in the terminal back to the broker's
  broadcast message for the cycle, so it is the only thing worth the budget; the
  strategy is already identified by the magic number. The platform refuses the
  whole order rather than trimming the comment itself, so an id that does not fit
  keeps its head and tail around an ellipsis — both ends stay searchable. A
  payload without a uxid (an older broker) gets an empty comment rather than a
  stand-in that could be mistaken for one.
  """
  uxid = (signal_uxid or "").strip()
  if len(uxid) <= max_len:
    return uxid
  keep = max(max_len - len(_COMMENT_ELLIPSIS), 0)
  head = keep - keep // 2
  tail = uxid[len(uxid) - keep // 2 :] if keep // 2 else ""
  return f"{uxid[:head]}{_COMMENT_ELLIPSIS}{tail}"[:max_len]


class ForexExecutor:
  """Sends trade orders to a forex platform gateway: open, partial-close, SL
  update, and full-close operations."""

  def __init__(
    self,
    gateway: BasePlatformGateway,
    config: ExecutionConfig,
    db: Optional[PositionStoreProtocol] = None,
    strategy_magic_map: Optional[Dict[str, int]] = None,
  ) -> None:
    self._gateway = gateway
    self._config = config
    self._db = db
    self._lot_sizer = LotSizer(config)
    self._stop_validator = StopValidator()
    self._ftmo = None
    if config.prop_enabled:
      from worker.gateways.forex.ftmo import FtmoGuard

      self._ftmo = FtmoGuard(config, gateway, db)
    self._strategy_magic_map: Dict[str, int] = strategy_magic_map or {}

  # ── Magic-number resolution ───────────────────────────────────────────── #

  def _magic_for(self, strategy: Optional[str]) -> int:
    if not strategy:
      raise ValueError("Strategy must be provided to resolve magic number.")
    if strategy not in self._strategy_magic_map:
      raise KeyError(f"Strategy '{strategy}' not found in strategy_magic_map.")
    return self._strategy_magic_map[strategy]

  def owned_magics(self) -> set:
    """Every magic number this worker owns (used for account-wide queries and
    terminal-close detection)."""
    return set(self._strategy_magic_map.values())

  def strategy_for_magic(self, magic: Optional[int]) -> Optional[str]:
    """The strategy *magic* belongs to, or ``None`` if it maps to nothing.

    The reverse of :meth:`_magic_for`, used when a position has to be attributed
    back to a strategy — importing a live position the DB does not track. The
    map is injective (``StrategySettings`` refuses duplicate magics precisely
    because a shared one defeats per-strategy isolation), so the answer is
    unambiguous when it exists.
    """
    if magic is None:
      return None
    for strategy, mapped in self._strategy_magic_map.items():
      if mapped == magic:
        return strategy
    return None

  def set_strategy_magic_map(self, mapping: Optional[Dict[str, int]]) -> None:
    """Replace the per-strategy magic map at runtime.

    The broker owns the mapping and pushes it in the ``WORKER_CONNECTED_ACK``
    (``strategy_magic_map``, applied before trading starts), so
    :meth:`_magic_for` and :meth:`owned_magics` resolve
    against the broker-managed mapping rather than a static .env value. A copy is
    stored so a later mutation of the caller's dict can't alter it underneath us."""
    self._strategy_magic_map = dict(mapping or {})

  # ── Symbol / volume helpers (delegated to the agnostic math) ──────────── #

  def get_symbol(self, base_symbol: str) -> str:
    return self._gateway.resolve_symbol(base_symbol)

  def _spec(self, base_symbol: str) -> Optional[SymbolSpec]:
    # Quantity conversion and TP1 rounding only need lot rules. A missing
    # quote for converting tick value must never prevent a partial exit.
    read = getattr(self._gateway, "get_volume_spec", self._gateway.get_symbol_spec)
    return read(self._gateway.resolve_symbol(base_symbol))

  def convert_quantity_to_lots(self, symbol: str, quantity: float) -> float:
    return self._lot_sizer.convert_quantity_to_lots(self._spec(symbol), quantity)

  def normalize_volume(self, symbol: str, volume: float) -> float:
    return self._lot_sizer.normalize_volume(self._spec(symbol), volume)

  def _resolve_capital(self, equity_sizing: Optional[bool] = None) -> Optional[float]:
    """Fixed account allocation or the gateway's current equity."""
    if not equity_sizing:
      if self._config.balance is not None:
        return self._config.balance
      return self._config.capital
    account = self._gateway.get_account()
    equity = account.get("equity") if account else None
    return equity if equity and math.isfinite(equity) and equity > 0 else None

  # ── Position queries ──────────────────────────────────────────────────── #

  def get_open_positions(
    self, symbol: str, strategy: Optional[str] = None
  ) -> List[PlatformPosition]:
    """Open positions for the resolved symbol, scoped to this worker by magic.

    With *strategy* given, keep only that strategy's positions (native magic
    isolation); otherwise every position this worker owns for the symbol.
    """
    resolved = self.get_symbol(symbol)
    positions = self._gateway.get_positions(resolved)
    if strategy is None:
      owned = self.owned_magics()
      return [p for p in positions if p.magic in owned]
    magic = self._magic_for(strategy)
    return [p for p in positions if p.magic == magic]

  def get_all_open_positions(
    self, strategy: Optional[str] = None
  ) -> List[PlatformPosition]:
    """All open positions across symbols owned by this worker (optionally one
    strategy)."""
    positions = self._gateway.get_positions()
    if strategy is None:
      owned = self.owned_magics()
      return [p for p in positions if p.magic in owned]
    magic = self._magic_for(strategy)
    return [p for p in positions if p.magic == magic]

  def close_single_position(
    self, pos: PlatformPosition, reason: str = "FLAT"
  ) -> TradeResult:
    """Close a single position (its ``symbol`` is already resolved)."""
    result = self._gateway.close_position(pos, comment=f"Full Close {reason}")
    if result.get("success"):
      result["comment"] = f"Closed [{reason}]"
    return result

  # ── Entry: open a new LONG / SHORT position ───────────────────────────── #

  def open_position(self, signal: SignalSchema) -> TradeResult:
    """Open a new market order (LONG → BUY, SHORT → SELL)."""
    side = _ACTION_SIDE.get(signal.action.value)
    if side is None:
      logger.warning(
        f"open_position called with unsupported action: '{signal.action.value}'"
      )
      return TradeResult.fail("Action Mapping Failed")

    symbol = self.get_symbol(signal.symbol)
    spec = self._gateway.get_symbol_spec(symbol)
    tick = self._gateway.get_tick(symbol)
    if tick is None:
      return TradeResult.fail("No tick / market data unavailable")
    price = tick.ask if side == SIDE_LONG else tick.bid
    # A non-positive quote is "no market data", whatever the gateway says: pricing
    # an entry off zero would size the lot against a meaningless SL distance and
    # push the stops to the wrong side of the market (broker retcode 10016).
    if price <= 0:
      logger.error(
        f"[open_position] Unusable {symbol} quote (bid={tick.bid} ask={tick.ask}) — "
        "refusing to price an entry off zero."
      )
      return TradeResult.fail("No tick / market data unavailable")

    # Stops are validated BEFORE the lot is sized. The broker's minimum stop
    # distance can push the SL further from the entry than the signal asked for,
    # and the lot must be sized on the stop that will actually be placed:
    # risk_cash is spread over the real SL distance, so sizing on the signal's
    # (narrower) stop and then submitting the widened one silently makes the
    # position risk more than RISK_PERCENTAGE of capital.
    # One take-profit rests on the order: ``tp`` on a single-target entry, else
    # ``tp2``. ``tp1`` never rests — it runs as a partial close on a TP1 signal.
    sl, tp = self._stop_validator.validate_stops(
      spec, side, tick, signal.sl, signal.take_profit
    )

    sizing = {}
    requested_volume = self._resolve_entry_volume(
      signal, spec, price, sl, sizing=sizing
    )
    volume = self._fit_volume_to_margin(symbol, side, requested_volume, price, spec)
    if volume is None:
      return TradeResult.fail(
        f"Insufficient free margin for {requested_volume} lot on {symbol}",
        volume=requested_volume,
      )

    # Asked again on the lot about to be sent: the entry guard judged an earlier
    # quote and equity read, and a stale position may have been closed since.
    over_risk = self._risk_ceiling_rejection(signal, spec, price, sl, volume)
    if over_risk is not None:
      logger.error(f"[open_position] {over_risk}")
      return TradeResult.fail(over_risk, volume=volume)

    if self._ftmo:
      reason = self._ftmo_check(signal, symbol, side, spec, price, sl, volume)
      if reason:
        return TradeResult.fail(
          reason, volume=volume, failure=TradeFailureEnum.NOT_SENT
        )

    comment = _entry_comment(
      signal.signal_uxid,
      getattr(
        self._gateway, "order_comment_max", BasePlatformGateway.order_comment_max
      ),
    )
    result = self._gateway.place_order(
      symbol=symbol,
      side=side,
      volume=volume,
      price=price,
      sl=sl,
      tp=tp,
      magic=self._magic_for(signal.strategy),
      comment=comment,
    )
    if sizing:
      result["sizing_base"] = sizing["base"]
    if volume != requested_volume:
      # Report the cut the way a broker-widened stop is reported: the lot on the
      # trade's notification is not the lot sizing asked for, and a reduction
      # nobody mentions reads as a perfectly normal entry — while it actually
      # means the risk percentage the message quotes was never applied to this
      # position, and the capital base is larger than the account.
      result["requested_volume"] = requested_volume
    return result

  def get_entry_price(self, signal: SignalSchema) -> Optional[float]:
    """The price a market entry for *signal* would fill at right now, or ``None``
    when no tick is available.

    Same side convention as :meth:`open_position` (ask for a LONG, bid for a
    SHORT), so the staleness guard judges the signal against the price the order
    would really get rather than a mid-price the broker never quotes.
    """
    side = _ACTION_SIDE.get(signal.action.value)
    if side is None:
      return None
    tick = self._gateway.get_tick(self.get_symbol(signal.symbol))
    if tick is None:
      return None
    return tick.ask if side == SIDE_LONG else tick.bid

  # ── Risk ceiling ──────────────────────────────────────────────────────── #

  def _ftmo_check(self, signal, symbol, side, spec, price, sl, volume=None):
    if spec is None or not sl or not signal.sl or signal.sl <= 0:
      return "FTMO requires a valid symbol and protective stop."
    if not all(
      math.isfinite(v) and v > 0
      for v in (
        price,
        sl,
        signal.sl,
        spec.contract_size,
        spec.tick_value,
        spec.tick_size,
        spec.volume_step,
        spec.volume_min,
      )
    ):
      return "FTMO invalid stop, price or contract."
    if (side == SIDE_LONG and signal.sl >= price) or (
      side == SIDE_SHORT and signal.sl <= price
    ):
      return "FTMO original stop has already been crossed."
    intended = self._intended_lot(signal, spec, price, sl)
    if not intended or not math.isfinite(intended) or intended <= 0:
      return "FTMO cannot verify the intended lot."
    final = volume is not None
    if not final:
      requested = self._resolve_entry_volume(signal, spec, price, sl)
      volume = self._fit_volume_to_margin(symbol, side, requested, price, spec)
    if volume is None:
      return "FTMO cannot confirm sufficient free margin."
    return self._ftmo.rejection(signal, symbol, side, volume, price, sl, final=final)

  def entry_risk_rejection(self, signal: SignalSchema) -> Optional[str]:
    """A reason to refuse *signal* because its lot would risk more than
    ``FOREX_MAX_RISK_RATIO`` times what was asked for, else ``None``.

    Sizing cannot go below the broker's minimum lot, so on a small account the
    lot is lifted to it and the position risks a multiple of the configured
    percentage. The comparison is lot against lot: what
    :meth:`_resolve_entry_volume` would send over the exact lot before rounding.
    At one stop distance that is the ratio of the risks, and it holds for a lot
    sized from risk and for one converted from the payload quantity.

    With the ceiling on, an entry whose intended lot cannot be worked out (no
    symbol spec, no equity, no tick value) is refused as well: sizing answers
    those cases with a minimum lot of unknown risk. Two cases are left to the
    order path: no quote, which it refuses itself, and risk sizing without a
    stop, where there is no risk to compare.

    Margin is not considered. It can only shrink the lot, and never below the
    minimum that this check is about.
    """
    max_ratio = self._config.forex_max_risk_ratio
    if max_ratio <= 0 and not self._ftmo:
      return None
    side = _ACTION_SIDE.get(signal.action.value)
    if side is None:
      return None

    symbol = self.get_symbol(signal.symbol)
    spec = self._gateway.get_symbol_spec(symbol)
    tick = self._gateway.get_tick(symbol)
    if self._ftmo and (spec is None or tick is None or min(tick.bid, tick.ask) <= 0):
      return "FTMO requires a current two-sided quote and symbol details."
    if spec is None:
      return self._risk_ceiling_rejection(signal, None, 0.0, None)
    if tick is None:
      return None
    price = tick.ask if side == SIDE_LONG else tick.bid
    if price <= 0:
      return None
    # The stop the order would really carry, as in open_position.
    sl, _ = self._stop_validator.validate_stops(
      spec, side, tick, signal.sl, signal.take_profit
    )
    reason = self._risk_ceiling_rejection(signal, spec, price, sl)
    if self._ftmo and not reason:
      return self._ftmo_check(signal, symbol, side, spec, price, sl)
    return reason

  def _risk_ceiling_rejection(
    self,
    signal: SignalSchema,
    spec: Optional[SymbolSpec],
    price: float,
    sl: Optional[float],
    volume: Optional[float] = None,
  ) -> Optional[str]:
    """A reason to refuse sending *volume* lots for *signal*, else ``None``.
    With no *volume* yet, it is the lot sizing would give.

    The one rule behind :meth:`entry_risk_rejection` and the final check in
    :meth:`open_position`. The intended lot reads the equity itself, so a sizing
    that fell back to a minimum lot on a failed read is still judged.
    """
    max_ratio = self._config.forex_max_risk_ratio
    if max_ratio <= 0:
      return None
    label = f"{signal.symbol} {signal.action.value}"
    unverifiable = (
      f"{label} rejected: the risk of this entry cannot be worked out ({{}}), so it "
      "cannot be checked against FOREX_MAX_RISK_RATIO."
    )
    if spec is None:
      return unverifiable.format("no symbol specification")
    if not sl and not self._config.uses_payload_quantity(signal.use_equity_sizing):
      return None
    intended = self._intended_lot(signal, spec, price, sl)
    if intended is None or intended <= 0:
      return unverifiable.format("check equity, quantity, stop and tick value")

    if volume is None:
      volume = self._resolve_entry_volume(signal, spec, price, sl)
    ratio = volume / intended
    # The tolerance keeps a ratio that is exactly the limit on the allowed side.
    if ratio <= max_ratio + 1e-9:
      return None
    return (
      f"{label} rejected: the lot would be {volume:g} but the intended risk allows "
      f"{intended:.4g}, {ratio:.1f}x the risk asked for and over the {max_ratio:g}x "
      f"FOREX_MAX_RISK_RATIO limit (broker minimum lot {spec.volume_min:g})."
    )

  def _intended_lot(
    self, signal: SignalSchema, spec: SymbolSpec, price: float, sl: Optional[float]
  ) -> Optional[float]:
    """The exact lot *signal* asks for, before the broker's step and limits, or
    ``None`` when it cannot be worked out. Follows the same sizing mode as
    :meth:`_resolve_entry_volume`."""
    if self._config.uses_payload_quantity(signal.use_equity_sizing):
      if not signal.quantity or spec.contract_size <= 0:
        return None
      return signal.quantity / spec.contract_size
    capital = self._resolve_capital(
      self._config.resolve_equity_sizing(signal.use_equity_sizing)
    )
    if capital is None or sl is None:
      return None
    risk = self._resolve_risk_percent(signal)[0] * signal.scale_quantity_factor()
    return self._lot_sizer.unclamped_risk_lot(spec, price, sl, risk, capital)

  def _resolve_risk_percent(self, signal: SignalSchema) -> Tuple[float, str]:
    """Risk percentage for *signal* before scale-in, and where it came from."""
    # The broker's or .env's own choice is already in signal.risk_percent, see
    # worker.gateways.risk_level.
    # A missing OR non-positive signal risk (upstream sends 0.0 when it has no
    # opinion) means "unspecified": fall back to the configured RISK_PERCENTAGE.
    # A literal 0% would otherwise zero risk_cash and floor every entry to the
    # minimum lot regardless of CAPITAL/equity.
    if signal.risk_percent is not None and signal.risk_percent > 0:
      return signal.risk_percent, "signal"
    return self._config.risk_percentage, "config"

  def _resolve_entry_volume(
    self,
    signal: SignalSchema,
    spec: Optional[SymbolSpec],
    price: float,
    sl: Optional[float],
    *,
    sizing=None,
  ) -> float:
    """Entry lot: risk-based when VOLUME_DECISION is on (min lot if no SL or
    equity unavailable), otherwise the signal's own quantity converted to lots.

    *sl* is the **effective** stop — the signal's, after ``StopValidator`` has
    widened it to satisfy the broker's minimum stop distance — not ``signal.sl``.
    Risk sizing divides risk_cash by the SL distance, so it must use the stop the
    order will really carry or the position's true risk drifts from the
    configured percentage.
    """
    # Sizing mode, highest priority first: USE_ACCOUNT_EQUITY (env) →
    # signal.use_equity_sizing → VOLUME_DECISION_ENABLED (legacy).
    equity_sizing = self._config.resolve_equity_sizing(signal.use_equity_sizing)
    if self._config.uses_payload_quantity(signal.use_equity_sizing):
      volume = self.convert_quantity_to_lots(signal.symbol, signal.quantity)
      logger.info(
        f"[open_position] Payload quantity mode (equity_sizing={equity_sizing}) "
        f"| qty={signal.quantity} → lot={volume}"
      )
      return volume

    if not sl:
      volume = spec.volume_min if spec else 0.01
      logger.warning(
        "[open_position] VOLUME_DECISION_ENABLED but no SL in signal. "
        "Falling back to minimum lot."
      )
      return volume

    risk, risk_source = self._resolve_risk_percent(signal)
    # Scale-in: the broker's pre-scaled signal.quantity is ignored in risk mode,
    # so re-apply the scale-in factor here (1.0 for a normal entry). Sizing is
    # linear in risk, so scaling risk scales the resulting lot by the same factor.
    scale_factor = signal.scale_quantity_factor()
    risk *= scale_factor

    capital = self._resolve_capital(equity_sizing)
    if capital is None:
      if self._ftmo or self._config.balance is not None:
        from worker.gateways.errors import PositionsUnavailableError

        raise PositionsUnavailableError("Live equity sizing unavailable")
      logger.error(
        "[open_position] Equity sizing requested but account equity unavailable — using min lot."
      )
      return 0.01

    if sizing is not None:
      sizing["base"] = capital
    volume = self._lot_sizer.calculate_lot_size(spec, price, sl, risk, capital)
    capital_src = "account_equity" if equity_sizing else f"balance={capital}"
    # Surface the widened stop explicitly: the lot below is smaller than the
    # signal's own SL would have produced, and that difference is what keeps the
    # position inside its risk budget.
    sl_note = (
      f" (broker stop distance widened SL {signal.sl} → {sl})"
      if signal.sl and sl != signal.sl
      else ""
    )
    logger.info(
      f"[open_position] VOLUME_DECISION mode | {capital_src} "
      f"risk={risk}% (source={risk_source}, "
      f"scale_factor={scale_factor}) sl={sl}{sl_note} → lot={volume}"
    )
    return volume

  # ── Margin pre-flight ─────────────────────────────────────────────────── #

  def _free_margin(self) -> Optional[float]:
    """Margin the account still has free, or ``None`` when the platform did not
    report it (the pre-flight is then skipped rather than guessed at)."""
    account = self._gateway.get_account()
    if not account:
      return None
    # MT5 spells it ``margin_free``; ``free_margin`` is accepted too so a gateway
    # that models the snapshot the other way round is not silently skipped.
    for key in ("margin_free", "free_margin"):
      value = account.get(key)
      if value is not None:
        try:
          return float(value)
        except (TypeError, ValueError):
          return None
    return None

  def _fit_volume_to_margin(
    self,
    symbol: str,
    side: str,
    volume: float,
    price: float,
    spec: Optional[SymbolSpec],
  ) -> Optional[float]:
    """The entry volume the account can actually carry, or ``None`` to refuse it.

    Sizing answers "how much risk", never "how much margin": the lot comes out of
    RISK_PERCENTAGE of the capital base and is clamped only against the broker's
    volume_min/volume_max. A worker whose CAPITAL is larger than the money really
    in the account therefore sizes entries it cannot margin — with CAPITAL at its
    1000 default and a funded-with-40 account, every entry is roughly 25× too big
    — and each one comes back from the broker as retcode 10019 ("No money"),
    which costs the trade and says nothing about the lot that caused it.

    So the lot is priced against free margin before the order is sent and, when
    it does not fit, reduced to the largest step the account can carry: margin is
    linear in volume for a given symbol, so the shortfall ratio gives that lot
    directly, and the reduced lot is re-priced rather than assumed to fit. Only
    when the broker's minimum lot is itself unaffordable is the entry refused,
    with the numbers in the message.

    Shrinking only ever lowers the position's risk below the configured
    percentage, never above it. The pre-flight is skipped — *volume* returned
    unchanged — whenever it cannot be run: a platform that does not price margin,
    no account snapshot, or no symbol spec to round a replacement lot with.
    """
    required = self._gateway.calc_margin(symbol, side, volume, price)
    if self._ftmo and (
      not required or not math.isfinite(required) or required <= 0 or spec is None
    ):
      return None
    if required is None or required <= 0 or spec is None:
      return volume

    free = self._free_margin()
    if self._ftmo and (not free or not math.isfinite(free) or free <= 0):
      return None
    if free is None:
      return volume

    budget = free * _MARGIN_USABLE_FRACTION
    if required <= budget:
      logger.debug(
        f"[open_position] Margin check {symbol}: lot={volume} needs {required:.2f}, "
        f"free={free:.2f}."
      )
      return volume

    # ``min`` because this is a cap, not a sizing rule: ``normalize_volume``
    # floors to the broker's step but never returns less than volume_min, so it
    # can hand back more than was asked for on an already-minimal lot.
    affordable = min(
      volume, self._lot_sizer.normalize_volume(spec, volume * budget / required)
    )
    affordable_margin = self._gateway.calc_margin(symbol, side, affordable, price)
    if self._ftmo and (
      not affordable_margin
      or not math.isfinite(affordable_margin)
      or affordable_margin <= 0
    ):
      return None
    if affordable_margin is not None and affordable_margin > budget:
      logger.error(
        f"[open_position] Insufficient free margin on {symbol}: lot {affordable} "
        f"needs {affordable_margin:.2f} but only {free:.2f} is free "
        f"({_MARGIN_USABLE_FRACTION:.0%} usable). Entry refused."
      )
      return None

    logger.warning(
      f"[open_position] Lot reduced to fit free margin on {symbol}: {volume} "
      f"(needs {required:.2f}) → {affordable}, free margin {free:.2f}. "
      "Risk sizing is running on a capital base larger than the account — check "
      "CAPITAL / USE_ACCOUNT_EQUITY."
    )
    return affordable

  # ── TP1: partial close ────────────────────────────────────────────────── #

  def partial_close_position(
    self,
    symbol: str,
    close_volume: float,
    position_ticket: Optional[int] = None,
    strategy: Optional[str] = None,
    fallback_close_price: Optional[float] = None,
  ) -> TradeResult:
    # ``fallback_close_price`` is accepted for a uniform executor contract but
    # unused here: MT5 reports the deal's own realized PnL, so a close never has
    # to be valued at the signal's price the way an avgPrice=0 crypto fill does.
    positions = self.get_open_positions(symbol, strategy=strategy)
    if not positions:
      logger.warning(f"[partial_close] No open positions found for {symbol}")
      return TradeResult.no_position()

    pos = self._pick(positions, position_ticket)
    if pos is None:
      return self._ticket_not_found("partial_close", symbol, position_ticket)
    # Clamp so we never close more than is actually open.
    safe_volume = min(close_volume, pos.volume)

    result = self._gateway.close_position(
      pos, volume=safe_volume, comment="Partial Close TP1"
    )
    if result.get("success"):
      result["source_ticket"] = str(pos.ticket)
    return result

  def update_position_sl(
    self,
    symbol: str,
    new_sl: float,
    position_ticket: Optional[int] = None,
    strategy: Optional[str] = None,
  ) -> TradeResult:
    positions = self.get_open_positions(symbol, strategy=strategy)
    if not positions:
      logger.warning(f"[update_sl] No open positions found for {symbol}")
      return TradeResult.no_position()

    pos = self._pick(positions, position_ticket)
    if pos is None:
      return self._ticket_not_found("update_sl", symbol, position_ticket)
    return self._gateway.modify_sl(pos, new_sl)

  # ── TP2 / TP / SL / R_SL: full close ──────────────────────────────────── #

  def close_all_positions(
    self,
    symbol: str,
    reason: str = "CLOSE",
    strategy: Optional[str] = None,
    fallback_close_price: Optional[float] = None,
    position_ticket: Optional[Any] = None,
  ) -> TradeResult:
    """Close ALL open positions for the symbol at actual broker volume.

    ``position_ticket`` narrows the close to that one position — what an exit
    carries when one strategy holds several positions on the symbol
    (FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL) and only the signal's own must be
    closed. ``None`` keeps the original close-everything behaviour.

    ``fallback_close_price`` is part of the shared executor contract but unused
    here — MT5 reads each close's realized PnL from its own deal, so it never
    needs to value the close at the signal's price (see ``partial_close_position``).
    """
    if self._ftmo and reason == "STALE_CLEANUP":
      return TradeResult.fail("FTMO refuses to replace an existing position.")
    positions = filter_by_ticket(
      self.get_open_positions(symbol, strategy=strategy), position_ticket
    )
    if not positions:
      logger.warning(
        "[close_all] No open positions found for %s (ticket=%s)",
        symbol,
        position_ticket,
      )
      return TradeResult.no_position()

    closed: List[Any] = []
    failed: List[Any] = []
    for pos in positions:
      result = self._gateway.close_position(pos, comment=f"Full Close {reason}")
      if result.get("success"):
        closed.append(result)
      else:
        failed.append(result)
        logger.error(
          f"[close_all] Failed to close ticket {pos.ticket}: {result.get('comment')}"
        )
    return close_batch_result(
      closed,
      failed,
      source_ticket=str(positions[0].ticket),
      reason=reason,
      nothing_closed_comment=f"Failed to close positions [{reason}]",
    )

  # ── Helpers ───────────────────────────────────────────────────────────── #

  @staticmethod
  def _pick(
    positions: List[PlatformPosition], ticket: Optional[Any]
  ) -> Optional[PlatformPosition]:
    """The position carrying *ticket*, or the first one when no ticket is given.

    ``None`` when a ticket was named and is not live. Falling back to another
    position there would partial-close or re-stop a position the caller never
    asked about — with several positions per symbol, a sibling signal's.
    """
    if ticket is None:
      return positions[0]
    return next((p for p in positions if same_ticket(p.ticket, ticket)), None)

  @staticmethod
  def _ticket_not_found(op: str, symbol: str, ticket: Any) -> TradeResult:
    logger.warning("[%s] Ticket %s is not open on %s", op, ticket, symbol)
    return TradeResult.fail(
      f"Position {ticket} not found", failure=TradeFailureEnum.TICKET_NOT_FOUND
    )
