"""
worker/gateways/forex/base.py
─────────────────────────────
Platform-agnostic FOREX gateway abstraction.

Every forex trading platform (MetaTrader 5 today; a future MT6 beside it) is
integrated by implementing :class:`BasePlatformGateway`. Nothing above this layer
(:class:`~worker.gateways.forex.executor.ForexExecutor`, the signal processor)
imports a concrete platform — they depend only on this contract, which is the
whole point of the factory pattern: swapping or adding a platform never touches
business logic.

Mirrors :mod:`worker.gateways.crypto.base` (``BaseExchangeGateway`` +
``SymbolFilter`` / ``ExchangePosition``); the value types below are the forex
counterparts a CEX does not need (MT5 lots/points/contract-size vs. exchange
step/tick filters).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from worker.schemas.trade_result import TradeResult

# Broker-neutral side vocabulary the rest of the worker speaks.
SIDE_LONG = "LONG"
SIDE_SHORT = "SHORT"


@dataclass
class SymbolSpec:
  """Per-symbol trading rules, read once from the platform and consumed by the
  agnostic lot-sizing / stop-validation math. Mirrors every ``symbol_info`` field
  the FOREX sizing logic needs."""

  resolved_name: str
  point: float
  digits: int
  volume_min: float
  volume_step: float
  volume_max: float
  tick_value: float  # value of one tick for one lot (MT5 trade_tick_value)
  tick_size: float  # price increment (MT5 trade_tick_size)
  contract_size: float  # units per lot (MT5 trade_contract_size)
  stops_level: int  # minimum stop distance in points (MT5 trade_stops_level)


@dataclass
class Tick:
  """Current best bid/ask for a symbol."""

  bid: float
  ask: float


@dataclass
class PlatformPosition:
  """A live position on the platform.

  Exposes the ``volume`` / ``price_open`` attributes the broker-neutral
  market-strategy logic reads (see
  :meth:`~worker.gateways.market_strategy.ExecutorBackedMarket.handle_tp1`).
  ``side`` is SIDE_LONG / SIDE_SHORT; the concrete gateway maps it back to the
  platform's own buy/sell encoding when closing.
  """

  ticket: int
  magic: Optional[int]
  side: str  # SIDE_LONG / SIDE_SHORT
  volume: float
  price_open: float
  sl: float = 0.0
  tp: float = 0.0
  symbol: str = ""  # resolved platform symbol name
  signal_uxid: Optional[str] = None


class BasePlatformGateway(ABC):
  """Contract every forex-platform adapter must implement.

  Order methods return a :class:`~worker.schemas.trade_result.TradeResult`.
  Symbol arguments are the *resolved* platform symbol (callers resolve via
  :meth:`resolve_symbol` first), matching how ``MT5Executor`` worked.
  """

  name: str = "BASE"
  managed_session = False
  stable_tickets = False

  # ── Lifecycle ─────────────────────────────────────────────────────────── #

  @abstractmethod
  def connect(self) -> bool:
    """Establish the platform connection. Return True if usable."""

  def close(self) -> None:  # noqa: B027 - optional hook
    """Release the platform connection."""

  @abstractmethod
  def is_connected(self) -> bool:
    """Return True if the platform is currently reachable."""

  @abstractmethod
  def reconnect(self, max_attempts: int = 0, delay_seconds: float = 10.0) -> bool:
    """Reconnect with retries (``max_attempts=0`` → unlimited)."""

  def restart_terminal(self, startup_wait: float = 15.0) -> bool:  # pragma: no cover
    """Hard-restart the platform's terminal process where applicable.

    Default no-op (returns False) for platforms with no local terminal.
    """
    return False

  # ── Account ───────────────────────────────────────────────────────────── #

  @abstractmethod
  def get_account(self) -> Optional[Dict[str, Any]]:
    """Account snapshot (must include ``balance`` / ``equity`` where available)."""

  @abstractmethod
  def get_account_footer(self) -> str:
    """Human-readable account footer appended to notifications."""

  def calc_margin(
    self, symbol: str, side: str, volume: float, price: float
  ) -> Optional[float]:
    """Margin *volume* of *symbol* would lock up at *price*, in account currency.

    Optional hook, used as an order pre-flight: a platform that cannot price it
    returns ``None`` (the default) and the caller then submits the order without
    a margin check, exactly as it did before this hook existed. Returning a real
    figure lets :class:`~worker.gateways.forex.executor.ForexExecutor` shrink or
    refuse an entry the account cannot carry instead of collecting the broker's
    "No money" rejection.
    """
    return None

  # ── Market data / rules ───────────────────────────────────────────────── #

  @abstractmethod
  def resolve_symbol(self, base_symbol: str) -> str:
    """Resolve a base symbol (e.g. ``XAUUSD``) to the tradeable platform name."""

  @abstractmethod
  def get_symbol_spec(self, symbol: str) -> Optional[SymbolSpec]:
    """Return the trading rules for *symbol* (already resolved)."""

  @abstractmethod
  def get_tick(self, symbol: str) -> Optional[Tick]:
    """Return the current bid/ask for *symbol* (already resolved)."""

  # ── Positions ─────────────────────────────────────────────────────────── #

  @abstractmethod
  def get_positions(self, symbol: Optional[str] = None) -> List[PlatformPosition]:
    """Return live positions, optionally filtered to *symbol*."""

  # ── Orders ────────────────────────────────────────────────────────────── #

  # Longest order comment the platform accepts. Part of the contract because the
  # caller composes the comment and therefore needs its budget: a truncation
  # done down here can only drop the tail, and the tail is the part of the
  # signal_uxid that tells two cycles apart. The default is the strictest known
  # limit (MetaTrader 5's Python wrapper); a platform that takes more raises it.
  order_comment_max: int = 29

  @abstractmethod
  def place_order(
    self,
    symbol: str,
    side: str,
    volume: float,
    price: float,
    sl: Optional[float],
    tp: Optional[float],
    magic: int,
    comment: str,
  ) -> TradeResult:
    """Open a market order. *side* is SIDE_LONG/SIDE_SHORT."""

  @abstractmethod
  def close_position(
    self,
    position: PlatformPosition,
    volume: Optional[float] = None,
    comment: str = "Close",
  ) -> TradeResult:
    """Close (or partially close) *position* with a counter-direction market order.

    *volume* defaults to the position's full volume; pass a smaller value for a
    partial close.
    """

  @abstractmethod
  def modify_sl(self, position: PlatformPosition, new_sl: float) -> TradeResult:
    """Move the stop-loss of *position* to *new_sl* (preserving its TP)."""

  # ── Realized PnL ──────────────────────────────────────────────────────── #

  def get_position_realized_pnl(  # pragma: no cover - default no-op
    self, position_ticket: Any
  ) -> Optional[float]:
    """Total realized PnL of a closed position, or ``None`` when unavailable.

    Asked by the reconciler, which finds out a position is gone without ever
    seeing the close, so it has no :class:`TradeResult` to read a figure off —
    only the ticket, and that ticket comes straight out of the DB row, where
    every reference is TEXT. An implementation talking to a typed platform API
    must therefore coerce it rather than forward it as it arrives. A platform
    that cannot look up a historical position keeps the default and its reconcile
    notification reports the PnL as unknown, which is the honest answer rather
    than a number derived from a stale quote.

    Closes the worker performs itself do **not** go through here: they report
    their PnL on the ``TradeResult`` returned by :meth:`close_position`.
    """
    return None

  # ── Event ingestion ───────────────────────────────────────────────────── #

  def create_close_detection_job(
    self, magic_numbers, db_service, notifier, weekend_trading=False
  ):  # pragma: no cover - default no-op
    """Return a startable job that detects platform-side closes (terminal SL/TP/
    stop-out/manual), or ``None`` when the platform pushes such events instead.

    *magic_numbers* is a **callable** returning the magics the worker currently
    owns, not a fixed set: the broker re-pushes the strategy→magic map on every
    handshake, so the job must resolve it per scan rather than hold a snapshot.

    *weekend_trading* says the connection is kept over the FOREX weekend, so the
    job must not slow down when it finds the platform offline there.

    The returned object must expose ``start(stop_event=...)``.
    """
    return None
