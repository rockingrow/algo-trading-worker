"""
worker/gateways/forex/mt5/symbol_resolver.py
────────────────────────────────────────────
Resolves a base symbol (e.g. ``XAUUSD``) to the broker's actual tradeable
symbol name (e.g. ``XAUUSDc``) and caches the result.

Extracted from ``MT5Executor`` so symbol resolution has a single reason to
change (Single Responsibility) and can be reused/mocked independently.
"""

from __future__ import annotations

import time

from worker.interfaces.mt5_gateway_protocol import Mt5GatewayProtocol
from worker.logger import get_logger

logger = get_logger("worker.gateways.forex.mt5.symbol_resolver")

# How long to wait for the terminal's first quote after subscribing a symbol.
_TICK_WAIT_TIMEOUT = 2.0
_TICK_WAIT_INTERVAL = 0.1


class SymbolResolver:
  """Maps base symbols to tradeable broker symbols, with an in-memory cache."""

  def __init__(
    self,
    mt5_api: Mt5GatewayProtocol,
    tick_wait_timeout: float = _TICK_WAIT_TIMEOUT,
    tick_wait_interval: float = _TICK_WAIT_INTERVAL,
  ) -> None:
    self._mt5 = mt5_api
    self._cache: dict[str, str] = {}
    self._tick_wait_timeout = tick_wait_timeout
    self._tick_wait_interval = tick_wait_interval

  def get_symbol(self, base_symbol: str) -> str:
    """Dynamically find the tradeable symbol name (e.g., XAUUSD -> XAUUSDc)."""
    if base_symbol in self._cache:
      return self._cache[base_symbol]

    symbols = self._mt5.symbols_get(group=f"*{base_symbol}*")
    if not symbols:
      logger.warning(f"No symbols found matching {base_symbol}")
      return base_symbol

    candidates = [
      sym
      for sym in symbols
      if sym.name.startswith(base_symbol)
      and sym.trade_mode != self._mt5.SYMBOL_TRADE_MODE_DISABLED
    ]
    # An exact name that exists but is not tradeable right now must not hand the
    # signal to a longer prefix match (``USTECx100``), and the fallback must not be
    # cached: return the base so the trade fails cleanly and retry on the next call.
    if not any(s.name == base_symbol for s in candidates) and any(
      s.name == base_symbol for s in symbols
    ):
      logger.warning(
        f"{base_symbol} exists but trading is disabled — not substituting "
        "a different symbol"
      )
      return base_symbol

    if not candidates:
      return base_symbol

    # ``symbols_get`` returns broker order, so taking the first prefix match let a
    # different instrument win — ``USTECx100`` (a distinct contract with its own
    # lot size) listed ahead of ``USTEC``. An exact name is the instrument the
    # signal asked for; failing that, the shortest name is the base plus the
    # shortest broker suffix (``XAUUSDm``), the least likely to be another product.
    # ``min`` returns the first of equal keys, so equal lengths keep broker order.
    sym = min(candidates, key=lambda s: (s.name != base_symbol, len(s.name)))
    if len(candidates) > 1:
      names = ", ".join(s.name for s in candidates)
      logger.info(f"Several symbols match {base_symbol} ({names}) — using {sym.name}")

    if sym.name != base_symbol:
      # The name alone cannot tell a broker suffix (``XAUUSDm``) from another
      # contract (``USTECx100``), so make a non-exact pick visible to the operator.
      logger.warning(
        f"No exact symbol {base_symbol} on the broker — trading {sym.name}, "
        "which may be a different contract; verify its lot size and tick value"
      )

    if not sym.visible:
      self._mt5.symbol_select(sym.name, True)
      self._await_first_tick(sym.name)

    logger.info(f"Resolved symbol: {base_symbol} -> {sym.name}")
    self._cache[base_symbol] = sym.name
    return sym.name

  def _await_first_tick(self, name: str) -> None:
    """Block briefly until a symbol just added to Market Watch has a live quote.

    ``symbol_select`` only *asks* the terminal to subscribe; the first tick lands
    a moment later. Reading ``symbol_info_tick`` inside that window yields a tick
    with ``bid == ask == 0.0``, so the very first signal for a symbol would be
    priced off zero and rejected by the broker. Poll until the quote is real, or
    give up after the timeout — the caller's own tick check then fails the trade
    cleanly instead of sending a bogus order.
    """
    deadline = time.monotonic() + self._tick_wait_timeout
    while True:
      tick = self._mt5.symbol_info_tick(name)
      if tick and tick.bid > 0 and tick.ask > 0:
        return
      if time.monotonic() >= deadline:
        logger.warning(
          f"No quote for {name} after waiting {self._tick_wait_timeout}s — "
          "symbol may be outside its trading session."
        )
        return
      time.sleep(self._tick_wait_interval)
