"""
worker/gateways/guard.py
────────────────────────
Entry guards shared by every ``<Market>SignalProcessor``: policy checks run
before a LONG/SHORT entry is sent to the broker. A rejected entry is never
placed — it is only logged/persisted/notified by the caller.

Split out of :mod:`worker.gateways.processor` to keep the processor focused on
message dispatch; the guards themselves need only the DB service, the entry
signal, and (for the exposure cap) the worker's settings.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from worker.schemas.signal_schema import SignalActionEnum, SignalSchema

# Defaults used when the setting is absent from the flat settings dict (a
# lightweight test double, or a worker started from an older .env). They mirror
# StrategySettings.max_entry_drift_r_percent / .max_entry_drift_percent.
_DEFAULT_DRIFT_R_PERCENT = 50.0
_DEFAULT_DRIFT_PERCENT = 0.5


def missing_sl_rejection(signal: SignalSchema) -> Optional[str]:
  """Return a reason string when *signal* (a LONG/SHORT entry) carries no usable
  stop-loss, else ``None``.

  Every entry must reach the platform with a protective stop: without one a
  position has no loss bound but the account itself, and nothing on the signal
  path would add one later. A missing, zero or negative ``sl`` is refused
  outright, whatever the sizing mode — in payload-quantity mode the size is not
  bounded by a stop distance either.
  """
  if signal.sl is not None and signal.sl > 0:
    return None
  return (
    f"{signal.symbol} {signal.action.value} rejected: the signal carries no "
    f"stop-loss (sl={signal.sl}). Entries without a protective stop are never "
    f"placed."
  )


def signal_age_rejection(
  signal: SignalSchema, settings: dict, now: Optional[datetime] = None
) -> Optional[str]:
  """Return a reason string when *signal* (a LONG/SHORT entry) is older than
  ``MAX_SIGNAL_AGE_SECONDS``, else ``None``.

  Age is measured from the payload's own ``timestamp``; one without a zone is
  read as UTC. The check only means something when the producer stamps the
  alert's send time in UTC — which is why it is off (0) unless the operator
  turns it on. A timestamp ahead of *now* (clock skew) counts as age 0, never
  as a rejection.
  """
  try:
    max_age = float(settings.get("max_signal_age_seconds") or 0)
  except (TypeError, ValueError):
    return None
  if max_age <= 0:
    return None
  stamp = signal.timestamp
  if stamp.tzinfo is None:
    stamp = stamp.replace(tzinfo=timezone.utc)
  moment = now or datetime.now(timezone.utc)
  age = (moment - stamp).total_seconds()
  if age <= max_age:
    return None
  return (
    f"{signal.symbol} {signal.action.value} rejected: the signal is {age:.0f}s "
    f"old (timestamp {signal.timestamp.isoformat()}), over the {max_age:g}s "
    f"MAX_SIGNAL_AGE_SECONDS limit."
  )


def symbol_open_rejection(
  db_service,
  signal: SignalSchema,
  *,
  allow_multi_strategy: bool = False,
  allow_multi_positions: bool = False,
) -> Optional[str]:
  """Return a reason string when *signal* (a LONG/SHORT entry) must be rejected
  because an order is already open on its symbol, else ``None``.

  One-open-order-per-symbol policy: any active (OPENED/TP1) position on the
  symbol blocks a fresh entry, no matter which strategy holds it. This is
  stricter than MAX_OPEN_ORDERS and intentionally also rejects a same-strategy
  re-entry or scale-in — while any order is live on the symbol, no new order is
  placed. The rejected entry is still logged and forwarded to the broker with
  status REJECTED by the caller.

  Two toggles narrow which open positions count, each along one axis of the
  composite position key (symbol + strategy + signal_uxid):

  * ``allow_multi_strategy`` (FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL, resolved
    per market — see BaseMarketStrategy.allows_multi_strategy_per_symbol)
    exempts *other* strategies' positions: each strategy trades under its own
    magic number there, so a concurrent position is intended, not a netting
    conflict.
  * ``allow_multi_positions`` (FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL, see
    BaseMarketStrategy.allows_multi_positions_per_symbol) exempts positions
    opened by a *different signal* — a different ``signal_uxid``. Only a
    position this same signal already opened still blocks, so a re-entry of one
    signal keeps replacing its own position rather than stacking a second one.
    A signal carrying no ``signal_uxid`` cannot be told apart from the open
    rows, so it is treated as blocking regardless of the toggle.

  Neither toggle relaxes MAX_OPEN_ORDERS — see
  :func:`max_open_orders_rejection`, which counts every active position on the
  account whatever key it lives under.
  """
  open_positions = db_service.get_open_positions_for_flat(symbol=signal.symbol)
  if not open_positions:
    return None
  # Each toggle exempts along its own axis only, so they are applied per
  # position rather than as two filters over the whole list: a row held by
  # ANOTHER strategy is governed by ``allow_multi_strategy`` alone, and its
  # ``signal_uxid`` must never exempt it — otherwise turning on multi-positions
  # would silently switch off the cross-strategy netting guard the operator
  # deliberately left off.
  match_uxid = allow_multi_positions and bool(signal.signal_uxid)
  blocking = []
  for position in open_positions:
    if position.get("strategy") != signal.strategy:
      if not allow_multi_strategy:
        blocking.append(position)
      continue
    if match_uxid and position.get("signal_uxid") != signal.signal_uxid:
      continue
    blocking.append(position)
  if not blocking:
    return None
  holders = sorted({p.get("strategy") for p in blocking if p.get("strategy")})
  held_by = f" (held by {', '.join(holders)})" if holders else ""
  if match_uxid and all(p.get("strategy") == signal.strategy for p in blocking):
    return (
      f"{signal.symbol} already has an open order for signal "
      f"{signal.signal_uxid}{held_by}; entry not placed "
      f"(open position on symbol+strategy+signal_uxid)."
    )
  return (
    f"{signal.symbol} already has an open order{held_by}; "
    f"entry not placed (open position on symbol)."
  )


def max_open_orders_rejection(
  db_service,
  settings: dict,
  signal: SignalSchema,
  *,
  allow_multi_positions: bool = False,
) -> Optional[str]:
  """Return a reason string when *signal* (a LONG/SHORT entry) must be rejected
  because the worker is already at its MAX_OPEN_ORDERS cap, else ``None``.

  The cap is account-wide: it counts every active (OPENED/TP1) position the
  worker tracks, whatever strategy, symbol or signal holds it. Five concurrent
  signals on one symbol therefore fill the same five slots as five signals on
  five different symbols — the toggles that widen the position key never widen
  the cap.

  There is no exemption for a re-entry on a position the entry's own key
  already holds: :func:`symbol_open_rejection` runs first and rejects every such
  entry, so an exemption here could never be reached. (One used to exist, and
  the docs described it as live.) ``allow_multi_positions`` is accepted for a
  uniform guard signature.

  A value of 0 (or unset) disables the limit.
  """
  max_orders = settings.get("max_open_orders")
  if not max_orders or max_orders <= 0:
    return None

  open_positions = db_service.get_open_positions_for_flat()
  open_count = len(open_positions)
  if open_count < max_orders:
    return None
  return (
    f"Max open orders reached ({open_count}/{max_orders}); "
    f"entry not placed (MAX_OPEN_ORDERS)."
  )


def _threshold(settings: dict, key: str, default: float) -> float:
  """Read a drift threshold from the flat settings dict.

  A missing key falls back to *default*; an explicit ``0`` (or a negative value)
  means the operator disabled that check, and is returned as-is so the caller
  can skip it.
  """
  raw = settings.get(key)
  if raw is None:
    return default
  try:
    return float(raw)
  except (TypeError, ValueError):
    return default


def _drift_rejection(
  signal: SignalSchema, live_price: float, settings: dict, quote_label: str
) -> Optional[str]:
  """Reject when the market drifted too far from the price the signal was built
  on, else ``None``.

  Two units, in priority order:

  * **% of planned risk** (``MAX_ENTRY_DRIFT_R_PERCENT``) — the drift measured
    against the signal's own entry→SL distance ("R"). This is the primary rule
    because it is self-normalizing: it means the same thing on BTCUSDT at
    100,000 as on EURUSD at 1.08, and it tightens automatically on a
    tight-stop signal without any per-symbol tuning.
  * **% of price** (``MAX_ENTRY_DRIFT_PERCENT``) — the fallback for a signal
    that carries no SL (or a zero-width one), where there is no risk distance
    to measure against.

  Either threshold set to 0 disables that rule.
  """
  if not signal.price or signal.price <= 0:
    return None
  drift = abs(live_price - signal.price)

  risk_distance = abs(signal.price - signal.sl) if signal.sl else 0.0
  if risk_distance > 0:
    max_r_percent = _threshold(
      settings, "max_entry_drift_r_percent", _DEFAULT_DRIFT_R_PERCENT
    )
    if max_r_percent <= 0:
      return None
    drift_r_percent = drift / risk_distance * 100
    if drift_r_percent <= max_r_percent:
      return None
    return (
      f"{signal.symbol} {signal.action.value} rejected: price moved too far since "
      f"the signal was generated — {quote_label} {live_price} vs signal price "
      f"{signal.price} is a drift of {drift:g} ({drift_r_percent:.1f}% of the "
      f"{risk_distance:g} entry-to-SL risk), over the "
      f"{max_r_percent:g}% MAX_ENTRY_DRIFT_R_PERCENT limit. Entering here would "
      f"take a materially worse price than the signal planned for."
    )

  max_percent = _threshold(settings, "max_entry_drift_percent", _DEFAULT_DRIFT_PERCENT)
  if max_percent <= 0:
    return None
  drift_percent = drift / signal.price * 100
  if drift_percent <= max_percent:
    return None
  return (
    f"{signal.symbol} {signal.action.value} rejected: price moved too far since "
    f"the signal was generated — {quote_label} {live_price} vs signal price "
    f"{signal.price} is a drift of {drift:g} ({drift_percent:.2f}%), over the "
    f"{max_percent:g}% MAX_ENTRY_DRIFT_PERCENT limit (signal carries no SL, so "
    f"the drift is measured against price). Entering here would take a "
    f"materially worse price than the signal planned for."
  )


def stale_signal_rejection(
  signal: SignalSchema, live_price: Optional[float], settings: dict
) -> Optional[str]:
  """Return a reason string when *signal* (a LONG/SHORT entry) is too stale to
  execute at *live_price*, else ``None``.

  A market order always fills at the live quote, never at the price the signal
  was built on. When the market has already run past the signal's own targets,
  filling it opens a position that is broken from the first tick:

  * **Past TP2** — the position opens *beyond* its take-profit, so it is
    instantly in loss by at least the spread with no profit left to capture.
    (Downstream, ``StopValidator`` would silently rewrite the now-unreachable TP
    to just above the entry, hiding the problem rather than surfacing it.)
  * **Past SL** — the position opens at or beyond its stop, so it is stopped
    out effectively on entry.
  * **Drifted too far** — the market has not passed a level yet, but has moved
    enough that the trade no longer resembles the one the signal described. See
    :func:`_drift_rejection` for the units.

  *live_price* is the price the entry would actually fill at (ask for a LONG,
  bid for a SHORT on a quoted market; mark price on a CEX). ``None`` — no quote
  available — skips every check: a missing quote is a data-availability problem,
  and blocking entries on it would be a worse failure than letting the broker
  decide.
  """
  if live_price is None or live_price <= 0:
    return None

  is_long = signal.action == SignalActionEnum.LONG
  quote_label = "ask" if is_long else "bid"

  if signal.tp2:
    passed_tp = live_price >= signal.tp2 if is_long else live_price <= signal.tp2
    if passed_tp:
      return (
        f"{signal.symbol} {signal.action.value} rejected: the market has already "
        f"reached its take-profit — {quote_label} is {live_price} and tp2 is "
        f"{signal.tp2}. Opening now would put the entry "
        f"{'above' if is_long else 'below'} its own target, so the position "
        f"would start in loss with no profit left to take."
      )

  if signal.sl:
    passed_sl = live_price <= signal.sl if is_long else live_price >= signal.sl
    if passed_sl:
      return (
        f"{signal.symbol} {signal.action.value} rejected: the market has already "
        f"reached its stop-loss — {quote_label} is {live_price} and sl is "
        f"{signal.sl}. Opening now would put the entry at or past its own stop, "
        f"so the position would be stopped out immediately."
      )

  return _drift_rejection(signal, live_price, settings, quote_label)
