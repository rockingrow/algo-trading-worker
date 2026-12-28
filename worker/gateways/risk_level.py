"""
worker/gateways/risk_level.py
─────────────────────────────
Decides the risk an entry is taken at, and rewrites the entry to match.

Priority, highest first:

1. **Broker** — the account's ``risk_level`` (1–5), set with ``/risk`` in the
   Telegram bot. ``0`` is "default" and decides nothing.
2. **Worker .env** — ``RISK_PERCENTAGE``, when ``USE_CUSTOM_RISK_PERCENTAGE`` is on.
3. **Signal** — the book's own default, the fields the signal carries at top level.

The choice is applied **once**, on a copy of the signal, before the entry guards.
Guards, sizing, the stored position, the TRADE event and the messages then all
read the same levels, and no executor has to know the priority.

A whole percent from 1 to 5 picks the signal's bracket of that level. Any other
percentage, or a signal without that level (TradingView, an older engine), keeps
the book's bracket and changes the size alone.

``quantity_scale`` on the choice says how much larger or smaller that made the
entry. It is stored with the position, because a later ``TP1`` still names the
quantity of the book's own entry.
"""

from __future__ import annotations

from typing import Optional

from worker.gateways.config import ExecutionConfig
from worker.logger import get_logger
from worker.schemas.risk_schema import (
  RISK_LEVEL_DEFAULT,
  RISK_LEVELS,
  RiskChoice,
  RiskLevelSchema,
  RiskSourceEnum,
)
from worker.schemas.signal_schema import SignalActionEnum, SignalSchema

log = get_logger(__name__)


def configured_risk(
  config: ExecutionConfig, broker_level: Optional[int]
) -> tuple[Optional[float], RiskSourceEnum]:
  """The risk percent this worker imposes on every entry, and who set it.
  ``(None, SIGNAL)`` when nobody did and each signal's own default applies."""
  if broker_level and broker_level != RISK_LEVEL_DEFAULT:
    return float(broker_level), RiskSourceEnum.BROKER
  if config.use_custom_risk_percentage:
    return config.risk_percentage, RiskSourceEnum.WORKER_ENV
  return None, RiskSourceEnum.SIGNAL


def apply_risk(
  signal: SignalSchema, config: ExecutionConfig, broker_level: Optional[int]
) -> SignalSchema:
  """Return the entry to execute: *signal* at the risk in force, with the
  decision recorded on ``risk_choice``."""
  book = signal.risk_percent if (signal.risk_percent or 0) > 0 else None
  from_quantity = config.uses_payload_quantity(signal.use_equity_sizing)
  percent, source = configured_risk(config, broker_level)

  if percent is None:
    return _keep_book(signal, config, book, from_quantity)

  level = int(percent) if percent in RISK_LEVELS else None
  bracket = (signal.risk_levels or {}).get(str(level))
  if bracket is not None and _fits(signal, bracket, percent):
    return _with_choice(
      signal,
      RiskChoice(
        bracket.risk_percent,
        source,
        level=level,
        book_percent=book,
        quantity_scale=bracket.quantity / signal.quantity if signal.quantity else 1.0,
      ),
      price=bracket.price if bracket.price is not None else signal.price,
      quantity=bracket.quantity,
      sl=bracket.sl,
      tp=bracket.tp,
      tp1=bracket.tp1,
      tp2=bracket.tp2,
      risk_percent=bracket.risk_percent,
    )

  # Only worth a word when a level was asked for: 2.5% never had a bracket.
  note = (
    f"signal has no usable level {level}, book SL/TP kept"
    if level is not None
    else None
  )
  # At one stop, the size is in proportion to the risk.
  scale = percent / book if book else 1.0
  if not from_quantity:
    return _with_choice(
      signal,
      RiskChoice(percent, source, book_percent=book, note=note, quantity_scale=scale),
      risk_percent=percent,
    )

  # The order is sized from the payload's quantity, which is worth the book's
  # risk at the book's stop, so another risk is that quantity in proportion.
  # Only for a level somebody picked with /risk: a .env percentage has never touched
  # a payload's quantity, and a worker that has carried one for months must not
  # change its size because the signals gained a field.
  if source is RiskSourceEnum.BROKER and signal.quantity and book:
    return _with_choice(
      signal,
      RiskChoice(percent, source, book_percent=book, note=note, quantity_scale=scale),
      quantity=signal.quantity * scale,
      risk_percent=percent,
    )
  ignored = f"{percent:g}% not applied, the signal's own quantity is used"
  log.warning("[RISK] %s %s: %s", signal.symbol, signal.action.value, ignored)
  return _with_choice(
    signal,
    RiskChoice(book, RiskSourceEnum.SIGNAL, book_percent=book, note=ignored),
  )


def _keep_book(
  signal: SignalSchema,
  config: ExecutionConfig,
  book: Optional[float],
  from_quantity: bool,
) -> SignalSchema:
  if book is None and not from_quantity:
    choice = RiskChoice(config.risk_percentage, RiskSourceEnum.WORKER_FALLBACK)
  else:
    choice = RiskChoice(book, RiskSourceEnum.SIGNAL, book_percent=book)
  return _with_choice(signal, choice)


def _with_choice(signal: SignalSchema, choice: RiskChoice, **update) -> SignalSchema:
  """A copy of *signal* carrying *choice*. The alternatives are dropped: from
  here on the entry has one bracket, and that is what gets stored."""
  entry = signal.model_copy(update={"risk_levels": None, **update})
  entry.set_risk_choice(choice)
  log.info(
    "[RISK] %s %s: risk=%s%% level=%s source=%s book=%s%% sl=%s tp=%s tp1=%s "
    "tp2=%s qty=%s",
    entry.symbol,
    entry.action.value,
    choice.percent,
    choice.level,
    choice.source.value,
    choice.book_percent,
    entry.sl,
    entry.tp,
    entry.tp1,
    entry.tp2,
    entry.quantity,
  )
  return entry


def _fits(signal: SignalSchema, level: RiskLevelSchema, percent: float) -> bool:
  """Whether *level* is the same trade as *signal* at another risk: the same
  targets present, every one of them on its proper side of the entry, and no more
  risk than the *percent* that was asked for. Less is fine: the engine caps the
  higher levels at its account's ceiling."""
  if level.risk_percent > percent:
    return False
  for name in ("tp", "tp1", "tp2"):
    if (getattr(signal, name) is None) != (getattr(level, name) is None):
      return False
  price = level.price if level.price is not None else signal.price
  if price is None:
    return False
  side = 1 if signal.action == SignalActionEnum.LONG else -1
  targets = [t for t in (level.tp, level.tp1, level.tp2) if t is not None]
  return (price - level.sl) * side > 0 and all((t - price) * side > 0 for t in targets)
