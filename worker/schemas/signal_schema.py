from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, PrivateAttr, field_validator

from worker.schemas.risk_schema import (
  RiskChoice,
  RiskLevelSchema,
  salvage_risk_levels,
)


class SignalActionEnum(str, Enum):
  """Trading signal actions that the worker can receive and execute."""

  LONG = "LONG"
  SHORT = "SHORT"
  TP1 = "TP1"
  TP2 = "TP2"
  # The one target of a single-target trade: a full close at market, exactly as
  # TP2 is. An entry that has it carries ``tp`` instead of ``tp1``/``tp2``.
  TP = "TP"
  R_SL = "R_SL"
  SL = "SL"
  FLAT = "FLAT"


class SignalStatusEnum(str, Enum):
  """Execution status of a signal as reported back to the broker."""

  OPENED = "OPENED"
  REJECTED = "REJECTED"
  CLOSED = "CLOSED"
  PARTIALLY_CLOSED = "PARTIALLY_CLOSED"
  FLAT = "FLAT"


class ScalingSchema(BaseModel):
  """Scale-in (averaging) multipliers reported by the broker for context.

  The broker has **already applied** these multipliers to the signal it sends:
  ``sl``, ``tp1``, ``tp2`` and ``quantity`` arrive as their final, scaled values.
  The multipliers are passed through purely as metadata — ``tp`` (the factor
  applied to TP1/TP2), ``sl`` (applied to the stop loss) and ``quantity``
  (applied to the order size).

  The worker re-applies **only** ``quantity``, and only when it sizes the entry
  itself (``VOLUME_DECISION_ENABLED`` risk mode ignores ``signal.quantity``) — see
  :meth:`SignalSchema.scale_quantity_factor`. ``tp``/``sl`` are never re-applied;
  the scaled SL/TP already in the payload are used verbatim.

  A ``None`` (or absent) field means no scaling on that dimension. The broker only
  sets these when ``is_scale_position`` is True.
  """

  tp: Optional[float] = None
  sl: Optional[float] = None
  quantity: Optional[float] = None


class SignalSchema(BaseModel):
  """
  Flattened SignalSchema matching the TradingSignal produced by the broker.
  Trading signals (LONG/SHORT/TP1/TP2/TP/SL/R_SL) carry all fields.
  FLAT signals only need strategy, timestamp, action, and symbol.
  """

  strategy: str
  timestamp: datetime
  action: SignalActionEnum
  symbol: str
  # Identity of THIS signal — unique per action, and therefore the de-duplication
  # key: a signal seen live and again in the ACK replay is recognised by this id.
  signal_id: Optional[str] = None
  # Trade-cycle correlation id: the entry and every close (TP1/TP2/TP/SL/R_SL/FLAT)
  # of one trade share the same value. Passed through untouched — never used for
  # dedup (that is signal_id's job); forwarded on outbound TRADE events so the
  # broker can match executions back to a single cycle, and used locally to fold
  # every action of one trade into a single Telegram message (see
  # :mod:`worker.services.cycle_notification_service`).
  signal_uxid: Optional[str] = None
  exit_reason: Optional[str] = None
  price: Optional[float] = None
  quantity: Optional[float] = None
  sl: Optional[float] = None
  tp1: Optional[float] = None
  tp2: Optional[float] = None
  # A single-target entry's one take-profit, sent instead of the ``tp1``/``tp2``
  # pair. A payload may carry both shapes — the broker relays what a producer
  # sends — and the pair then wins; see :attr:`take_profit`.
  tp: Optional[float] = None
  is_running: Optional[bool] = None
  risk_percent: Optional[float] = None
  # The same entry at other risks, keyed "1".."5" (percent). Entries only, and
  # only from a producer that computes them; the fields above stay the book's
  # default. See :mod:`worker.gateways.risk_level`. Input only: the entry is stored
  # and reported with the one bracket it was executed with.
  risk_levels: Optional[dict[str, RiskLevelSchema]] = Field(default=None, exclude=True)
  # Scale-in (averaging) support. When ``is_scale_position`` is True the broker
  # has already scaled SL/TP1/TP2/quantity in this payload and sends the
  # ``scaling`` object as metadata. The worker uses those values as-is and only
  # re-derives the multiplier for self-sized entries — see
  # :meth:`scale_quantity_factor`.
  is_scale_position: Optional[bool] = None
  scaling: Optional[ScalingSchema] = None
  tp1_percent: Optional[float] = None
  move_sl_to_be: Optional[bool] = None
  # Per-position sizing preference sent by the broker: True means "size this
  # entry from the account's real equity and ignore the ``quantity`` in this
  # payload"; False means "use ``quantity`` as sent". It is only consulted when
  # the worker's own ``USE_ACCOUNT_EQUITY`` is left unset (None) — see
  # :meth:`worker.gateways.config.ExecutionConfig.resolve_equity_sizing`.
  use_equity_sizing: Optional[bool] = None

  # What this worker decided about the entry's risk. Private, so that no payload
  # can set it and it never reaches the stored message.
  _risk_choice: Optional[RiskChoice] = PrivateAttr(default=None)

  @field_validator("risk_levels", mode="before")
  @classmethod
  def _salvage_risk_levels(cls, value: Any) -> Any:
    return salvage_risk_levels(value)

  @property
  def risk_choice(self) -> Optional[RiskChoice]:
    """The risk this entry is taken at, or ``None`` before it was decided."""
    return self._risk_choice

  def set_risk_choice(self, choice: RiskChoice) -> None:
    self._risk_choice = choice

  @property
  def take_profit(self) -> Optional[float]:
    """The level an entry rests as its take-profit: ``tp2``, else ``tp``.

    Only one target can rest on the order. A split entry rests ``tp2`` and
    leaves ``tp1`` to a ``TP1`` signal; a single-target entry names its one
    target ``tp``. The pair wins when a payload carries both, so a producer
    that sends the split shape keeps resting exactly what it rested before —
    nothing upstream refuses the mix, and this is where it is resolved.
    """
    return self.tp2 if self.tp2 is not None else self.tp

  def scale_quantity_factor(self) -> float:
    """Quantity multiplier to apply to a *self-computed* entry volume.

    The broker already bakes the scale-in factor into the SL/TP/quantity it
    sends, so those are consumed verbatim — the worker re-applies the factor in
    exactly one case: when ``VOLUME_DECISION_ENABLED`` sizes the entry from risk
    and therefore ignores ``signal.quantity``. Multiplying the risk-derived
    volume by this factor keeps a scale-in entry sized by the same proportion the
    broker intended.

    Returns the ``scaling.quantity`` multiplier for a scale-in signal that
    carries one, else ``1.0`` (leave the computed volume untouched).
    """
    if (
      self.is_scale_position
      and self.scaling is not None
      and self.scaling.quantity is not None
    ):
      return self.scaling.quantity
    return 1.0
