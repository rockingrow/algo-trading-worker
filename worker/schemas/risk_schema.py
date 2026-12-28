"""
worker/schemas/risk_schema.py
─────────────────────────────
Vocabulary of the risk an entry is taken at: the alternatives a signal offers
(:class:`RiskLevelSchema`) and the one that was chosen (:class:`RiskChoice`).

Pure data. Who wins between the broker, ``.env`` and the signal is decided in
:mod:`worker.gateways.risk_level`.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, ValidationError

#: The levels an owner can pick. Level N risks N percent of the capital base.
RISK_LEVELS = (1, 2, 3, 4, 5)
#: The broker's "no choice of my own": follow ``.env``, else the signal. A number
#: and not null, because a null setting means "not pushed, leave it as it is".
RISK_LEVEL_DEFAULT = 0


class RiskSourceEnum(str, Enum):
  """Where the risk of an entry was set."""

  BROKER = "BROKER"
  WORKER_ENV = "WORKER_ENV"
  SIGNAL = "SIGNAL"
  #: The signal named no risk and nobody chose one: ``RISK_PERCENTAGE`` fills in.
  WORKER_FALLBACK = "WORKER_FALLBACK"


class RiskLevelSchema(BaseModel):
  """One alternative bracket of an entry, sized for its own risk."""

  price: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  quantity: float = Field(gt=0, allow_inf_nan=False)
  sl: float = Field(gt=0, allow_inf_nan=False)
  tp: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  tp1: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  tp2: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  risk_percent: float = Field(gt=0, allow_inf_nan=False)


def salvage_risk_levels(raw: Any) -> Optional[dict[str, RiskLevelSchema]]:
  """Keep the levels that are usable, dropping the rest.

  The block is an extra: whatever is wrong with it must not cost the entry, which
  is complete without it. A level that is missing here is reported on the entry
  that asked for it.
  """
  if not isinstance(raw, dict):
    return None
  known = {str(level) for level in RISK_LEVELS}
  kept: dict[str, RiskLevelSchema] = {}
  for key, value in raw.items():
    if str(key) not in known:
      continue
    try:
      kept[str(key)] = RiskLevelSchema.model_validate(value)
    except ValidationError:
      continue
  return kept or None


@dataclass(frozen=True)
class RiskChoice:
  """The risk an entry is taken at, and where that was set."""

  percent: Optional[float]
  source: RiskSourceEnum
  #: The signal's level whose bracket the entry carries; None when it keeps the
  #: book's own bracket.
  level: Optional[int] = None
  #: What the signal asks for by itself.
  book_percent: Optional[float] = None
  #: Why the choice could not be followed to the letter, if so.
  note: Optional[str] = None
  #: Size of this entry relative to the one the signal asked for. The signals that
  #: follow name their quantity for the latter, so a TP1 is multiplied by it.
  quantity_scale: float = 1.0
