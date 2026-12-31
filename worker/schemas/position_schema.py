from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict

from worker.settings import MarketTypeEnum


class PositionStatusEnum(str, Enum):
  """Lifecycle status values for a tracked position row in SQLite."""

  OPENED = "OPENED"
  TP1 = "TP1"
  TP2 = "TP2"
  # Closed by a TP signal: the one target of a single-target trade.
  TP = "TP"
  SL = "SL"
  R_SL = "R_SL"
  TERMINAL_CLOSED = "TERMINAL_CLOSED"
  FORCED_CLOSED = "FORCED_CLOSED"
  FLATTED = "FLATTED"
  # Entry that was never sent to the broker because a worker-side policy blocked
  # it (e.g. MAX_OPEN_ORDERS reached). Recorded for audit and forwarded to the
  # broker via the TRADE subject so the rejected signal is visible end-to-end.
  REJECTED = "REJECTED"


class PositionEventType(str, Enum):
  """Whether the NATS TRADE event represents a new position or an update to an existing one."""

  CREATED = "CREATED"
  UPDATED = "UPDATED"


class PositionEvent(BaseModel):
  """Event payload published to the NATS TRADE subject whenever a row in the
  worker's SQLite `positions` table is inserted or updated."""

  model_config = ConfigDict(use_enum_values=True)

  event: PositionEventType
  account_id: str
  account_name: Optional[str] = None
  market: MarketTypeEnum
  # account_id alone is not a unique worker identity (can collide across
  # markets/gateways) — gateway is sent alongside market so the broker can
  # upsert by the full composite key (market, gateway, account_id).
  gateway: str = ""

  id: int
  ref_source_id: str
  ref_id: str
  strategy: str
  symbol: str
  action: str
  volume: float
  opened_price: float
  closed_price: Optional[float] = None
  status: str
  gateway_return_code: Optional[int] = None
  comment: Optional[str] = None
  message: Optional[str] = None
  created_at: Optional[str] = None
  updated_at: Optional[str] = None
  sync_status: Optional[str] = None
  sync_time: Optional[str] = None

  # Signal-derived fields (parsed from `message` JSON) needed for broker upsert
  # the first time a position is seen.
  signal_id: Optional[str] = None
  # Trade-cycle correlation id echoed from the broker signal. Entry and every
  # close event of a trade share the same value; the broker uses it to gather
  # this worker's executions under one cycle. Never used for dedup.
  signal_uxid: Optional[str] = None
  strategy_code: Optional[str] = None
  sl: Optional[float] = None
  tp1: Optional[float] = None
  tp2: Optional[float] = None
  tp: Optional[float] = None
  risk_percent: float = 0.0

  # MT5 account snapshot — required to create a Trade record on the broker.
  account_leverage: Optional[int] = None
  exit_reason: Optional[str] = None
  realized_pnl: Optional[float] = None
  account_balance: Optional[float] = None
