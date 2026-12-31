"""The samples in ``examples/nats/`` are what the worker and the broker exchange.

``algo-trading-broker`` keeps the same files and tests its own side against them,
so a field renamed in one repository fails a test there instead of vanishing on
the wire: Pydantic drops a key it does not know without a word. That is why "the
sample parses" is not enough here. What the worker sends must equal its sample
exactly, and every key it receives and does not read is listed below with the
reason. Trade events are assembled from a database row, so they are produced here
the way they are in production: written by the repository, published by
``PositionCDC``.

The broker's copies live in another repository, so comparing them needs its
location in ``ALGO_TRADING_BROKER_DIR``. Without it that test skips, because a
checkout next door may be on any branch.
"""

import json
import os
import re
from pathlib import Path

import pytest
from pydantic import BaseModel

from worker.db.repository import PositionRepository
from worker.db.schema import db_init
from worker.jobs.cdc_job import PositionCDC
from worker.schemas.admin_schema import (
  AdminFlatSchema,
  PrivateAdminFlatSchema,
  PrivateAdminSignalControlSchema,
)
from worker.schemas.inbox_schema import (
  SystemWorkerStrategiesUpdateSchema,
  WorkerConnectedAckSchema,
  WorkerConnectedErrorSchema,
  WorkerConnectedSchema,
)
from worker.schemas.position_schema import PositionStatusEnum
from worker.schemas.signal_schema import SignalSchema
from worker.schemas.system_schema import (
  SystemCryptoLeverageInitSchema,
  SystemWorkerSettingsUpdateSchema,
)
from worker.settings import settings

EXAMPLES = Path(__file__).resolve().parents[2] / "examples" / "nats"

#: The sub-strategy behind a scale-in. The levels and size already carry its effect.
UNREAD_IN_SIGNAL = {"scale_strategy"}

#: The shared subject is not scoped to an account or a position.
UNREAD_IN_PUBLIC_FLAT = {"account_id", "ref_id"}

#: Only an account-wide FLAT narrows by these; the switch covers the whole account.
UNREAD_IN_SIGNAL_CONTROL = {"strategy", "symbol", "ref_id"}

RECEIVED = {
  "entry.long": (SignalSchema, UNREAD_IN_SIGNAL),
  "entry.long.scale": (SignalSchema, UNREAD_IN_SIGNAL),
  "entry.long.tp": (SignalSchema, UNREAD_IN_SIGNAL),
  "entry.short": (SignalSchema, UNREAD_IN_SIGNAL),
  "close.flat": (SignalSchema, set()),
  "close.r_sl": (SignalSchema, UNREAD_IN_SIGNAL),
  "close.sl": (SignalSchema, UNREAD_IN_SIGNAL),
  "close.tp": (SignalSchema, UNREAD_IN_SIGNAL),
  "close.tp1": (SignalSchema, UNREAD_IN_SIGNAL),
  "close.tp2": (SignalSchema, UNREAD_IN_SIGNAL),
  "admin.allow_signal": (PrivateAdminSignalControlSchema, UNREAD_IN_SIGNAL_CONTROL),
  "admin.block_signal": (PrivateAdminSignalControlSchema, UNREAD_IN_SIGNAL_CONTROL),
  "admin.flat": (PrivateAdminFlatSchema, set()),
  "admin.flat.all": (AdminFlatSchema, UNREAD_IN_PUBLIC_FLAT),
  "admin.flat.broadcast": (AdminFlatSchema, UNREAD_IN_PUBLIC_FLAT),
  "system.crypto_leverage_init": (SystemCryptoLeverageInitSchema, set()),
  "system.worker_connected_ack": (
    WorkerConnectedAckSchema,
    {"retry_signals.scale_strategy"},
  ),
  "system.worker_connected_ack.crypto": (WorkerConnectedAckSchema, set()),
  "system.worker_connected_error": (WorkerConnectedErrorSchema, set()),
  "system.worker_settings_update": (SystemWorkerSettingsUpdateSchema, set()),
  "system.worker_strategies_update": (SystemWorkerStrategiesUpdateSchema, set()),
}

HANDSHAKE = "system.worker_connected"

#: Each trade event: the entry signal behind the position, then the signal that
#: closed it. ``None`` is a close no strategy signal asked for (the platform's
#: own, or an ADMIN ``FLAT``): the row keeps its entry signal, so the event still
#: carries the entry's levels. After a signal it carries that signal's, all null.
TRADE_EVENTS = {
  "trade.created.opened": ("entry.long", None),
  "trade.created.rejected": ("entry.long", None),
  "trade.created.rejected.open_position": ("entry.long", None),
  "trade.updated.tp1": ("entry.long", "close.tp1"),
  "trade.updated.tp2": ("entry.long", "close.tp2"),
  "trade.updated.tp": ("entry.long.tp", None),
  "trade.updated.sl": ("entry.long", "close.sl"),
  "trade.updated.r_sl": ("entry.long", "close.r_sl"),
  "trade.updated.terminal_closed": ("entry.long", None),
  "trade.updated.forced_closed": ("entry.long", "close.tp1"),
  "trade.updated.flatted": ("entry.long", None),
}

#: Set by the database: they differ on every run, so only their format is compared.
DATABASE_TIMES = ("created_at", "updated_at", "sync_time")


def _load(name):
  return json.loads((EXAMPLES / f"{name}.json").read_text(encoding="utf-8"))


def _unread(document, parsed):
  """Keys of *document* that *parsed* has no field for, nested blocks included."""
  if isinstance(parsed, list):
    return set().union(
      *(_unread(*pair) for pair in zip(document, parsed, strict=True)), set()
    )
  if not isinstance(parsed, BaseModel):
    return set()
  known = set(type(parsed).model_fields)
  missing = set(document) - known
  for key in set(document) & known:
    missing |= {
      f"{key}.{name}" for name in _unread(document[key], getattr(parsed, key))
    }
  return missing


def test_every_sample_is_checked_here():
  assert {path.stem for path in EXAMPLES.glob("*.json")} == {
    *RECEIVED,
    *TRADE_EVENTS,
    HANDSHAKE,
  }


@pytest.mark.parametrize("name", RECEIVED)
def test_received_sample_is_read_in_full(name):
  model, unread = RECEIVED[name]
  document = _load(name)
  parsed = model(**document)
  assert _unread(document, parsed) == unread
  assert getattr(parsed, "dropped", []) == []


def test_handshake_sample_is_exactly_what_the_model_sends():
  document = _load(HANDSHAKE)
  event = WorkerConnectedSchema(**document)
  assert json.loads(event.model_dump_json()) == document


def _published_trade_event(name, document):
  """The event the worker publishes for *name*, given what the platform answered.

  Only the platform's answer and the account come from *document*. Everything the
  worker decides (levels, ids, volume, sync state, time format) is its own."""
  entry_name, close_name = TRADE_EVENTS[name]
  entry = SignalSchema(**_load(entry_name))
  answer = {key: document[key] for key in ("gateway_return_code", "comment")}
  published = []

  class Publisher:
    def publish_confirmed(self, _subject, data):
      published.append(json.loads(data))

  db_init()
  repository = PositionRepository()
  cdc = PositionCDC(
    account_id=document["account_id"],
    account_name=document["account_name"],
    publisher=Publisher(),
    db_service=repository,
    account_info_fn=lambda: {
      "leverage": document["account_leverage"],
      "balance": document["account_balance"],
    },
    market_type=document["market"],
    gateway=document["gateway"],
    closed_pnl_fn=lambda ticket: document["realized_pnl"],
  )
  rejected = document["status"] == PositionStatusEnum.REJECTED.value
  created = document["event"] == "CREATED"
  insert = (
    repository.insert_rejected_position if rejected else repository.insert_position
  )
  insert(
    ref_id=entry.signal_id if rejected else document["ref_source_id"],
    strategy=entry.strategy,
    symbol=entry.symbol,
    action=entry.action.value.lower(),
    volume=entry.quantity,
    opened_price=entry.price,
    message=entry.model_dump_json(),
    strategy_code=int(document["strategy_code"]),
    market_type=document["market"],
    signal_id=entry.signal_id,
    signal_uxid=entry.signal_uxid,
    **(answer if created else {}),
  )
  cdc._poll()
  if not created:
    message = close_name and SignalSchema(**_load(close_name)).model_dump_json()
    repository.update_position_status(
      ref_source_id=document["ref_source_id"],
      status=PositionStatusEnum(document["status"]),
      ref_id=document["ref_id"],
      closed_price=document["closed_price"],
      message=message,
      **answer,
    )
    cdc._poll()
  return published[-1]


@pytest.mark.parametrize("name", TRADE_EVENTS)
def test_trade_sample_is_exactly_what_the_worker_publishes(name, tmp_path, monkeypatch):
  monkeypatch.setattr(settings.database, "file", str(tmp_path / "samples.sqlite"))
  document = _load(name)
  event = _published_trade_event(name, document)
  for key in DATABASE_TIMES:
    for value in (event.pop(key), document.pop(key)):
      never_sent = key == "sync_time" and event["event"] == "CREATED"
      expected = "None" if never_sent else r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d"
      assert re.fullmatch(expected, str(value)), (key, value)
  assert event == document


def test_scaling_sample_is_a_multiplier():
  """The worker multiplies its own volume by this, so a price here mis-sizes."""
  signal = SignalSchema(**_load("entry.long.scale"))
  assert signal.scale_quantity_factor() == signal.scaling.quantity == 0.8


def test_broker_keeps_the_same_samples():
  location = os.environ.get("ALGO_TRADING_BROKER_DIR")
  if not location:
    pytest.skip("ALGO_TRADING_BROKER_DIR is not set")
  theirs = Path(location) / "examples" / "nats"
  shared = {*RECEIVED, *TRADE_EVENTS, HANDSHAKE}
  for prefix in ("entry", "close", "admin", "system", "trade"):
    shared |= {path.stem for path in theirs.glob(f"{prefix}.*.json")}

  def text(folder, name):
    path = folder / f"{name}.json"
    return path.read_text(encoding="utf-8") if path.is_file() else None

  different = [name for name in shared if text(EXAMPLES, name) != text(theirs, name)]
  assert sorted(different) == []
