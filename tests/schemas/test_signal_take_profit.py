"""Tests for the single-target ``TP`` action and the resting take-profit level.

A single-target entry names its one target ``tp`` and carries no ``tp1``/``tp2``;
a split entry rests ``tp2``. Either way one level rests on the order, and
:attr:`SignalSchema.take_profit` is that level.
"""

import json
from pathlib import Path

from helpers import make_signal

from worker.schemas.position_schema import PositionEvent, PositionStatusEnum
from worker.schemas.signal_schema import SignalActionEnum, SignalSchema


def test_take_profit_is_tp_on_a_single_target_signal():
  signal = make_signal(tp1=None, tp2=None, tp=2050.0)
  assert signal.take_profit == 2050.0


def test_take_profit_falls_back_to_tp2():
  assert make_signal(tp=None, tp2=2040.0).take_profit == 2040.0


def test_take_profit_is_none_without_a_target():
  assert make_signal(tp1=None, tp2=None).take_profit is None


def test_tp_action_parses():
  assert make_signal(SignalActionEnum.TP).action is SignalActionEnum.TP


# ── The published samples parse ────────────────────────────────────────────── #

_EXAMPLES = Path(__file__).resolve().parents[2] / "examples" / "nats"


def test_single_target_entry_sample_rests_tp():
  signal = SignalSchema(**json.loads((_EXAMPLES / "entry.long.tp.json").read_text()))
  assert signal.tp1 is None and signal.tp2 is None
  assert signal.take_profit == signal.tp


def test_tp_close_sample_parses():
  signal = SignalSchema(**json.loads((_EXAMPLES / "close.tp.json").read_text()))
  assert signal.action is SignalActionEnum.TP


def test_tp_trade_event_sample_parses():
  event = PositionEvent(**json.loads((_EXAMPLES / "trade.updated.tp.json").read_text()))
  assert event.status == PositionStatusEnum.TP.value
  assert event.tp is not None and event.tp2 is None
