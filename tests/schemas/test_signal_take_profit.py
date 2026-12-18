"""Tests for the single-target ``TP`` action and the resting take-profit level.

A single-target entry names its one target ``tp``; a split entry rests ``tp2``
and leaves ``tp1`` to a ``TP1`` signal. One level rests on the order, and
:attr:`SignalSchema.take_profit` is that level: ``tp2`` when the payload carries
it, ``tp`` otherwise. Nothing upstream refuses a payload naming both shapes, so
the precedence is pinned here.
"""

import json
from pathlib import Path

from helpers import make_signal

from worker.schemas.position_schema import PositionEvent, PositionStatusEnum
from worker.schemas.signal_schema import SignalActionEnum, SignalSchema


def test_take_profit_is_tp_on_a_single_target_signal():
  signal = make_signal(tp1=None, tp2=None, tp=2050.0)
  assert signal.take_profit == 2050.0


def test_take_profit_is_tp2_on_a_split_signal():
  assert make_signal(tp=None, tp2=2040.0).take_profit == 2040.0


def test_a_split_pair_outranks_tp_when_a_payload_carries_both():
  """The pair wins, so a producer sending both rests what it always rested."""
  signal = make_signal(tp1=2030.0, tp2=2040.0, tp=2050.0)
  assert signal.take_profit == 2040.0


def test_tp_rests_when_the_split_pair_names_no_final_target():
  """``tp1`` alone leaves nothing to rest, so the single target is used."""
  assert make_signal(tp1=2030.0, tp2=None, tp=2050.0).take_profit == 2050.0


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
