"""Tests for worker/gateways/risk_level.py — whose risk an entry is taken at, and
what that does to the entry (broker > .env > signal)."""

from dataclasses import replace

import pytest
from helpers import make_signal

from worker.gateways.risk_level import apply_risk
from worker.schemas.risk_schema import RiskSourceEnum
from worker.schemas.signal_schema import SignalActionEnum

LEVELS = {
  "1": {"price": 2000.0, "quantity": 5, "sl": 1995.0, "tp": 2010.0, "risk_percent": 1},
  "2": {"price": 2000.0, "quantity": 7, "sl": 1993.0, "tp": 2014.0, "risk_percent": 2},
  "4": {"price": 2000.0, "quantity": 9, "sl": 1990.0, "tp": 2020.0, "risk_percent": 4},
}


def _signal(**overrides):
  fields = {
    "quantity": 9,
    "sl": 1990.0,
    "tp1": None,
    "tp2": None,
    "tp": 2020.0,
    "risk_percent": 4.0,
    "risk_levels": LEVELS,
  }
  return make_signal(**{**fields, **overrides})


def _env(config, percent):
  return replace(config, use_custom_risk_percentage=True, risk_percentage=percent)


def _payload_sized(config):
  return replace(config, use_account_equity=False)


def test_the_broker_wins_over_env_and_signal(config):
  entry = apply_risk(_signal(), _env(config, 2.0), 1)
  assert (entry.sl, entry.tp, entry.quantity) == (1995.0, 2010.0, 5)
  assert entry.risk_percent == 1
  choice = entry.risk_choice
  assert choice.source is RiskSourceEnum.BROKER
  assert (choice.percent, choice.level, choice.book_percent) == (1, 1, 4.0)


@pytest.mark.parametrize("broker_level", [0, None])
def test_a_broker_on_default_leaves_it_to_env(config, broker_level):
  entry = apply_risk(_signal(), _env(config, 2.0), broker_level)
  assert (entry.sl, entry.risk_percent) == (1993.0, 2)
  assert entry.risk_choice.source is RiskSourceEnum.WORKER_ENV


@pytest.mark.parametrize("broker_level", [0, None])
def test_env_risk_does_nothing_until_it_is_enabled(config, broker_level):
  signal = _signal()
  entry = apply_risk(signal, replace(config, risk_percentage=1.0), broker_level)
  assert (entry.sl, entry.tp, entry.quantity) == (1990.0, 2020.0, 9)
  assert entry.risk_percent == 4.0
  assert entry.risk_choice.source is RiskSourceEnum.SIGNAL
  assert entry.risk_choice.percent == 4.0


def test_a_short_takes_its_own_side_of_the_bracket(config):
  short = {"quantity": 5, "sl": 2005.0, "tp": 1990.0, "risk_percent": 1}
  signal = _signal(
    action=SignalActionEnum.SHORT, sl=2010.0, tp=1980.0, risk_levels={"1": short}
  )
  entry = apply_risk(signal, config, 1)
  assert (entry.price, entry.sl, entry.tp) == (2000.0, 2005.0, 1990.0)


def test_a_percentage_between_levels_keeps_the_book_bracket(config):
  entry = apply_risk(_signal(), _env(config, 2.5), 0)
  assert (entry.sl, entry.tp, entry.risk_percent) == (1990.0, 2020.0, 2.5)
  assert entry.risk_choice.level is None
  assert entry.risk_choice.note is None


def test_a_signal_without_levels_changes_size_only_and_says_so(config):
  entry = apply_risk(_signal(risk_levels=None), config, 1)
  assert (entry.sl, entry.tp, entry.risk_percent) == (1990.0, 2020.0, 1.0)
  assert "no usable level 1" in entry.risk_choice.note


@pytest.mark.parametrize(
  "broken",
  [
    {"quantity": 5, "sl": 2005.0, "tp": 2010.0, "risk_percent": 1},  # stop above
    {"quantity": 5, "sl": 1995.0, "tp": 1999.0, "risk_percent": 1},  # target below
    {"quantity": 5, "sl": 1995.0, "tp2": 2010.0, "risk_percent": 1},  # other shape
    {"quantity": 0, "sl": 1995.0, "tp": 2010.0, "risk_percent": 1},
    {"quantity": 5, "tp": 2010.0, "risk_percent": 1},
    "garbage",
  ],
)
def test_a_broken_level_is_not_traded_and_costs_nothing_else(config, broken):
  signal = _signal(risk_levels={**LEVELS, "1": broken})
  entry = apply_risk(signal, config, 1)
  assert (entry.sl, entry.tp, entry.risk_percent) == (1990.0, 2020.0, 1.0)
  assert apply_risk(signal, config, 2).sl == 1993.0


@pytest.mark.parametrize("block", ["garbage", [], {"9": LEVELS["1"]}, {}])
def test_an_unusable_block_does_not_refuse_the_signal(block):
  assert _signal(risk_levels=block).risk_levels is None


def test_payload_quantity_is_the_levels_own(config):
  assert apply_risk(_signal(), _payload_sized(config), 1).quantity == 5


def test_payload_quantity_is_rescaled_when_the_level_is_missing(config):
  # 9 at 4% is worth 2.25 at 1% over the same stop.
  entry = apply_risk(_signal(risk_levels=None), _payload_sized(config), 1)
  assert entry.quantity == pytest.approx(2.25)
  assert entry.risk_choice.source is RiskSourceEnum.BROKER


def test_env_risk_never_touches_the_quantity_of_a_signal_without_levels(config):
  # What such a worker did before levels existed, and the message must not claim
  # a risk the order does not carry.
  signal = _signal(risk_levels=None)
  entry = apply_risk(signal, _env(_payload_sized(config), 1.0), 0)
  assert entry.quantity == 9
  assert entry.risk_choice.source is RiskSourceEnum.SIGNAL
  assert "1% not applied" in entry.risk_choice.note


def test_a_quantity_without_a_stated_risk_cannot_be_rescaled(config):
  signal = _signal(risk_levels=None, risk_percent=None)
  entry = apply_risk(signal, _payload_sized(config), 1)
  assert entry.quantity == 9
  assert "not applied" in entry.risk_choice.note


@pytest.mark.parametrize("stated", [None, 0.0])
def test_a_signal_without_a_risk_falls_back_to_risk_percentage(config, stated):
  entry = apply_risk(_signal(risk_levels=None, risk_percent=stated), config, 0)
  assert entry.risk_choice.percent == config.risk_percentage
  assert entry.risk_choice.source is RiskSourceEnum.WORKER_FALLBACK


def test_the_signal_itself_is_left_alone_and_the_stored_json_has_one_bracket(config):
  signal = _signal()
  entry = apply_risk(signal, config, 1)
  assert signal.sl == 1990.0 and signal.risk_choice is None
  assert "risk_levels" not in entry.model_dump()
  assert "risk_choice" not in entry.model_dump_json()


def test_a_payload_cannot_set_the_choice():
  assert _signal(risk_choice={"percent": 9}, _risk_choice=9).risk_choice is None


# ── A level never adds risk or size nobody asked for ──────────────────────── #


def test_a_level_stating_more_risk_than_its_number_is_not_traded(config):
  lying = {**LEVELS["1"], "risk_percent": 10}
  entry = apply_risk(_signal(risk_levels={"1": lying}), config, 1)
  assert (entry.sl, entry.risk_percent) == (1990.0, 1)
  assert "no usable level 1" in entry.risk_choice.note


def test_a_level_capped_at_the_accounts_ceiling_is_traded(config):
  capped = {**LEVELS["4"], "risk_percent": 3}
  entry = apply_risk(_signal(risk_levels={"5": capped}), config, 5)
  assert (entry.risk_choice.level, entry.risk_percent) == (5, 3)


@pytest.mark.parametrize("percent", [2.5, 5.0, 10.0])
def test_env_risk_without_a_level_leaves_a_payload_quantity_alone(config, percent):
  # LEVELS has no 5: the signal carries levels, just not this one.
  entry = apply_risk(_signal(), _env(_payload_sized(config), percent), 0)
  assert entry.quantity == 9
  assert entry.risk_choice.source is RiskSourceEnum.SIGNAL
  assert entry.risk_choice.quantity_scale == 1.0


# ── The size of the entry relative to the signal's, for its TP1 ───────────── #


def test_the_scale_follows_the_size_the_entry_was_given(config):
  payload = _payload_sized(config)
  no_levels = _signal(risk_levels=None)
  assert apply_risk(_signal(), payload, 1).risk_choice.quantity_scale == 5 / 9
  assert apply_risk(no_levels, payload, 1).risk_choice.quantity_scale == 0.25
  assert apply_risk(no_levels, config, 2).risk_choice.quantity_scale == 0.5
  assert apply_risk(_signal(), config, 0).risk_choice.quantity_scale == 1.0
