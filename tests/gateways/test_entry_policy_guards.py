"""Tests for the payload-only entry guards: no stop-loss, and too old.

Both run before any lookup, and both turn an entry into a REJECTED row rather
than an order.
"""

from datetime import datetime, timedelta, timezone

from helpers import make_signal

from worker.gateways import guard
from worker.schemas.signal_schema import SignalActionEnum

NOW = datetime(2026, 5, 29, 10, 0, 0, tzinfo=timezone.utc)


# ── Missing stop-loss ────────────────────────────────────────────────────── #


def test_entry_with_sl_is_allowed():
  assert guard.missing_sl_rejection(make_signal()) is None


def test_entry_without_sl_is_rejected():
  reason = guard.missing_sl_rejection(make_signal(sl=None))
  assert reason is not None
  assert "no stop-loss" in reason
  assert "XAUUSD LONG rejected" in reason


def test_zero_or_negative_sl_counts_as_missing():
  assert guard.missing_sl_rejection(make_signal(sl=0.0)) is not None
  assert guard.missing_sl_rejection(make_signal(sl=-1.0)) is not None


def test_short_without_sl_is_rejected():
  signal = make_signal(SignalActionEnum.SHORT, sl=None, tp1=1980.0, tp2=1950.0)
  assert "SHORT rejected" in guard.missing_sl_rejection(signal)


# ── Signal age ───────────────────────────────────────────────────────────── #


def _aged(seconds, **overrides):
  return make_signal(
    timestamp=(NOW - timedelta(seconds=seconds)).isoformat(), **overrides
  )


def test_age_check_is_off_by_default():
  assert guard.signal_age_rejection(_aged(86_400), {}, now=NOW) is None
  assert (
    guard.signal_age_rejection(_aged(86_400), {"max_signal_age_seconds": 0}, now=NOW)
    is None
  )


def test_entry_within_the_age_limit_is_allowed():
  settings = {"max_signal_age_seconds": 60}
  assert guard.signal_age_rejection(_aged(30), settings, now=NOW) is None
  assert guard.signal_age_rejection(_aged(60), settings, now=NOW) is None


def test_entry_over_the_age_limit_is_rejected():
  reason = guard.signal_age_rejection(
    _aged(61), {"max_signal_age_seconds": 60}, now=NOW
  )
  assert reason is not None
  assert "61s old" in reason
  assert "MAX_SIGNAL_AGE_SECONDS" in reason


def test_naive_timestamp_is_read_as_utc():
  # make_signal's own timestamp is naive: 2026-05-29T10:00:00, i.e. NOW in UTC.
  signal = make_signal(timestamp="2026-05-29T09:58:00")
  assert guard.signal_age_rejection(signal, {"max_signal_age_seconds": 60}, now=NOW)
  assert (
    guard.signal_age_rejection(signal, {"max_signal_age_seconds": 180}, now=NOW) is None
  )


def test_offset_timestamp_is_converted_before_comparing():
  # 17:00 at UTC+7 is 10:00 UTC — the same instant as NOW, so age 0.
  signal = make_signal(timestamp="2026-05-29T17:00:00+07:00")
  assert (
    guard.signal_age_rejection(signal, {"max_signal_age_seconds": 1}, now=NOW) is None
  )


def test_future_timestamp_is_not_rejected():
  signal = make_signal(timestamp=(NOW + timedelta(minutes=5)).isoformat())
  assert (
    guard.signal_age_rejection(signal, {"max_signal_age_seconds": 1}, now=NOW) is None
  )


def test_unparseable_age_setting_disables_the_check():
  assert (
    guard.signal_age_rejection(_aged(999), {"max_signal_age_seconds": "x"}, now=NOW)
    is None
  )
