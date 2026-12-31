"""Persist worker-only closed PnL without double counting restarts or TP1."""

import sqlite3
from datetime import datetime, timezone

import pytest

from worker.db.daily_stats import DailyStats, ExitFill
from worker.db.repository import PositionRepository
from worker.db.schema import _create_tables
from worker.schemas.position_schema import PositionStatusEnum as Status


@pytest.fixture
def ledger(tmp_path):
  path = str(tmp_path / "stats.sqlite")
  with sqlite3.connect(path) as conn:
    _create_tables(conn)
    _create_tables(conn)
  conn.close()
  return path


def repo(path, account="one", equity=False):
  data = {
    "account_id": account,
    "balance": 10000,
    "capital_currency": "USD",
    "use_account_equity": equity,
    "prop_enabled": True,
  }
  now = datetime(2026, 12, 29, 22, 59, tzinfo=timezone.utc)
  return PositionRepository(path, stats=DailyStats(data, now.timestamp))


def rows(path):
  with sqlite3.connect(path) as conn:
    conn.row_factory = sqlite3.Row
    result = [
      dict(row)
      for row in conn.execute(
        "SELECT * FROM daily_stats ORDER BY trading_day, account_id"
      )
    ]
  conn.close()
  return result


def entry(store, ref="11", stop=90, action="long"):
  store.insert_position(
    ref, "book", "X", action, 2, 100, initial_sl=stop, sizing_base=8000
  )


def test_replay_partial_restart_and_report(ledger):
  db = repo(ledger)
  entry(db)
  first = ExitFill(110, 1, 49)
  assert db.update_position_status("11", Status.TP1, fills=(first,))
  db = repo(ledger)
  db.update_position_status("11", Status.TP1, fills=(first,))
  assert db.update_position_status("11", Status.SL, fills=(ExitFill(90, 1, -51),))
  assert not db.update_position_status("11", Status.SL, fills=(first,))
  (day,) = rows(ledger)
  assert (day["opened_count"], day["closed_count"], day["exit_count"]) == (1, 1, 2)
  assert (day["gross_profit"], day["gross_loss"], day["net_pnl"]) == (49, 51, -2)
  assert day["total_r"] == 0
  assert day["total_loss_pct"] == pytest.approx(0.51)


def test_account_day_and_equity_reference(ledger):
  db = repo(ledger, equity=True)
  entry(db, action="short", stop=110)
  stamp = datetime(2026, 12, 29, 23, tzinfo=timezone.utc).timestamp()
  db.update_position_status("11", Status.SL, fills=(ExitFill(110, 2, -80, stamp),))
  other = repo(ledger, account="two")
  entry(other, "12")
  other.insert_rejected_position("13", "rejected", "Y", "long", 1, 10)
  one, two, next_day = rows(ledger)
  assert one["reference_balance"] == 8000 and one["closed_count"] == 0
  assert two["account_id"] == "two" and two["opened_count"] == 1
  assert next_day["trading_day"] == "2026-12-30"
  assert next_day["total_r"] == -1 and next_day["total_loss_pct"] == 1
  assert next_day["opened_count"] == 0


def test_unknown_pnl_or_stop_stays_unknown(ledger):
  db = repo(ledger)
  entry(db, stop=None)
  db.update_position_status("11", Status.SL, fills=(ExitFill(90, 2, -120),))
  assert rows(ledger)[0]["total_r"] is None
  assert rows(ledger)[0]["net_pnl"] == -120
  entry(db, "12")
  db.update_position_status("12", Status.TERMINAL_CLOSED)
  (day,) = rows(ledger)
  assert day["closed_count"] == 2
  assert day["net_pnl"] is day["total_loss_pct"] is None


def test_reporting_error_never_drops_position(ledger):
  db = repo(ledger)
  db.stats._clock = lambda: float("nan")
  entry(db)
  assert db.get_position("11")["status"] == "OPENED"
  assert rows(ledger) == []
