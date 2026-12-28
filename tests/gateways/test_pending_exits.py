"""Exits kept until they are carried out (worker/gateways/pending_exits.py).

Runs the real handler, FOREX executor and SQLite store; only the platform is
fake. The point of the feature is what survives between those layers, which
per-layer doubles would assume rather than show.
"""

import threading
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from helpers import FakePlatformGateway, make_platform_position, make_signal

from worker.db.errors import PositionStoreUnavailableError
from worker.gateways.config import ExecutionConfig
from worker.gateways.errors import PositionsUnavailableError
from worker.gateways.forex.executor import ForexExecutor
from worker.gateways.forex.message_presenter import ForexMessagePresenter
from worker.gateways.forex.signal_processor import ForexSignalProcessor
from worker.gateways.market_strategy import CryptoMarket, ForexMarket
from worker.gateways.processor import BaseSignalProcessor
from worker.gateways.signal_handler import SignalHandler
from worker.jobs.pending_exit_job import PendingExitJob
from worker.schemas.nats_schema import NatsSubjectEnum
from worker.schemas.position_schema import PositionStatusEnum
from worker.schemas.signal_schema import SignalActionEnum
from worker.schemas.trade_result import TradeFailureEnum, TradeResult
from worker.services.db_service import DBService
from worker.settings import settings

A = SignalActionEnum
FULL_CLOSES = [A.TP2, A.TP, A.SL, A.R_SL, A.FLAT]
MAGIC = 42
OTHER = 43  # another strategy of this worker


class Platform(FakePlatformGateway):
  """A platform that can go away, and whose closes really close."""

  def __init__(self, *tickets):
    super().__init__(
      positions=[make_platform_position(ticket=t, magic=MAGIC) for t in tickets]
    )
    self.connected = True
    # What the next closes answer instead of filling: a result or an exception.
    self.refusals: list = []

  def is_connected(self):
    return self.connected

  def get_positions(self, symbol=None):
    if not self.connected:
      raise PositionsUnavailableError("terminal offline")
    return super().get_positions(symbol)

  def close_position(self, position, volume=None, comment="Close"):
    if self.refusals:
      refusal = self.refusals.pop(0)
      self.closed.append({"position": position, "refused": True})
      if isinstance(refusal, Exception):
        raise refusal
      return refusal
    result = super().close_position(position, volume, comment)
    self._positions.remove(position)
    left = round(position.volume - result["volume"], 2)
    if left > 0:
      self._positions.append(
        make_platform_position(ticket=position.ticket, magic=MAGIC, volume=left)
      )
    return result

  @property
  def comments(self):
    return [c["comment"] for c in self.closed if "comment" in c]


class Processor(BaseSignalProcessor):
  """The shared pipeline over a real store, without NATS or a factory."""

  name = "FOREX"
  presenter = ForexMessagePresenter

  def __init__(self, platform, market_type="FOREX", market=ForexMarket, **config):
    self.gateway = platform
    self.channel, self.management = [], []
    self.ctx = SimpleNamespace(
      db_service=DBService(),
      channel_notifier=SimpleNamespace(send_message=self.channel.append),
      notifier=SimpleNamespace(send_message=self.management.append),
      cycle_notifier=SimpleNamespace(record=lambda **kwargs: False),
    )
    self.settings = {}
    self.config = ExecutionConfig(
      volume_decision_enabled=True,
      capital=1000.0,
      risk_percentage=2.0,
      use_account_equity=None,
      position_tp1_percent=50.0,
      **config,
    )
    self.executor = ForexExecutor(
      gateway=platform,
      config=self.config,
      strategy_magic_map={"strat-1": MAGIC, "strat-2": OTHER},
    )
    self.handler = SignalHandler(
      market(executor=self.executor, config=self.config), self.ctx.db_service
    )
    self._market_type = market_type
    self._configured = True
    self._pipeline_lock = threading.RLock()

  def _ensure_connected(self):
    return self.gateway.is_connected()

  def _is_connected(self):
    return self.gateway.is_connected()

  def _account_footer(self):
    return "FOOTER"

  @property
  def _account_id(self):
    return "ACC"

  def _magic_for(self, strategy):
    return MAGIC

  def _build_executor(self): ...
  def _connect_broker(self): ...
  def _disconnect_broker(self): ...
  def _position_cdc_kwargs(self): ...
  def _start_broker_jobs(self, stop_event): ...
  def _flat_match_key(self, pos): ...
  def _flat_db_match_keys(self, db_pos): ...

  # ── What a test does and looks at ───────────────────────────────────── #

  def receive(self, action, **fields):
    fields.setdefault("signal_id", f"sig-{action.value}")
    signal = make_signal(action, **fields)
    self._process_message(NatsSubjectEnum.SIGNAL, signal.model_dump_json())

  def track(self, ticket, **fields):
    self.ctx.db_service.insert_position(
      ref_id=str(ticket),
      strategy="strat-1",
      symbol="XAUUSD",
      action="long",
      volume=1.0,
      opened_price=2000.0,
      market_type=self._market_type,
      **fields,
    )

  def status(self, ticket):
    return self.ctx.db_service.get_position(str(ticket))["status"]

  @property
  def waiting(self):
    return self.ctx.db_service.get_pending_exits(self._market_type)

  def outcomes(self, signal_id):
    with self.ctx.db_service.positions._connect() as conn:
      rows = conn.execute(
        "SELECT attempt_outcome FROM position_logs WHERE signal_id = ? ORDER BY id",
        (signal_id,),
      )
      return [row[0] for row in rows]


@pytest.fixture(autouse=True)
def store(tmp_path, monkeypatch):
  monkeypatch.setattr(settings.database, "file", str(tmp_path / "worker.sqlite"))
  DBService().initialize()


@pytest.fixture
def platform():
  return Platform(111)


@pytest.fixture
def proc(platform):
  processor = Processor(platform)
  processor.track(111)
  return processor


def _no_pause(proc):
  """Make every pausing exit due, as if its pause had passed."""
  with proc.ctx.db_service.pending_exits._connect() as conn:
    conn.execute("UPDATE pending_exits SET next_attempt_at = datetime('now', '-1 day')")
    conn.commit()


# ── Offline, then back ────────────────────────────────────────────────────── #


@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_an_exit_received_offline_runs_once_the_platform_is_back(
  proc, platform, action
):
  platform.connected = False
  proc.receive(action)

  assert platform.closed == [] and proc.status(111) == "OPENED"
  assert proc.outcomes(f"sig-{action.value}") == []
  (notice,) = proc.management
  assert "Exit Waiting" in notice
  assert all(name in notice for name in ("XAUUSD", "strat-1", action.value))

  proc._replay_pending_exits()  # still offline: nothing is said twice
  assert len(proc.waiting) == 1 and len(proc.management) == 1

  platform.connected = True
  proc._replay_pending_exits()
  proc._replay_pending_exits()

  assert len(platform.closed) == 1
  assert proc.waiting == []
  assert proc.outcomes(f"sig-{action.value}") == ["EXECUTED"]
  expected = "FLATTED" if action is A.FLAT else action.value
  assert proc.status(111) == expected
  assert len(proc.channel) == 1


def test_an_exit_survives_a_restart(proc, platform):
  platform.connected = False
  proc.receive(A.SL)

  platform.connected = True
  restarted = Processor(platform)
  restarted._replay_pending_exits()

  assert platform.comments == ["Full Close SL"]
  assert restarted.status(111) == "SL" and restarted.waiting == []


def test_an_exit_is_stored_before_the_platform_is_touched(proc, platform):
  """A worker that dies while it reconnects must still know about the exit."""
  seen = []
  proc._ensure_connected = lambda: seen.append(len(proc.waiting)) or True
  proc.receive(A.SL)
  assert seen == [1]


def test_age_does_not_matter_while_the_position_is_the_same(proc, platform):
  platform.connected = False
  proc.receive(A.SL, timestamp="2020-01-01T00:00:00")
  platform.connected = True
  proc._replay_pending_exits()
  assert proc.status(111) == "SL"


def test_a_connected_exit_leaves_nothing_behind(proc, platform):
  proc.receive(A.TP2)
  assert proc.status(111) == "TP2"
  assert proc.waiting == [] and proc.management == []


# ── Once per signal, in order ─────────────────────────────────────────────── #


def test_a_signal_delivered_twice_is_kept_and_run_once(proc, platform):
  platform.connected = False
  proc.receive(A.TP1)
  proc.receive(A.TP1)
  assert len(proc.waiting) == 1

  platform.connected = True
  proc._replay_pending_exits()
  proc.receive(A.TP1)
  assert len(platform.closed) == 1


def test_an_exit_that_ran_meanwhile_is_not_run_again(proc, platform):
  """The worker died after the close was booked, before the row was deleted."""
  platform.connected = False
  proc.receive(A.TP1)
  proc.ctx.db_service.log_position(
    strategy="strat-1",
    ref_id="1",
    ref_source_id="111",
    symbol="XAUUSD",
    action="TP1",
    volume=0.5,
    price=1.0,
    sl=None,
    tp1=None,
    gateway_return_code=0,
    signal_id="sig-TP1",
  )
  platform.connected = True
  proc._replay_pending_exits()
  assert platform.closed == [] and proc.waiting == []


def test_the_exits_of_a_cycle_run_in_the_order_they_came(proc, platform):
  platform.connected = False
  proc.receive(A.TP1)
  proc.receive(A.SL)
  platform.connected = True
  proc._replay_pending_exits()

  assert [c["volume"] for c in platform.closed] == [0.5, 0.5]
  assert platform.comments[-1] == "Full Close SL"
  assert proc.status(111) == "SL" and proc.waiting == []


def test_an_exit_still_waiting_holds_back_the_later_ones_of_its_position_only(
  monkeypatch,
):
  platform = Platform(111, 222)
  proc = Processor(platform, allow_multi_positions_per_symbol=True)
  proc.track(111, signal_uxid="A")
  proc.track(222, signal_uxid="B")
  platform.connected = False
  for uxid in "AB":
    for action in (A.SL, A.FLAT):
      proc.receive(action, signal_uxid=uxid, signal_id=f"{action.value}-{uxid}")
  platform.connected = True
  platform.refusals = [TradeResult.fail("Market closed", retcode=10018)]
  proc._replay_pending_exits()

  assert (proc.status(111), proc.status(222)) == ("OPENED", "SL")
  assert len(proc.waiting) == 2 and proc.outcomes("FLAT-A") == []


def test_a_waiting_exit_runs_before_a_new_entry(proc, platform):
  """Otherwise the entry is refused for a position its strategy already left."""
  platform.connected = False
  proc.receive(A.SL)
  platform.connected = True
  proc.receive(A.LONG)
  assert platform.comments == ["Full Close SL"]
  assert len(platform.placed) == 1
  assert proc.status(999) == "OPENED"


# ── The position is not there any more ────────────────────────────────────── #


@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_an_exit_whose_row_was_closed_meanwhile_sends_nothing(proc, platform, action):
  platform.connected = False
  proc.receive(action)
  proc.ctx.db_service.update_position_status(
    ref_source_id="111", status=PositionStatusEnum.TERMINAL_CLOSED
  )
  platform.connected = True
  proc._replay_pending_exits()

  assert platform.closed == [] and proc.waiting == []
  assert proc.status(111) == "TERMINAL_CLOSED"
  assert "Exit Not Needed" in proc.management[-1]


@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_a_late_exit_never_touches_the_position_that_came_after(proc, platform, action):
  platform.connected = False
  proc.receive(action)
  proc.ctx.db_service.update_position_status(
    ref_source_id="111", status=PositionStatusEnum.TERMINAL_CLOSED
  )
  proc.track(222)
  platform._positions = [make_platform_position(ticket=222, magic=MAGIC)]
  platform.connected = True
  proc._replay_pending_exits()

  assert platform.closed == [] and proc.status(222) == "OPENED"
  assert proc.waiting == []


@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_a_position_the_platform_closed_itself_is_left_to_the_detector(
  proc, platform, action
):
  """Its row is still open. A FLAT would also go on to close whatever else is
  open on the symbol, such as a trade opened by hand."""
  platform.connected = False
  proc.receive(action)
  platform._positions = [make_platform_position(ticket=7, magic=0)]
  platform.connected = True
  proc._replay_pending_exits()

  assert platform.closed == [] and proc.waiting == []
  assert proc.status(111) == "OPENED"  # MT5EventJob knows the price, this does not
  assert proc.channel == []


def test_an_untracked_exit_offline_is_reported_not_kept(platform):
  proc = Processor(platform)
  platform.connected = False
  proc.receive(A.FLAT)

  assert proc.waiting == [] and proc.outcomes("sig-FLAT") == ["FAILED"]
  (notice,) = proc.management
  assert "Exit Not Executed" in notice and "FLAT" in notice and "XAUUSD" in notice


# ── Refused ───────────────────────────────────────────────────────────────── #


@pytest.mark.parametrize("action", FULL_CLOSES)
@pytest.mark.parametrize(
  "refusal",
  [
    TradeResult.fail("Market closed", retcode=10018),
    TradeResult.fail("no answer", failure=TradeFailureEnum.OUTCOME_UNKNOWN),
    RuntimeError("connection reset"),
  ],
  ids=["refused", "unknown", "raised"],
)
def test_a_full_close_is_retried_until_the_position_is_closed(
  proc, platform, action, refusal
):
  platform.refusals = [refusal, refusal]
  proc.receive(action)
  assert proc.status(111) == "OPENED" and len(proc.waiting) == 1

  proc._replay_pending_exits()  # pausing
  assert len(platform.closed) == 1

  _no_pause(proc)
  proc._replay_pending_exits()  # refused again
  assert len(platform.closed) == 2
  assert len(proc.management) == 1 and len(proc.channel) <= 1

  _no_pause(proc)
  proc._replay_pending_exits()
  assert proc.waiting == []
  assert proc.status(111) == ("FLATTED" if action is A.FLAT else action.value)


def test_the_pause_grows_and_stays_at_its_longest(proc, platform):
  pauses = []
  store = proc.ctx.db_service.pending_exits
  begin = store.begin_exit_attempt
  store.begin_exit_attempt = lambda i, after: (pauses.append(after), begin(i, after))
  platform.refusals = [TradeResult.fail("no")] * 9
  proc.receive(A.SL)
  for _ in range(8):
    _no_pause(proc)
    proc._replay_pending_exits()
  assert pauses == [15, 30, 60, 120, 240, 480, 600, 600, 600]


def test_a_new_exit_cuts_the_pause_short(proc, platform):
  platform.refusals = [TradeResult.fail("busy")]
  proc.receive(A.SL)
  proc.receive(A.FLAT)
  assert proc.status(111) == "SL" and proc.waiting == []


def test_a_refused_exit_stops_when_somebody_closes_by_hand(proc, platform):
  platform.refusals = [TradeResult.fail("AutoTrading disabled", retcode=10027)]
  proc.receive(A.TP2)
  platform._positions = []
  _no_pause(proc)
  proc._replay_pending_exits()
  assert proc.waiting == [] and len(platform.closed) == 1


# ── TP1 is sent once ──────────────────────────────────────────────────────── #


@pytest.mark.parametrize(
  "refusal",
  [
    TradeResult.fail("refused"),
    TradeResult.fail("?", failure=TradeFailureEnum.OUTCOME_UNKNOWN),
    RuntimeError("connection reset"),
  ],
  ids=["refused", "unknown", "raised"],
)
def test_tp1_is_not_sent_a_second_time(proc, platform, refusal):
  platform.refusals = [refusal]
  proc.receive(A.TP1)
  _no_pause(proc)
  proc._replay_pending_exits()
  assert len(platform.closed) == 1 and proc.waiting == []
  assert len(proc.channel) + len(proc.management) == 1


def test_tp1_is_not_repeated_after_the_worker_died_sending_it(proc, platform):
  def die(position, volume=None, comment=""):
    raise SystemExit

  platform.close_position = die
  with pytest.raises(SystemExit):
    proc.receive(A.TP1)

  del platform.close_position
  restarted = Processor(platform)
  _no_pause(restarted)
  restarted._replay_pending_exits()
  assert platform.closed == [] and restarted.waiting == []
  assert "TP1 Outcome Unknown" in restarted.management[-1]


def test_a_full_close_is_repeated_after_the_worker_died_sending_it(proc, platform):
  def die(position, volume=None, comment=""):
    raise SystemExit

  platform.close_position = die
  with pytest.raises(SystemExit):
    proc.receive(A.SL)

  del platform.close_position
  restarted = Processor(platform)
  _no_pause(restarted)
  restarted._replay_pending_exits()
  assert restarted.status(111) == "SL"


@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_an_exit_of_which_nothing_was_sent_keeps_its_attempt(proc, platform, action):
  """The platform goes away between the check and the read before the send."""
  answers = iter([True, False]) if action is A.TP1 else iter([False])
  read = platform.get_positions

  def drops(symbol=None):
    platform.connected = next(answers, False)
    return read(symbol)

  platform.get_positions = drops
  proc.receive(action)
  (row,) = proc.waiting
  assert row["attempts"] == 0 and not row["due"] and platform.closed == []
  assert proc.channel == [] and "Exit Waiting" in proc.management[0]

  platform.get_positions = read
  platform.connected = True
  _no_pause(proc)
  proc._replay_pending_exits()
  assert len(platform.closed) == 1 and proc.waiting == []


def test_tp1_is_not_repeated_when_only_its_stop_could_not_be_moved(proc, platform):
  """The part is closed by then, so "positions unavailable" is not "not sent"."""
  close = platform.close_position

  def close_then_drop(*args, **kwargs):
    result = close(*args, **kwargs)
    platform.connected = False
    return result

  platform.close_position = close_then_drop
  proc.receive(A.TP1, move_sl_to_be=True)
  assert len(platform.closed) == 1 and proc.waiting == []
  assert "TP1 closed its part" in proc.management[-1]


def test_a_flat_whose_close_went_through_before_the_crash_closes_nothing_else(
  proc, platform
):
  close = platform.close_position

  def close_then_die(*args, **kwargs):
    close(*args, **kwargs)
    raise SystemExit

  platform.close_position = close_then_die
  with pytest.raises(SystemExit):
    proc.receive(A.FLAT)

  del platform.close_position
  # The same strategy's number, but no row: only the unscoped fallback gets it.
  platform._positions = [make_platform_position(ticket=7, magic=OTHER)]
  restarted = Processor(platform)
  _no_pause(restarted)
  restarted._replay_pending_exits()
  assert len(platform.closed) == 1 and restarted.waiting == []


def test_a_flat_the_worker_died_reconnecting_for_checks_first(proc, platform):
  """Stored, never tried and never announced, so nothing marks it as waiting."""

  def die():
    raise SystemExit

  proc._ensure_connected = die
  with pytest.raises(SystemExit):
    proc.receive(A.FLAT)

  platform._positions = [make_platform_position(ticket=7, magic=OTHER)]
  restarted = Processor(platform)
  # Even when a second exit brings it up before the job does.
  restarted.receive(A.SL)
  assert platform.closed == [] and restarted.waiting == []


# ── A market without a connection state (CRYPTO) ──────────────────────────── #


@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_an_exchange_that_does_not_answer_loses_no_exit(platform, action):
  proc = Processor(platform, "CRYPTO", CryptoMarket)
  proc._is_connected = proc._ensure_connected = lambda: True
  proc.track(111)
  answer = platform.get_positions

  def timeout(symbol=None):
    raise TimeoutError("read timed out")

  platform.get_positions = timeout
  proc.receive(action)
  assert len(proc.waiting) == 1
  _no_pause(proc)
  proc._replay_pending_exits()
  # Not again on the next poll: each read may hold the pipeline to its timeout.
  assert [row["due"] for row in proc.waiting] == [0]

  platform.get_positions = answer
  _no_pause(proc)
  proc._replay_pending_exits()
  assert len(platform.closed) == 1 and proc.waiting == []


def test_one_market_does_not_run_the_exits_of_the_other(proc, platform):
  platform.connected = False
  proc.receive(A.SL)
  platform.connected = True
  other = Processor(platform, "CRYPTO", CryptoMarket)
  other._replay_pending_exits()
  assert platform.closed == [] and len(proc.waiting) == 1


# ── Gates and a failing store ─────────────────────────────────────────────── #


def test_a_waiting_exit_runs_under_a_signal_block(proc, platform):
  platform.connected = False
  proc.receive(A.SL)
  platform.connected = True
  proc._signals_blocked = True
  proc._replay_pending_exits()
  assert proc.status(111) == "SL" and proc.waiting == []


@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_a_signal_block_lets_the_exits_of_a_position_through(proc, platform, action):
  proc._signals_blocked = True
  proc.receive(action)

  (close,) = platform.closed
  assert close["volume"] == (0.5 if action is A.TP1 else 1.0)
  assert proc.status(111) == ("FLATTED" if action is A.FLAT else action.value)
  assert proc.waiting == [] and len(proc.channel) == 1


def test_an_exit_received_offline_under_a_signal_block_is_kept(proc, platform):
  proc._signals_blocked = True
  platform.connected = False
  proc.receive(A.SL)
  assert platform.closed == [] and len(proc.waiting) == 1

  platform.connected = True
  proc._replay_pending_exits()
  assert proc.status(111) == "SL"


def test_the_replay_on_connect_brings_exits_through_a_signal_block(proc, platform):
  now = datetime.now(timezone.utc).isoformat()
  proc._signals_blocked = True
  proc._apply_retry_signals(
    [
      make_signal(A.LONG, signal_id="new", signal_uxid="B", timestamp=now),
      make_signal(A.SL, signal_id="sl", timestamp=now),
    ]
  )
  assert platform.placed == [] and proc.outcomes("new") == []
  assert proc.status(111) == "SL"


def test_a_signal_block_still_stops_an_entry(proc, platform):
  proc._signals_blocked = True
  proc.receive(A.LONG, signal_uxid="B")
  assert platform.placed == [] and platform.closed == []
  assert proc.outcomes("sig-LONG") == []
  assert proc.channel == [] and proc.management == []


@pytest.mark.parametrize("several_per_symbol", [False, True])
@pytest.mark.parametrize("action", [A.TP1, *FULL_CLOSES])
def test_the_exit_of_a_blocked_entry_leaves_another_cycle_alone(
  platform, action, several_per_symbol
):
  """Cycle A is open, the entry of cycle B was blocked. Without the ids being
  compared, B's exit would close A on a worker that keeps one position per symbol."""
  proc = Processor(platform, allow_multi_positions_per_symbol=several_per_symbol)
  proc.track(111, signal_uxid="A")
  proc._signals_blocked = True

  proc.receive(action, signal_uxid="B", signal_id="of-B")
  assert platform.closed == [] and proc.status(111) == "OPENED"
  assert proc.waiting == [] and proc.outcomes("of-B") == []
  assert proc.channel == [] and proc.management == []

  proc.receive(action, signal_uxid="A", signal_id="of-A")
  assert len(platform.closed) == 1


@pytest.mark.parametrize(
  "tracked, sent", [(None, "A"), ("A", None), (None, None), ("A", "A")]
)
def test_a_missing_cycle_id_does_not_stop_an_exit(platform, tracked, sent):
  """Rows and brokers older than the id must not leave a position without exits."""
  proc = Processor(platform)
  proc.track(111, signal_uxid=tracked)
  proc._signals_blocked = True
  proc.receive(A.SL, signal_uxid=sent)
  assert proc.status(111) == "SL"


@pytest.mark.parametrize("action", FULL_CLOSES)
def test_a_signal_block_skips_an_exit_nothing_is_tracked_for(platform, action):
  """What is open on the symbol was not opened here, so a FLAT is not for it."""
  proc = Processor(platform)
  proc._signals_blocked = True
  proc.receive(action)
  assert platform.closed == [] and proc.waiting == []
  assert proc.channel == [] and proc.management == []


def test_an_unreadable_store_does_not_stop_an_exit_under_a_signal_block(
  proc, platform, monkeypatch
):
  proc._signals_blocked = True
  monkeypatch.setattr(
    proc.ctx.db_service,
    "get_open_positions_by_strategy",
    lambda *args, **kwargs: _broken(),
  )
  proc.receive(A.FLAT)
  assert len(platform.closed) == 1


@pytest.mark.parametrize("uxid", ["A", "C"])
def test_asking_about_the_block_leaves_the_rows_of_other_cycles_alone(uxid):
  """Two cycles stay open when several positions per symbol is switched off again.
  Only what an exit does without a block may touch their rows."""
  platform = Platform(111, 222)
  proc = Processor(platform)
  proc.track(111, signal_uxid="A")
  proc.track(222, signal_uxid="C")
  proc._signals_blocked = True

  proc.receive(A.SL, signal_uxid="B", signal_id="of-B")
  assert (proc.status(111), proc.status(222)) == ("OPENED", "OPENED")
  assert platform.closed == []

  proc.receive(A.SL, signal_uxid=uxid, signal_id=f"of-{uxid}")
  assert platform.closed != []


@pytest.mark.parametrize("action", FULL_CLOSES)
def test_a_store_that_answers_again_still_keeps_a_blocked_cycle_out(
  platform, action, monkeypatch
):
  proc = Processor(platform)
  proc.track(111, signal_uxid="A")
  proc._signals_blocked = True
  read, answers = proc.ctx.db_service.get_open_positions_by_strategy, [_broken]
  monkeypatch.setattr(
    proc.ctx.db_service,
    "get_open_positions_by_strategy",
    lambda *args, **kwargs: answers.pop()() if answers else read(*args, **kwargs),
  )

  proc.receive(action, signal_uxid="B", signal_id="of-B")
  assert answers == []
  assert platform.closed == [] and proc.status(111) == "OPENED"
  assert proc.waiting == []

  answers.append(_broken)
  proc.receive(action, signal_uxid="A", signal_id="of-A")
  assert answers == [] and len(platform.closed) == 1


def _broken(**kwargs):
  raise PositionStoreUnavailableError("database is locked")


def test_an_exit_that_cannot_be_stored_is_still_tried(proc, platform):
  proc.ctx.db_service.add_pending_exit = _broken
  proc.receive(A.SL)
  assert proc.status(111) == "SL"


def test_an_exit_that_can_be_neither_stored_nor_sent_is_reported(proc, platform):
  proc.ctx.db_service.add_pending_exit = _broken
  platform.connected = False
  proc.receive(A.SL)
  assert "Exit Not Executed" in proc.management[-1]
  assert "could not store" in proc.management[-1]


def test_a_store_that_fails_during_a_replay_forgets_nothing(proc, platform):
  platform.connected = False
  proc.receive(A.SL)
  platform.connected = True
  store = proc.ctx.db_service.pending_exits
  begin = store.begin_exit_attempt
  store.begin_exit_attempt = lambda *args: _broken()
  proc._replay_pending_exits()
  assert platform.closed == [] and len(proc.waiting) == 1

  store.begin_exit_attempt = begin
  proc._replay_pending_exits()
  assert proc.status(111) == "SL"


def test_a_row_nobody_can_read_does_not_stop_the_others(proc, platform):
  proc.ctx.db_service.add_pending_exit(
    position_id=12345, market_type="FOREX", signal_id="broken", signal="{}"
  )
  platform.connected = False
  proc.receive(A.SL)
  platform.connected = True
  proc._replay_pending_exits()
  assert proc.status(111) == "SL"
  assert [row["signal_id"] for row in proc.waiting] == ["broken"]


# ── The job ───────────────────────────────────────────────────────────────── #


def test_the_job_runs_them_without_a_new_message(proc, platform):
  platform.connected = False
  proc.receive(A.SL)
  stop = threading.Event()
  thread = PendingExitJob(proc._replay_pending_exits, poll_interval=0.01).start(stop)
  platform.connected = True
  deadline = time.monotonic() + 5
  while proc.waiting and time.monotonic() < deadline:
    time.sleep(0.01)
  stop.set()
  thread.join(5)
  assert not thread.is_alive()
  assert proc.status(111) == "SL"


def test_the_job_starts_with_the_other_jobs(proc, platform, monkeypatch):
  """After a restart nothing else would come back to what the last run left."""
  monkeypatch.setattr("worker.jobs.pending_exit_job._POLL_INTERVAL", 0.01)
  monkeypatch.setattr(
    "worker.jobs.cdc_job.PositionCDC", lambda **kwargs: SimpleNamespace(start=dict)
  )
  platform.connected = False
  proc.receive(A.SL)
  platform.connected = True
  restarted = Processor(platform)
  restarted.publisher = None
  restarted._position_cdc_kwargs = dict
  stop = threading.Event()
  restarted._start_jobs(stop)
  deadline = time.monotonic() + 5
  while restarted.waiting and time.monotonic() < deadline:
    time.sleep(0.01)
  stop.set()
  assert restarted.status(111) == "SL"


def test_forex_asks_the_terminal_whether_it_is_connected(platform):
  asked = SimpleNamespace(gateway=platform)
  assert ForexSignalProcessor._is_connected(asked) is True
  platform.connected = False
  assert ForexSignalProcessor._is_connected(asked) is False


def test_the_job_outlives_a_failed_run():
  stop, runs = threading.Event(), []

  def replay():
    runs.append(1)
    if len(runs) == 1:
      raise RuntimeError("boom")
    stop.set()

  PendingExitJob(replay, poll_interval=0.01).start(stop).join(5)
  assert len(runs) == 2


def test_the_replay_takes_the_pipeline_lock(proc, platform):
  """The listener may be in the middle of an entry on the same symbol."""
  platform.connected = False
  proc.receive(A.SL)
  platform.connected = True
  proc._pipeline_lock.acquire()
  thread = threading.Thread(target=proc._replay_pending_exits, daemon=True)
  thread.start()
  thread.join(0.2)
  assert platform.closed == []
  proc._pipeline_lock.release()
  thread.join(5)
  assert proc.status(111) == "SL"


def test_a_stored_signal_comes_back_unchanged(proc, platform):
  """Whatever sizes or labels the exit has to survive the round trip."""
  signal = make_signal(
    A.TP1, signal_id="s", signal_uxid="u", tp1_percent=25.0, move_sl_to_be=True
  )
  platform.connected = False
  proc._process_message(NatsSubjectEnum.SIGNAL, signal.model_dump_json())
  (row,) = proc.waiting
  assert type(signal).model_validate_json(row["signal"]) == signal
