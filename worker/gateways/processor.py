"""
worker/gateways/processor.py
────────────────────────────
Market-agnostic signal-processor skeleton (Template Method pattern).

Both the FOREX (MT5) and CRYPTO (CEX) gateways run the *same* algorithm:

    connect → subscribe to NATS → for each message:
        ADMIN  → validate + reconcile a FLAT (public fanout ``ADMIN``, or the
                 worker's own ``WORKER.<login>.ADMIN``)
        SIGNAL → handle, persist the position, notify

Only a handful of steps actually differ per broker (how to connect, how to read
the account footer, which jobs to start, how a FLAT reconciles against the
broker's live positions, …). :class:`BaseSignalProcessor` implements the
invariant skeleton once and declares those variation points as ``@abstractmethod``
hooks, so every concrete ``<Market>SignalProcessor`` *must* define them and can
share everything else.

The per-subject rules live in mixins, one module each, so this file keeps only
the lifecycle, the dispatch and the SIGNAL path:

* :mod:`worker.gateways.admin_commands` — ADMIN ``FLAT`` / ``BLOCK_SIGNAL`` /
  ``ALLOW_SIGNAL``;
* :mod:`worker.gateways.system_messages` — SYSTEM, the ``WORKER_CONNECTED``
  handshake and its ACK;
* :mod:`worker.gateways.pending_exits` — exits kept until they are carried out;
* :mod:`worker.gateways.trade_notifications` — the per-trade cycle messages.

Every message, and the ACK applied from the reconnect thread, runs under
``_pipeline_lock``, so the entry guards and the signal dedup never race.

The base imports no broker SDK (no MetaTrader5, no exchange client), so it is
safe to import on any market's path.
"""

from __future__ import annotations

import json
import threading
import time
from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, Optional

from pydantic import ValidationError

from worker.context import WorkerContext
from worker.db.daily_stats import ExitFill
from worker.db.errors import PositionStoreUnavailableError
from worker.gateways import guard
from worker.gateways.admin_commands import AdminCommandsMixin
from worker.gateways.config import ExecutionConfig
from worker.gateways.errors import PositionsUnavailableError
from worker.gateways.market_strategy import MarketStrategyFactory
from worker.gateways.pending_exits import NOT_CONNECTED, PendingExitsMixin
from worker.gateways.risk_level import apply_risk
from worker.gateways.signal_handler import SignalHandler
from worker.gateways.system_messages import SystemMessagesMixin
from worker.gateways.trade_notifications import (
  _CLOSE_STATUS_MAP,
  TradeNotificationsMixin,
  _as_text,
)
from worker.interfaces.trade_presenter_protocol import TradePresenterProtocol
from worker.logger import get_logger
from worker.schemas.cycle_schema import (
  CycleEventSchema,
  CycleOutcomeEnum,
  CycleStatusEnum,
)
from worker.schemas.job_schema import AttemptOutcomeEnum, LogAuthorEnum
from worker.schemas.nats_schema import NatsSubjectEnum
from worker.schemas.position_schema import PositionStatusEnum
from worker.schemas.signal_schema import SignalActionEnum, SignalSchema
from worker.schemas.trade_result import (
  TradeFailureEnum,
  TradeResult,
  is_outcome_unknown,
)
from worker.services.nats_service import NATSPublisher, NATSSubscriber
from worker.settings import (
  MarketTypeEnum,
)

log = get_logger("worker.gateways.processor")

# How long an account footer is reused before refetching. Signals can arrive in
# bursts; fetching the live account (a REST round-trip for a CEX) once per signal
# adds avoidable latency/rate-limit pressure, and a few-seconds-stale balance in a
# notification is harmless.
_FOOTER_TTL = 30  # seconds

# Entry actions that open a fresh position — the only ones the MAX_OPEN_ORDERS
# cap applies to (exits must always be allowed so positions can be closed).
_ENTRY_ACTIONS = (SignalActionEnum.LONG, SignalActionEnum.SHORT)


class BaseSignalProcessor(
  AdminCommandsMixin,
  SystemMessagesMixin,
  PendingExitsMixin,
  TradeNotificationsMixin,
  ABC,
):
  """Template-method base for every ``<Market>SignalProcessor``.

  Subclasses bind a concrete presenter via the ``presenter`` class attribute and
  implement the abstract hooks below. The shared methods (``connect``,
  ``shutdown``, ``run``, ``start_market_jobs``, ``_process_message``,
  startup/shutdown notifications) are final in spirit and should not be
  overridden.
  """

  #: Short label used in log lines, e.g. ``"MT5"`` / ``"CRYPTO"``.
  name: str = "BASE"
  #: Concrete presenter (conforms to :class:`TradePresenterProtocol`).
  presenter: type[TradePresenterProtocol]
  #: Short-TTL account-footer cache (class-level defaults so instances that
  #: bypass ``__init__`` in tests still resolve them).
  _footer_cache: Optional[str] = None
  _footer_cache_at: float = 0.0
  #: Signal-execution gate (class-level default for the same reason). When True,
  #: new entries are skipped — toggled by ADMIN BLOCK_SIGNAL/ALLOW_SIGNAL.
  _signals_blocked: bool = False
  #: Serialises the NATS pipeline: each NATS message, the WORKER_CONNECTED_ACK
  #: (whose replay executes signals), and the markets' background handlers that
  #: write the positions table (wrapped with :meth:`_serialized`).
  #: The ACK can land on the reconnect thread while the listener thread is mid
  #: signal; without one lock the dedup and entry guards are check-then-act
  #: races and a signal can be placed twice. Re-entrant because the connect-time
  #: ACK is applied from the thread that later runs the loop. (Class-level
  #: default for instances that bypass ``__init__`` in tests.)
  _pipeline_lock = threading.RLock()
  _announce_state = threading.Lock()
  _announce_running: bool = False
  _announce_pending: bool = False
  #: Whether the broker has configured this worker since it started, why the last
  #: handshake did not, and the timer that asks again.
  _configured: bool = False
  #: Whether the startup message, which shows the settings, has been sent.
  _startup_announced: bool = False
  _handshake_error: Optional[str] = None
  _handshake_retry: Optional[threading.Timer] = None
  #: The stop event of jobs that wait for the first ACK, see start_market_jobs.
  _jobs_due: Optional[Any] = None
  #: The broker's magic map while an open position keeps part of it back.
  _magic_map_due: Optional[dict[str, int]] = None
  #: The strategies the operator was last told about.
  _strategies_shown: Optional[str] = None
  #: Whether ``executor.get_*open_positions(strategy=…)`` really filters by
  #: strategy. FOREX does (one magic per strategy); a CEX does not, and its
  #: processor sets this False so ADMIN FLAT scopes through the DB instead.
  _live_positions_carry_strategy: bool = True

  def __init__(self, ctx: WorkerContext, settings_dict: dict) -> None:
    self.ctx = ctx
    self.settings = settings_dict
    self.config = ExecutionConfig.from_dict(settings_dict)

    # Build the broker executor (hook), then the shared strategy/handler stack.
    self.executor = self._build_executor()
    self.strategy = MarketStrategyFactory.create(
      settings_dict.get("market_type", MarketTypeEnum.FOREX),
      executor=self.executor,
      config=self.config,
    )
    self.handler = SignalHandler(self.strategy, ctx.db_service)

    self.subscriber: Optional[NATSSubscriber] = None
    self.publisher: Optional[NATSPublisher] = None
    self._footer: str = ""
    self._market_type: str = self._market_type_value(settings_dict.get("market_type"))
    # When True, new entries are skipped (not executed) — toggled by the
    # private ADMIN actions BLOCK_SIGNAL / ALLOW_SIGNAL. In-memory only: a worker
    # restart resets it to False (unblocked). Read and written only under
    # _pipeline_lock (the listener loop, or an ACK being applied).
    self._signals_blocked: bool = False
    self._pipeline_lock = threading.RLock()
    # Single-flight WORKER_CONNECTED: a reconnect storm must not start one
    # forever-retrying handshake per reconnect. A reconnect that arrives while
    # one is in flight sets _announce_pending, and the running one goes again.
    self._announce_state = threading.Lock()
    self._announce_running = False
    self._announce_pending = False

  # ── Shared lifecycle ──────────────────────────────────────────────────── #

  def connect(self) -> bool:
    if not self._connect_broker():
      log.error("[%s Process] Could not connect to broker. Exiting.", self.name)
      return False

    login = {
      "user": self.settings["nats_user"],
      "token": self.settings["nats_token"].get_secret_value(),
    }

    self.subscriber = NATSSubscriber(
      url=self.settings["nats_url"],
      **login,
      account_id=self.settings.get("account_id"),
      account_footer_fn=self._account_footer,
      enqueue_fn=self.ctx.nats_enqueue,
      # A replaced client missed whatever was sent meanwhile: ask for the replay.
      on_resubscribed=self._announce_worker_connected,
    )
    self.subscriber.connect()

    self.publisher = NATSPublisher(
      url=self.settings["nats_url"],
      **login,
      account_id=self.settings.get("account_id"),
      # Re-announce on every reconnect so the broker re-pushes init config.
      on_reconnect=self._announce_worker_connected,
    )
    self.publisher.connect()

    self._footer = self._account_footer()
    # The account footer needs a connected broker, so the cycle notifier (built
    # in the market-agnostic context) only gets its source now.
    self.ctx.cycle_notifier.bind_footer(self._current_footer)

    # Handshake: tell the broker this worker is online so it can push any
    # per-worker init (magics, leverage, replay). The broker decides from
    # market/gateway whether anything applies — every market announces.
    self._announce_worker_connected()
    return True

  def shutdown(self) -> None:
    self._cancel_handshake_retry()
    if self.subscriber is not None:
      self.subscriber.close()
    if self.publisher is not None:
      self.publisher.close()
    self._disconnect_broker()

  def send_startup_notification(self) -> None:
    # What the broker decided is not in the settings dict, or not under a name
    # of its own.
    # The flag first: a level that arrives while the message is built is then
    # announced on its own rather than lost.
    self._startup_announced = True
    shown = {
      **self.settings,
      "signals_blocked": self._signals_blocked,
      "strategies": self._strategies_shown,
    }
    self.ctx.direct_notifier.send_message(self.presenter.startup(shown, self._footer))

  def send_shutdown_notification(self) -> None:
    self.ctx.direct_notifier.send_message(self.presenter.shutdown(self._footer))

  def start_market_jobs(self, stop_event) -> None:
    """Start the background jobs, or have the first ACK start them.

    A worker the broker has not accepted must not run them. It has no magic
    numbers, so on MT5 none of the live positions looks like its own and the
    reconciler would book every one of them as closed; and the broker drops the
    trade reports of a key it refused, while the CDC job marks them as sent.
    """
    with self._pipeline_lock:
      if not self._configured:
        self._jobs_due = stop_event
        log.warning(
          "[%s Process] Position tracking starts once the broker accepts this worker.",
          self.name,
        )
        return
    self._start_jobs(stop_event)

  def _start_due_jobs(self) -> None:
    """Start the jobs that were waiting for the ACK just applied.

    A worker without them would trade untracked. Like a failure at startup, one
    here ends the worker loop, and the watchdog starts a new worker.
    """
    if not self._configured or self._jobs_due is None:
      return
    stop_event, self._jobs_due = self._jobs_due, None
    try:
      self._start_jobs(stop_event)
    except Exception:
      log.exception(
        "[%s Process] Position tracking could not be started — stopping, the "
        "watchdog restarts the worker.",
        self.name,
      )
      if self.subscriber is not None:
        self.subscriber.close()

  def _start_jobs(self, stop_event) -> None:
    from worker.jobs.cdc_job import PositionCDC
    from worker.jobs.pending_exit_job import PendingExitJob

    # Change-data-capture → NATS TRADE is shared by every market.
    PositionCDC(
      account_id=self._account_id,
      publisher=self.publisher,
      db_service=self.ctx.db_service,
      market_type=self.settings.get("market_type"),
      gateway=self._gateway_value,
      **self._position_cdc_kwargs(),
    ).start(stop_event=stop_event)

    # Exits the platform could not carry out, those of an earlier run included.
    PendingExitJob(self._replay_pending_exits).start(stop_event)

    # Broker-specific jobs (health thread / terminal-close / user data stream).
    self._start_broker_jobs(stop_event)

  def is_ready(self) -> bool:
    """Probe cached state only. Health checks must never call a trading API."""
    return bool(
      self._configured
      and self.subscriber
      and self.subscriber.is_listening()
      and self._is_connected()
    )

  def run(self, stop_event) -> None:
    for subject, raw in self.subscriber.listen(stop_event=stop_event):
      try:
        with self._pipeline_lock:
          self._process_message(subject, raw)
      except Exception:
        log.exception(
          "[%s Process] Unhandled error processing message — skipping. "
          "CRITICAL: manual reconciliation may be required. raw=%r",
          self.name,
          raw,
        )

  # ── Shared message processing ─────────────────────────────────────────── #

  def _process_message(self, subject, raw) -> None:
    if subject == NatsSubjectEnum.ADMIN:
      self._handle_admin_message(raw, private=False)
      return

    if subject == NatsSubjectEnum.PRIVATE_ADMIN:
      self._handle_admin_message(raw, private=True)
      return

    if subject == NatsSubjectEnum.SYSTEM:
      self._handle_system_message(raw)
      return

    try:
      signal = SignalSchema(**json.loads(raw))
    except json.JSONDecodeError as err:
      log.error("[%s Process] Malformed JSON: %s", self.name, err)
      return
    except ValidationError as err:
      log.error("[%s Process] Signal validation failed: %s", self.name, err)
      # Notify the operator: a malformed signal is otherwise invisible (it never
      # reaches the handler, so no order_failed notification fires). Send only a
      # field-level summary — never the raw payload or pydantic's input dump,
      # which echo the broker token and other secrets into the chat.
      reason = "; ".join(
        f"{'.'.join(str(p) for p in e['loc']) or '(root)'}: {e['msg']}"
        for e in err.errors()
      )
      self.ctx.notifier.send_message(
        self.presenter.signal_rejected(reason, self._current_footer())
      )
      return

    self._process_signal(signal, connected=self._ensure_connected)

  def _process_signal(
    self, signal: SignalSchema, connected: Optional[Callable[[], bool]] = None
  ) -> None:
    """Execute one validated signal end-to-end: an exit through
    :meth:`_process_exit`, an entry past the guards (:meth:`_entry_rejection`)
    and through the handler, then persist and notify the outcome. Split out of
    :meth:`_process_message` so each NATS subject (ADMIN / SYSTEM / signal) has
    its own handler.

    *connected* is asked once the signal is due to run. The live path passes
    :meth:`_ensure_connected`, which may take a while to reconnect; the default
    only looks, so that a replayed batch does not wait once per signal."""
    connected = connected or self._is_connected
    self._reapply_magic_map()
    if self._signal_skipped(signal):
      return

    # Scale-in (averaging): the broker has already scaled SL/TP1/TP2/quantity in
    # the payload, so every downstream step (SL/TP placement, persistence,
    # notifications) consumes them verbatim. The only re-derivation happens inside
    # the executor when VOLUME_DECISION sizes the entry from risk — see
    # SignalSchema.scale_quantity_factor. Log the broker-reported multipliers for
    # traceability.
    if signal.is_scale_position:
      log.info(
        "[%s Process] Scale-in position | %s | scaling=%s | sl=%s tp1=%s tp2=%s "
        "tp=%s qty=%s",
        self.name,
        signal.symbol,
        signal.scaling,
        signal.sl,
        signal.tp1,
        signal.tp2,
        signal.tp,
        signal.quantity,
      )

    log.info(
      "[%s Process] Processing Signal: %s | %s | TV Time: %s",
      self.name,
      signal.symbol,
      signal.action.value,
      signal.timestamp,
    )

    # Exits are not gated any further, so a position can always be closed.
    if signal.action not in _ENTRY_ACTIONS:
      self._process_exit(signal, connected)
      return

    # Before the guards, so that they judge the levels the order will carry.
    signal = apply_risk(signal, self.config, self.settings.get("risk_level"))

    if not connected():
      # Not kept, unlike an exit: later it would fill at a price nobody asked for.
      self._reject_signal(
        signal, f"{signal.symbol} {signal.action.value} rejected: {NOT_CONNECTED}."
      )
      return
    # First what arrived first: an exit still waiting may close the very position
    # the guards would refuse this entry for.
    self._run_pending_exits()

    attempt_id: Optional[int] = None
    try:
      reject_reason = self._entry_rejection(signal)
    except PositionStoreUnavailableError as exc:
      # The guards could not read what is open, so they cannot clear the entry.
      # A failure rather than a policy rejection: nothing was decided about the
      # signal itself, and it stays retryable.
      result = self._not_executed(signal, f"Position store unavailable: {exc}")
    else:
      if reject_reason is not None:
        self._reject_signal(signal, reject_reason)
        return
      attempt_id, result = self._execute_recorded(signal)
    self._report_outcome(signal, result, attempt_id)

  def _report_outcome(
    self,
    signal: SignalSchema,
    result: TradeResult,
    attempt_id: Optional[int],
    *,
    notify: bool = True,
  ) -> None:
    """Record what the broker answered, update the position and, with *notify*,
    tell the channel."""
    footer = self._current_footer()

    self._record_attempt_outcome(signal, result, attempt_id)

    if result.get("success"):
      self._persist_success(signal, result, footer)
      if result.get("sl_failsafe_close") is not None:
        # A breakeven SL could not be placed and the position was force-closed
        # (or could not be) to avoid running unprotected — alert loudly instead
        # of reporting a normal fill.
        msg = self.presenter.position_unprotected_closed(signal, result, footer)
        outcome = CycleOutcomeEnum.UNPROTECTED_CLOSED
      else:
        msg = self.presenter.order_filled(
          signal,
          result,
          result.get("source_ticket") or result.get("ticket"),
          footer,
          risk_info=signal.risk_choice,
          settings_dict=self.settings,
        )
        outcome = CycleOutcomeEnum.FILLED
    else:
      msg = self.presenter.order_failed(signal, result, footer)
      outcome = CycleOutcomeEnum.FAILED

    if not notify:
      return
    self._notify_trade(
      signal,
      msg,
      event=self._cycle_event(signal, result, outcome),
      status=self._cycle_status(signal, result),
    )

  def _signal_skipped(self, signal: SignalSchema) -> bool:
    """Apply the gates that drop a signal before anything else happens, logging
    (and where useful alerting) why. True when the signal must not run."""
    # The broker refused to configure this worker. Not recorded as an attempt, so
    # the replay in the ACK that ends this can still execute it.
    if self._not_accepted_for(signal):
      log.warning(
        "[%s Process] Signal SKIPPED — not configured by the broker (%s) | %s | %s",
        self.name,
        self._handshake_error,
        signal.symbol,
        signal.action.value,
      )
      return True

    # signal_id is unique per action, so one already attempted must not place a
    # second order when it is delivered again.
    if signal.signal_id:
      try:
        already_attempted = self._already_attempted(signal)
      except PositionStoreUnavailableError as exc:
        # The same asymmetry as _already_attempted, for the same reason. An
        # entry fails closed: the guards read the same store and would often
        # catch a duplicate, but not once the first position has closed, and a
        # re-entered trade cycle is the expensive mistake. An exit proceeds,
        # because being unable to close is worse than closing twice.
        if signal.action in _ENTRY_ACTIONS:
          reason = f"Dedup lookup unavailable: {exc}"
          log.error(
            "[%s Process] Signal SKIPPED — %s | %s | %s. Recorded as failed, so "
            "it stays retryable.",
            self.name,
            reason,
            signal.symbol,
            signal.action.value,
          )
          # Recorded as FAILED, not left unresolved: nothing was sent, so the
          # broker may resend this entry freely.
          self._record_attempt_outcome(signal, TradeResult.fail(reason), None)
          self.ctx.notifier.send_message(
            self.presenter.signal_rejected(reason, self._current_footer())
          )
          return True
        log.error(
          "[%s Process] Dedup lookup failed for signal_id=%s (%s) — continuing, "
          "because an exit must not be blocked by an unreadable store.",
          self.name,
          signal.signal_id,
          exc,
        )
        already_attempted = False
      if already_attempted:
        log.warning(
          "[%s Process] Signal SKIPPED — signal_id=%s already attempted | %s | %s",
          self.name,
          signal.signal_id,
          signal.symbol,
          signal.action.value,
        )
        return True

    # Signal-execution gate: an ADMIN BLOCK_SIGNAL stops new entries until an
    # ALLOW_SIGNAL clears it. This is the single funnel for both live signals and
    # the ACK's replay, so blocking here covers both. The exits of what is open
    # still run: a strategy sends each one once, so one dropped here would leave
    # the position to its resting stop and target for good.
    if self._signals_blocked:
      try:
        allowed = self._closes_tracked_position(signal)
      except PositionStoreUnavailableError:
        # Being unable to close is worse than an exit too many, as for the dedup.
        # _process_exit asks once more before it binds the exit to a position.
        allowed = True
      if not allowed:
        self._log_blocked(signal)
        return True

    # Unknown-strategy guard: a signal whose strategy has no isolation handle
    # (FOREX: no strategy_magic_map entry) can't be routed. Every code path
    # downstream calls _magic_for and would raise KeyError deep in the executor,
    # bubbling up as an unhandled "manual reconciliation may be required" error.
    # Skip cleanly with an operator alert so the misconfig (sent by the broker
    # but not mapped there) is visible and correctable. Crypto's _magic_for returns
    # None, so this is a no-op there.
    try:
      self._magic_for(signal.strategy)
    except (KeyError, ValueError) as exc:
      reason = self._unknown_strategy_reason(signal.strategy)
      log.error(
        "[%s Process] Signal SKIPPED — %s (%s) | %s | %s",
        self.name,
        reason,
        exc,
        signal.symbol,
        signal.action.value,
      )
      self.ctx.notifier.send_message(
        self.presenter.signal_rejected(reason, self._current_footer())
      )
      return True
    return False

  def _closes_tracked_position(self, signal: SignalSchema) -> bool:
    """Whether *signal* is an exit of a position this worker tracks.

    The cycle ids are compared as well, because a worker that keeps one position
    per symbol finds the row by strategy and symbol alone. The exit of an entry
    the block stopped would find the position of an earlier cycle there and close
    it. A row or a signal without an id proves nothing, so it does not stop an exit.

    Reads the rows itself: the handler's lookup marks every row but one as closed
    when it finds several, which a question must not do.

    Raises :class:`PositionStoreUnavailableError`.
    """
    if signal.action in _ENTRY_ACTIONS:
      return False
    cycles = [
      position.get("signal_uxid")
      for position in self.ctx.db_service.get_open_positions_by_strategy(
        signal.strategy, signal.symbol
      )
    ]
    if not signal.signal_uxid:
      return bool(cycles)
    return any(not cycle or cycle == signal.signal_uxid for cycle in cycles)

  def _log_blocked(self, signal: SignalSchema) -> None:
    log.warning(
      "[%s Process] Signal SKIPPED — execution is BLOCKED (BLOCK_SIGNAL) | %s | %s",
      self.name,
      signal.symbol,
      signal.action.value,
    )

  def _not_accepted_for(self, signal: SignalSchema) -> bool:
    """Whether *signal* has to wait for the broker to accept this worker.

    The broker may have refused it because its key belongs to another account,
    and then the signals on this login are meant for that one. So nothing runs
    but an exit of a position this worker tracks itself: elsewhere a FLAT closes
    whatever is open on the symbol. Where positions are told apart by a magic
    number even that has to wait, because the numbers come with the ACK.
    """
    if self._configured or self._handshake_error is None:
      return False
    if signal.action in _ENTRY_ACTIONS or self._live_positions_carry_strategy:
      return True
    try:
      return not self.ctx.db_service.get_open_positions_for_flat(
        strategy=signal.strategy, symbol=signal.symbol
      )
    except PositionStoreUnavailableError:
      return True

  def _unknown_strategy_reason(self, strategy: str) -> str:
    """Why *strategy* has no magic number here, for whoever has to change that."""
    number = (self._magic_map_due or {}).get(strategy)
    if number is None:
      return (
        f"Unknown strategy '{strategy}' — no strategy_magic_map entry. The "
        "broker's operator has to map it (/admin_magicmap) or take it away from "
        "this worker (/admin_worker_strategies)."
      )
    in_use = self.settings.get("strategy_magic_map") or {}
    holders = sorted(name for name, magic in in_use.items() if magic == number)
    return (
      f"Strategy '{strategy}' waits for its magic number {number}: a position of "
      f"{', '.join(holders)} is still open under it. It trades once that is "
      "closed, or when the broker's operator gives it another number "
      "(/admin_magicmap)."
    )

  def _already_attempted(self, signal: SignalSchema) -> bool:
    """Whether *signal* must not reach the broker again. The one dedup rule,
    shared by the live path and the ACK replay so the two cannot disagree.

    Reads the DB rather than an in-process set: the attempt row is written
    before the broker call and outlives a restart, where a cache does not — a
    worker the watchdog restarted used to come back with an empty set and
    re-execute. A ``FAILED`` attempt is always retryable; what differs by action
    is the unsettled one:

    * An **entry** blocks on it. The broker may hold a position for this signal,
      and a second order would open another one.
    * An **exit** does not. A duplicate close resolves against the tracked row
      and is harmless, while refusing to retry would leave a live position with
      no stop and no exit anyone will attempt again — so here the unsettled
      attempt must not stand in the way.

    Raises :class:`PositionStoreUnavailableError`; the callers take opposite
    dispositions (see each).
    """
    if not signal.signal_id:
      return False
    return self.ctx.db_service.signal_exists(
      signal.signal_id, include_unsettled=signal.action in _ENTRY_ACTIONS
    )

  def _execute_recorded(
    self, signal: SignalSchema
  ) -> tuple[Optional[int], TradeResult]:
    """Record the attempt, then execute *signal*. Returns (attempt id, result).

    The order matters and is the point of this method: the attempt row is the
    worker's only durable proof that a signal reached the broker, so it is
    written *first*. A worker that died between the order and a row written
    afterwards came back with no record, and the broker's replay placed the
    position a second time.

    If the attempt cannot be recorded, nothing is sent: the id would be missing
    for the same reason the dedup record would be, and an unrecordable order is
    an unrepeatable one. The signal stays retryable.
    """
    try:
      attempt_id = self.ctx.db_service.begin_signal_attempt(
        strategy=signal.strategy,
        symbol=signal.symbol,
        action=signal.action.value,
        volume=signal.quantity,
        price=signal.price,
        sl=getattr(signal, "sl", None),
        tp1=getattr(signal, "tp1", None),
        message=signal.model_dump_json(),
        author=LogAuthorEnum.BROKER.value,
        market_type=self._market_type,
        signal_id=signal.signal_id,
        signal_uxid=signal.signal_uxid,
      )
    except PositionStoreUnavailableError as exc:
      return None, self._not_executed(signal, f"Signal store unavailable: {exc}")
    return attempt_id, self._execute(signal)

  def _record_attempt_outcome(
    self, signal: SignalSchema, result: TradeResult, attempt_id: Optional[int]
  ) -> None:
    """Write the broker's answer onto the audit log.

    Three outcomes, and the difference between them decides whether the broker's
    replay may send this signal again:

    * success → ``EXECUTED``; a second delivery is a duplicate.
    * ``OUTCOME_UNKNOWN`` → left ``ATTEMPTING``. The broker may hold a live
      position, so re-sending could double it, and recording a refusal would
      leave a real position untracked. Neither is safe to guess, so the row
      stays unresolved and the startup scan reports it.
    * any other failure → ``FAILED``; nothing is live, so a replay is welcome.

    With no *attempt_id* the signal never reached the broker (the attempt could
    not be recorded, or a guard read failed), so there is one row to write
    rather than one to finalise.
    """
    unknown = is_outcome_unknown(result)
    if unknown:
      log.critical(
        "[%s Process] Signal outcome UNKNOWN — signal_id=%s | %s | %s | %s. "
        "The attempt stays %s: it will not be replayed, and a position may be "
        "live. Check the broker.",
        self.name,
        signal.signal_id,
        signal.symbol,
        signal.action.value,
        result.get("comment", ""),
        AttemptOutcomeEnum.ATTEMPTING.value,
      )
    if result.get("success"):
      outcome = AttemptOutcomeEnum.EXECUTED.value
    elif unknown:
      outcome = AttemptOutcomeEnum.ATTEMPTING.value
    else:
      outcome = AttemptOutcomeEnum.FAILED.value

    fields = {
      "ref_id": result.get("ticket"),
      "ref_source_id": result.get("source_ticket") or result.get("ticket"),
      "volume": result.get("volume", signal.quantity),
      "price": result.get("price", signal.price),
      # The stop the position really carries, not the one the signal asked for:
      # an entry reports back the level it actually registered with the broker
      # (FOREX widens it to the broker's minimum stop distance), and that is the
      # number the audit trail must hold. Exits carry no stop of their own, so
      # they fall back to the signal's.
      "sl": result.get("sl") or getattr(signal, "sl", None),
      # tp1 is the signal's *partial-close* target and is deliberately not
      # overwritten by result["tp"] — that is the full-exit level (tp, else tp2) resting
      # on the broker, a different concept that this column does not track.
      "tp1": getattr(signal, "tp1", None),
      "gateway_return_code": result.get("retcode", -1),
      "comment": result.get("comment", ""),
    }
    if attempt_id is not None:
      self.ctx.db_service.finalize_signal_attempt(
        attempt_id, attempt_outcome=outcome, **fields
      )
      return
    self.ctx.db_service.log_position(
      strategy=signal.strategy,
      symbol=signal.symbol,
      action=signal.action.value,
      message=signal.model_dump_json(),
      author=LogAuthorEnum.BROKER.value,
      market_type=self._market_type,
      signal_id=signal.signal_id,
      signal_uxid=signal.signal_uxid,
      attempt_outcome=outcome,
      **fields,
    )

  def _execute(self, signal: SignalSchema) -> TradeResult:
    """Run *signal* through the handler and normalise the result."""
    try:
      result = self.handler.handle(signal)
    except PositionsUnavailableError as exc:
      # The broker could not say what is live, so nothing was decided or sent:
      # report a plain failure instead of letting a guess ("nothing is open")
      # drive the exit or entry logic.
      return self._not_executed(signal, f"Broker positions unavailable: {exc}")
    except PositionStoreUnavailableError as exc:
      # Same for the tracked positions: every read the handler makes before it
      # sends an order is a decision input (netting, stale cleanup, the row an
      # exit resolves to).
      return self._not_executed(signal, f"Position store unavailable: {exc}")
    # Some exchanges (notably Binance testnet) return a 0 fill price on a filled
    # MARKET order — for entries *and* closes (FLAT/TP2/SL/...). Fall back to the
    # signal's price so the notification and DB never record a misleading 0.0.
    # NB: result.get("price", signal.price) does NOT help — the key is present
    # but zero, not missing. This is the single funnel for every signal action,
    # so the fallback belongs here rather than in each executor close path (which
    # has no access to the signal anyway).
    if result.get("success") and not result.get("price") and signal.price:
      result["estimated_price"] = True
      result["price"] = signal.price
    return result

  def _not_executed(self, signal: SignalSchema, reason: str) -> TradeResult:
    """A failed result for a signal that was never sent to the broker because
    an input it depends on could not be read."""
    log.error(
      "[%s Process] Signal not executed — %s | %s | %s",
      self.name,
      reason,
      signal.symbol,
      signal.action.value,
    )
    return TradeResult.fail(reason, failure=TradeFailureEnum.NOT_SENT)

  def _persist_success(self, signal: SignalSchema, result: dict, footer: str) -> None:
    action_val = signal.action.value
    pos_ticket = result.get("source_ticket") or result.get("ticket")
    signal_json = signal.model_dump_json()

    for fc in result.get("forced_closed", []):
      # Part of this entry's story, so it joins the cycle as its own action
      # rather than arriving as an unrelated message.
      self._notify_trade(
        signal,
        self.presenter.force_closed(signal.symbol, signal.strategy, fc, footer),
        event=CycleEventSchema(
          action=action_val,
          outcome=CycleOutcomeEnum.FORCE_CLOSED,
          timestamp=signal.timestamp,
          price=fc.get("price"),
          volume=fc.get("volume"),
          profit=fc.get("profit"),
          ref_id=_as_text(fc.get("ref_id")),
          ref_source_id=_as_text(fc.get("ref_source_id")),
          reason="Closed to make room for a new entry",
        ),
      )

    if action_val in ("LONG", "SHORT"):
      self.ctx.db_service.insert_position(
        ref_id=pos_ticket,
        strategy=signal.strategy,
        symbol=signal.symbol,
        action=action_val.lower(),
        volume=result.get("volume", signal.quantity),
        opened_price=result.get("price", signal.price),
        initial_sl=None if result.get("estimated_price") else result.get("sl"),
        sizing_base=result.get("sizing_base"),
        gateway_return_code=result.get("retcode"),
        comment=result.get("comment", ""),
        message=signal_json,
        strategy_code=self._magic_for(signal.strategy),
        market_type=self._market_type,
        signal_id=signal.signal_id,
        signal_uxid=signal.signal_uxid,
        quantity_scale=signal.risk_choice.quantity_scale if signal.risk_choice else 1.0,
      )
    else:
      status = _CLOSE_STATUS_MAP.get(action_val)
      closed_price = result.get("price")
      # If a breakeven SL failed and the now-unprotected position was
      # emergency-closed, it is fully flat — persist it as FORCED_CLOSED rather
      # than a still-open TP1 partial. (A failed failsafe close leaves the row at
      # its mapped status; the comment flags it for manual attention.)
      failsafe = result.get("sl_failsafe_close")
      if failsafe is not None and failsafe.get("success"):
        status = PositionStatusEnum.FORCED_CLOSED
        closed_price = failsafe.get("price") or closed_price
      if status:
        fills = (ExitFill.from_result(result),)
        if failsafe is not None and failsafe.get("success"):
          fills += (ExitFill.from_result(failsafe),)
        self.ctx.db_service.update_position_status(
          fills=fills,
          ref_source_id=pos_ticket,
          status=status,
          ref_id=result.get("ticket"),
          closed_price=closed_price,
          gateway_return_code=result.get("retcode"),
          comment=result.get("comment", ""),
          message=signal_json,
        )

  def _serialized(self, fn):
    """Wrap a background callback that writes the positions table so it runs
    under :attr:`_pipeline_lock`.

    The entry guards read the table and then place the order; a reconciler
    importing a manual position, or a close event, landing in between would let
    an entry through that the one-order-per-symbol or MAX_OPEN_ORDERS rule
    should refuse. Markets hand their reconcile / push-stream handlers through
    this so those writes queue behind the signal being processed.
    """

    def _locked(*args, **kwargs):
      with self._pipeline_lock:
        return fn(*args, **kwargs)

    return _locked

  def _entry_rejection(self, signal: SignalSchema) -> Optional[str]:
    """Run the entry guards against *signal*, returning the first rejection
    reason or ``None`` when it may be sent to the broker.

    A rejected entry is never sent: it is recorded (status REJECTED), forwarded
    to the broker via CDC on the TRADE subject, and notified.

    Ordered cheapest-first, and by how strict the rule is:

    1. **One open order per symbol** — the strictest rule, so it answers first.
       While any order is live on the symbol no new entry is placed, unless the
       market allows several strategies per symbol
       (FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL), in which case only a position
       already held by *this* strategy blocks, and/or several signals per
       symbol (FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL), in which case only a
       position already held by *this* ``signal_uxid`` blocks.
    2. **MAX_OPEN_ORDERS** — the worker's exposure cap. Account-wide whatever
       those toggles allow: it counts every active position, so concurrent
       signals on one symbol consume the same slots as signals spread across
       symbols.
    3. **Staleness** — needs a live quote from the broker (a tick read / REST
       round-trip), so it runs after them: no reason to pay for one on an entry
       the two DB-only guards above already rejected.
    4. **Risk ceiling** — the market's own check that the lot it would send does
       not risk far more than intended. After staleness, because it sizes the
       entry on the same live quote.
    """
    market = getattr(self.handler, "strategy", None)
    allow_multi_strategy = bool(
      getattr(market, "allows_multi_strategy_per_symbol", False)
    )
    allow_multi_positions = bool(
      getattr(market, "allows_multi_positions_per_symbol", False)
    )
    reason = guard.symbol_open_rejection(
      self.ctx.db_service,
      signal,
      allow_multi_strategy=allow_multi_strategy,
      allow_multi_positions=allow_multi_positions,
    )
    if reason is not None:
      return reason

    reason = guard.max_open_orders_rejection(
      self.ctx.db_service,
      self.settings,
      signal,
      allow_multi_positions=allow_multi_positions,
    )
    if reason is not None:
      return reason

    reason = guard.stale_signal_rejection(
      signal, self._entry_quote(signal), self.settings
    )
    if reason is not None:
      return reason

    return self._entry_risk_rejection(signal)

  def _entry_risk_rejection(self, signal: SignalSchema) -> Optional[str]:
    """Ask the market whether *signal* would risk too much.

    A market strategy (or a test double) without the capability has no ceiling.
    Unlike :meth:`_entry_quote`, an error refuses the entry: a market that has no
    ceiling, or has it switched off, answers without reading the broker, so an
    error means a ceiling the operator turned on could not be checked.
    """
    strategy = getattr(self.handler, "strategy", None)
    checker = getattr(strategy, "entry_risk_rejection", None)
    if checker is None:
      return None
    try:
      return checker(signal)
    except Exception:
      log.exception(
        "[%s Process] Risk check failed for %s — entry refused.",
        self.name,
        signal.symbol,
      )
      return (
        f"{signal.symbol} {signal.action.value} rejected: the risk check failed, "
        "so the entry cannot be cleared. See the worker log."
      )

  def _entry_quote(self, signal: SignalSchema) -> Optional[float]:
    """Live price the entry would fill at, or ``None`` when it can't be read.

    ``getattr`` chain so a market strategy (or a test double) without the
    capability is treated as "no quote": the staleness guard then skips rather
    than blocking the entry. A broker error is swallowed for the same reason —
    failing to fetch a quote must not stop trading, it just means this guard has
    nothing to judge on.
    """
    strategy = getattr(self.handler, "strategy", None)
    getter = getattr(strategy, "entry_price", None)
    if getter is None:
      return None
    try:
      return getter(signal)
    except Exception:
      log.exception(
        "[%s Process] Could not read a live quote for %s — staleness guard skipped.",
        self.name,
        signal.symbol,
      )
      return None

  def _reject_signal(self, signal: SignalSchema, reason: str) -> None:
    """Handle an entry that is not sent, end-to-end, without touching the broker.

    Records the rejection in the append-only log and as a REJECTED position row (so
    :class:`PositionCDC` forwards it to the broker on the TRADE subject with status
    REJECTED), then notifies the community channel. No order is placed.

    Logged as a ``FAILED`` attempt, so the broker may replay the signal later:
    the conditions a policy rejection turns on (an open position on the symbol,
    MAX_OPEN_ORDERS) clear with time, and nothing is live to duplicate.
    """
    log.warning(
      "[%s Process] Entry REJECTED | %s %s | %s",
      self.name,
      signal.symbol,
      signal.action.value,
      reason,
    )
    footer = self._current_footer()
    signal_json = signal.model_dump_json()
    # No broker order exists, so there's no ticket to key on — echo the broker's
    # signal_id (falling back to a deterministic tag) so the rejection is still
    # correlatable end-to-end.
    ref = (
      signal.signal_id
      or f"REJECTED-{signal.strategy}-{signal.symbol}-{int(signal.timestamp.timestamp())}"
    )
    volume = signal.quantity or 0.0
    price = signal.price or 0.0

    self.ctx.db_service.log_position(
      strategy=signal.strategy,
      ref_id=ref,
      ref_source_id=ref,
      symbol=signal.symbol,
      action=signal.action.value,
      volume=volume,
      price=price,
      sl=getattr(signal, "sl", None),
      tp1=getattr(signal, "tp1", None),
      gateway_return_code=-1,
      comment=reason,
      message=signal_json,
      author=LogAuthorEnum.BROKER.value,
      market_type=self._market_type,
      attempt_outcome=AttemptOutcomeEnum.FAILED.value,
      signal_id=signal.signal_id,
      signal_uxid=signal.signal_uxid,
    )

    self.ctx.db_service.insert_rejected_position(
      ref_id=ref,
      strategy=signal.strategy,
      symbol=signal.symbol,
      action=signal.action.value.lower(),
      volume=volume,
      opened_price=price,
      gateway_return_code=-1,
      comment=reason,
      message=signal_json,
      strategy_code=self._magic_for(signal.strategy),
      market_type=self._market_type,
      signal_id=signal.signal_id,
      signal_uxid=signal.signal_uxid,
    )

    self._notify_trade(
      signal,
      self.presenter.order_rejected(signal, reason, footer),
      event=CycleEventSchema(
        action=signal.action.value,
        outcome=CycleOutcomeEnum.REJECTED,
        timestamp=signal.timestamp,
        price=signal.price,
        volume=signal.quantity,
        sl=signal.sl,
        tp1=signal.tp1,
        tp2=signal.tp2,
        tp=signal.tp,
        gateway_return_code=-1,
        reason=reason,
      ),
      status=CycleStatusEnum.REJECTED,
    )

  # ── Worker identity ───────────────────────────────────────────────────── #

  @property
  def _system_account_id(self) -> Optional[str]:
    """This worker's identity for SYSTEM routing, in NATS-name format
    ``<market>-<gateway>-<account_id>`` (matches the NATS connection name; see
    Settings._validate_market_requirements)."""
    return self.settings.get("account_id") or None

  # Settings key holding this market's gateway enum (exchange / platform).
  # Concrete processors set it so the WORKER_CONNECTED handshake can report the
  # gateway name without the base knowing the per-market field.
  _gateway_setting_key: str = ""

  @property
  def _gateway_value(self) -> str:
    """Gateway name for this worker (e.g. ``BINANCE``, ``MT5``), read from the
    market-specific setting named by ``_gateway_setting_key``."""
    g = self.settings.get(self._gateway_setting_key)
    return getattr(g, "value", None) or str(g or "")

  # ── Helpers ───────────────────────────────────────────────────────────── #

  @staticmethod
  def _market_type_value(mt) -> str:
    return mt.value if isinstance(mt, MarketTypeEnum) else str(mt or "")

  def _current_footer(self) -> str:
    """Account footer for notifications, cached for ``_FOOTER_TTL`` seconds so a
    burst of signals doesn't trigger a live account fetch per message."""
    now = time.monotonic()
    if self._footer_cache is None or (now - self._footer_cache_at) > _FOOTER_TTL:
      self._footer_cache = self._account_footer()
      self._footer_cache_at = now
    return self._footer_cache

  def _ensure_connected(self) -> bool:
    """Verify/restore the broker connection before acting. Default: always ready.

    Overridden by brokers that hold a persistent connection (MT5) to reconnect.
    """
    return True

  def _is_connected(self) -> bool:
    """Whether the platform can be used right now, without trying to change that.

    Default: always, for a market that connects anew for every request.
    """
    return True

  # ── Abstract hooks (each concrete market must define these) ───────────── #

  @abstractmethod
  def _build_executor(self) -> Any:
    """Build and return the broker executor (and any client/bridge it needs)."""

  @abstractmethod
  def _connect_broker(self) -> bool:
    """Establish the broker connection. Return True on success."""

  @abstractmethod
  def _disconnect_broker(self) -> None:
    """Tear down the broker connection."""

  @abstractmethod
  def _account_footer(self) -> str:
    """Return the live account footer appended to notifications."""

  @property
  @abstractmethod
  def _account_id(self) -> str:
    """Stable identifier for this worker's account (used for ADMIN routing)."""

  @abstractmethod
  def _magic_for(self, strategy: str) -> Optional[int]:
    """Resolve the broker isolation handle for *strategy* (None where N/A)."""

  @abstractmethod
  def _position_cdc_kwargs(self) -> Dict[str, Any]:
    """Return ``account_info_fn`` / ``account_name`` / ``strategy_magic_map``."""

  @abstractmethod
  def _start_broker_jobs(self, stop_event) -> None:
    """Start broker-specific background jobs (health, close detection, …)."""

  @abstractmethod
  def _flat_match_key(self, pos: Any) -> Any:
    """Identity used to correlate a *live* broker position with a DB row during a
    FLAT (MT5 → ticket; a CEX → resolved exchange symbol)."""

  @abstractmethod
  def _flat_db_match_keys(self, db_pos: dict) -> set:
    """The set of keys a DB row can match a closed live position by — compared
    against the keys produced by :meth:`_flat_match_key` (MT5 → ``{ref_id,
    ref_source_id}``; a CEX → ``{resolved symbol}``)."""
