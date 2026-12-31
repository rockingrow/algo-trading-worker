import asyncio
import threading
from abc import ABC, abstractmethod
from copy import deepcopy

from worker.gateways.registry import module_for
from worker.logger import get_logger
from worker.settings import WATCHDOG_INTERVAL, MarketTypeEnum
from worker.worker_runtime import WorkerThreadState, run_worker

log = get_logger("worker.market")


class MarketOrchestrator(ABC):
  """Abstract base class for market orchestrators."""

  @abstractmethod
  async def startup(self) -> None: ...

  @abstractmethod
  async def shutdown(self) -> None: ...


class GatewayProcessOrchestrator(MarketOrchestrator):
  """Supervise the MT5 module in a child process.

  MT5 requires GIL isolation because the MetaTrader5 C extension blocks the
  interpreter; spawning a child process keeps the FastAPI event loop responsive.
  Only the worker function, label, and process name differ between deployments —
  parameterizing those collapses what used to be two nearly identical classes.
  CRYPTO uses :class:`ThreadGatewayOrchestrator` instead (pure-Python, no GIL issue).
  """

  def __init__(
    self, settings_dict: dict, worker_fn, *, label: str, process_name: str
  ) -> None:
    from worker.process_manager import WorkerProcessManager

    self._manager = WorkerProcessManager(
      settings_dict, worker_fn, process_name=process_name
    )
    self._label = label
    self._watchdog_task: asyncio.Task | None = None

  def is_alive(self) -> bool:
    return self._manager.is_alive and not self._manager.stopping

  def is_ready(self) -> bool:
    return self.is_alive() and self._manager.ready

  async def startup(self) -> None:
    await asyncio.to_thread(self._manager.start)
    self._watchdog_task = asyncio.create_task(self._watchdog())
    log.info("[%s] Worker process started.", self._label)

  async def shutdown(self) -> None:
    if self._watchdog_task:
      self._watchdog_task.cancel()
      try:
        await self._watchdog_task
      except asyncio.CancelledError:
        pass
    log.info("[%s] Shutting down worker subprocess...", self._label)
    await asyncio.to_thread(self._manager.stop)
    log.info("[%s] Worker subprocess stopped.", self._label)

  async def _watchdog(self) -> None:
    while True:
      await asyncio.sleep(WATCHDOG_INTERVAL)
      if self._manager.stopping:
        break
      if not self._manager.is_alive:
        log.warning(
          "[%s] Worker process died unexpectedly — restarting...", self._label
        )
        try:
          await asyncio.to_thread(self._manager.restart)
          log.info("[%s] Worker process restarted successfully.", self._label)
        except Exception as exc:
          log.exception("[%s] Failed to restart worker process: %s", self._label, exc)


class ThreadGatewayOrchestrator(MarketOrchestrator):
  """Runs a market worker in a background **thread** in the current process.

  For gateways that need no GIL isolation — CRYPTO is pure Python (REST +
  websocket threads) — so no child process is spawned. This keeps the crypto
  worker single-process under the FastAPI app. The watchdog restarts the worker
  thread if its loop exits unexpectedly.
  """

  def __init__(self, settings_dict: dict, worker_fn, *, label: str) -> None:
    self._settings = settings_dict
    self._worker_fn = worker_fn
    self._label = label
    self._stop_event = WorkerThreadState()
    self._thread: threading.Thread | None = None
    self._watchdog_task: asyncio.Task | None = None

  def is_alive(self) -> bool:
    return bool(
      self._thread and self._thread.is_alive() and not self._stop_event.is_set()
    )

  def is_ready(self) -> bool:
    processor = self._stop_event.processor
    return bool(self.is_alive() and processor and processor.is_ready())

  def _spawn(self) -> threading.Thread:
    # Each generation owns its jobs. Never clear a dead worker's stop signal.
    state = self._stop_event = WorkerThreadState()

    def run():
      try:
        self._worker_fn(deepcopy(self._settings), state)
      finally:
        state.set()

    t = threading.Thread(
      target=run,
      name=f"{self._label.lower()}-worker",
      daemon=True,
    )
    t.start()
    return t

  async def startup(self) -> None:
    self._thread = self._spawn()
    self._watchdog_task = asyncio.create_task(self._watchdog())
    log.info("[%s] Worker thread started.", self._label)

  async def shutdown(self) -> None:
    if self._watchdog_task:
      self._watchdog_task.cancel()
      try:
        await self._watchdog_task
      except asyncio.CancelledError:
        pass
    log.info("[%s] Shutting down worker thread...", self._label)
    self._stop_event.set()
    if self._thread is not None:
      await asyncio.to_thread(self._thread.join, 15)
    log.info("[%s] Worker thread stopped.", self._label)

  async def _watchdog(self) -> None:
    while True:
      await asyncio.sleep(WATCHDOG_INTERVAL)
      if self._thread is not None and not self._thread.is_alive():
        log.warning("[%s] Worker thread died unexpectedly — restarting...", self._label)
        try:
          self._thread = self._spawn()
          log.info("[%s] Worker thread restarted successfully.", self._label)
        except Exception as exc:
          log.exception("[%s] Failed to restart worker thread: %s", self._label, exc)


def crypto_worker_main(settings_dict: dict, stop_event) -> None:
  """
  Entry point for the CRYPTO worker.

  The full worker lifecycle lives in :func:`worker.worker_runtime.run_worker`; this
  module only binds the crypto processor. ``CryptoSignalProcessor`` is imported
  *inside* the function so the crypto stack is loaded only on the CRYPTO path.

  The crypto gateway is pure Python (signed REST + a websocket user-data stream,
  both in daemon threads), so — unlike MT5 — it needs **no** GIL-isolating child
  process: the FastAPI/uvicorn app (``make start``) runs it in a background thread
  via the thread orchestrator. Nothing here imports ``worker.gateways.forex.mt5.*`` /
  MetaTrader5 — the CRYPTO path carries no Forex dependencies.
  """
  from worker.gateways.crypto.signal_processor import CryptoSignalProcessor

  run_worker(CryptoSignalProcessor, settings_dict, stop_event, label="Crypto")


def forex_worker_main(settings_dict: dict, stop_event) -> None:
  """
  Entry point for the MT5 child process and cTrader worker thread.

  The full child lifecycle lives in :func:`worker.worker_runtime.run_worker`; this
  module only binds the FOREX platform processor. ``ForexSignalProcessor`` is
  imported *inside* the function so the heavy MetaTrader5 stack is never loaded by
  the parent FastAPI process. MT5 is the first platform serving the FOREX market;
  future platforms live beside it under ``worker.gateways.forex.<platform>``.
  """
  from worker.gateways.forex.signal_processor import ForexSignalProcessor

  run_worker(ForexSignalProcessor, settings_dict, stop_event, label="FOREX")


def create_market_orchestrator(settings_dict: dict) -> MarketOrchestrator:
  """Keep the native terminal isolated and pure network clients in threads."""
  module = module_for(settings_dict)
  entrypoint = (
    forex_worker_main if module.market == MarketTypeEnum.FOREX else crypto_worker_main
  )
  if module.isolation == "process":
    return GatewayProcessOrchestrator(
      settings_dict, entrypoint, label=module.market, process_name="worker_forex"
    )
  return ThreadGatewayOrchestrator(settings_dict, entrypoint, label=module.market)
