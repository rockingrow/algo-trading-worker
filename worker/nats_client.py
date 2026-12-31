"""
worker/nats_client.py
─────────────────────
One NATS connection, kept alive for as long as the worker runs.

nats-py reconnects by itself after a network drop, but any other ``-ERR`` from
the server (a revoked login, too many connections, a payload that is too large)
closes its client **for good**: it never connects again and only says so through
``is_closed``. :class:`NatsClient` therefore supervises the connection. When a
client is closed for good it builds a new one, after a growing pause, and runs
the owner's ``body`` against it.

The recovery lives here alone. A ``body`` only has to set up what it needs on
the ``nc`` it is given, because subscriptions die with their client; it is
cancelled when that client is gone.

``is_closed`` is polled rather than left to ``closed_cb``: nats-py has paths
that close a client without calling back.
"""

import asyncio
import threading
import time
from typing import Any, Awaitable, Callable, Optional

import nats

from worker.logger import get_logger

logger = get_logger("worker.nats_client")

# Pause before each new client, by how many were lost in a row. It bounds what a
# login the server accepts and then throws out again can cost the server. While
# a client is still connecting, nats-py paces its own attempts
# (``reconnect_time_wait``).
_REBUILD_BACKOFF = (5.0, 10.0, 20.0, 40.0, 60.0)  # seconds
# A connection that lived this long counts as recovered: the pause starts over
# and the next outage is a new one. Shorter, and a server that drops every
# client right after accepting it would look healthy again each time.
_STABLE_AFTER = 60.0  # seconds
# How long to go without a stable connection before the owner is told, once.
OUTAGE_ALARM_AFTER = 300.0  # seconds
# How often the supervisor looks at the connection and at the stop event.
_POLL_INTERVAL = 0.25  # seconds


class NatsClient:
  """Keeps one NATS connection alive in a dedicated daemon thread.

  Usage: call start(body) where body is ``async def body(nc, stop_event)``. It
  runs until stop_event is set, and runs again on a new ``nc`` whenever the
  previous one was closed for good.
  """

  def __init__(
    self,
    url: str,
    user: str,
    token: str,
    name: Optional[str] = None,
    error_cb: Optional[Callable[..., Awaitable[None]]] = None,
    disconnected_cb: Optional[Callable[[], Awaitable[None]]] = None,
    reconnected_cb: Optional[Callable[[], Awaitable[None]]] = None,
    outage_cb: Optional[Callable[[], Awaitable[None]]] = None,
  ):
    self.url = url
    self._token = token
    self._user = user
    self._name = name
    self._error_cb = error_cb
    self._disconnected_cb = disconnected_cb
    self._reconnected_cb = reconnected_cb
    self._outage_cb = outage_cb
    self.nc: Optional[Any] = None
    self._loop: Optional[asyncio.AbstractEventLoop] = None
    self._stop_event = threading.Event()
    self._thread: Optional[threading.Thread] = None
    # Supervisor state, touched on the client's own loop only.
    self._connected_since: Optional[float] = None
    self._down_since: Optional[float] = None
    self._outage_reported = False
    self._lost_in_a_row = 0

  async def _connect(self) -> Any:
    opts: dict = {
      "max_reconnect_attempts": -1,
      "reconnect_time_wait": 5,
      # nats-py allows 2 seconds, too few for a relay on the other side of the
      # world to accept the connection and then finish the TLS handshake.
      "connect_timeout": 10,
    }
    if self._error_cb:
      opts["error_cb"] = self._error_cb
    if self._disconnected_cb:
      opts["disconnected_cb"] = self._disconnected_cb
    if self._reconnected_cb:
      opts["reconnected_cb"] = self._reconnected_cb
    # Never as "nats://user:password@host": the URL is logged and sent to the
    # management chat on every connect.
    opts["user"] = self._user
    opts["password"] = self._token
    # The broker lets a worker listen on its own inbox only: under the default
    # "_INBOX" JetStream delivers the broker's signals and trade reports.
    opts["inbox_prefix"] = f"_INBOX_{self._user}"
    # A broker reached over the internet has TLS in front of NATS, not in it: the
    # proxy expects encryption from the first byte, while nats-py by default
    # waits for a plain-text greeting before it starts any.
    if self.url.startswith("tls://"):
      opts["tls_handshake_first"] = True
    # Connection name is surfaced to the NATS server (CONNECT protocol /
    # /connz monitoring), so the Broker can see which account is connecting.
    if self._name:
      opts["name"] = self._name
    return await nats.connect(self.url, **opts)

  # ── Supervisor ────────────────────────────────────────────────────────── #

  async def _run(self, body: Callable[..., Awaitable[None]]) -> None:
    self._loop = asyncio.get_running_loop()
    while not self._stop_event.is_set():
      try:
        await self._run_one_client(body)
      except Exception as exc:
        logger.exception("NATS client failed: %r", exc)
      if self._stop_event.is_set():
        return
      delay = _REBUILD_BACKOFF[min(self._lost_in_a_row, len(_REBUILD_BACKOFF) - 1)]
      self._lost_in_a_row += 1
      logger.warning(
        "NATS connection to %s is closed for good; a new one follows in %gs.",
        self.url,
        delay,
      )
      await self._pause(delay)

  async def _run_one_client(self, body: Callable[..., Awaitable[None]]) -> None:
    """Connect and run *body* until it ends, the client closes or we stop."""
    # Its own task, because connecting retries for as long as it takes and a
    # shutdown must not wait for that.
    connecting = asyncio.ensure_future(self._connect())
    if not await self._watch(connecting):
      return
    nc = connecting.result()
    self.nc = nc
    try:
      running = asyncio.ensure_future(body(nc, self._stop_event))
      if await self._watch(running, nc):
        running.result()
      elif not self._stop_event.is_set():
        logger.warning("NATS closed the connection: %r", nc.last_error)
    finally:
      self.nc = None
      self._connected_since = None
      await self._dispose(nc)

  async def _watch(self, task: asyncio.Future, nc: Any = None) -> bool:
    """Wait for *task*; True when it ended by itself.

    It is cancelled when *nc* is closed for good and, while there is no *nc*
    yet, on shutdown. A running body ends itself on shutdown.
    """
    try:
      while True:
        done, _ = await asyncio.wait({task}, timeout=_POLL_INTERVAL)
        if done:
          return True
        await self._track_outage(nc is not None and nc.is_connected)
        if nc.is_closed if nc is not None else self._stop_event.is_set():
          return False
    finally:
      if not task.done():
        task.cancel()
        await asyncio.wait({task})

  async def _dispose(self, nc: Any) -> None:
    """Let go of *nc*: deliver what is under way if it is still connected."""
    if nc.is_closed:
      return
    try:
      # drain() refuses while reconnecting; there is nothing to deliver to then.
      await (nc.drain() if nc.is_connected else nc.close())
    except Exception as exc:
      logger.warning("NATS connection did not close cleanly: %r", exc)

  async def _pause(self, delay: float) -> None:
    until = time.monotonic() + delay
    while not self._stop_event.is_set():
      remaining = until - time.monotonic()
      if remaining <= 0:
        return
      await self._track_outage(connected=False)
      await asyncio.sleep(min(remaining, _POLL_INTERVAL))

  async def _track_outage(self, connected: bool) -> None:
    """Notice a connection that recovered, and report one that does not."""
    now = time.monotonic()
    if connected:
      if self._connected_since is None:
        self._connected_since = now
      if now - self._connected_since >= _STABLE_AFTER:
        self._down_since = None
        self._outage_reported = False
        self._lost_in_a_row = 0
      return
    self._connected_since = None
    if self._down_since is None:
      self._down_since = now
    if self._outage_reported or now - self._down_since < OUTAGE_ALARM_AFTER:
      return
    self._outage_reported = True
    if self._outage_cb is not None:
      try:
        await self._outage_cb()
      except Exception as exc:
        logger.exception("NATS outage callback failed: %r", exc)

  # ── Lifecycle ─────────────────────────────────────────────────────────── #

  def start(
    self,
    body: Callable[..., Awaitable[None]],
    thread_name: str = "nats-loop",
  ) -> None:
    # A failed reconnect can leave nats-py flush tasks behind. asyncio.run
    # cancels and awaits them before closing this thread's private loop.
    self._thread = threading.Thread(
      target=asyncio.run,
      args=(self._run(body),),
      name=thread_name,
      daemon=True,
    )
    self._thread.start()
    logger.info("NatsClient thread '%s' started.", thread_name)

  @property
  def is_connected(self) -> bool:
    nc = self.nc
    return nc is not None and nc.is_connected

  @property
  def stopping(self) -> bool:
    """True once :meth:`stop` was called. nats-py runs ``disconnected_cb`` for
    our own close too, which is not news to anybody."""
    return self._stop_event.is_set()

  def stop(self) -> None:
    logger.info("NatsClient stop requested.")
    self._stop_event.set()
    if self._thread is not None:
      self._thread.join(timeout=5)
