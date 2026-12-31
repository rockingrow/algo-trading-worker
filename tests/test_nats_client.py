"""Recovery of the NATS connection, against a small NATS server on localhost.

nats-py closes a client for good on most ``-ERR`` lines, so what matters is what
the worker does on the wire afterwards. A fake ``nc`` cannot show that: the real
client has to meet a server that misbehaves the way the real one does.
"""

import asyncio
import logging
import threading
import time

import nats
import pytest

from worker import nats_client
from worker.schemas.nats_schema import NatsSubjectEnum
from worker.services.nats_service import NATSPublisher, NATSSubscriber

_INFO = (
  b'INFO {"server_id":"x","version":"2.10.0","proto":1,'
  b'"max_payload":1048576,"headers":true}\r\n'
)
# Every -ERR after which nats-py was seen to close for good.
FATAL = [
  "Authorization Violation",
  "Maximum Connections Exceeded",
  "Maximum Payload Violation",
]


class FakeNatsServer:
  """Accepts connections and speaks just enough of the protocol.

  *refuse* holds the numbers (from 1) of the connections whose login it turns
  away, or is a predicate on that number."""

  def __init__(self, refuse=lambda number: False):
    self.refuse = refuse
    self.refusal = "Authorization Violation"
    self.connects: list[float] = []
    self.subjects: list[list[str]] = []
    self.published: list[str] = []
    self._writers: list[asyncio.StreamWriter] = []
    self._loop = asyncio.new_event_loop()
    ready = threading.Event()

    async def serve():
      self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
      self.port = self._server.sockets[0].getsockname()[1]
      ready.set()

    def run():
      asyncio.set_event_loop(self._loop)
      self._loop.create_task(serve())
      self._loop.run_forever()

    self._thread = threading.Thread(target=run, daemon=True)
    self._thread.start()
    assert ready.wait(5)

  @property
  def url(self) -> str:
    return f"nats://127.0.0.1:{self.port}"

  async def _handle(self, reader, writer):
    self.connects.append(time.monotonic())
    number = len(self.connects)
    subjects: list[str] = []
    self.subjects.append(subjects)
    self._writers.append(writer)
    writer.write(_INFO)
    try:
      while line := await reader.readline():
        if line.startswith(b"PING"):
          if self.refuse(number):
            writer.write(f"-ERR '{self.refusal}'\r\n".encode())
            await writer.drain()
            writer.close()
            return
          writer.write(b"PONG\r\n")
        elif line.startswith(b"SUB"):
          subjects.append(line.split()[1].decode())
        elif line.startswith(b"PUB"):
          self.published.append(line.split()[1].decode())
          await reader.readline()
    except (ConnectionError, OSError):
      pass

  def _on_loop(self, action) -> None:
    self._loop.call_soon_threadsafe(action)

  def fail(self, message: str) -> None:
    """Send ``-ERR`` on the newest connection and hang up, as the server does."""
    writer = self._writers[-1]

    def send():
      writer.write(f"-ERR '{message}'\r\n".encode())
      writer.close()

    self._on_loop(send)

  def drop(self) -> None:
    self._on_loop(self._writers[-1].close)

  def close(self) -> None:
    def shut():
      self._server.close()
      for writer in self._writers:
        writer.close()
      self._loop.call_later(0.05, self._loop.stop)

    self._on_loop(shut)
    self._thread.join(2)


def wait_for(condition, timeout=10.0) -> bool:
  deadline = time.monotonic() + timeout
  while time.monotonic() < deadline:
    if condition():
      return True
    time.sleep(0.01)
  return bool(condition())


@pytest.fixture(autouse=True)
def fast(monkeypatch):
  """The real pauses, scaled down. nats-py's own 5 seconds are an option."""
  monkeypatch.setattr(nats_client, "_REBUILD_BACKOFF", (0.05, 0.1, 0.2))
  monkeypatch.setattr(nats_client, "_POLL_INTERVAL", 0.01)
  connect = nats.connect

  async def quick_connect(url, **options):
    return await connect(url, **{**options, "reconnect_time_wait": 0.05})

  monkeypatch.setattr(nats_client.nats, "connect", quick_connect)


@pytest.fixture
def closing():
  """Closes whatever a test appends, clients before servers."""
  things: list = []
  yield things
  for thing in reversed(things):
    thing.close()


def _subscriber(closing, server, **kwargs) -> NATSSubscriber:
  subscriber = NATSSubscriber(server.url, "w1", "key", **kwargs)
  closing.extend([server, subscriber])
  subscriber.connect()
  return subscriber


# ── The subscriber hears again ────────────────────────────────────────────── #


@pytest.mark.parametrize("error", [*FATAL, "drop"])
def test_the_subscriptions_come_back_on_a_new_connection(closing, error):
  server = FakeNatsServer()
  subscriber = _subscriber(closing, server)
  assert wait_for(lambda: server.subjects and len(server.subjects[0]) == 2)

  server.drop() if error == "drop" else server.fail(error)

  assert wait_for(lambda: len(server.subjects) == 2 and len(server.subjects[1]) == 2)
  assert server.subjects[1] == ["ADMIN", "WORKER.w1.>"]
  assert subscriber.wait_subscribed(5)


def test_the_worker_announces_itself_after_a_replaced_client_only(closing):
  """The broker replays what was missed only to a worker that announces itself.
  At startup the processor does that itself."""
  announced = []
  server = FakeNatsServer()
  subscriber = _subscriber(
    closing,
    server,
    # Subscribed first: a reply that beats the subscription would be lost.
    on_resubscribed=lambda: announced.append(subscriber.wait_subscribed(0)),
  )
  assert wait_for(lambda: server.subjects and len(server.subjects[0]) == 2)
  assert announced == []

  server.fail(FATAL[0])

  assert wait_for(lambda: announced)
  assert announced == [True]


def test_a_handshake_waits_while_the_client_is_being_replaced(closing, monkeypatch):
  monkeypatch.setattr(nats_client, "_REBUILD_BACKOFF", (30.0,))
  server = FakeNatsServer()
  subscriber = _subscriber(closing, server)
  assert subscriber.wait_subscribed(5)

  server.fail(FATAL[0])

  assert wait_for(lambda: not subscriber.wait_subscribed(0))


def test_a_failing_body_is_run_again(closing):
  """An exception used to end the thread for good while the process lived on."""
  server = FakeNatsServer()
  client = nats_client.NatsClient(server.url, "w1", "key")
  runs = []

  async def body(nc, stop_event):
    runs.append(nc)
    if len(runs) == 1:
      raise RuntimeError("boom")
    while not stop_event.is_set():
      await asyncio.sleep(0.01)

  client.start(body)
  closing.append(server)
  assert wait_for(lambda: len(runs) == 2)
  client.stop()
  assert runs[0] is not runs[1] and not client._thread.is_alive()


# ── The publisher ─────────────────────────────────────────────────────────── #


@pytest.mark.parametrize("error", FATAL)
def test_the_publisher_sends_again_and_repeats_the_handshake(closing, error):
  announced = []
  server = FakeNatsServer()
  publisher = NATSPublisher(
    server.url, "w1", "key", on_reconnect=lambda: announced.append(True)
  )
  closing.extend([server, publisher])
  publisher.connect()
  assert wait_for(lambda: publisher._client.nc is not None)
  assert announced == []

  server.fail(error)

  assert wait_for(lambda: announced == [True] and len(server.connects) == 2)
  publisher.publish_confirmed(NatsSubjectEnum.TRADE, "{}")
  assert wait_for(lambda: server.published == ["TRADE.w1"])


def test_publishing_between_two_clients_is_refused_not_lost(closing, monkeypatch):
  monkeypatch.setattr(nats_client, "_REBUILD_BACKOFF", (30.0,))
  server = FakeNatsServer()
  publisher = NATSPublisher(server.url, "w1", "key")
  closing.extend([server, publisher])
  publisher.connect()
  assert wait_for(lambda: publisher._client.nc is not None)
  server.fail(FATAL[0])
  assert wait_for(lambda: publisher._client.nc is None)

  with pytest.raises(ConnectionError):
    publisher.publish_confirmed(NatsSubjectEnum.TRADE, "{}")
  with pytest.raises(ConnectionError):
    publisher.request(NatsSubjectEnum.HANDSHAKE, "{}")


# ── A revoked key ─────────────────────────────────────────────────────────── #


def test_a_revoked_key_is_explained_once_and_works_again_once_replaced(closing):
  told = []
  revoked = threading.Event()
  server = FakeNatsServer(refuse=lambda number: revoked.is_set())
  _subscriber(closing, server, enqueue_fn=told.append)
  assert wait_for(lambda: server.subjects and len(server.subjects[0]) == 2)

  revoked.set()
  server.fail(FATAL[0])
  assert wait_for(lambda: len(server.connects) >= 4)
  assert sum("revoked" in message for message in told) == 1

  revoked.clear()
  assert wait_for(lambda: len(server.subjects[-1]) == 2)
  assert "[Connected]" in told[-1]


def test_a_refused_login_keeps_nats_pys_five_seconds_between_attempts(monkeypatch):
  seen = {}

  async def connect(url, **options):
    seen.update(options)

  monkeypatch.setattr(nats_client.nats, "connect", connect)
  asyncio.run(nats_client.NatsClient("nats://x", "w1", "key")._connect())
  assert seen["reconnect_time_wait"] == 5
  assert seen["max_reconnect_attempts"] == -1


def test_a_server_that_throws_every_client_out_is_not_hammered(closing, monkeypatch):
  """A connection that was accepted is not yet one that lasts: the pause keeps
  growing until one lives long enough."""
  pauses = []
  real_pause = nats_client.NatsClient._pause

  async def pause(self, delay):
    pauses.append(delay)
    await real_pause(self, delay)

  monkeypatch.setattr(nats_client.NatsClient, "_pause", pause)
  server = FakeNatsServer()
  _subscriber(closing, server)
  for number in range(1, 6):
    assert wait_for(
      lambda number=number: (
        len(server.subjects) == number and len(server.subjects[-1]) == 2
      )
    )
    server.fail(FATAL[1])
  assert wait_for(lambda: len(pauses) == 5)
  assert pauses == [0.05, 0.1, 0.2, 0.2, 0.2]


def test_a_connection_that_lasted_starts_the_pause_over(closing, monkeypatch):
  monkeypatch.setattr(nats_client, "_STABLE_AFTER", 0.05)
  server = FakeNatsServer()
  subscriber = _subscriber(closing, server)
  assert wait_for(lambda: server.subjects and len(server.subjects[0]) == 2)
  server.fail(FATAL[0])
  assert wait_for(lambda: subscriber._client._lost_in_a_row == 1)
  assert wait_for(lambda: subscriber._client._lost_in_a_row == 0)


# ── The alarm ─────────────────────────────────────────────────────────────── #


def _outages(told) -> int:
  return sum("[Outage]" in message for message in told)


@pytest.mark.parametrize("error", ["Authorization Violation", "drop"])
def test_one_alarm_per_outage(closing, monkeypatch, error):
  monkeypatch.setattr(nats_client, "OUTAGE_ALARM_AFTER", 0.2)
  monkeypatch.setattr(nats_client, "_STABLE_AFTER", 0.05)
  told = []
  away = threading.Event()
  server = FakeNatsServer(refuse=lambda number: away.is_set())
  subscriber = _subscriber(closing, server, enqueue_fn=told.append)

  for outage in (1, 2):
    assert wait_for(
      lambda: subscriber.wait_subscribed(0) and subscriber._client._down_since is None
    )
    away.set()
    server.drop() if error == "drop" else server.fail(error)
    assert wait_for(lambda outage=outage: _outages(told) == outage)
    time.sleep(0.4)
    assert _outages(told) == outage
    away.clear()


def test_the_alarm_covers_a_worker_that_never_connected(closing, monkeypatch):
  monkeypatch.setattr(nats_client, "OUTAGE_ALARM_AFTER", 0.2)
  told = []
  _subscriber(closing, FakeNatsServer(refuse=lambda n: True), enqueue_fn=told.append)
  assert wait_for(lambda: _outages(told) == 1)


def test_a_short_outage_raises_no_alarm(closing):
  told = []
  server = FakeNatsServer()
  _subscriber(closing, server, enqueue_fn=told.append)
  assert wait_for(lambda: server.subjects and len(server.subjects[0]) == 2)
  server.fail(FATAL[0])
  assert wait_for(lambda: len(server.subjects) == 2 and len(server.subjects[1]) == 2)
  assert _outages(told) == 0


@pytest.mark.parametrize("connection_class", [NATSSubscriber, NATSPublisher])
def test_a_long_outage_reports_an_error_once(
  closing, monkeypatch, caplog, connection_class
):
  """ERROR goes to Telegram, and the attempts go on for as long as it lasts."""
  # Lets every repeat through, as a minute between two attempts would.
  monkeypatch.setattr(
    "worker.services.nats_service.settings.telegram.log_dedup_window", 0
  )
  caplog.set_level(logging.WARNING, logger="worker.nats_service")
  away = threading.Event()
  server = FakeNatsServer(refuse=lambda number: away.is_set())
  server.refusal = "Server Is Starting"
  connection = connection_class(server.url, "w1", "key")
  closing.extend([server, connection])
  connection.connect()
  assert wait_for(lambda: connection._client.is_connected)

  def levels() -> list[int]:
    return [
      r.levelno
      for r in caplog.records
      if "server is starting" in r.getMessage().lower()
    ]

  for _ in range(2):
    caplog.clear()
    away.set()
    server.drop()
    assert wait_for(lambda: len(levels()) >= 3)
    assert levels()[0] == logging.ERROR
    assert set(levels()[1:]) == {logging.WARNING}
    away.clear()
    assert wait_for(
      lambda: (
        connection._client.is_connected and not connection._outage_errors._reported
      )
    )


def test_an_error_on_a_live_connection_is_always_an_error(closing, monkeypatch, caplog):
  monkeypatch.setattr(
    "worker.services.nats_service.settings.telegram.log_dedup_window", 0
  )
  subscriber = _subscriber(closing, FakeNatsServer())
  assert subscriber.wait_subscribed(5)
  for _ in range(2):
    asyncio.run(subscriber._on_error(ValueError("slow consumer")))
  assert [r.levelno for r in caplog.records if "slow consumer" in r.getMessage()] == [
    logging.ERROR
  ] * 2


# ── A deliberate shutdown ─────────────────────────────────────────────────── #


@pytest.mark.parametrize("state", ["connected", "refused", "pausing", "reconnecting"])
def test_stopping_ends_the_thread_and_stays_stopped(closing, monkeypatch, state):
  if state == "pausing":
    monkeypatch.setattr(nats_client, "_REBUILD_BACKOFF", (30.0,))
  away = threading.Event()
  server = FakeNatsServer(refuse=lambda number: away.is_set())
  closing.append(server)
  if state == "refused":
    away.set()
  subscriber = NATSSubscriber(server.url, "w1", "key")
  subscriber.connect()
  client = subscriber._client
  if state == "refused":
    assert wait_for(lambda: len(server.connects) >= 2)
  else:
    assert subscriber.wait_subscribed(5)
  if state == "pausing":
    server.fail(FATAL[0])
    assert wait_for(lambda: client.nc is None)
  if state == "reconnecting":
    away.set()
    server.drop()
    assert wait_for(lambda: client.nc.is_reconnecting)

  started = time.monotonic()
  subscriber.close()

  assert not client._thread.is_alive()
  assert client._loop.is_closed()
  assert time.monotonic() - started < 3
  connects = len(server.connects)
  time.sleep(0.3)
  assert len(server.connects) == connects


def test_a_deliberate_shutdown_reports_no_disconnect(closing):
  """ "Retrying connection..." would send somebody looking for an outage."""
  told = []
  server = FakeNatsServer()
  subscriber = _subscriber(closing, server, enqueue_fn=told.append)
  assert subscriber.wait_subscribed(5)
  subscriber.close()
  assert ["Connected" in message for message in told] == [True]
  assert not any("Disconnected" in message for message in told)
