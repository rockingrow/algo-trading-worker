"""Tests for NATSPublisher.request() and NATS callback deduplication.

Exercises the thread-boundary bridge (asyncio.run_coroutine_threadsafe) without
a live NATS server: a background event loop plus a fake ``nc`` stand in for
the real nats.py client.
"""

import asyncio
import threading
from types import SimpleNamespace

import pytest

from worker.schemas.nats_schema import (
  NatsSubjectEnum,
  kind_of,
  listening_subjects,
  publishing_subject,
)
from worker.services.nats_service import (
  NATSPublisher,
  NATSSubscriber,
  _CallbackDedup,
)


class _Msg:
  def __init__(self, data: bytes):
    self.data = data


class FakeNc:
  """Fake nats.py client: request() echoes back a canned reply."""

  def __init__(self, reply: bytes | None = None, exc: Exception | None = None):
    self._reply = reply
    self._exc = exc
    self.calls = []

  async def request(self, subject, data, timeout=5.0):
    self.calls.append((subject, data, timeout))
    if self._exc is not None:
      raise self._exc
    return _Msg(self._reply)


@pytest.fixture
def running_loop():
  """A real asyncio event loop running in its own daemon thread, mirroring how
  NatsClient runs its connection loop."""
  loop = asyncio.new_event_loop()

  def _run():
    asyncio.set_event_loop(loop)
    loop.run_forever()
    loop.close()

  thread = threading.Thread(target=_run, daemon=True)
  thread.start()
  yield loop
  loop.call_soon_threadsafe(loop.stop)
  thread.join(timeout=2)


def _publisher_with_fake_client(loop, nc) -> NATSPublisher:
  publisher = NATSPublisher(url="nats://fake", user="tung", token="key")
  # Bypass the real connect(): wire the fake loop/nc directly onto the
  # underlying NatsClient, exactly as NatsClient._run() would after connecting.
  publisher._client._loop = loop
  publisher._client.nc = nc
  return publisher


def test_request_returns_decoded_reply(running_loop):
  nc = FakeNc(reply=b'{"action":"WORKER_CONNECTED_ACK"}')
  publisher = _publisher_with_fake_client(running_loop, nc)

  result = publisher.request(
    NatsSubjectEnum.HANDSHAKE, '{"action":"WORKER_CONNECTED"}', timeout=1
  )

  assert result == '{"action":"WORKER_CONNECTED_ACK"}'
  assert nc.calls == [("WORKER_CONNECTED.tung", b'{"action":"WORKER_CONNECTED"}', 1)]


def test_request_propagates_transport_errors(running_loop):
  nc = FakeNc(exc=TimeoutError("no reply"))
  publisher = _publisher_with_fake_client(running_loop, nc)

  with pytest.raises(TimeoutError):
    publisher.request(
      NatsSubjectEnum.HANDSHAKE, '{"action":"WORKER_CONNECTED"}', timeout=1
    )


def test_request_without_connection_raises_connection_error():
  publisher = NATSPublisher(url="nats://fake", user="tung", token="key")
  # Never connected: _client._loop / _client.nc are both still None.
  with pytest.raises(ConnectionError):
    publisher.request(
      NatsSubjectEnum.HANDSHAKE, '{"action":"WORKER_CONNECTED"}', timeout=1
    )


# ── _CallbackDedup ────────────────────────────────────────────────────


def test_callback_dedup_suppresses_duplicate():
  dedup = _CallbackDedup()
  assert dedup.is_duplicate("error:EOF") is False
  assert dedup.is_duplicate("error:EOF") is True


def test_callback_dedup_allows_different_keys():
  dedup = _CallbackDedup()
  assert dedup.is_duplicate("error:EOF") is False
  assert dedup.is_duplicate("error:Timeout") is False


def test_callback_dedup_expires_after_window(monkeypatch):
  dedup = _CallbackDedup()
  dedup.is_duplicate("error:EOF")

  monkeypatch.setattr(
    "worker.services.nats_service.settings.telegram.log_dedup_window", 0
  )
  assert dedup.is_duplicate("error:EOF") is False


# ── Subjects on the wire ──────────────────────────────────────────────────── #
# A wrong subject fails silently: the server accepts any name, and a message
# published where nobody listens is simply gone. The names below are the broker's
# side of the contract (broker/nats.py, broker/services/nats_user_directory.py).


def test_every_subject_carries_the_workers_own_login():
  assert listening_subjects("tung") == ["ADMIN", "WORKER.tung.>"]
  assert publishing_subject(NatsSubjectEnum.TRADE, "tung") == "TRADE.tung"
  assert (
    publishing_subject(NatsSubjectEnum.HANDSHAKE, "tung") == "WORKER_CONNECTED.tung"
  )


def test_a_received_subject_says_what_the_message_is():
  assert kind_of("ADMIN") is NatsSubjectEnum.ADMIN
  assert kind_of("WORKER.tung.ADMIN") is NatsSubjectEnum.PRIVATE_ADMIN
  assert kind_of("WORKER.tung.SYSTEM") is NatsSubjectEnum.SYSTEM
  assert kind_of("WORKER.tung.SIGNAL") is NatsSubjectEnum.SIGNAL
  assert kind_of("WORKER.tung.LATER") is None


class _FakeSub:
  async def unsubscribe(self) -> None:
    pass


class _SubscribingNc:
  """Fake nats.py client recording the subject of every subscribe() call."""

  def __init__(self) -> None:
    self.subscribed: list[object] = []

  async def subscribe(self, subject, cb=None):
    self.subscribed.append(subject)
    return _FakeSub()


class _FakeNatsClient:
  """Stand-in for NatsClient that runs the subscriber's body against a fake nc,
  on its own loop in its own thread, the way the real client does."""

  last: "_FakeNatsClient | None" = None

  def __init__(self, **_kwargs) -> None:
    self.nc = _SubscribingNc()
    self._loop = None
    self._stop_event = threading.Event()
    self._thread: threading.Thread | None = None
    _FakeNatsClient.last = self

  def start(self, body, thread_name: str = "nats-loop") -> None:
    def _run():
      asyncio.run(body(self.nc, self._stop_event))

    self._thread = threading.Thread(target=_run, daemon=True)
    self._thread.start()

  def stop(self) -> None:
    self._stop_event.set()
    if self._thread is not None:
      self._thread.join(timeout=2)


def test_subscribe_registers_the_wire_subject_names(monkeypatch):
  monkeypatch.setattr("worker.services.nats_service.NatsClient", _FakeNatsClient)
  subscriber = NATSSubscriber(url="nats://fake", user="tung", token="key")
  subscriber.connect()
  assert subscriber.wait_subscribed(timeout=5)
  subscriber.close()

  registered = _FakeNatsClient.last.nc.subscribed
  # Formatted the way nats-py does it, since that is what reaches the server.
  assert [f"{subject}" for subject in registered] == ["ADMIN", "WORKER.tung.>"]


# ── publish_confirmed ─────────────────────────────────────────────────────── #


def test_publish_confirmed_refuses_while_reconnecting():
  """While reconnecting, nats-py buffers a publish instead of failing it, so a
  caller retrying every poll would queue one copy per attempt. The call must
  fail fast instead, leaving the row for the caller's next poll."""
  publisher = NATSPublisher(url="nats://x", user="tung", token="key")
  publisher._client._loop = object()
  publisher._client.nc = SimpleNamespace(is_connected=False)

  with pytest.raises(ConnectionError):
    publisher.publish_confirmed(NatsSubjectEnum.TRADE, "{}")


def test_publish_confirmed_goes_out_under_the_workers_login(running_loop):
  sent = []

  class Nc:
    is_connected = True

    async def publish(self, subject, data):
      sent.append((subject, data))

    async def flush(self, timeout):
      pass

  publisher = NATSPublisher(url="nats://x", user="tung", token="key")
  publisher._client._loop, publisher._client.nc = running_loop, Nc()
  publisher.publish_confirmed(NatsSubjectEnum.TRADE, "{}")

  assert sent == [("TRADE.tung", b"{}")]


# ── login ─────────────────────────────────────────────────────────────────── #


@pytest.mark.parametrize("url", ["nats://x", "tls://x:8443"])
@pytest.mark.parametrize("connection_class", [NATSSubscriber, NATSPublisher])
def test_the_login_reaches_the_client_as_options(monkeypatch, connection_class, url):
  captured = {}

  async def fake_connect(url, **options):
    captured.update(options, url=url)

  monkeypatch.setattr("worker.nats_client.nats.connect", fake_connect)
  connection = connection_class(url, user="tung", token="key")

  asyncio.run(connection._client._connect())

  assert captured["user"] == "tung" and captured["password"] == "key"
  assert captured["inbox_prefix"] == "_INBOX_tung"
  # The proxy in front of a broker on the internet never speaks first.
  assert captured.get("tls_handshake_first", False) is url.startswith("tls://")
  # The URL is logged and sent to Telegram, so it never carries the login.
  assert captured["url"] == url


def test_a_refused_key_is_explained_once_until_it_works_again():
  told = []
  subscriber = NATSSubscriber("nats://x", "tung", "key", enqueue_fn=told.append)
  refused = Exception("nats: 'Authorization Violation'")

  for _ in range(3):
    asyncio.run(subscriber._on_error(refused))
  assert len(told) == 1 and "revoked" in told[0] and "tung" in told[0]

  asyncio.run(subscriber._on_reconnect())
  asyncio.run(subscriber._on_error(refused))
  assert sum("revoked" in message for message in told) == 2


def test_subscriber_reconnect_requests_a_replay_without_publisher_disconnect():
  import threading

  replay = threading.Event()
  sub = NATSSubscriber("nats://offline", "worker", "fake", on_resubscribed=replay.set)
  asyncio.run(sub._on_reconnect())
  assert replay.wait(2)
