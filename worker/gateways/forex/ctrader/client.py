"""Synchronous gateway calls over one TLS WebSocket with a single asyncio reader.

Each request is sent once. Only an execution event for that request may settle
a trade. A lost response closes the session and leaves reconciliation to the caller.
"""

import asyncio
import json
import threading
import time
from uuid import uuid4

import aiohttp

DEMO_ENDPOINT = "wss://demo.ctraderapi.com:5036"
NEW_ORDER, AMEND, CLOSE = 2106, 2110, 2111
TRADES = {NEW_ORDER, AMEND, CLOSE}
EXECUTION = 2126
HEARTBEAT = 51
HISTORY = {2133, 2143, 2179}


class Refused(Exception):
  """The server explicitly declined the request, or it was never sent."""


class Unavailable(Exception):
  """The platform cannot give a reliable answer."""


def matches(value, number, name):
  return str(value) in (str(number), name)


class Client:
  def __init__(self, on_event):
    self._event = on_event
    self._online = threading.Event()
    self._thread = None
    self._loop = None
    self._pending = {}
    self._orders = {}
    self._blocked = {}
    self._last_send = self._last_history = 0.0
    self.maintenance_until = 0.0

  def connect(self):
    self.close()
    self._started = threading.Event()
    self._thread = threading.Thread(
      target=self._run, name="ctrader-websocket", daemon=True
    )
    self._thread.start()
    if not self._started.wait(12) or not self.connected:
      self.close()
      raise Unavailable("Cannot open cTrader demo WebSocket")

  @property
  def connected(self):
    return self._online.is_set()

  def close(self):
    self._online.clear()
    if self._thread and self._thread.is_alive():
      try:
        if self._loop:
          self._loop.call_soon_threadsafe(self._session.cancel)
      except RuntimeError:
        pass
      self._thread.join(4)
      if self._thread.is_alive():
        raise Unavailable("Previous cTrader connection is still stopping")

  def _run(self):
    try:
      asyncio.run(self._serve())
    except (Exception, asyncio.CancelledError):
      # Transport errors can contain sensitive server data.
      pass
    finally:
      self._online.clear()
      self._started.set()

  async def _serve(self):
    self._session = asyncio.current_task()
    self._loop = asyncio.get_running_loop()
    self._writer = asyncio.Lock()
    async with aiohttp.ClientSession(
      timeout=aiohttp.ClientTimeout(total=10)
    ) as session:
      async with session.ws_connect(DEMO_ENDPOINT, max_msg_size=16 * 1024 * 1024) as ws:
        self._ws = ws
        self._online.set()
        self._started.set()
        beat = asyncio.create_task(self._heartbeat())
        try:
          while True:
            frame = await asyncio.wait_for(ws.receive(), timeout=25)
            if frame.type not in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
              raise Unavailable("Socket closed")
            self._dispatch(json.loads(frame.data))
        finally:
          self._online.clear()
          beat.cancel()
          for _, future, _ in list(self._pending.values()):
            if not future.done():
              future.set_exception(Unavailable("Connection lost"))
          await asyncio.gather(beat, return_exceptions=True)

  async def _heartbeat(self):
    while True:
      await asyncio.sleep(8)
      async with self._writer:
        await self._ws.send_json({"payloadType": HEARTBEAT, "payload": {}})

  def _dispatch(self, frame):
    kind = int(frame["payloadType"])
    data = frame.get("payload") or {}
    if kind == 2147 and any(
      request == 2173 for request, _, _ in self._pending.values()
    ):
      # Revocation of the old grant can precede the new grant on the wire.
      return
    if kind in (2147, 2148, 2164):
      self._event(kind, data)
      raise Unavailable("Authorization lost")
    pending = self._correlate(kind, frame.get("clientMsgId"), data)
    if kind in (2120, 2123, 2131) or (kind == EXECUTION and not pending):
      self._event(kind, data)
    if not pending:
      return
    request, future, fills = pending
    if future.done():
      return
    if kind in (50, 2132, 2142) or data.get("errorCode"):
      self._error(request, future, fills, data)
      return
    if request in TRADES:
      self._execution(kind, data, request, future, fills)
    elif kind == request + 1:
      future.set_result(data)

  def _correlate(self, kind, key, data):
    order_id = data.get("order", {}).get("orderId") if kind == EXECUTION else None
    if order_id is not None:
      # A subsequent deal can omit the client message ID. Bind it only
      # after the server has correlated this order with our request.
      if key in self._pending and self._pending[key][0] in TRADES:
        self._orders[str(order_id)] = key
      elif not key:
        key = self._orders.get(str(order_id))
    return self._pending.get(key)

  def _error(self, request, future, fills, data):
    code = str(data.get("errorCode", "REJECTED"))
    if "retryAfter" in data or code in {"BLOCKED_PAYLOAD_TYPE", "11", "108"}:
      self._blocked[request] = time.monotonic() + max(1, int(data.get("retryAfter", 1)))
    if "maintenanceEndTimestamp" in data:
      self.maintenance_until = int(data["maintenanceEndTimestamp"])
    future.set_exception(Unavailable("Incomplete fill") if fills else Refused(code))

  @staticmethod
  def _execution(kind, data, request, future, fills):
    if kind != EXECUTION:
      return
    status = data.get("executionType")
    if matches(status, 11, "ORDER_PARTIAL_FILL"):
      fills.append(data)
      return
    if any(
      matches(status, number, name)
      for number, name in (
        (5, "ORDER_CANCELLED"),
        (6, "ORDER_EXPIRED"),
        (7, "ORDER_REJECTED"),
      )
    ):
      future.set_exception(
        Unavailable("Incomplete fill") if fills else Refused("Order refused")
      )
      return
    if request == AMEND:
      if not data.get("position") or not any(
        matches(status, n, s)
        for n, s in (
          (2, "ORDER_ACCEPTED"),
          (3, "ORDER_FILLED"),
          (4, "ORDER_REPLACED"),
        )
      ):
        return
    elif not matches(status, 3, "ORDER_FILLED"):
      return
    if fills:
      data["_partial_fills"] = fills
    future.set_result(data)

  async def _request(self, kind, payload):
    key = uuid4().hex
    future = self._loop.create_future()
    async with self._writer:
      if (
        self._blocked.get(kind, 0) > time.monotonic()
        or self.maintenance_until > time.time()
      ):
        raise Refused("cTrader request in cooldown")
      # Leave room for heartbeats under the per-connection limits.
      delay = self._last_send + 0.026
      if kind in HISTORY:
        delay = max(delay, self._last_history + 0.26)
      await asyncio.sleep(max(0, delay - time.monotonic()))
      self._last_send = time.monotonic()
      if kind in HISTORY:
        self._last_history = self._last_send
      self._pending[key] = (kind, future, [])
      try:
        await self._ws.send_json(
          {"clientMsgId": key, "payloadType": kind, "payload": payload}
        )
      except BaseException:
        self._pending.pop(key, None)
        raise
    try:
      return await asyncio.wait_for(future, 10)
    finally:
      self._pending.pop(key, None)
      self._orders = {
        order: owner for order, owner in self._orders.items() if owner != key
      }

  def request(self, kind, **payload):
    if not self.connected:
      raise Unavailable("No demo session")
    try:
      future = asyncio.run_coroutine_threadsafe(
        self._request(kind, payload), self._loop
      )
      data = future.result(timeout=13)
      account = payload.get("ctidTraderAccountId")
      if account is not None and int(data["ctidTraderAccountId"]) != account:
        raise Unavailable("Mismatched response account")
      return data
    except Refused:
      raise
    except Exception:
      self.close()
      raise Unavailable("No confirmed cTrader response") from None
