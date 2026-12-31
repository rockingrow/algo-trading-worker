"""Local WebSocket integration. No app grant, platform account or NATS needed."""

import asyncio

import pytest
from aiohttp import WSMsgType, web
from aiohttp.test_utils import TestServer

from worker.gateways.forex.ctrader import client
from worker.gateways.forex.ctrader.client import NEW_ORDER, Client, Refused, Unavailable


@pytest.mark.parametrize(
  "case",
  ["fill", "order-id", "disconnect", "limited", "wrong-account", "cancel-partial"],
)
def test_websocket_correlates_final_result_and_never_resends(monkeypatch, case):
  requests = []
  events = []

  async def handler(request):
    socket = web.WebSocketResponse()
    await socket.prepare(request)
    async for frame in socket:
      if frame.type != WSMsgType.TEXT:
        break
      message = frame.json()
      requests.append(message)
      envelope = {"clientMsgId": message["clientMsgId"], "payloadType": 2126}
      payload = {"ctidTraderAccountId": "123", "order": {"orderId": 31}}
      await socket.send_json({**envelope, "payload": {**payload, "executionType": 2}})
      envelope["clientMsgId"] = None if case == "order-id" else message["clientMsgId"]
      if case == "disconnect":
        await socket.close()
        break
      if case == "limited":
        await socket.send_json(
          {
            **envelope,
            "payloadType": 2142,
            "payload": {
              **payload,
              "errorCode": "BLOCKED_PAYLOAD_TYPE",
              "retryAfter": 10,
            },
          }
        )
        continue
      await socket.send_json(
        {
          **envelope,
          "clientMsgId": "different",
          "payload": {**payload, "executionType": 3},
        }
      )
      await socket.send_json(
        {
          **envelope,
          "payload": {
            **payload,
            "executionType": "ORDER_PARTIAL_FILL",
            "deal": {"dealId": "3"},
          },
        }
      )
      await socket.send_json(
        {
          **envelope,
          "payload": {
            "ctidTraderAccountId": 999 if case == "wrong-account" else 123,
            "order": {"orderId": 31},
            "executionType": 5 if case == "cancel-partial" else 3,
            "deal": {"dealId": "4"},
          },
        }
      )
    return socket

  async def run():
    app = web.Application()
    app.router.add_get("/", handler)
    async with TestServer(app) as server:
      monkeypatch.setattr(
        client, "DEMO_ENDPOINT", str(server.make_url("/")).replace("http:", "ws:")
      )
      peer = Client(lambda kind, data: events.append((kind, data)))
      await asyncio.to_thread(peer.connect)

      async def order():
        return await asyncio.to_thread(peer.request, NEW_ORDER, ctidTraderAccountId=123)

      try:
        if case in ("fill", "order-id"):
          response = await order()
          assert response["deal"]["dealId"] == "4"
          assert response["_partial_fills"][0]["deal"]["dealId"] == "3"
          assert events[0][1]["executionType"] == 3
        elif case == "limited":
          with pytest.raises(Refused, match="BLOCKED_PAYLOAD_TYPE"):
            await order()
          with pytest.raises(Refused, match="cooldown"):
            await order()
        else:
          with pytest.raises(Unavailable):
            await order()
          assert not peer.connected
      finally:
        await asyncio.to_thread(peer.close)

  asyncio.run(run())
  assert len(requests) == 1
