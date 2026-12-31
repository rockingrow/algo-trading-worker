"""Check full cTrader history and positions before admitting FTMO exposure.

Cash movements, truncated results and changing snapshots have no safe fallback.
Use the account balance after each closing deal to verify the daily reconstruction.
"""

import math

from worker.gateways.forex.ctrader.client import matches
from worker.gateways.forex.ctrader.symbols import close_profit, money
from worker.gateways.forex.ftmo import Snapshot


def _opening_balance(reply, start, end, balance):
  if reply["hasMore"] is not False:
    raise ValueError("Incomplete cTrader day history")
  seen = set()
  closes = []
  for deal in reply.get("deal", []):
    ticket = int(deal["dealId"])
    stamp = int(deal["executionTimestamp"])
    if not start <= stamp <= end or ticket in seen:
      raise ValueError("Invalid cTrader history")
    seen.add(ticket)
    if int(deal["filledVolume"]) == 0:
      continue
    if not (
      matches(deal["dealStatus"], 2, "FILLED")
      or matches(deal["dealStatus"], 3, "PARTIALLY_FILLED")
    ):
      raise ValueError("Unconfirmed deal status")
    if "closePositionDetail" in deal:
      detail = deal["closePositionDetail"]
      closes.append((stamp, int(detail.get("balanceVersion", ticket)), ticket, deal))
  for _, _, _, deal in sorted(closes, reverse=True):
    detail = deal["closePositionDetail"]
    if not math.isclose(money(detail, "balance"), balance, abs_tol=1e-7, rel_tol=0):
      raise ValueError("Inconsistent cTrader closing balance")
    balance -= close_profit(deal)
  return balance


def snapshot(gateway, symbols, day, now):
  first = gateway._trader()
  if "moneyDigits" not in first or int(first["depositAssetId"]) != symbols.deposit:
    raise ValueError("Deposit currency changed")
  (currency,) = [
    item["name"]
    for item in gateway._call(2112)["asset"]
    if int(item["assetId"]) == symbols.deposit
  ]
  start, end = day * 1000, int(now * 1000)
  window = {"fromTimestamp": start, "toTimestamp": end}
  if gateway._call(2143, **window).get("depositWithdraw", []):
    raise ValueError("Cash flow requires manual reconciliation")
  opening = _opening_balance(
    gateway._call(2133, **window), start, end, money(first, "balance")
  )
  book = gateway._call(2124, returnProtectionOrders=False)
  if book.get("order", []):
    raise ValueError("Pending order risk unknown")
  positions = [symbols.position(p) for p in book.get("position", [])]
  account = gateway.get_account()
  if positions != gateway.get_positions() or not gateway.is_ready():
    raise ValueError("Position or permissions changed")
  last = gateway._trader()
  if (
    first.get("moneyDigits") != last.get("moneyDigits")
    or money(first, "balance") != account["balance"]
    or money(last, "balance") != account["balance"]
    or first.get("balanceVersion") != last.get("balanceVersion")
  ):
    raise ValueError("Balance changed during preflight")
  return Snapshot(account["balance"], account["equity"], opening, currency, positions)
