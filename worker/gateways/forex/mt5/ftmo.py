"""Reconstruct today's MT5 balance using a verified platform clock.

Read the whole account, including manual positions. Unsupported balance events,
pending orders and incomplete history invalidate the snapshot for entries only.
"""

import math
import time

from worker.gateways.forex.ftmo import Snapshot


def account_matches(mt5, login, server):
  account = mt5.account_info()
  return bool(account and account.login == login and account.server == server)


def verified_account(mt5, login, server):
  terminal = mt5.terminal_info()
  account = mt5.account_info()
  if not (
    terminal
    and terminal.connected
    and terminal.trade_allowed
    and not terminal.tradeapi_disabled
    and account
    and account.login == login
    and account.server == server
    and account.trade_allowed
    and account.trade_expert
    and account.margin_mode == 2
    and account.credit == 0
  ):
    raise ValueError("Unverified MT5 identity, permissions, credit or hedging mode")
  return account


def fresh_tick(mt5, symbol, offset):
  tick = mt5.symbol_info_tick(symbol)
  if (
    offset is None or not tick or not -3 <= time.time() + offset * 60 - tick.time <= 15
  ):
    raise ValueError("Verify the MT5 clock and quote timestamp")
  return tick


def _day_change(mt5, start, end):
  deals = mt5.history_deals_get(start, end)
  if deals is None or len(deals) != mt5.history_deals_total(start, end):
    raise ValueError("Daily deal history unavailable")
  ids = set()
  changes = []
  for deal in deals:
    if deal.type not in (mt5.DEAL_TYPE_BUY, mt5.DEAL_TYPE_SELL):
      raise ValueError("Unsupported MT5 balance event")
    if not start <= deal.time <= end or deal.ticket in ids:
      raise ValueError("Inconsistent MT5 history")
    ids.add(deal.ticket)
    changes.extend((deal.profit, deal.commission, deal.swap, deal.fee))
  return math.fsum(changes)


def snapshot(gateway, day, now, symbol):
  mt5 = gateway._mt5
  first = gateway.verified_account()
  offset = gateway.utc_offset_minutes
  fresh_tick(mt5, symbol, offset)
  start, end = day + offset * 60, int(now) + offset * 60
  change = _day_change(mt5, start, end)
  positions = gateway.get_positions()
  orders = mt5.orders_get()
  if orders is None or orders:
    raise ValueError("Unverified or pending MT5 orders")
  if positions != gateway.get_positions():
    raise ValueError("MT5 positions changed during preflight")
  last = gateway.verified_account()
  if (
    not (math.isfinite(first.equity) and math.isfinite(last.equity))
    or first.balance != last.balance
    or first.currency != last.currency
  ):
    raise ValueError("MT5 account changed during preflight")
  return Snapshot(
    last.balance,
    min(first.equity, last.equity),
    last.balance - change,
    last.currency,
    positions,
  )
