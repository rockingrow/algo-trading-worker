"""Startup metadata only. Loading a module must never import a trading SDK."""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class GatewayModule:
  name: str
  market: str
  platform: str
  isolation: Literal["thread", "process"]


MODULES = {
  module.name: module
  for module in (
    GatewayModule("crypto", "CRYPTO", "BINANCE", "thread"),
    GatewayModule("ctrader", "FOREX", "CTRADER", "thread"),
    GatewayModule("mt5", "FOREX", "MT5", "process"),
  )
}


def module_for(settings: dict) -> GatewayModule:
  market = settings.get("market_type", "FOREX")
  platform = (
    settings.get("crypto_exchange", "BINANCE")
    if market == "CRYPTO"
    else settings.get("forex_platform", "MT5")
  )
  for module in MODULES.values():
    if (module.market, module.platform) == (market, platform):
      return module
  raise ValueError(f"Unsupported market and gateway: {market!r}, {platform!r}")
