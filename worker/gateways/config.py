"""
worker/gateways/config.py
──────────────────────────
Immutable, explicitly-injected execution configuration.

Business-logic objects (the MT5 executor, lot sizer, market strategy) used to
reach for the global ``settings`` singleton directly, which hid their real
dependencies and made them hard to test in isolation. They now receive an
``ExecutionConfig`` through their constructor (Dependency Inversion): the
concrete global ``settings`` is read once, at the composition root, and turned
into this small value object.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

# Market → the settings key holding that market's multi-strategy-per-symbol
# toggle. Adding a market means adding an entry here, not a branch in from_dict.
_MULTI_STRATEGY_SETTING_BY_MARKET = {
  "FOREX": "forex_allow_multi_strategy_per_symbol",
  "CRYPTO": "crypto_allow_multi_strategy_per_symbol",
}

# Market → the settings key holding that market's multi-*positions*-per-symbol
# toggle (several signals of ONE strategy on one symbol, told apart by
# ``signal_uxid``). FOREX only: a CEX nets every order on a symbol into one
# position, so a market absent from this map resolves to False.
_MULTI_POSITIONS_SETTING_BY_MARKET = {
  "FOREX": "forex_allow_multi_positions_per_symbol",
}


@dataclass(frozen=True)
class ExecutionConfig:
  """Risk / volume parameters needed to translate a signal into a lot size."""

  volume_decision_enabled: bool
  capital: float
  risk_percentage: float
  # Tri-state (see ``resolve_equity_sizing``): True/False are a worker-level
  # decision that wins over the signal, None defers to the signal's own
  # ``use_equity_sizing``.
  use_account_equity: Optional[bool]
  # Controls tp1_percent resolution at TP1 time:
  #   True  → always use position_tp1_percent (ignores signal.tp1_percent)
  #   False → use signal.tp1_percent if present, else fall back to position_tp1_percent
  use_custom_position_tp1_percent: bool = False
  position_tp1_percent: Optional[float] = None
  # When set, overrides the signal's move_sl_to_be; resolved at TP1 time.
  # Priority: this field > signal.move_sl_to_be > False (default).
  tp1_move_sl_to_breakeven: Optional[bool] = None
  # Allow multiple strategies to trade the same symbol simultaneously. Resolved
  # per market from FOREX_ALLOW_MULTI_STRATEGY_PER_SYMBOL /
  # CRYPTO_ALLOW_MULTI_STRATEGY_PER_SYMBOL (see ``from_dict``); what it unlocks
  # differs per market:
  #   FOREX  — the real feature. Each strategy trades under its own magic
  #            number, so concurrent positions on one symbol stay isolated, and
  #            ``ForexMarket`` reports the capability to SignalHandler, which
  #            then permits the parallel entry (requires a hedging account).
  #   CRYPTO — relaxes ``CryptoExecutor._netting_conflict`` only. A CEX cannot
  #            isolate two strategies on one symbol, so ``CryptoMarket`` does
  #            NOT report the capability and the handler still rejects the
  #            entry. See CryptoMarket's docstring for why.
  # Default False enforces one-strategy-per-symbol. It never relaxes the
  # one-active-position-per-(strategy, symbol) invariant, which holds in both
  # markets.
  allow_multi_strategy_per_symbol: bool = False
  # Allow one strategy to hold several positions on the same symbol, one per
  # ``signal_uxid``: the position key becomes symbol + strategy + signal_uxid,
  # so a second signal opens its own ticket instead of replacing the first.
  # Resolved per market from FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL (see
  # ``from_dict``); FOREX-only, because only a hedging platform account keeps
  # the tickets, SL/TP and closes of two positions on one symbol apart.
  # Default False keeps one position per (strategy, symbol). It never relaxes
  # MAX_OPEN_ORDERS, which counts every active position on the account.
  allow_multi_positions_per_symbol: bool = False
  # When True, always use risk_percentage from settings regardless of signal.
  # When False (default): use signal.risk_percent if present, else risk_percentage.
  use_custom_risk_percentage: bool = False
  # Largest multiple of the intended risk a FOREX entry may carry once the
  # broker's minimum lot is applied (FOREX_MAX_RISK_RATIO). 0 disables the check.
  # Read by ``ForexExecutor.entry_risk_rejection`` only.
  forex_max_risk_ratio: float = 0.0
  prop_enabled: bool = False
  prop_firm: str = ""
  # Deployed workers always have an explicit sizing mode and an account file.
  # Older injected configurations without one retain their legacy sizing API.
  balance: Optional[float] = None
  max_daily_loss: float = 0.0
  order_loss_limit: Optional[float] = None
  total_equity_floor: float = 0.0
  entry_equity_floor: float = 0.0
  ftmo_currency: str = ""
  ftmo_mt5_utc_offset_minutes: Optional[int] = None

  @classmethod
  def from_dict(cls, settings_dict: dict) -> "ExecutionConfig":
    """Build from the flat ``settings.flat_dump()`` dict passed across the
    multiprocessing fork boundary."""
    return cls(
      volume_decision_enabled=settings_dict.get("volume_decision_enabled", True),
      capital=settings_dict.get("capital", 1000.0),
      risk_percentage=settings_dict.get("risk_percentage", 1.0),
      use_account_equity=settings_dict.get("use_account_equity"),
      use_custom_position_tp1_percent=settings_dict.get(
        "use_custom_position_tp1_percent", False
      ),
      position_tp1_percent=settings_dict.get("position_tp1_percent"),
      tp1_move_sl_to_breakeven=settings_dict.get("tp1_move_sl_to_breakeven"),
      allow_multi_strategy_per_symbol=cls._resolve_multi_strategy(settings_dict),
      allow_multi_positions_per_symbol=cls._resolve_market_toggle(
        settings_dict, _MULTI_POSITIONS_SETTING_BY_MARKET
      ),
      use_custom_risk_percentage=settings_dict.get("use_custom_risk_percentage", False),
      forex_max_risk_ratio=settings_dict.get("forex_max_risk_ratio") or 0.0,
      prop_enabled=settings_dict.get("prop_enabled", False),
      prop_firm=settings_dict.get("prop_firm", ""),
      balance=settings_dict.get("balance"),
      max_daily_loss=settings_dict.get("max_daily_loss", 0.0),
      order_loss_limit=settings_dict.get("order_loss_limit"),
      total_equity_floor=settings_dict.get("total_equity_floor", 0.0),
      entry_equity_floor=settings_dict.get("entry_equity_floor", 0.0),
      ftmo_currency=settings_dict.get("ftmo_currency", ""),
      ftmo_mt5_utc_offset_minutes=settings_dict.get("ftmo_mt5_utc_offset_minutes"),
    )

  def resolve_equity_sizing(self, signal_flag: Optional[bool]) -> Optional[bool]:
    """Decide how an entry is sized, by priority.

    With an account file, false always means fixed balance. The legacy rules
    below apply to injected configurations without a balance only.

    *signal_flag* is ``position.use_equity_sizing`` from the payload.

      1. ``USE_ACCOUNT_EQUITY`` set in the environment wins outright — True or
         False is the worker's own decision and the payload flag is ignored.
      2. Otherwise the payload's ``use_equity_sizing`` decides.
      3. Neither expressed an opinion → ``None``: no explicit sizing mode, so
         the caller keeps the legacy behaviour driven by
         ``VOLUME_DECISION_ENABLED`` (risk sizing off the fixed ``CAPITAL``).

    ``True``  → size from the live account equity and ignore ``quantity``.
    ``False`` → size from the payload's ``quantity``.
    """
    if self.balance is not None:
      return bool(self.use_account_equity)
    if self.use_account_equity is not None:
      return bool(self.use_account_equity)
    if signal_flag is not None:
      return bool(signal_flag)
    return None

  def uses_payload_quantity(self, signal_flag: Optional[bool]) -> bool:
    """True when an entry carrying *signal_flag* must be sized from the payload's
    ``quantity`` rather than by the worker itself.

    Explicit equity sizing (env or payload) decides; with neither expressed the
    legacy ``VOLUME_DECISION_ENABLED`` switch does.
    """
    if self.balance is not None:
      return False
    equity_sizing = self.resolve_equity_sizing(signal_flag)
    if equity_sizing is not None:
      return equity_sizing is False
    return not self.volume_decision_enabled

  @classmethod
  def _resolve_multi_strategy(cls, settings_dict: dict) -> bool:
    """Pick the multi-strategy-per-symbol toggle belonging to the active market.

    Each market has its own env var (they carry different risk — see the field
    docstring above), so exactly one of them is in play for a given worker and
    the other is ignored rather than silently leaking across markets.
    """
    return cls._resolve_market_toggle(settings_dict, _MULTI_STRATEGY_SETTING_BY_MARKET)

  @staticmethod
  def _resolve_market_toggle(settings_dict: dict, setting_by_market: dict) -> bool:
    """Read the active market's entry from a market → settings-key map.

    A market with no entry (or a settings dict without the key) resolves to
    False, so a toggle never leaks from the market it was written for.
    """
    raw = settings_dict.get("market_type") or "FOREX"
    market = str(getattr(raw, "value", raw)).upper()
    key = setting_by_market.get(market)
    if key is None:
      return False
    return bool(settings_dict.get(key, False))
