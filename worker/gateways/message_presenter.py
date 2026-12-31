"""
worker/gateways/message_presenter.py
────────────────────────────────────
Shared base for the per-market Telegram message presenters.

Each market renders *different* strings (lots vs quantity, broker- vs
exchange-specific labels), so every ``<Market>MessagePresenter`` owns most of its
methods. This base holds only the parts that are byte-identical across markets —
the divider constant and the market-agnostic ``signal_rejected`` /
``position_unprotected_closed`` messages — so they live in one place (DRY).

The structural contract that ``BaseSignalProcessor`` actually dispatches through
is :class:`~worker.interfaces.trade_presenter_protocol.TradePresenterProtocol`;
this base is purely for code reuse, not for polymorphic dispatch.
"""

from __future__ import annotations

import html
from typing import Any, Optional

from worker.icons import (
  ALARM,
  GEAR,
  LOSS,
  PROFIT,
  REJECTED,
  SHIELD,
  STOP,
  SUCCESS,
  WARNING,
)
from worker.schemas.risk_schema import (
  RISK_LEVEL_DEFAULT,
  RISK_LEVELS,
  RiskChoice,
  RiskSourceEnum,
)
from worker.schemas.signal_schema import SignalActionEnum, SignalSchema
from worker.services.notification_service import _box

_DIVIDER = "----------------------------------"

# Signal actions that take volume *out* of a position — the ones whose
# ``order_filled`` notification is really a close report and must carry a PnL
# line. Everything else (LONG/SHORT) opens a position and books nothing yet.
_EXIT_ACTIONS = frozenset(
  {
    SignalActionEnum.TP1,
    SignalActionEnum.TP2,
    SignalActionEnum.TP,
    SignalActionEnum.SL,
    SignalActionEnum.R_SL,
    SignalActionEnum.FLAT,
  }
)


def pnl_line(profit: Optional[float], *, label: str = "PnL") -> str:
  """Render the realized-PnL line carried by every close notification.

  Shared by both markets' presenters *and* by the jobs that build a close
  message themselves (``MT5EventJob``), so a partial or full close reports the
  money it booked in one identical format wherever the close came from — a
  signal, an ADMIN FLAT, the broker's own SL/TP, or the reconciler.

  The line is always emitted, never dropped: an unknown amount reads ``n/a`` so
  "the broker didn't tell us" is visible as such instead of looking like a
  break-even trade (or, worse, silently vanishing and leaving the operator to
  guess whether the close made money). *label* lets a caller qualify what the
  number covers — the reconciler reports a position total, and an estimate says
  so — while keeping the format identical.
  """
  if profit is None:
    return f"{label}: <b>n/a</b>\n"
  # Signed, so a profit is unmistakable at a glance even without the icon (some
  # Telegram clients render emoji poorly), and 2dp because account currency is
  # what this is denominated in.
  icon = PROFIT if profit > 0 else LOSS if profit < 0 else ""
  suffix = f" {icon}" if icon else ""
  return f"{label}: <b>{profit:+.2f}</b>{suffix}\n"


#: Where the risk of an entry was set, in the words an owner knows it by.
_RISK_SOURCE_LABELS = {
  RiskSourceEnum.BROKER.value: "Broker /risk",
  RiskSourceEnum.WORKER_ENV.value: "Worker .env",
  RiskSourceEnum.SIGNAL.value: "Signal (book default)",
  RiskSourceEnum.WORKER_FALLBACK.value: "Worker .env (signal has none)",
}


def risk_lines(
  percent: Optional[float],
  source: Optional[str],
  level: Optional[int] = None,
  book_percent: Optional[float] = None,
  note: Optional[str] = None,
) -> list[str]:
  """The risk of one entry: how much, who set it, and what the book asked for
  when that is not what was used. Shared by the per-action and cycle messages,
  so the two cannot describe one trade differently."""
  if percent is None and note is None:
    return []
  value = "n/a" if percent is None else f"{percent:g}%"
  suffix = f" (Level {level})" if level is not None else ""
  label = _RISK_SOURCE_LABELS.get(str(source), str(source))
  lines = [f"Risk: <b>{value}</b>{suffix}, set by: <b>{html.escape(label)}</b>"]
  if source != RiskSourceEnum.SIGNAL.value and book_percent is not None:
    lines.append(f"Book default: {book_percent:g}%")
  if note:
    lines.append(f"{WARNING} {html.escape(note)}")
  return lines


class BaseMessagePresenter:
  """Market-agnostic message fragments shared by every concrete presenter."""

  #: Shared realized-PnL line (see :func:`pnl_line`), exposed on the presenters
  #: so every concrete message renders it through one implementation.
  _pnl_line = staticmethod(pnl_line)

  @staticmethod
  def _exit_pnl_line(signal: SignalSchema, result) -> str:
    """Render the PnL line for an ``order_filled`` that was actually a *close*.

    ``order_filled`` covers the whole signal lifecycle — an entry and an exit
    render through it alike — so the PnL line is gated on the action: an entry
    has booked nothing yet and must not claim a 0.00 result, while every exit
    (TP1's partial close included) reports what it made or lost.
    """
    if getattr(signal, "action", None) not in _EXIT_ACTIONS:
      return ""
    return pnl_line(result.get("profit"))

  @staticmethod
  def _risk_line(risk: Optional[RiskChoice]) -> str:
    """Render the risk an entry was taken at and where it was set, or '' for an
    exit and for an entry whose signal states no risk."""
    if risk is None:
      return ""
    lines = risk_lines(
      risk.percent, risk.source.value, risk.level, risk.book_percent, risk.note
    )
    return "".join(f"{line}\n" for line in lines)

  @staticmethod
  def _fmt_percent(value) -> str:
    """Render a percent value, or 'n/a' when it is unset (None).

    Guards the override lines against printing a literal ``None%`` when a custom
    override is toggled on but its percent was never configured.
    """
    return "n/a" if value is None else f"{value}%"

  @staticmethod
  def _override_line(label: str, enabled: bool, value: str) -> str:
    """Render a settings line that overrides-or-falls-back-to the signal.

    These settings are always shown so the operator can see, at a glance, which
    mode is active for the connected worker:
      - declared/active → ``LABEL: ENABLED (<value>)``
      - not declared    → ``LABEL: DISABLED`` (the signal's own value is used)
    """
    body = f"ENABLED ({value})" if enabled else "DISABLED"
    return f"{label}: <b>{body}</b>\n"

  @staticmethod
  def _resolve_equity_sizing(signal, settings_dict: dict | None):
    """Mirror ``ExecutionConfig.resolve_equity_sizing`` for display purposes:
    USE_ACCOUNT_EQUITY (env) wins, else the signal's own ``use_equity_sizing``,
    else ``None`` (no explicit mode)."""
    env = (settings_dict or {}).get("use_account_equity")
    if env is not None:
      return bool(env)
    flag = getattr(signal, "use_equity_sizing", None)
    return None if flag is None else bool(flag)

  @staticmethod
  def _auto_sized(signal, settings_dict: dict | None) -> bool:
    """True when the worker sized the volume itself (gear icon), mirroring
    ``ExecutionConfig.uses_payload_quantity``."""
    if (settings_dict or {}).get("balance") is not None:
      return True
    equity_sizing = BaseMessagePresenter._resolve_equity_sizing(signal, settings_dict)
    if equity_sizing is not None:
      return equity_sizing
    return bool((settings_dict or {}).get("volume_decision_enabled", False))

  @staticmethod
  def _use_account_equity_line(settings_dict: dict) -> str:
    """Render USE_ACCOUNT_EQUITY, which is tri-state: unset means each signal's
    own ``use_equity_sizing`` decides."""
    value = (settings_dict or {}).get("use_account_equity")
    if value is None:
      body = "PER SIGNAL"
    else:
      body = "ENABLED" if value else "DISABLED"
    return f"USE_ACCOUNT_EQUITY: <b>{body}</b>\n"

  @staticmethod
  def _volume_decision_line(settings_dict: dict) -> str:
    s = settings_dict
    enabled = bool(s.get("volume_decision_enabled", False))
    return f"VOLUME_DECISION_ENABLED: <b>{'ENABLED' if enabled else 'DISABLED'}</b>\n"

  @staticmethod
  def _risk_percentage_line(settings_dict: dict) -> str:
    """Render the RISK_PERCENTAGE override line.

    Enabled when ``use_custom_risk_percentage`` is set; the custom risk percent
    then overrides the signal's own ``risk_percent``.
    """
    s = settings_dict
    return BaseMessagePresenter._override_line(
      "RISK_PERCENTAGE",
      enabled=bool(s.get("use_custom_risk_percentage", False)),
      value=BaseMessagePresenter._fmt_percent(s.get("risk_percentage")),
    )

  @staticmethod
  def _tp1_percent_line(settings_dict: dict) -> str:
    """Render the POSITION_TP1_PERCENT override line.

    Enabled when ``use_custom_position_tp1_percent`` is set; the custom percent
    then overrides the signal's own ``tp1_percent`` at TP1 time.
    """
    s = settings_dict
    return BaseMessagePresenter._override_line(
      "POSITION_TP1_PERCENT",
      enabled=bool(s.get("use_custom_position_tp1_percent", False)),
      value=BaseMessagePresenter._fmt_percent(s.get("position_tp1_percent")),
    )

  @staticmethod
  def _override_section(settings_dict: dict | None) -> str:
    """Render the override-settings block shown on every order fill, or '' when
    no settings are available.

    Mirrors the config lines of the startup banner so the operator can see, on
    each trade event in the community channel, which override modes are active
    for the connected worker. Emitted as its own divider-wrapped section that
    sits between the position block and the account footer:

        ----------------------------------
        BROKER_RISK_LEVEL: DEFAULT
        RISK_PERCENTAGE: ENABLED (3.0%)
        USE_ACCOUNT_EQUITY: ENABLED
        POSITION_TP1_PERCENT: ENABLED (50.0%)
        TP1_MOVE_SL_TO_BREAKEVEN: DISABLED

    Only the leading divider is rendered here; the caller's trailing divider
    closes the section before the footer.
    """
    if settings_dict is None:
      return ""
    s = settings_dict
    return (
      f"{_DIVIDER}\n"
      f"{BaseMessagePresenter._volume_decision_line(s)}"
      f"{BaseMessagePresenter._broker_risk_line(s)}"
      f"{BaseMessagePresenter._risk_percentage_line(s)}"
      f"{BaseMessagePresenter._use_account_equity_line(s)}"
      f"{BaseMessagePresenter._tp1_percent_line(s)}"
      f"{BaseMessagePresenter._tp1_be_line(s)}"
    )

  @staticmethod
  def _tp1_qty_suffix(signal, settings_dict: dict | None) -> str:
    """Append the TP1 close-percent to the quantity/volume line for TP1 actions only.

    Mirrors ``ExecutorBackedMarket._resolve_tp1_params`` so the displayed percent
    always matches the percent actually used to size the partial close:

      - non-TP1 action, or no settings              → ''
      - VOLUME_DECISION_ENABLED off                 → '' (the close is sized from
        ``signal.quantity``, not a percent, so no percent applies)
      - use_custom=True                             → config percent + gear
      - use_custom=False, signal.tp1_percent set    → signal percent
      - use_custom=False, signal.tp1_percent unset  → config percent (fallback)
      - percent still unresolved (None)             → ''
    """
    if getattr(signal, "action", None) != SignalActionEnum.TP1:
      return ""
    if settings_dict is None:
      return ""
    s = settings_dict
    if not s.get("volume_decision_enabled", False):
      return ""
    if s.get("use_custom_position_tp1_percent", False):
      pct = s.get("position_tp1_percent")
      gear = f" {GEAR}"
    else:
      pct = getattr(signal, "tp1_percent", None)
      if pct is None:
        # Same fallback the executor applies: an absent signal percent defers to
        # the configured POSITION_TP1_PERCENT rather than dropping the suffix.
        pct = s.get("position_tp1_percent")
      gear = ""
    if pct is None:
      return ""
    return f" (TP1 {pct}%{gear})"

  @staticmethod
  def _tp1_be_line(settings_dict: dict) -> str:
    """Render the TP1_MOVE_SL_TO_BREAKEVEN override line.

    Enabled when ``tp1_move_sl_to_breakeven`` is explicitly set (True/False) in
    the environment; a ``None`` value means the signal's own flag is used.
    """
    val = settings_dict.get("tp1_move_sl_to_breakeven")
    return BaseMessagePresenter._override_line(
      "TP1_MOVE_SL_TO_BREAKEVEN",
      enabled=val is not None,
      value="true" if val else "false",
    )

  @staticmethod
  def _max_open_orders_line(settings_dict: dict) -> str:
    """Render the MAX_OPEN_ORDERS limit line, or '' when the limit is disabled.

    A falsy/zero value means no cap, so the line is omitted rather than printing
    a misleading ``0``.
    """
    limit = settings_dict.get("max_open_orders")
    if not limit or limit <= 0:
      return ""
    return f"MAX_OPEN_ORDERS: <b>{limit}</b>\n"

  @staticmethod
  def _multi_strategy_line(settings_dict: dict, market: str) -> str:
    """Render the ALLOW_MULTI_STRATEGY_PER_SYMBOL line, or '' when disabled.

    *market* selects which env var is reported; only FOREX actually supports
    parallel strategies on one symbol today (see ``CryptoMarket``), so only the
    forex banner calls this. Omitted when off — the default
    one-strategy-per-symbol behaviour needs no announcement; showing it only
    when enabled makes the riskier mode stand out.
    """
    key = f"{market.lower()}_allow_multi_strategy_per_symbol"
    if not settings_dict.get(key, False):
      return ""
    return f"{market.upper()}_ALLOW_MULTI_STRATEGY_PER_SYMBOL: <b>ENABLED</b>\n"

  @staticmethod
  def _multi_positions_line(settings_dict: dict, market: str) -> str:
    """Render the ALLOW_MULTI_POSITIONS_PER_SYMBOL line, or '' when disabled.

    Same rule as the sibling above: only the enabled (riskier) state is
    announced, and only FOREX has the toggle today.
    """
    key = f"{market.lower()}_allow_multi_positions_per_symbol"
    if not settings_dict.get(key, False):
      return ""
    return f"{market.upper()}_ALLOW_MULTI_POSITIONS_PER_SYMBOL: <b>ENABLED</b>\n"

  @staticmethod
  def _broker_risk_line(settings_dict: dict) -> str:
    """The level the owner picked with /risk; DEFAULT when they left it alone."""
    level = settings_dict.get("risk_level") or RISK_LEVEL_DEFAULT
    body = "DEFAULT" if level == RISK_LEVEL_DEFAULT else f"LEVEL {level}"
    return f"BROKER_RISK_LEVEL: <b>{body}</b>\n"

  @staticmethod
  def _risk_in_effect_line(settings_dict: dict) -> str:
    """The outcome of the priority broker > .env > signal for the next entry,
    mirroring :func:`worker.gateways.risk_level.configured_risk`."""
    s = settings_dict
    level = s.get("risk_level") or RISK_LEVEL_DEFAULT
    if level != RISK_LEVEL_DEFAULT:
      percent, source = level, RiskSourceEnum.BROKER
    elif s.get("use_custom_risk_percentage", False):
      percent, source = s.get("risk_percentage"), RiskSourceEnum.WORKER_ENV
    else:
      return "RISK IN EFFECT: <b>each book's default</b>, set by: <b>Signal</b>\n"
    value = BaseMessagePresenter._fmt_percent(percent)
    suffix = f" (Level {int(percent)})" if percent in RISK_LEVELS else ""
    return (
      f"RISK IN EFFECT: <b>{value}</b>{suffix}, set by: "
      f"<b>{_RISK_SOURCE_LABELS[source.value]}</b>\n"
    )

  @staticmethod
  def _setting_line(label: str, value: Any, *, off: Optional[str] = None) -> str:
    """One startup line. Every state is printed, the switched-off ones too: a
    line that is missing cannot be told from a setting nobody thought of. *off*
    is what a zero or unset value means for a limit."""
    value = getattr(value, "value", value)
    if off is not None and not value:
      body = off
    elif isinstance(value, bool):
      body = "ENABLED" if value else "DISABLED"
    elif isinstance(value, (list, tuple)):
      body = ", ".join(str(item) for item in value) or "NONE"
    else:
      body = "n/a" if value is None else str(value)
    return f"{label}: <b>{html.escape(body)}</b>\n"

  @staticmethod
  def _startup_sections(settings_dict: dict, *, market_lines: str) -> str:
    """The configuration part of the startup message, the same for both markets
    but for *market_lines*.

    Secrets, addresses and chat ids stay out: this text goes to a chat. A new
    setting is either printed here or listed in the test that compares this
    message with :meth:`worker.settings.Settings.flat_dump`.
    """
    s = settings_dict
    base = BaseMessagePresenter
    line = base._setting_line
    return (
      f"{base._risk_in_effect_line(s)}"
      f"{base._broker_risk_line(s)}"
      f"{base._risk_percentage_line(s)}"
      f"{base._volume_decision_line(s)}"
      f"CAPITAL: <b>{s.get('capital')} {s.get('capital_currency', '')}</b>\n"
      f"{base._setting_line('BALANCE', 'LIVE EQUITY' if s.get('use_account_equity') else s.get('balance'))}"
      f"{base._use_account_equity_line(s)}"
      f"{base._tp1_percent_line(s)}"
      f"{base._tp1_be_line(s)}"
      f"{line('MAX_OPEN_ORDERS', s.get('max_open_orders'), off='NO LIMIT')}"
      f"{_DIVIDER}\n"
      f"SIGNALS: <b>{'BLOCKED' if s.get('signals_blocked') else 'ALLOWED'}</b>\n"
      f"{line('STRATEGIES', s.get('strategies'), off='NOT CONFIGURED YET')}"
      f"{line('MAX_ENTRY_DRIFT_R_PERCENT', s.get('max_entry_drift_r_percent'), off='DISABLED')}"
      f"{line('MAX_ENTRY_DRIFT_PERCENT', s.get('max_entry_drift_percent'), off='DISABLED')}"
      f"{line('SLIPPAGE_DEVIATION', s.get('slippage_deviation'))}"
      f"{_DIVIDER}\n"
      f"{market_lines}"
      f"{_DIVIDER}\n"
      f"{line('NOTIFICATION_MODE', s.get('notification_mode'))}"
      f"{line('LOG_LEVEL', s.get('log_level'))}"
      f"{line('TELEGRAM_CYCLE_ENABLED', bool(s.get('telegram_cycle_enabled')))}"
      f"{line('TELEGRAM_LOG_ERRORS_ENABLED', bool(s.get('telegram_log_errors_enabled')))}"
      f"{line('TELEGRAM_MESSAGE_TIMEZONE', base._utc_offset(s.get('telegram_message_timezone')))}"
    )

  @staticmethod
  def _utc_offset(hours: Optional[float]) -> str:
    return f"UTC{hours:+g}" if hours else "UTC"

  @staticmethod
  def risk_changed(settings_dict: dict, footer: str) -> str:
    """The owner picked another risk level while the worker was running."""
    return _box(
      f"{SUCCESS} <b>Risk Changed</b>\n\n"
      f"{BaseMessagePresenter._risk_in_effect_line(settings_dict)}"
      f"Applies to new entries of every book. Open positions keep their "
      f"size, SL and TP.\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def signal_rejected(reason: str, footer: str) -> str:
    return _box(
      f"{REJECTED} <b>Signal Rejected</b>\n\n"
      f"A signal failed validation and was <b>NOT executed</b>.\n"
      f"Reason: <b>{html.escape(reason)}</b>\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def signals_blocked(footer: str) -> str:
    """An ADMIN ``BLOCK_SIGNAL`` took effect: the worker will now skip every new
    entry until an ``ALLOW_SIGNAL`` clears it. Market-agnostic."""
    return _box(
      f"{STOP} <b>Signals Blocked</b>\n\n"
      f"New entries will be <b>skipped</b> and <b>NOT executed</b>.\n"
      f"Open positions still get their TP, SL and FLAT; send "
      f"<b>ALLOW_SIGNAL</b> to resume.\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def signals_allowed(footer: str) -> str:
    """An ADMIN ``ALLOW_SIGNAL`` took effect: the worker executes new entries
    again. Market-agnostic."""
    return _box(
      f"{SUCCESS} <b>Signals Allowed</b>\n\n"
      f"New entries will be <b>executed</b> normally again.\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def strategies_changed(strategies: str, footer: str) -> str:
    """The broker's operator changed which strategies this worker is sent."""
    return _box(
      f"{SUCCESS} <b>Strategies Changed</b>\n\n"
      f"This worker now receives: <b>{html.escape(strategies)}</b>.\n"
      f"Open positions are unaffected and still get their TP, SL and FLAT.\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def order_rejected(signal: SignalSchema, reason: str, footer: str) -> str:
    """An entry that was blocked by a worker-side policy (e.g. MAX_OPEN_ORDERS)
    and therefore never sent to the broker. Market-agnostic (symbol/strategy/
    action are common to both markets), so both presenters inherit this."""
    return _box(
      f"{REJECTED} <b>Order Rejected</b>\n\n"
      f"Symbol: <b>{signal.symbol}</b>\n"
      f"Strategy: <b>{signal.strategy}</b>\n"
      f"Action: <b>{signal.action.value}</b>\n"
      f"Reason: <b>{html.escape(reason)}</b>\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def exit_notice(signal: SignalSchema, title: str, reason: str, footer: str) -> str:
    """What became of an exit that was not carried out right away."""
    return _box(
      f"{WARNING} <b>{title}</b>\n\n"
      f"Symbol: <b>{signal.symbol}</b>\n"
      f"Strategy: <b>{signal.strategy}</b>\n"
      f"Action: <b>{signal.action.value}</b>\n"
      f"{html.escape(reason)}\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def admin_flat_not_executed(reason: str, footer: str) -> str:
    """An ADMIN ``FLAT`` closed nothing. It is not kept for later, when it could
    close positions opened after it was sent."""
    return _box(
      f"{WARNING} <b>Admin FLAT Not Executed</b>\n\n"
      f"{html.escape(reason)}. <b>Nothing was closed</b>; send it again later or "
      f"close by hand.\n"
      f"{_DIVIDER}\n{footer}"
    )

  @staticmethod
  def position_unprotected_closed(
    signal: SignalSchema, result: dict, footer: str
  ) -> str:
    """Breakeven SL after TP1 could not be placed; the now-unprotected position
    was force-closed (or the close itself failed — manual action needed)."""
    failsafe = result.get("sl_failsafe_close") or {}
    sl_res = result.get("sl_update") or {}
    if failsafe.get("success"):
      head = f"{SHIELD} <b>Unprotected Position — Emergency Closed</b>"
      # Two closes happened here: the TP1 partial that *result* describes, and
      # the emergency close of the remainder. Both booked money, so both are
      # reported rather than netted into one ambiguous figure.
      outcome = (
        f"Closed: <b>{failsafe.get('volume')}</b> @ <b>{failsafe.get('price')}</b>\n"
        f"{pnl_line(result.get('profit'), label='PnL (TP1 partial)')}"
        f"{pnl_line(failsafe.get('profit'), label='PnL (emergency close)')}"
      )
    else:
      head = f"{ALARM} <b>UNPROTECTED POSITION — STILL OPEN</b>"
      # The emergency close never filled, so only the TP1 partial booked a
      # result; the position is still live and its PnL is still unrealized.
      outcome = (
        f"Emergency close <b>FAILED</b>: {failsafe.get('comment')}\n"
        f"{pnl_line(result.get('profit'), label='PnL (TP1 partial)')}"
        f"<b>Manual intervention required.</b>\n"
      )
    return _box(
      f"{head}\n\n"
      f"Symbol: <b>{signal.symbol}</b>\n"
      f"Strategy: <b>{signal.strategy}</b>\n"
      f"Reason: breakeven SL failed (<b>{sl_res.get('comment')}</b>)\n"
      f"{outcome}"
      f"{_DIVIDER}\n{footer}"
    )
