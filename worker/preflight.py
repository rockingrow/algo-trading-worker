"""Offline startup validation shared by the CLI, ASGI and Docker entry points.

Perform the check while loading the same settings the worker will use. Never
open SQLite, connect to NATS or authenticate to a platform during this check.
"""

import sys
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic_settings import SettingsError

from worker.config_files import account_path, read_toml


class StartupError(ValueError):
  """A message safe to display on stderr before logging is configured."""


class Account(BaseModel):
  """No missing values, booleans, environment fallbacks or implicit currencies."""

  model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
  capital: float = Field(gt=0, allow_inf_nan=False)
  capital_currency: str = Field(pattern="^[A-Z]{3,8}$")
  balance: float | None = Field(default=None, allow_inf_nan=False)


def read_account(directory):
  try:
    return Account.model_validate(read_toml(account_path(directory)))
  except (OSError, ValueError):
    raise StartupError(
      "Missing or invalid config/account.toml. Specify positive capital, balance and uppercase capital_currency."
    ) from None


class AccountProfile(BaseModel):
  model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
  account_id: str
  preset: str
  max_daily_loss: float = Field(gt=0, le=100, allow_inf_nan=False)
  currency: str = Field(pattern="^[A-Z]{3}$")
  mt5_utc_offset_minutes: int | None = Field(default=None, ge=-720, le=840)


def _profile(settings, directory, name):
  if settings.market_type != "FOREX" or settings.prop.firm != "ftmo":
    raise StartupError("PROP_ENABLED requires FOREX and PROP_FIRM=ftmo.")
  path = directory / "props" / "ftmo.toml"
  try:
    data = read_toml(path)
  except (OSError, ValueError):
    raise StartupError(
      "Missing or invalid configs/props/ftmo.toml. Run make config PROP=ftmo and review the file."
    ) from None
  if data.get("firm") != "ftmo" or name not in data:
    raise StartupError(
      f"Expected firm=ftmo and a [{name}] account in configs/props/ftmo.toml."
    )
  try:
    profile = AccountProfile.model_validate(data[name])
  except ValidationError:
    raise StartupError(
      f"Check [{name}] account_id, preset, max_daily_loss (%), currency and clock offset in configs/props/ftmo.toml."
    ) from None
  if profile.preset != "2step-swing" or profile.account_id != settings.account_id:
    raise StartupError(
      f"Wrong account_id or preset for [{name}]. Only 2step-swing is supported."
    )
  if settings.forex.platform == "MT5" and profile.mt5_utc_offset_minutes is None:
    raise StartupError("Set the verified mt5_utc_offset_minutes in the FTMO profile.")
  return profile


def verify(settings, directory, name):
  if not settings.prop.enabled:
    return settings
  profile = _profile(settings, directory, name)
  risk = settings.risk
  if "risk_percentage" not in risk.model_fields_set:
    raise StartupError("Declare RISK_PERCENTAGE explicitly in .env for prop trading.")
  if risk.capital_currency != profile.currency:
    raise StartupError("CAPITAL_CURRENCY must match the FTMO account currency.")
  capital = Decimal(str(risk.capital))
  percent = Decimal(str(risk.risk_percentage))
  daily_pct = Decimal(str(profile.max_daily_loss))
  if risk.use_account_equity:
    # Both percentages use the same live denominator. Reject an impossible
    # configuration offline and verify actual money risk again before sending.
    if percent >= min(Decimal(1), daily_pct):
      raise StartupError(
        f"FTMO STOP LOSS at RISK_PERCENTAGE {percent}% must be below 1% of live equity "
        f"and max_daily_loss {daily_pct}%. Review .env and the FTMO profile."
      )
  else:
    balance = Decimal(str(risk.balance))
    loss = balance * percent / 100
    order_limit = capital / 100
    daily_limit = balance * daily_pct / 100
    if loss >= min(order_limit, daily_limit):
      raise StartupError(
        f"FTMO STOP LOSS: balance {balance} x RISK_PERCENTAGE {percent}% = {loss} {profile.currency}. "
        f"Required strictly below 1% of capital ({order_limit} {profile.currency}) "
        f"and max_daily_loss {daily_pct}% of balance ({daily_limit} {profile.currency}). "
        "Review config/account.toml, .env and the FTMO profile."
      )
  settings._verified_profile = {
    "max_daily_loss": profile.max_daily_loss,
    "order_loss_limit": None if risk.use_account_equity else float(capital / 100),
    "total_equity_floor": float(capital * Decimal("0.90")),
    "entry_equity_floor": float(capital * Decimal("0.905")),
    "ftmo_currency": profile.currency,
    "ftmo_mt5_utc_offset_minutes": profile.mt5_utc_offset_minutes,
  }
  return settings


def checked_settings():
  from worker.settings import load_settings

  try:
    config = load_settings()
  except (OSError, ValueError, SettingsError) as exc:
    # Pydantic errors may contain credential values supplied by the operator.
    if isinstance(exc, StartupError):
      reason = str(exc)
    elif isinstance(exc, ValidationError):
      fields = [str(e["loc"][0]) if e["loc"] else "settings" for e in exc.errors()]
      reason = "Missing or invalid Worker fields: " + ", ".join(fields)
    else:
      reason = "Invalid Worker configuration. Check the selected profile, gateway and environment."
    print(
      f"\n!!! ERROR / WARNING !!! WORKER STARTUP BLOCKED\n{reason}\nNo trading session started.",
      file=sys.stderr,
      flush=True,
    )
    raise SystemExit(2) from None
  if config.prop.enabled:
    print(
      f"Worker preflight OK. FTMO 2-Step Swing. Daily limit {config._verified_profile['max_daily_loss']}% "
      f"of {'live equity' if config.risk.use_account_equity else 'fixed balance'}. Actual lots rechecked before submission.",
      flush=True,
    )
  return config


if __name__ == "__main__":
  from worker.settings import settings

  print(
    f"Offline configuration verified for {settings.market_type.value}. No trading session started."
  )
