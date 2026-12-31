"""Generate local templates or run the same offline preflight as a service.

A template may be incomplete. Never replace a protected configuration with
an unchecked candidate, and never display the supplied credentials.
"""

import os
import shutil
import sys
import tempfile
from pathlib import Path
from time import time_ns

from pydantic import SecretStr

from worker.config_files import account_path, config_path, read_toml, tomllib
from worker.gateways.registry import module_for
from worker.settings import Settings, load_settings

DIRECTORY = Path(__file__).resolve().parents[1] / "configs"


def migrated(path: Path, gateway: str) -> dict:
  """Read just the requested dotenv file, never credentials from the shell."""
  if not path.is_file() or gateway == "ctrader":
    raise ValueError("Migration requires a Binance or MT5 environment file")
  from unittest.mock import patch

  with patch.dict(os.environ, {}, clear=True):
    settings = Settings(_env_file=path.resolve())
    if settings.prop.enabled:
      raise ValueError("Review protected credentials and limits in the new templates")
  if module_for(settings.flat_dump()).name != gateway:
    raise ValueError("Source market does not match the requested module")
  result = {"gateway": gateway}
  if gateway == "mt5":
    result.update(
      prop_enabled=settings.prop.enabled, prop_firm=settings.prop.firm or "ftmo"
    )
  table = module_for(settings.flat_dump()).market.lower()
  values = getattr(settings, table).model_dump(mode="python", exclude_none=True)
  values.pop("platform", None)
  result[table] = {
    k: v.get_secret_value() if isinstance(v, SecretStr) else getattr(v, "value", v)
    for k, v in values.items()
  }
  print(
    "Only gateway fields migrated. Review .env and config/account.toml before startup."
  )
  return result


def prompt(data):
  from getpass import getpass

  for section, fields in data.items():
    if not isinstance(fields, dict):
      continue
    for key, value in fields.items():
      label = f"{section}.{key} (Enter to keep): "
      ask = (
        getpass
        if any(part in key for part in ("secret", "token", "password", "api_key"))
        else input
      )
      raw = ask(label)
      if raw:
        fields[key] = (
          raw if isinstance(value, str) else tomllib.loads("value = " + raw)["value"]
        )


def _create_template(directory: Path) -> Path:
  if os.getenv("CONFIG_ACCOUNT"):
    target = account_path(directory)
    template = target.with_name("account.example.toml").read_text(encoding="utf-8")
    with target.open("x", encoding="utf-8") as stream:
      stream.write(template)
    print(
      "Generated config/account.toml. Fill in capital, capital_currency and balance."
    )
    return target
  if os.getenv("CONFIG_PROP"):
    if os.environ["CONFIG_PROP"] != "ftmo":
      raise ValueError("Only FTMO 2-Step Swing is supported")
    target = directory / "props" / "ftmo.toml"
    with target.open("x", encoding="utf-8") as stream:
      stream.write(target.with_name("ftmo.example.toml").read_text(encoding="utf-8"))
    print(
      "Generated configs/props/ftmo.toml. Fill in the account details before enabling."
    )
    return target
  raise ValueError("Missing template type")


def _gateway_data(path, directory, gateway):
  data = read_toml(directory / f"{gateway}.example.toml")
  source = os.getenv("CONFIG_FROM_ENV")
  force = os.getenv("CONFIG_FORCE") == "1"
  if source:
    if path.exists() and not force:
      raise ValueError("Destination exists. Use another NAME or FORCE=1")
    data = migrated(Path(source), gateway)
  elif path.exists() and not force:
    existing = read_toml(path)
    if existing.get("gateway") != gateway:
      raise ValueError("Cannot merge two different gateway modules")
    for section, fields in existing.items():
      if isinstance(fields, dict):
        data.setdefault(section, {}).update(fields)
      else:
        data[section] = fields
  return data


def generate(directory: Path = DIRECTORY, *, interactive=False) -> Path:
  if os.getenv("CONFIG_ACCOUNT") or os.getenv("CONFIG_PROP"):
    return _create_template(directory)
  from dotenv import dotenv_values

  gateway = (
    os.getenv("WORKER_GATEWAY") or dotenv_values(".env").get("MARKET_TYPE") or ""
  )
  name = os.getenv("WORKER_NAME", gateway)
  path = config_path(directory, gateway, name)
  data = _gateway_data(path, directory, gateway)
  if data.keys() & {
    "web",
    "database",
    "risk",
    "logging",
    "strategy",
    "nats",
    "telegram",
  }:
    from worker.preflight import StartupError

    raise StartupError(
      "Move shared sections to .env and account values to config/account.toml before generating."
    )
  if interactive:
    prompt(data)
  if data.get("prop_enabled") is not False and "prop_enabled" in data:
    # Reuse the deployment loader before replacing any enabled gateway.
    load_settings(directory, candidate=data)
  return write_config(path, data)


def write_config(path, data):
  import tomli_w

  content = tomli_w.dumps(data)
  content = "".join(line + "\n" for line in content.splitlines() if line.strip())
  if tomllib.loads(content) != data:
    raise ValueError("Refusing to write a lossy TOML conversion")
  if data.get("gateway") in {"mt5", "ctrader"}:
    content = (
      "# !!! WARNING / ERROR !!! With prop_enabled, startup stops if declared stop risk\n"
      "# reaches 1% (capital or live equity) or the daily limit. Check .env and account.toml.\n"
      + content
    )
  if path.exists():
    if path.read_text(encoding="utf-8") == content:
      return path
    shutil.copy2(path, path.with_suffix(f".toml.bak-{time_ns()}"))
  with tempfile.NamedTemporaryFile(
    dir=path.parent,
    prefix=path.name + ".bak-",
    mode="w",
    encoding="utf-8",
    delete=False,
  ) as temp:
    temp.write(content)
  os.replace(temp.name, path)
  print(f"Generated {path.name}")
  return path


def main():
  import argparse

  from worker.preflight import StartupError, checked_settings

  parser = argparse.ArgumentParser(description=__doc__)
  mode = parser.add_mutually_exclusive_group()
  mode.add_argument("--generate", action="store_true", help="Create a local template")
  mode.add_argument(
    "--check",
    action="store_true",
    help="Validate the selected account without opening a session",
  )
  args = parser.parse_args()
  if not args.generate:
    checked_settings()
    print("Offline configuration verified. No trading session started.")
    return
  try:
    generate()
  except (OSError, ValueError) as exc:
    reason = (
      str(exc)
      if isinstance(exc, StartupError)
      else "Check the requested template, existing files and configuration."
    )
    print(
      f"!!! ERROR / WARNING !!! CONFIG GENERATION BLOCKED\n{reason}", file=sys.stderr
    )
    raise SystemExit(2) from None


if __name__ == "__main__":
  main()
