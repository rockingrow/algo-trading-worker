"""Read a selected TOML file strictly, without resolving user-supplied paths."""

import re
import sys
from pathlib import Path

from worker.gateways.registry import MODULES

if sys.version_info >= (3, 11):
  import tomllib
else:
  import tomli as tomllib


def config_path(directory: Path, gateway: str, name: str) -> Path:
  if gateway not in MODULES:
    raise ValueError("MARKET_TYPE must be crypto, ctrader or mt5")
  if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", name):
    raise ValueError("Invalid WORKER_NAME")
  return directory / f"{name}.toml"


def read_toml(path: Path) -> dict:
  try:
    with path.open("rb") as stream:
      return tomllib.load(stream)
  except tomllib.TOMLDecodeError:
    raise ValueError(f"Invalid TOML in {path.name}") from None


def account_path(directory: Path) -> Path:
  """The shared account file is a sibling of the gateway directory."""
  return directory.parent / "config" / "account.toml"
