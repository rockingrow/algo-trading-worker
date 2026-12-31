"""Authorize or inspect one demo account without starting NATS or sending orders."""

import argparse
import os
from getpass import getpass
from pathlib import Path
from urllib.parse import urlencode

import requests

from worker.config_files import config_path, read_toml
from worker.gateways.forex.ctrader.tokens import Tokens
from worker.settings import CTraderSettings


def account_config():
  directory = Path(__file__).resolve().parents[4] / "configs"
  source = read_toml(
    config_path(directory, "ctrader", os.getenv("WORKER_NAME", "ctrader"))
  )
  if source.get("gateway") != "ctrader":
    raise ValueError("A cTrader configuration is required")
  values = {
    f"CTRADER_{key.upper()}": value
    for key, value in source["ctrader"].items()
    if f"CTRADER_{key.upper()}" not in os.environ
  }
  config = CTraderSettings(_env_file=None, **values)
  if (
    not all((config.client_id, config.client_secret, config.login, config.account_id))
    or not config.client_secret.get_secret_value()
  ):
    raise ValueError("Complete the [ctrader] table first")
  return config


def authorize(config):
  if not config.redirect_uri:
    raise ValueError("Set the registered redirect_uri")
  params = {"client_id": config.client_id, "redirect_uri": config.redirect_uri}
  tokens = Tokens(config.token_file, config.account_id)
  with tokens.lock():
    print(
      f"Authorize app {config.client_id} for trading on demo login {config.login}, account {config.account_id} only."
    )
    print(
      "The worker stores access and refresh tokens locally. Select only this demo account."
    )
    print(
      "https://id.ctrader.com/my/settings/openapi/grantingaccess/?"
      + urlencode(dict(params, scope="trading", product="web"))
    )
    code = getpass("Authorization code: ").strip()
    if not code:
      raise ValueError("Empty authorization code")
    try:
      response = requests.get(
        "https://openapi.ctrader.com/apps/token",
        params=dict(
          params,
          code=code,
          client_secret=config.client_secret.get_secret_value(),
          grant_type="authorization_code",
        ),
        headers={"Accept": "application/json"},
        timeout=10,
        allow_redirects=False,
      )
      response.raise_for_status()
      grant = response.json()
    except (requests.RequestException, ValueError):
      raise SystemExit("Token exchange failed") from None
    tokens.save(grant)
  print("Grant saved. Run ctrader-check to verify the demo account.")


def main():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("action", choices=["ctrader-auth", "ctrader-check"])
  action = parser.parse_args().action
  config = account_config()
  if action == "ctrader-auth":
    authorize(config)
    return
  from worker.gateways.forex.ctrader.gateway import CTraderGateway

  gateway = CTraderGateway(config)
  try:
    if not gateway.connect():
      raise SystemExit("Could not verify the demo account")
    gateway.get_account()
    positions = gateway.get_positions()
    print(
      f"Demo account verified. {len(positions)} open position(s). No trade requests sent."
    )
  finally:
    gateway.close()


if __name__ == "__main__":
  main()
