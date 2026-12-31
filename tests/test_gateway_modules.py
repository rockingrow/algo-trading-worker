"""Verify the deployment boundary without a platform, a real .env or an account."""

import asyncio
import os
import shutil
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import SecretStr

from scripts.config import DIRECTORY, generate
from worker.app import create_app
from worker.config_files import read_toml
from worker.gateways.forex.factory import PlatformFactory
from worker.gateways.forex.signal_processor import ForexSignalProcessor
from worker.instance import claim_database
from worker.market import ThreadGatewayOrchestrator, create_market_orchestrator
from worker.settings import load_settings


@pytest.fixture
def module_dir(tmp_path, monkeypatch):
  monkeypatch.chdir(tmp_path)
  for key in list(os.environ):
    if key.startswith(
      (
        "NATS_",
        "WORKER_",
        "MT5_",
        "TELEGRAM_",
        "CONFIG_",
        "FOREX_",
        "PROP_",
        "RISK_",
        "CAPITAL",
        "CRYPTO_",
        "CTRADER_",
      )
    ) or key in {"MARKET_TYPE", "DB_FILE", "CAPITAL", "USE_ACCOUNT_EQUITY"}:
      monkeypatch.delenv(key)
  target = tmp_path / "configs"
  target.mkdir()
  for path in DIRECTORY.glob("*.example.toml"):
    shutil.copyfile(path, target / path.name)
  (tmp_path / "config").mkdir()
  shutil.copyfile(
    DIRECTORY.parent / "config/account.example.toml",
    tmp_path / "config/account.example.toml",
  )
  account(target)
  (tmp_path / ".env").write_text(
    "NATS_URL=nats://offline\nNATS_TOKEN=dotenv\nNATS_USER=offline\n"
    "TELEGRAM_ENABLED=false\nTELEGRAM_BOT_TOKEN=demo\nTELEGRAM_WORKER_LOG_CHAT_IDS=1\n"
    "RISK_PERCENTAGE=0.5\nUSE_ACCOUNT_EQUITY=false\nAPP_PORT=8999\n"
  )
  return target


def account(directory, capital=100000, balance=1000):
  path = directory.parent / "config/account.toml"
  path.write_text(
    f'capital = {capital}\ncapital_currency = "USD"\nbalance = {balance}\n'
  )
  return path


def configure(monkeypatch, gateway):
  with open(".env", "a") as stream:
    stream.write(f"MARKET_TYPE={gateway}\n")
  for key, value in {
    "WORKER_GATEWAY": gateway,
    "NATS_TOKEN": "demo-token",
    "NATS_USER": "demo-worker",
    "CTRADER_ACCOUNT_ID": "123456789012345",
    "CTRADER_LOGIN": "5678",
    "CTRADER_CLIENT_ID": "client",
    "CTRADER_CLIENT_SECRET": "client-secret",
    "CRYPTO_API_KEY": "test-key",
    "CRYPTO_API_SECRET": "test-secret",
    "CRYPTO_ACCOUNT_ID": "test-account",
    "MT5_LOGIN": "44",
    "MT5_PASSWORD": "pwd",
    "MT5_SERVER": "TestServer",
  }.items():
    monkeypatch.setenv(key, value)


@pytest.mark.parametrize("gateway", ["crypto", "ctrader", "mt5"])
def test_template_and_registry(gateway, module_dir, monkeypatch):
  configure(monkeypatch, gateway)
  path = generate(module_dir)
  assert path.name == gateway + ".toml"
  settings = load_settings(module_dir)
  assert settings.nats.token.get_secret_value() == "demo-token"
  assert settings.risk.capital == 100000
  assert settings.risk.balance == 1000
  assert settings.web.port == 8999 and settings.risk.risk_percentage == 0.5
  assert not (
    {"web", "nats", "logging", "risk", "strategy", "telegram"} & read_toml(path).keys()
  )
  flat = settings.flat_dump()
  orch = create_market_orchestrator(flat)
  assert isinstance(orch, ThreadGatewayOrchestrator) == (gateway != "mt5")
  if gateway == "ctrader":
    assert settings.account_id == "FOREX-CTRADER-123456789012345"
    assert flat["mt5_login"] is None
    assert flat["crypto_api_key"] is None
    assert isinstance(flat["ctrader_client_secret"], SecretStr)
    adapter = PlatformFactory.create(flat)
    assert adapter.config.account_id == 123456789012345
    proc = ForexSignalProcessor.__new__(ForexSignalProcessor)
    proc.gateway = adapter
    proc.settings = flat
    assert proc._account_id == "123456789012345"
    assert proc._position_cdc_kwargs()["account_name"] == "cTrader demo"
  if gateway == "crypto":
    assert flat["crypto_testnet"] is True
    assert settings.account_id == "CRYPTO-BINANCE-test-account"


def test_migrate_binance_without_shell_defaults(module_dir, monkeypatch):
  src = module_dir / "legacy.env"
  src.write_text("""MARKET_TYPE=CRYPTO
NATS_URL=nats://offline
NATS_USER=example
NATS_TOKEN="string#token"
TELEGRAM_ENABLED=false
TELEGRAM_BOT_TOKEN=dummy
TELEGRAM_WORKER_LOG_CHAT_IDS=123
CRYPTO_API_KEY=sample-key
CRYPTO_API_SECRET=sample-secret
CRYPTO_ACCOUNT_ID=alice
CRYPTO_TESTNET=true
CRYPTO_LEVERAGE_INIT_SYMBOLS=BTCUSD,ETHUSD
STRATEGY_MAGIC_MAP='{"gold":5}'
USE_ACCOUNT_EQUITY=false
CAPITAL=234
DB_FILE=sample.sqlite
""")
  configure(monkeypatch, "crypto")
  monkeypatch.setenv("WORKER_GATEWAY", "crypto")
  monkeypatch.setenv("CONFIG_FROM_ENV", str(src))
  monkeypatch.setenv("NATS_TOKEN", "override")
  generated = generate(module_dir)
  data = read_toml(generated)
  assert "nats" not in data and "risk" not in data
  assert data["crypto"]["api_secret"] == "sample-secret"
  assert data["crypto"]["account_id"] == "alice"
  assert data["crypto"]["leverage_init_symbols"] == ["BTCUSD", "ETHUSD"]
  assert load_settings(module_dir).nats.token.get_secret_value() == "override"
  with pytest.raises(ValueError):
    generate(module_dir)


def test_named_config_repeated_generation(module_dir, monkeypatch):
  configure(monkeypatch, "crypto")
  monkeypatch.setenv("WORKER_NAME", "binance-2")
  path = generate(module_dir)
  path.write_text(
    path.read_text()
    .replace("max_leverage_cap = 10", "max_leverage_cap = 8")
    .replace("min_leverage_cap = 5", "")
  )
  generate(module_dir)
  assert read_toml(path)["crypto"]["min_leverage_cap"] == 5
  assert len(list(module_dir.glob("*.bak-*"))) == 1
  config = load_settings(module_dir)
  assert config.crypto.max_leverage_cap == 8
  assert config.database.file == "data/binance-2.sqlite"
  monkeypatch.setenv("CAPITAL", "440")
  with pytest.raises(ValueError, match="account.toml"):
    load_settings(module_dir)
  monkeypatch.setenv("WORKER_NAME", "../bad")
  with pytest.raises(ValueError):
    generate(module_dir)


@pytest.mark.parametrize(
  "before,after",
  [
    ("testnet = true", ""),
    ("testnet = true", "testnett = true"),
    ("[crypto]", "[risk]\nmax_open_orders = 37\n[crypto]"),
    ('gateway = "crypto"', 'gateway = "ctrader"'),
    ("[crypto]", "[web]\nport = 8088\n[crypto]"),
  ],
)
def test_invalid_module_never_falls_back(module_dir, monkeypatch, before, after):
  configure(monkeypatch, "crypto")
  path = generate(module_dir)
  path.write_text(path.read_text().replace(before, after))
  with pytest.raises(ValueError):
    load_settings(module_dir)


@pytest.mark.parametrize(
  "key,value",
  [
    ("CTRADER_ENV", "live"),
    ("MARKET_TYPE", "CRYPTO"),
    ("FOREX_PLATFORM", "MT5"),
    ("CTRADER_ACCOUNT_ID", "0"),
  ],
)
def test_refuse_ctrader_configuration_conflicts(module_dir, monkeypatch, key, value):
  configure(monkeypatch, "ctrader")
  generate(module_dir)
  monkeypatch.setenv(key, value)
  with pytest.raises(ValueError):
    load_settings(module_dir)


def test_claim_prevents_shared_database_and_reuse(tmp_path):
  path = tmp_path / "db.sqlite"
  with claim_database(str(path), "one", True):
    path.touch()
    with (
      pytest.raises(RuntimeError, match="already in use"),
      claim_database(str(path), "one", True),
    ):
      pass
  with claim_database(str(path), "one", True):
    pass
  for owner, testnet in (("two", True), ("one", False)):
    with (
      pytest.raises(RuntimeError, match="another account"),
      claim_database(str(path), owner, testnet),
    ):
      pass


def test_health_distinguishes_thread_from_accepted_worker():
  app = create_app()
  routes = {r.path: r.endpoint for r in app.routes}
  app.state.market_processor = SimpleNamespace(
    is_alive=lambda: True, is_ready=lambda: False
  )
  assert asyncio.run(routes["/healthz"]()) == {"alive": True}
  with pytest.raises(HTTPException) as err:
    asyncio.run(routes["/readyz"]())
  assert err.value.status_code == 503
  app.state.market_processor.is_alive = lambda: False
  with pytest.raises(HTTPException):
    asyncio.run(routes["/healthz"]())


def fund(module_dir, monkeypatch, gateway):
  configure(monkeypatch, gateway)
  source = generate(module_dir)
  source.write_text(
    source.read_text().replace("prop_enabled = false", "prop_enabled = true")
  )
  directory = module_dir / "props"
  directory.mkdir()
  shutil.copyfile(
    DIRECTORY / "props" / "ftmo.example.toml", directory / "ftmo.example.toml"
  )
  monkeypatch.setenv("CONFIG_PROP", "ftmo")
  profile = generate(module_dir)
  profile.write_text(
    profile.read_text()
    .replace("REPLACE_WITH_LOGIN", "44")
    .replace("REPLACE_WITH_ACCOUNT_ID", "123456789012345")
    .replace("max_daily_loss = 1.0", "max_daily_loss = 5.0")
    .replace("# mt5_utc_offset_minutes", "mt5_utc_offset_minutes")
  )
  return source, profile


@pytest.mark.parametrize("gateway", ["ctrader", "mt5"])
@pytest.mark.parametrize(
  "balance,accepted",
  [
    (49999.99, True),
    (50000, False),
    (70000, False),
    (0, False),
    (-99, False),
    ("nan", False),
    ("inf", False),
    ("true", False),
  ],
)
def test_prop_preflight_threshold(module_dir, monkeypatch, gateway, balance, accepted):
  from worker.gateways.config import ExecutionConfig

  fund(module_dir, monkeypatch, gateway)
  account(module_dir, balance=balance)
  monkeypatch.setenv("RISK_PERCENTAGE", "2")
  if not accepted:
    with pytest.raises(ValueError, match="RISK_PERCENTAGE|balance"):
      load_settings(module_dir)
    return
  cfg = ExecutionConfig.from_dict(load_settings(module_dir).flat_dump())
  assert cfg.prop_enabled and cfg.order_loss_limit == 1000
  assert cfg.balance == balance and cfg.capital == 100000 and cfg.max_daily_loss == 5
  assert cfg.entry_equity_floor == 90500 and cfg.total_equity_floor == 90000
  assert cfg.ftmo_currency == "USD" and cfg.prop_firm == "ftmo"


@pytest.mark.parametrize(
  "before,after",
  [
    ('firm = "ftmo"', 'firm = "wrong"'),
    ("2step-swing", "1step"),
    ("FOREX-MT5-44", "FOREX-MT5-45"),
    ("5.0", "0"),
    ("5.0", "nan"),
    ("USD", "EUR"),
    ("[mt5]", "[other]"),
    ("mt5_utc_offset_minutes = 0", ""),
    ("max_daily_loss", "account_size"),
  ],
)
def test_refuse_bad_prop_file(module_dir, monkeypatch, before, after):
  _, profile = fund(module_dir, monkeypatch, "mt5")
  profile.write_text(profile.read_text().replace(before, after))
  with pytest.raises(ValueError):
    load_settings(module_dir)


def test_missing_profile_and_wrong_firm(module_dir, monkeypatch):
  configure(monkeypatch, "ctrader")
  path = generate(module_dir)
  path.write_text(
    path.read_text().replace("prop_enabled = false", "prop_enabled = true")
  )
  with pytest.raises(ValueError, match="props/ftmo.toml"):
    load_settings(module_dir)
  path.write_text(path.read_text().replace('"ftmo"', '"../ftmo"'))
  with pytest.raises(ValueError, match="PROP_FIRM"):
    load_settings(module_dir)


def test_enabled_profile_cannot_be_downgraded(module_dir, monkeypatch):
  fund(module_dir, monkeypatch, "mt5")
  monkeypatch.setenv("PROP_ENABLED", "false")
  with pytest.raises(ValueError, match="PROP_ENABLED"):
    load_settings(module_dir)


def test_refuse_undeclared_risk(module_dir, monkeypatch):
  fund(module_dir, monkeypatch, "ctrader")
  path = module_dir.parent / ".env"
  path.write_text(path.read_text().replace("RISK_PERCENTAGE=0.5", ""))
  with pytest.raises(ValueError, match="Declare RISK_PERCENTAGE"):
    load_settings(module_dir)


@pytest.mark.parametrize(
  "market", [None, "", "FOREX", "CRYPTO", "binance", "../mt5", "MT5"]
)
def test_market_selector_required_even_with_compose_hint(
  module_dir, monkeypatch, market
):
  monkeypatch.setenv("WORKER_GATEWAY", "mt5")
  if market is not None:
    with open(".env", "a") as stream:
      stream.write(f"MARKET_TYPE={market}\n")
  with pytest.raises(ValueError, match="MARKET_TYPE"):
    load_settings(module_dir)


def test_fixed_reload_and_disabled_profile(module_dir, monkeypatch):
  configure(monkeypatch, "mt5")
  generate(module_dir)
  monkeypatch.delenv("WORKER_GATEWAY")
  path = account(module_dir, balance=2300.75)
  before = path.read_bytes()
  for _ in range(2):
    settings = load_settings(module_dir)
    assert settings.risk.balance == 2300.75
    assert not settings.prop.enabled
  assert path.read_bytes() == before


def test_check_daily_and_equity_modes(module_dir, monkeypatch):
  fund(module_dir, monkeypatch, "ctrader")
  monkeypatch.setenv("RISK_PERCENTAGE", "5")
  with pytest.raises(ValueError, match="max_daily_loss"):
    load_settings(module_dir)
  monkeypatch.setenv("USE_ACCOUNT_EQUITY", "true")
  monkeypatch.setenv("RISK_PERCENTAGE", "1")
  with pytest.raises(ValueError, match="equity"):
    load_settings(module_dir)
  monkeypatch.setenv("RISK_PERCENTAGE", "0.5")
  assert load_settings(module_dir).flat_dump()["order_loss_limit"] is None


def test_protected_generator_refuses_bad_risk_before_write(module_dir, monkeypatch):
  path, _ = fund(module_dir, monkeypatch, "mt5")
  before = path.read_bytes()
  monkeypatch.delenv("CONFIG_PROP")
  monkeypatch.setenv("RISK_PERCENTAGE", "5")
  with pytest.raises(ValueError, match="STOP LOSS"):
    generate(module_dir)
  assert path.read_bytes() == before


def test_missing_account_and_generate_once(module_dir, monkeypatch):
  configure(monkeypatch, "crypto")
  generate(module_dir)
  (module_dir.parent / "config/account.toml").unlink()
  with pytest.raises(ValueError, match="account.toml"):
    load_settings(module_dir)
  monkeypatch.setenv("CONFIG_ACCOUNT", "1")
  path = generate(module_dir)
  assert set(read_toml(path)) == {"capital", "capital_currency", "balance"}
  with pytest.raises(FileExistsError):
    generate(module_dir)


@pytest.mark.parametrize(
  "module", ["worker.main", "worker.preflight", "scripts.config"]
)
def test_cli_exits_before_ever_opening_database(tmp_path, monkeypatch, module):
  import os
  import subprocess
  import sys

  env = {
    k: v
    for k, v in os.environ.items()
    if k in ("SystemRoot", "SYSTEMROOT", "WINDIR", "PATH", "TEMP", "TMP", "HOME")
  }
  env.update(
    PYTHONPATH=str(DIRECTORY.parent),
    NATS_URL="nats://offline",
    NATS_USER="fake",
    NATS_TOKEN="fake-secret",
    MT5_LOGIN="123",
    MT5_SERVER="fake",
    MT5_PASSWORD="password-not-to-log",
    TELEGRAM_ENABLED="false",
    TELEGRAM_BOT_TOKEN="fake-bot",
    TELEGRAM_WORKER_LOG_CHAT_IDS="1",
    PROP_ENABLED="true",
    PROP_FIRM="unsupported",
  )
  r = subprocess.run(
    [sys.executable, "-m", module],
    env=env,
    cwd=tmp_path,
    capture_output=True,
    text=True,
    timeout=15,
  )
  assert (
    r.returncode == 2 and "ERROR / WARNING" in r.stderr and "MARKET_TYPE" in r.stderr
  )
  assert "fake-secret" not in r.stderr and "password-not-to-log" not in r.stderr
  assert not list(tmp_path.glob("*.sqlite*"))


def test_env_template_and_account_selection(module_dir, monkeypatch):
  from dotenv import dotenv_values
  from dotenv.parser import parse_stream

  from scripts.init_env import CHOICES
  from worker.gateways.registry import MODULES

  template = DIRECTORY.parent / ".env.example"
  with template.open(encoding="utf-8") as stream:
    entries = list(parse_stream(stream))
  assert not any(entry.error for entry in entries)
  keys = [entry.key for entry in entries if entry.key]
  assert len(keys) == len(set(keys))
  data = dotenv_values(template)
  assert data["USE_CUSTOM_RISK_PERCENTAGE"] == "false"
  assert data["MARKET_TYPE"] == ""
  assert set(CHOICES["MARKET_TYPE"]) == set(MODULES)
  assert data["USE_ACCOUNT_EQUITY"] == "false"
  assert (
    not {"CAPITAL", "BALANCE", "PROP_ENABLED", "MT5_LOGIN", "CRYPTO_API_KEY"}
    & data.keys()
  )
  configure(monkeypatch, "mt5")
  generate(module_dir)
  monkeypatch.setenv("USE_ACCOUNT_EQUITY", "true")
  (module_dir.parent / "config/account.toml").write_text(
    'capital=100000\ncapital_currency="USD"\n'
  )
  cfg = load_settings(module_dir)
  assert cfg.risk.use_account_equity is True
  monkeypatch.setenv("USE_ACCOUNT_EQUITY", "false")
  with pytest.raises(ValueError, match="balance"):
    load_settings(module_dir)
