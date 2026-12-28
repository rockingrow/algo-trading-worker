"""A refused setting is reported without any configured value.

A settings error is raised at startup, so its text ends up in the logs. pydantic
quotes the refused input by default, and for a check on a whole group that input
is every key of ``.env``, secrets included.
"""

import traceback

import pytest
from pydantic import ValidationError
from pydantic_settings import BaseSettings

import worker.settings as settings_module

FAKE_TOKEN = "fake-token-7f3a"

_SETTINGS_CLASSES = [
  value
  for value in vars(settings_module).values()
  if isinstance(value, type)
  and issubclass(value, BaseSettings)
  and value is not BaseSettings
]

_NAMES = (
  "MARKET_TYPE",
  "MT5_SERVER",
  "MT5_LOGIN",
  "MT5_PASSWORD",
  "NATS_URL",
  "NATS_USER",
  "NATS_TOKEN",
  "TELEGRAM_ENABLED",
  "TELEGRAM_BOT_TOKEN",
  "TELEGRAM_WORKER_LOG_CHAT_IDS",
)


def _error_text(monkeypatch, tmp_path, settings_class, dotenv: str) -> str:
  """Build *settings_class* from *dotenv* alone and return what a crash prints.

  Keep the token on the last line: pydantic cuts the middle out of a long input,
  which would hide a leaked value from the assertions.
  """
  for name in _NAMES:
    monkeypatch.delenv(name, raising=False)
  (tmp_path / ".env").write_text(dotenv, encoding="utf-8")
  monkeypatch.chdir(tmp_path)
  with pytest.raises(ValidationError) as raised:
    settings_class()
  return "".join(traceback.format_exception(raised.value))


@pytest.mark.parametrize("settings_class", _SETTINGS_CLASSES)
def test_every_settings_class_hides_its_input(settings_class):
  assert settings_class.model_config.get("hide_input_in_errors") is True


@pytest.mark.parametrize(
  ("settings_class", "dotenv", "field", "reason"),
  [
    pytest.param(
      settings_module.NatsSettings,
      f"NATS_URL=nats://h:4222\nNATS_USER=Tung\nNATS_TOKEN={FAKE_TOKEN}\n",
      "NatsSettings",
      "NATS_USER must be the worker name",
      id="refused-login-name",
    ),
    pytest.param(
      settings_module.NatsSettings,
      f"NATS_URL=nats://h:4222\nNATS_USER=tung\nNATS_TOKEN=\nOTHER={FAKE_TOKEN}\n",
      "NatsSettings",
      "NATS_TOKEN must be the key",
      id="blank-token-next-to-another-secret",
    ),
    pytest.param(
      settings_module.TelegramSettings,
      f"TELEGRAM_ENABLED=true\nTELEGRAM_BOT_TOKEN={FAKE_TOKEN}\n",
      "TELEGRAM_WORKER_LOG_CHAT_IDS",
      "Field required",
      id="missing-field",
    ),
    pytest.param(
      settings_module.ForexSettings,
      f"MT5_LOGIN={FAKE_TOKEN}\n",
      "MT5_LOGIN",
      "Input should be a valid integer",
      id="secret-pasted-into-the-wrong-field",
    ),
    pytest.param(
      settings_module.Settings,
      "MARKET_TYPE=FOREX\nMT5_SERVER=srv\nMT5_LOGIN=1\n"
      "NATS_URL=nats://h:4222\nNATS_USER=tung\nTELEGRAM_ENABLED=false\n"
      "TELEGRAM_BOT_TOKEN=b\nTELEGRAM_WORKER_LOG_CHAT_IDS=1\n"
      f"NATS_TOKEN={FAKE_TOKEN}\n",
      "Settings",
      "MARKET_TYPE=FOREX requires: MT5_PASSWORD",
      id="missing-market-credential",
    ),
  ],
)
def test_a_refused_setting_names_the_field_and_reason_only(
  monkeypatch, tmp_path, settings_class, dotenv, field, reason
):
  text = _error_text(monkeypatch, tmp_path, settings_class, dotenv)

  assert field in text
  assert reason in text
  assert FAKE_TOKEN not in text
  assert "input_value" not in text
