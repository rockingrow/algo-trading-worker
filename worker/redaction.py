"""worker/redaction.py — Strip secrets out of text before it reaches a log.

A secret does not have to be logged on purpose to leak. ``requests`` builds its
exception messages out of the request URL, so one failed Telegram call prints
``https://api.telegram.org/bot<TOKEN>/sendMessage`` into the console, the daily
log file and — through :class:`~worker.services.notification_service.TelegramLogHandler`
— into a chat. The same holds for any library that echoes a URL or a
credential back at us.

Two independent passes, because neither alone is enough:

* **By value** — every ``SecretStr`` configured in :mod:`worker.settings` is
  matched literally. The sub-models are walked generically rather than listed,
  so a new secret setting is covered the day it is added and never needs a
  sixth registration site.
* **By shape** — anything sitting where a Telegram bot token sits
  (``/bot…/`` in a Bot API URL, or a bare ``<id>:<hash>``) is matched even when
  it never came from settings, for instance a token handed to a notifier
  directly in a test or a child process.

Redaction is idempotent: text that holds no secret comes back unchanged, and
running it twice changes nothing. That is what makes it safe to apply at
several points in the logging chain.
"""

from __future__ import annotations

import re
from typing import Iterable

from pydantic import SecretStr

#: What a redacted secret is replaced with. Deliberately recognizable: a log
#: reader must be able to tell "the value was hidden" from "the value was
#: empty", since an empty token and a hidden one are very different bugs.
PLACEHOLDER = "***REDACTED***"

#: The token in a Bot API URL — everything between ``/bot`` and the next path
#: separator. Shape-based, so it also catches a token that is not in settings.
#: The ``:`` is required so an ordinary path such as ``/bots/list`` is left
#: alone, and so an already-redacted URL is not matched a second time.
_BOT_TOKEN_IN_URL = re.compile(r"(?<=/bot)[^/\s'\"]*:[^/\s'\"]*")

#: A bare Telegram bot token (``123456789:AA…``) outside a URL.
_BARE_BOT_TOKEN = re.compile(r"\b\d{6,}:[A-Za-z0-9_-]{30,}\b")

#: Shortest value that is redacted by literal match. A floor is needed because
#: replacing a two-character "secret" would blank out unrelated words, but it
#: has to sit below the length of a real credential: at 8 a seven-character MT5
#: password went through in clear while every ``SecretStr`` looked covered.
#: Four is the compromise — short enough for any plausible credential, long
#: enough that an accidental match is a curiosity rather than a redacted log.
_MIN_SECRET_LEN = 4

#: Values registered at runtime, for secrets that never pass through settings.
_EXTRA_SECRETS: set[str] = set()

#: Literal secret values gathered from settings, cached after the first scan.
_SETTINGS_SECRETS: frozenset[str] | None = None


def register_secret(value: str | SecretStr | None) -> None:
  """Add one more literal value to redact from every later log line.

  For credentials that are passed in rather than read from settings — a bot
  token handed to a notifier by a caller, say. Values under
  :data:`_MIN_SECRET_LEN` characters are ignored.
  """
  raw = value.get_secret_value() if isinstance(value, SecretStr) else value
  if raw and len(raw) >= _MIN_SECRET_LEN:
    _EXTRA_SECRETS.add(raw)


def reset_cache() -> None:
  """Forget the secrets gathered from settings (and any registered one).

  Settings are read once per process in production, so this exists for tests
  that rebuild them."""
  global _SETTINGS_SECRETS
  _SETTINGS_SECRETS = None
  _EXTRA_SECRETS.clear()


def _iter_secret_values(model: object) -> Iterable[str]:
  """Yield every ``SecretStr`` value inside *model* worth redacting.

  One level is all the settings tree has: ``Settings`` holds the per-topic
  groups, and the secrets live on those groups.
  """
  fields = getattr(type(model), "model_fields", None)
  if not fields:
    return
  for name in fields:
    value = getattr(model, name, None)
    if isinstance(value, SecretStr):
      raw = value.get_secret_value()
      if raw and len(raw) >= _MIN_SECRET_LEN:
        yield raw
    elif hasattr(type(value), "model_fields"):
      yield from _iter_secret_values(value)


def _settings_secrets() -> frozenset[str]:
  global _SETTINGS_SECRETS
  if _SETTINGS_SECRETS is None:
    try:
      from worker.settings import settings

      _SETTINGS_SECRETS = frozenset(_iter_secret_values(settings))
    except Exception:
      # Never let redaction be the reason a log line is lost: without the
      # literal values the shape-based patterns still apply.
      _SETTINGS_SECRETS = frozenset()
  return _SETTINGS_SECRETS


def redact(text: str) -> str:
  """Return *text* with every known or token-shaped secret replaced."""
  if not text:
    return text
  for secret in sorted(_settings_secrets() | _EXTRA_SECRETS, key=len, reverse=True):
    if secret in text:
      text = text.replace(secret, PLACEHOLDER)
  text = _BOT_TOKEN_IN_URL.sub(PLACEHOLDER, text)
  return _BARE_BOT_TOKEN.sub(PLACEHOLDER, text)
