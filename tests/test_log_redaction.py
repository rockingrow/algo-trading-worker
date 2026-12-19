"""Tests for secret redaction in logs (worker.redaction, worker.logger).

The case that motivated this: a failed Telegram send raises a ``requests``
exception whose message quotes the request URL, and that URL carries the bot
token. The traceback reached the console, the daily log file and the Telegram
error chat in full.

The token below is a made-up value with the right *shape*; never paste a real
one into a test.
"""

import logging
import sys

import pytest
from pydantic import SecretStr

from worker import redaction
from worker.logger import SecretRedactingFilter, install_foreign_log_redaction
from worker.redaction import PLACEHOLDER, redact, register_secret

TOKEN = "111111111:FAKE-token-used-only-by-this-test-00000"
URL = f"https://api.telegram.org/bot{TOKEN}/sendMessage"


@pytest.fixture(autouse=True)
def clean_registry():
  """Each test starts with no cached or registered secrets."""
  redaction.reset_cache()
  yield
  redaction.reset_cache()


# ── redact() ──────────────────────────────────────────────────────────────


def test_token_in_bot_api_url_is_hidden():
  text = f"Max retries exceeded with url: /bot{TOKEN}/sendMessage"
  out = redact(text)
  assert TOKEN not in out
  assert out == f"Max retries exceeded with url: /bot{PLACEHOLDER}/sendMessage"


def test_full_url_keeps_host_and_method():
  out = redact(f"POST {URL} failed")
  assert TOKEN not in out
  assert "api.telegram.org" in out and "sendMessage" in out


def test_bare_token_outside_a_url_is_hidden():
  assert TOKEN not in redact(f"TELEGRAM_BOT_TOKEN={TOKEN}")


def test_registered_value_is_hidden_anywhere():
  register_secret(SecretStr("super-secret-password"))
  assert redact("login failed for super-secret-password") == (
    f"login failed for {PLACEHOLDER}"
  )


def test_settings_secrets_are_gathered_generically(monkeypatch):
  """Any SecretStr on a settings group is redacted without being listed here."""

  class Group:
    model_fields = {"api_secret": None}
    api_secret = SecretStr("example-api-secret-value")

  class FakeSettings:
    model_fields = {"crypto": None}
    crypto = Group()

  monkeypatch.setattr("worker.settings.settings", FakeSettings())
  assert redact("key=example-api-secret-value") == f"key={PLACEHOLDER}"


def test_very_short_values_are_not_registered():
  """A tiny 'secret' would blank out unrelated text."""
  register_secret("ab")
  assert redact("abstract") == "abstract"


def test_a_short_credential_is_still_redacted():
  """The floor sits below the length of a real credential.

  An MT5 password of seven characters used to pass through in clear while
  every ``SecretStr`` looked covered."""
  register_secret(SecretStr("Pw7xQz2"))
  assert "Pw7xQz2" not in redact("MT5 login failed: password Pw7xQz2 rejected")


def test_redaction_is_idempotent():
  once = redact(URL)
  assert redact(once) == once


def test_ordinary_text_is_untouched():
  text = "Position 12345 closed on EURUSD at 1.0912 (/bots/list)"
  assert redact(text) == text


# ── The logging filter ────────────────────────────────────────────────────


def _record(**kwargs) -> logging.LogRecord:
  defaults = {
    "name": "worker.services.notification_service",
    "level": logging.ERROR,
    "pathname": __file__,
    "lineno": 1,
    "msg": "",
    "args": (),
    "exc_info": None,
  }
  defaults.update(kwargs)
  return logging.LogRecord(**defaults)


def test_filter_hides_the_token_in_the_message():
  record = _record(msg=f"Exception sending to chat: {URL}")
  assert SecretRedactingFilter().filter(record) is True
  assert TOKEN not in record.getMessage()


def test_filter_hides_the_token_in_percent_args():
  record = _record(msg="sendMessage failed for %s: %s", args=("-100123", URL))
  SecretRedactingFilter().filter(record)
  assert TOKEN not in record.getMessage()
  assert "-100123" in record.getMessage()


def test_filter_hides_the_token_inside_a_traceback():
  try:
    raise RuntimeError(f"Max retries exceeded with url: /bot{TOKEN}/sendMessage")
  except RuntimeError:
    record = _record(msg="Exception sending Telegram message", exc_info=sys.exc_info())
  SecretRedactingFilter().filter(record)
  assert record.exc_text is not None
  assert TOKEN not in record.exc_text
  # The live exception is dropped so no handler can re-render the raw frames.
  assert record.exc_info is None


def test_filter_keeps_the_record():
  """Redaction must never swallow a log line."""
  record = _record(msg="nothing secret here")
  assert SecretRedactingFilter().filter(record) is True
  assert record.getMessage() == "nothing secret here"


def test_filter_is_safe_on_a_non_string_message():
  record = _record(msg={"chat": 1})
  assert SecretRedactingFilter().filter(record) is True


def test_handlers_see_the_redacted_text():
  """End to end through a logger carrying the filter."""
  messages: list[str] = []

  class Capture(logging.Handler):
    def emit(self, record):
      messages.append(self.format(record))

  logger = logging.getLogger("worker.tests.redaction")
  logger.handlers = [Capture()]
  logger.filters = [SecretRedactingFilter()]
  logger.setLevel(logging.DEBUG)
  logger.propagate = False

  logger.error("Failed to POST %s", URL)

  assert messages and TOKEN not in messages[0]
  assert PLACEHOLDER in messages[0]


def test_filter_never_raises_into_its_caller():
  """A log statement must not be able to break the code that logs.

  ``Logger.handle`` calls filters outside any try/except, so a message that
  cannot be rendered — a literal ``%`` beside a ``%s`` arg — would otherwise
  raise at the ``logger.*`` call, in the middle of the signal path. Logging
  itself absorbs that error in ``Handler.emit``; so must this filter."""
  record = _record(msg="risk 2% of capital on %s", args=("EURUSD",))
  assert SecretRedactingFilter().filter(record) is True


def test_filter_withholds_a_traceback_it_cannot_scrub(monkeypatch):
  """Better no traceback than one that may still carry the token."""
  try:
    raise RuntimeError(f"url: /bot{TOKEN}/sendMessage")
  except RuntimeError:
    record = _record(msg="boom", exc_info=sys.exc_info())

  def explode(_text):
    raise ValueError("redaction is broken")

  monkeypatch.setattr("worker.logger.redact", explode)
  assert SecretRedactingFilter().filter(record) is True
  assert record.exc_info is None
  assert TOKEN not in (record.exc_text or "")


def test_non_string_message_is_redacted():
  """``logger.error(exc)`` passes an object, not a string.

  The secret would otherwise be stringified by the formatter, long after every
  filter has run."""
  record = _record(msg=RuntimeError(f"Max retries exceeded with url: /bot{TOKEN}/"))
  SecretRedactingFilter().filter(record)
  assert TOKEN not in record.getMessage()


def test_a_clean_record_keeps_its_args():
  """Nothing to hide, nothing rewritten — structured handlers still see args."""
  record = _record(msg="closed %s at %s", args=("EURUSD", 1.0912))
  SecretRedactingFilter().filter(record)
  assert record.args == ("EURUSD", 1.0912)
  assert record.msg == "closed %s at %s"


def test_foreign_handlers_get_the_filter():
  """urllib3 and friends log the token-bearing URL on their own loggers.

  A filter on an ancestor logger never sees a propagated record, so the
  handlers are where the protection has to go."""
  foreign = logging.getLogger("urllib3.connectionpool")
  messages: list[str] = []

  class Capture(logging.Handler):
    def emit(self, record):
      messages.append(self.format(record))

  handler = Capture()
  foreign.handlers = [handler]
  foreign.setLevel(logging.DEBUG)
  foreign.propagate = False
  try:
    install_foreign_log_redaction()
    foreign.debug('api.telegram.org:443 "POST /bot%s/sendMessage HTTP/1.1" 200', TOKEN)
    assert messages and TOKEN not in messages[0]
    assert PLACEHOLDER in messages[0]
  finally:
    foreign.handlers = []
    foreign.propagate = True


def test_foreign_redaction_is_not_attached_twice():
  foreign = logging.getLogger("urllib3.connectionpool")
  handler = logging.NullHandler()
  foreign.handlers = [handler]
  try:
    install_foreign_log_redaction()
    install_foreign_log_redaction()
    assert sum(isinstance(f, SecretRedactingFilter) for f in handler.filters) == 1
  finally:
    foreign.handlers = []
