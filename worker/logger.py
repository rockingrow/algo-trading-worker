"""
worker/logger.py — Structured coloured logger.
"""

from __future__ import annotations

import datetime
import logging
import sys
from pathlib import Path

from worker.redaction import redact
from worker.settings import settings

LOGS_DIR = Path("logs")
LOGS_DIR.mkdir(parents=True, exist_ok=True)


class SecretRedactingFilter(logging.Filter):
  """Replace secrets in a record before any handler can write it out.

  Attached to the *logger* for every logger this module builds, so it runs once
  per record and console, daily file and the Telegram error handler all see the
  same redacted text. It is also attached to the *handlers* of loggers this
  module does not build (see :func:`install_foreign_log_redaction`), because a
  filter on an ancestor logger is not applied to a record that merely
  propagates up to it — only a handler's own filters are.

  The record is rewritten in place, which is why the message is rendered here
  (``args`` are folded in and dropped) and the traceback is pre-formatted into
  ``exc_text``: both are what a formatter would otherwise build later, out of
  reach of any filter. ``exc_info`` is cleared along with it, so no handler can
  re-render the raw traceback from the live exception. A record with nothing to
  hide is left exactly as it came, args included, so this costs a structured
  handler nothing. :func:`~worker.redaction.redact` is idempotent, so a record
  that passes through twice — a worker logger whose handler carries the filter
  too — is unharmed.
  """

  def filter(self, record: logging.LogRecord) -> bool:
    # Nothing below may escape. ``Logger.handle`` calls filters *outside* any
    # try/except, so an exception here would surface at the ``logger.*`` call
    # itself — in the signal path, that turns a logging mistake into a failed
    # trade. Rendering a message is exactly where that can happen (a literal
    # ``%`` beside a ``%s`` arg raises), and until this filter existed logging
    # absorbed it in ``Handler.emit`` and carried on.
    try:
      self._redact_message(record)
    except Exception:
      pass
    try:
      self._redact_traceback(record)
    except Exception:
      # Withhold rather than risk emitting an unredacted traceback.
      record.exc_info = None
      record.exc_text = "<traceback withheld: redaction failed>"
    return True

  @staticmethod
  def _redact_message(record: logging.LogRecord) -> None:
    """Scrub the rendered message, whatever ``msg`` happens to be.

    The message is rendered through ``getMessage`` rather than read off
    ``record.msg``, because ``msg`` is not always a string: ``logger.error(exc)``
    passes an exception object, and the secret would then be stringified by the
    formatter long after every filter has run.
    """
    rendered = record.getMessage()
    redacted = redact(rendered)
    if redacted != rendered:
      record.msg = redacted
      record.args = ()

  @staticmethod
  def _redact_traceback(record: logging.LogRecord) -> None:
    """Scrub the traceback, pre-formatting it if a handler has not yet."""
    if record.exc_info and not record.exc_text:
      # Redact before assigning: a half-applied scrub must not be emittable.
      text = redact(logging.Formatter().formatException(record.exc_info))
      record.exc_text = text
      record.exc_info = None
    elif record.exc_text:
      record.exc_text = redact(record.exc_text)


def install_foreign_log_redaction() -> None:
  """Attach the redaction filter to every handler in the process.

  :class:`SecretRedactingFilter` on a worker logger cannot protect a record
  logged by somebody else's logger: ``urllib3.connectionpool`` prints the
  request line — ``"POST /bot<TOKEN>/sendMessage HTTP/1.1"`` — on its own
  logger, and a filter on an ancestor logger (even the root) never sees a
  propagated record. Handler filters do, and the record reaches a handler
  whatever logger it started on, so the handlers are where this belongs.

  Naming the libraries instead would mean chasing their logger names
  (``urllib3`` configures ``urllib3.connectionpool``, ``urllib3.util.retry``, …)
  and missing each new one. Called from :func:`get_logger`, which runs often
  enough to pick up handlers installed later — uvicorn's, for instance, which do
  not exist when this module is imported.
  """
  handlers: list[logging.Handler] = list(logging.getLogger().handlers)
  for existing in list(logging.root.manager.loggerDict.values()):
    if _has_redaction(existing):
      continue  # a worker logger: its own filter already scrubbed the record
    handlers.extend(getattr(existing, "handlers", None) or [])
  for handler in handlers:
    if not _has_redaction(handler):
      handler.addFilter(SecretRedactingFilter())


def _has_redaction(target: object) -> bool:
  """Whether *target* (a logger or a handler) already carries the filter."""
  filters = getattr(target, "filters", None) or []
  return any(isinstance(f, SecretRedactingFilter) for f in filters)


class DailyFileHandler(logging.FileHandler):
  """FileHandler that rotates to a new date-stamped log file at midnight."""

  def __init__(
    self,
    directory: str | Path,
    mode: str = "a",
    encoding: str = "utf-8",
    delay: bool = False,
  ):
    self.directory = Path(directory)
    self.current_date = datetime.datetime.now().strftime("%Y%m%d")
    filename = self.directory / f"{self.current_date}.log"
    super().__init__(filename, mode, encoding, delay)

  def emit(self, record):
    new_date = datetime.datetime.now().strftime("%Y%m%d")
    if new_date != self.current_date:
      self.close()
      self.current_date = new_date
      self.baseFilename = str(self.directory / f"{self.current_date}.log").replace(
        "\\", "/"
      )
      self.stream = self._open()
    super().emit(record)


def get_logger(name: str) -> logging.Logger:
  logger = logging.getLogger(name)

  if not logger.handlers:
    level = getattr(logging, settings.logging.level.upper(), logging.INFO)
    logger.setLevel(level)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(level)

    file_handler = DailyFileHandler(LOGS_DIR, mode="a", encoding="utf-8")
    file_handler.setLevel(level)

    fmt = logging.Formatter(
      fmt="%(asctime)s | %(levelname)-8s | %(process)d | %(name)s | %(message)s",
      datefmt="%Y-%m-%d %H:%M:%S",
    )
    console_handler.setFormatter(fmt)
    file_handler.setFormatter(fmt)

    logger.addFilter(SecretRedactingFilter())
    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    # Prevent records from bubbling up to uvicorn's root handler
    logger.propagate = False

  _maybe_attach_telegram_handler(logger)
  install_foreign_log_redaction()

  return logger


def _maybe_attach_telegram_handler(logger: logging.Logger) -> None:
  """Attach the shared Telegram error handler when enabled in settings.

  Imported lazily to avoid a circular import (``notification_service`` imports
  this module). Skipped while ``notification_service`` is still initializing —
  its own logger is filtered from forwarding anyway."""
  if not (settings.telegram.enabled and settings.telegram.log_errors_enabled):
    return

  from worker.services import notification_service

  handler = getattr(notification_service, "telegram_log_handler", None)
  if handler is None:
    return

  if handler not in logger.handlers:
    logger.addHandler(handler)
