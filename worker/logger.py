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

  A filter on the *logger* rather than on each handler: it runs once per
  record, and every destination — console, daily file, the Telegram error
  handler — then sees the same redacted text, so a new handler cannot be added
  without the protection.

  The record is rewritten in place, which is why the message is rendered here
  (``args`` are folded in and dropped) and the traceback is pre-formatted into
  ``exc_text``: both are what a formatter would otherwise build later, out of
  reach of any filter. ``exc_info`` is cleared along with it, so no handler can
  re-render the raw traceback from the live exception.
  :func:`~worker.redaction.redact` is idempotent, so a record that passes
  through twice is unharmed.
  """

  def filter(self, record: logging.LogRecord) -> bool:
    if record.args:
      record.msg = record.getMessage()
      record.args = ()
    if isinstance(record.msg, str):
      record.msg = redact(record.msg)
    if record.exc_info and not record.exc_text:
      record.exc_text = logging.Formatter().formatException(record.exc_info)
      record.exc_info = None
    if record.exc_text:
      record.exc_text = redact(record.exc_text)
    return True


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
