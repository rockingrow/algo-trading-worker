"""
worker/main.py — Entry point for the Trading Worker process.
"""

from __future__ import annotations

import multiprocessing
import sys

import uvicorn

from worker.app import create_app
from worker.logger import get_logger
from worker.settings import settings

log = get_logger("worker")


app = create_app()


def main() -> None:
  # Required on Windows: use 'spawn' (the default) and protect entry point.
  multiprocessing.freeze_support()

  log.info("Starting Algo Trading Worker v1.0 (market=%s)", settings.market_type.value)
  log.info("API Server -> http://%s:%d", settings.web.host, settings.web.port)
  from worker.gateways.registry import module_for

  log.info("Gateway: %s", module_for(settings.flat_dump()).platform)

  import copy

  from uvicorn.config import LOGGING_CONFIG

  log_config = copy.deepcopy(LOGGING_CONFIG)

  # Ensure the logs directory exists just in case
  import os

  os.makedirs("logs", exist_ok=True)

  log_config["handlers"]["file_default"] = {
    "class": "worker.logger.DailyFileHandler",
    "directory": "logs",
    "mode": "a",
    "encoding": "utf-8",
    "formatter": "default",
  }
  log_config["handlers"]["file_access"] = {
    "class": "worker.logger.DailyFileHandler",
    "directory": "logs",
    "mode": "a",
    "encoding": "utf-8",
    "formatter": "access",
  }

  log_config["loggers"]["uvicorn"]["handlers"].append("file_default")
  log_config["loggers"]["uvicorn.access"]["handlers"].append("file_access")

  reload = "--reload" in sys.argv
  uvicorn.run(
    "worker.main:app" if reload else app,
    reload=reload,
    reload_includes=[
      "*.py",
      ".env",
      "configs/*.toml",
      "configs/props/*.toml",
      "config/account.toml",
    ]
    if reload
    else None,
    host=settings.web.host,
    port=settings.web.port,
    log_level=settings.logging.level.lower(),
    log_config=log_config,
  )


if __name__ == "__main__":
  main()
