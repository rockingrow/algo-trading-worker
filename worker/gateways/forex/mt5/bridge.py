import os
import subprocess
import time
from typing import Any, Dict, Optional

import MetaTrader5 as mt5

from worker.gateways.forex.mt5.terminal_process import kill_terminal
from worker.logger import get_logger
from worker.utils.logging import build_account_footer

logger = get_logger("worker.gateways.forex.mt5")


class MT5:
  """Wrapper around the MetaTrader5 Python API."""

  def __init__(
    self, server: str, login: int, password: str, path: Optional[str] = None
  ):
    self.server = server
    self.login = login
    self.password = password
    self.path = path
    self.account_name: Optional[str] = None
    # Executable of the terminal the package picked, for a restart when no path
    # is configured. Learned at connect: a hung terminal can no longer tell.
    self._detected_path: Optional[str] = None

  def connect(self) -> bool:
    """Initialize and connect to the MT5 Terminal."""
    try:
      # Explicitly yield the GIL before calling the MT5 C extension.
      # mt5.initialize() on Windows communicates with the terminal via COM/pipes
      # and can hold the GIL, freezing the asyncio event loop.
      time.sleep(0)

      logger.info("Initializing MT5 Connection...")

      # Initialize with credentials and path
      init_args = {
        "login": self.login,
        "password": self.password,
        "server": self.server,
      }
      if self.path:
        init_args["path"] = self.path

      if not mt5.initialize(**init_args):
        logger.warning(f"MT5 initialize() failed, error code: {mt5.last_error()}")
        return False

      # Log in to the account
      authorized = mt5.login(
        login=self.login, password=self.password, server=self.server
      )

      if authorized:
        account_info = mt5.account_info()
        if account_info:
          self.account_name = account_info.name
        self._remember_terminal_path()

        logger.info(
          f"Connected to MT5 Server: {self.server} (Account: {self.login}, Name: {self.account_name})"
        )
        return True
      else:
        logger.error(
          f"MT5 login failed for account {self.login}, error log: {mt5.last_error()}"
        )
        return False

    except Exception as e:
      logger.exception(f"Unexpected error during MT5 connection: {e}")
      return False

  def _remember_terminal_path(self) -> None:
    info = mt5.terminal_info()
    if info is not None and info.path:
      self._detected_path = os.path.join(info.path, "terminal64.exe")

  def get_account_status(self) -> Optional[Dict[str, Any]]:
    """Retrieve account status: Balance, Equity, etc."""
    try:
      account_info = mt5.account_info()
      if account_info is None:
        logger.error(f"Failed to get account info, error code: {mt5.last_error()}")
        return None

      account_dict = account_info._asdict()
      logger.debug(
        f"Account Info - Balance: {account_dict['balance']}, Equity: {account_dict['equity']}"
      )
      return account_dict

    except Exception as e:
      logger.exception(f"Error fetching account status: {e}")
      return None

  def get_account_footer(self) -> str:
    return build_account_footer(
      login=self.login,
      account_name=self.account_name,
      server=self.server,
      status=self.get_account_status(),
    )

  def is_connected(self) -> bool:
    """Return True if the MT5 terminal is currently reachable."""
    try:
      info = mt5.terminal_info()
      return info is not None and info.connected
    except Exception:
      return False

  def reconnect(self, max_attempts: int = 10, delay_seconds: float = 5.0) -> bool:
    """Attempt to reconnect to MT5 with retries.

    Args:
      max_attempts: Maximum number of connection attempts (0 = unlimited).
      delay_seconds: Seconds to wait between each attempt.

    Returns:
      True if reconnected successfully, False if all attempts exhausted.
    """
    attempt = 0
    while max_attempts == 0 or attempt < max_attempts:
      attempt += 1
      logger.info(
        f"MT5 reconnect attempt {attempt}"
        + (f"/{max_attempts}" if max_attempts else "")
        + "..."
      )
      # Yield GIL before each C extension call so the asyncio event loop
      # can continue processing requests (e.g. /health) between retry attempts.
      time.sleep(0)
      try:
        mt5.shutdown()  # Clean up any stale state
      except Exception:
        pass

      if self.connect():
        return True

      logger.warning(
        f"MT5 reconnect attempt {attempt} failed. Retrying in {delay_seconds}s..."
      )
      time.sleep(delay_seconds)

    logger.warning("MT5 reconnection exhausted all attempts.")
    return False

  def restart_terminal(self, startup_wait: float = 15.0) -> bool:
    """Kill our terminal and relaunch it.

    Ours is the one running from ``self.path`` or, with no path configured, the
    one the last connection used. Other terminals on the host are left alone (see
    :mod:`.terminal_process`). Without a usable path nothing is killed: ours could
    neither be told apart from the others nor be started again.

    Returns False, launching nothing, when our terminal could not be killed.
    Returns True if the executable was successfully relaunched (not necessarily
    authenticated yet — caller should follow up with reconnect()).
    """
    path = self.path or self._detected_path
    if not path:
      logger.error(
        "MT5 path not configured — cannot relaunch terminal64.exe automatically."
      )
      return False

    if not os.path.isfile(path):
      logger.error("terminal64.exe not found at path: %s", path)
      return False

    try:
      if not kill_terminal(path):
        # Not running is fine — it may have already crashed.
        logger.warning("No terminal running from %s was killed.", path)
    except Exception as e:
      logger.error("Failed to kill the terminal at %s: %s", path, e)
      return False

    # Let the OS finish cleaning up before we relaunch.
    time.sleep(2.0)

    try:
      subprocess.Popen([path])
      logger.info(
        "terminal64.exe relaunched from %s — waiting %.0fs for startup...",
        path,
        startup_wait,
      )
      time.sleep(startup_wait)
      return True
    except Exception as e:
      logger.error("Failed to relaunch terminal64.exe: %s", e)
      return False

  def shutdown(self):
    """Close the MT5 connection."""
    mt5.shutdown()
    logger.info("MT5 Connection closed.")


# Instantiate a global bridge later or in worker
