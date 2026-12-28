"""Find and kill the MT5 terminal that runs from one executable path.

A host can run several terminals: one per trading account, plus other services'
data terminals. All share the image name ``terminal64.exe``, so killing by name
takes them all down. This module kills by process id, and only the processes
whose executable is the configured one.

A process whose path cannot be read is left alone and logged: it may belong to
another account, and killing that one is silent damage.
Two workers that share one installation still share its terminal; only separate
installations are told apart.

Windows only, like MetaTrader 5 itself. The path is read with the least access
right Windows offers, which also works on a terminal started as administrator.
"""

import csv
import ctypes
import os
import subprocess
from typing import List, Optional

from worker.logger import get_logger

logger = get_logger("worker.gateways.forex.mt5")

_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_MAX_PATH_CHARS = 32768
# The caller holds the MT5 session lock, so a stuck system tool must not hang it.
_COMMAND_TIMEOUT = 15.0  # seconds


class TerminalKillError(RuntimeError):
  """Our terminal is running and could not be killed."""


def kill_terminal(path: str) -> int:
  """Force-kill every process running from *path*; return how many were killed.

  Raises :class:`TerminalKillError` when one of them survives, and whatever
  ``subprocess`` raises when Windows cannot list the processes.
  """
  image_name = os.path.basename(path)
  killed = 0
  for pid in _pids_by_image_name(image_name):
    executable = _executable_path(pid)
    if executable is None:
      logger.warning(
        "%s (pid %d) left running: its path cannot be read.", image_name, pid
      )
      continue
    if not _is_same_file(executable, path):
      logger.info("%s (pid %d) left running: not ours.", image_name, pid)
      continue
    result = subprocess.run(
      ["taskkill", "/F", "/PID", str(pid)],
      capture_output=True,
      text=True,
      timeout=_COMMAND_TIMEOUT,
    )
    if result.returncode != 0:
      reason = (result.stderr or result.stdout).strip()
      raise TerminalKillError(f"{image_name} (pid {pid}) was not killed: {reason}")
    killed += 1
    logger.info("%s (pid %d) killed.", image_name, pid)
  return killed


def _pids_by_image_name(image_name: str) -> List[int]:
  result = subprocess.run(
    ["tasklist", "/FI", f"IMAGENAME eq {image_name}", "/FO", "CSV", "/NH"],
    capture_output=True,
    text=True,
    timeout=_COMMAND_TIMEOUT,
    check=True,
  )
  # With no match tasklist prints a localized sentence instead of rows, so only
  # lines that start with the image name count.
  return [
    int(row[1])
    for row in csv.reader(result.stdout.splitlines())
    if len(row) > 1 and row[0].lower() == image_name.lower()
  ]


def _executable_path(pid: int) -> Optional[str]:
  """Full path of the process's executable, or ``None`` when it is not readable."""
  from ctypes import wintypes

  kernel32 = ctypes.WinDLL("kernel32")
  # Declared explicitly: ctypes would otherwise truncate a 64-bit handle to int.
  kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
  kernel32.OpenProcess.restype = wintypes.HANDLE
  kernel32.QueryFullProcessImageNameW.argtypes = [
    wintypes.HANDLE,
    wintypes.DWORD,
    wintypes.LPWSTR,
    ctypes.POINTER(wintypes.DWORD),
  ]
  kernel32.CloseHandle.argtypes = [wintypes.HANDLE]

  handle = kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
  if not handle:
    return None
  try:
    buffer = ctypes.create_unicode_buffer(_MAX_PATH_CHARS)
    size = wintypes.DWORD(_MAX_PATH_CHARS)
    if not kernel32.QueryFullProcessImageNameW(handle, 0, buffer, ctypes.byref(size)):
      return None
    return buffer.value
  finally:
    kernel32.CloseHandle(handle)


def _is_same_file(left: str, right: str) -> bool:
  # samefile rather than a string comparison: MT5_PATH may use slashes, another
  # case, a short 8.3 name or a junction.
  try:
    return os.path.samefile(left, right)
  except OSError:
    return False
