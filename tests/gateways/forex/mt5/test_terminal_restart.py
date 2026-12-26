"""A terminal restart must only touch the terminal that runs from ``MT5_PATH``.

Killing by image name took down every MT5 terminal on the host, other accounts'
included, and started only our own again. No test here can reach a real
terminal: the process functions are faked, or the process has another name.
"""

import os
import shutil
import subprocess
import sys
from types import ModuleType, SimpleNamespace

import pytest

try:  # pragma: no cover - the native extension exists only on Windows
  import MetaTrader5  # noqa: F401
except ModuleNotFoundError:  # pragma: no cover - every non-Windows run
  sys.modules["MetaTrader5"] = ModuleType("MetaTrader5")

from worker.gateways.forex.mt5 import bridge, terminal_process  # noqa: E402


@pytest.fixture
def terminals(tmp_path):
  """Two installations, ours and another account's."""
  paths = []
  for name in ("ours", "other"):
    exe = tmp_path / name / "terminal64.exe"
    exe.parent.mkdir()
    exe.touch()
    paths.append(str(exe))
  return paths


def _fake_run(monkeypatch, *, stdout="", kill_code=0):
  """Fake tasklist/taskkill; return the pids taskkill was asked to kill."""
  killed = []

  def run(args, **kwargs):
    assert kwargs["timeout"]  # the caller holds the session lock
    if args[0] == "tasklist":
      return SimpleNamespace(returncode=0, stdout=stdout, stderr="")
    assert args[:3] == ["taskkill", "/F", "/PID"]  # never /IM
    killed.append(int(args[3]))
    return SimpleNamespace(returncode=kill_code, stdout="", stderr="denied")

  monkeypatch.setattr(terminal_process.subprocess, "run", run)
  return killed


_TWO_ROWS = (
  '"terminal64.exe","11","Console","1","124.560 K"\n'
  '"terminal64.exe","22","Console","1","98.100 K"\n'
)


def test_kills_only_the_terminal_at_the_path(monkeypatch, terminals):
  ours, other = terminals
  killed = _fake_run(monkeypatch, stdout=_TWO_ROWS)
  monkeypatch.setattr(terminal_process, "_executable_path", {11: other, 22: ours}.get)

  assert terminal_process.kill_terminal(ours) == 1
  assert killed == [22]


def test_leaves_a_terminal_whose_path_is_unreadable(monkeypatch, terminals):
  killed = _fake_run(monkeypatch, stdout=_TWO_ROWS)
  monkeypatch.setattr(terminal_process, "_executable_path", lambda pid: None)

  assert terminal_process.kill_terminal(terminals[0]) == 0
  assert killed == []


def test_a_refused_kill_is_reported(monkeypatch, terminals):
  ours, _ = terminals
  _fake_run(monkeypatch, stdout=_TWO_ROWS, kill_code=1)
  monkeypatch.setattr(terminal_process, "_executable_path", {22: ours}.get)

  with pytest.raises(terminal_process.TerminalKillError, match="denied"):
    terminal_process.kill_terminal(ours)


def test_no_running_terminal(monkeypatch, terminals):
  # tasklist answers with a sentence, in the language of the machine.
  killed = _fake_run(monkeypatch, stdout="INFO: No tasks, none, are running.\n")

  assert terminal_process.kill_terminal(terminals[0]) == 0
  assert killed == []


@pytest.mark.skipif(sys.platform != "win32", reason="Windows process API")
def test_real_processes_are_told_apart_by_path(tmp_path):
  source = os.path.join(os.environ["SystemRoot"], "System32", "PING.EXE")
  processes = []
  try:
    for name in ("ours", "other"):
      exe = tmp_path / name / "qte_fake_terminal.exe"
      exe.parent.mkdir()
      shutil.copy(source, exe)
      processes.append(
        subprocess.Popen([str(exe), "-n", "60", "127.0.0.1"], stdout=subprocess.DEVNULL)
      )
    ours, other = processes
    # Slashes and another case, as an operator may write MT5_PATH.
    path = (tmp_path / "ours" / "QTE_fake_terminal.exe").as_posix()

    assert terminal_process.kill_terminal(path) == 1
    ours.wait(timeout=10)
    assert other.poll() is None
  finally:
    for process in processes:
      process.kill()
      process.wait(timeout=10)


# ── MT5.restart_terminal ──────────────────────────────────────────────────── #


@pytest.fixture
def calls(monkeypatch):
  """What restart_terminal killed and launched, in order."""
  seen = []
  monkeypatch.setattr(bridge, "kill_terminal", lambda p: seen.append(("kill", p)) or 1)
  monkeypatch.setattr(
    bridge.subprocess, "Popen", lambda args: seen.append(("launch", args[0]))
  )
  monkeypatch.setattr(bridge.time, "sleep", lambda seconds: None)
  return seen


def _mt5(path):
  return bridge.MT5(server="s", login=1, password="p", path=path)


def test_restart_kills_then_relaunches_the_same_path(calls, terminals):
  ours, _ = terminals
  assert _mt5(ours).restart_terminal() is True
  assert calls == [("kill", ours), ("launch", ours)]


@pytest.mark.parametrize("path", [None, "", "C:/missing/terminal64.exe"])
def test_restart_kills_nothing_without_a_usable_path(calls, path):
  assert _mt5(path).restart_terminal() is False
  assert calls == []


def test_restart_fails_when_our_terminal_survives(monkeypatch, calls, terminals):
  """Launching over a live terminal starts nothing, so it is not a restart."""

  def _refused(path):
    raise terminal_process.TerminalKillError("denied")

  monkeypatch.setattr(bridge, "kill_terminal", _refused)
  assert _mt5(terminals[0]).restart_terminal() is False
  assert calls == []


def _connected(monkeypatch, *, configured, running):
  """A bridge that connected to the terminal at *running*."""
  monkeypatch.setattr(
    bridge,
    "mt5",
    SimpleNamespace(
      initialize=lambda **kwargs: True,
      login=lambda **kwargs: True,
      account_info=lambda: SimpleNamespace(name="acc"),
      terminal_info=lambda: SimpleNamespace(path=os.path.dirname(running)),
    ),
  )
  client = _mt5(configured)
  assert client.connect() is True
  return client


def test_blank_path_restarts_the_terminal_it_was_connected_to(
  monkeypatch, calls, terminals
):
  ours, _ = terminals
  client = _connected(monkeypatch, configured=None, running=ours)
  calls.clear()

  assert client.restart_terminal() is True
  assert calls == [("kill", ours), ("launch", ours)]


def test_configured_path_wins_over_the_detected_one(monkeypatch, calls, terminals):
  ours, other = terminals
  client = _connected(monkeypatch, configured=ours, running=other)

  assert client.restart_terminal() is True
  assert calls == [("kill", ours), ("launch", ours)]
