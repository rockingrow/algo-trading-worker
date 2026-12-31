"""Guard a local state file against overlapping workers and account changes."""

import os
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def exclusive_file(path: Path):
  """Lock a stable sidecar, so atomic token replacement cannot drop the lock."""
  with path.open("a+b") as stream:
    stream.seek(0)
    try:
      if os.name == "nt":
        import msvcrt

        msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
      else:
        import fcntl

        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
      raise RuntimeError("Worker state is already in use") from None
    yield stream


@contextmanager
def claim_database(database: str, account_id: str, testnet: bool):
  """Bind a modular worker volume to one gateway, environment and account."""
  path = Path(database)
  path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
  identity = f"{account_id}|{testnet}".encode()
  with exclusive_file(path.with_name(path.name + ".owner")) as stream:
    previous = stream.read()
    if previous and previous != identity:
      raise RuntimeError("This database belongs to another account or environment")
    if previous and not path.is_file():
      raise RuntimeError("Worker database missing from an initialized volume")
    if not previous:
      stream.write(identity)
      stream.flush()
      os.fsync(stream.fileno())
    yield
