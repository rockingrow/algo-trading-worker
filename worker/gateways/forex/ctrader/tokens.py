"""Store one demo OAuth grant atomically outside the read-only config mount."""

import json
import math
import os
import tempfile
import time
from pathlib import Path

from worker.redaction import register_secret


class Tokens:
  def __init__(self, path, account_id):
    self.path = Path(path)
    self.account_id = account_id

  def read(self):
    try:
      data = json.loads(self.path.read_bytes())
      if data["account_id"] != self.account_id:
        raise ValueError
      for key in ("accessToken", "refreshToken"):
        if not isinstance(data[key], str) or not data[key]:
          raise ValueError
        register_secret(data[key])
      data["expires_at"] = float(data["expires_at"])
      if not math.isfinite(data["expires_at"]):
        raise ValueError
      return data
    except (KeyError, OSError, ValueError, TypeError):
      raise ValueError("Missing or invalid demo grant. Run ctrader-auth") from None

  def save(self, response):
    data = {"account_id": self.account_id}
    for key in ("accessToken", "refreshToken"):
      value = response.get(key)
      if not isinstance(value, str) or not value:
        raise ValueError("Missing OAuth credentials")
      register_secret(value)
      data[key] = value
    lifetime = int(response["expiresIn"])
    if lifetime <= 0:
      raise ValueError("Invalid OAuth expiry")
    data["expires_at"] = time.time() + lifetime
    with tempfile.NamedTemporaryFile(
      dir=self.path.parent,
      mode="w",
      encoding="utf-8",
      prefix=self.path.name + ".",
      delete=False,
    ) as tmp:
      json.dump(data, tmp)
      tmp.flush()
      os.fsync(tmp.fileno())
    os.replace(tmp.name, self.path)
    if os.name == "posix":
      fd = os.open(self.path.parent, os.O_RDONLY)
      try:
        os.fsync(fd)
      finally:
        os.close(fd)
    return data

  def lock(self):
    from worker.instance import exclusive_file

    self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    return exclusive_file(self.path.with_name(self.path.name + ".lock"))
