"""
worker/schemas/nats_schema.py
─────────────────────────────
What this worker says and hears on NATS, and the subjects that carry it.

``NatsSubjectEnum`` names the *kind* of a message; the rest of the worker only
ever deals with kinds. The subject on the wire also carries the worker's login,
because the broker gives every worker subjects of its own and the server lets it
use no others:

=================  ==========================  ================================
kind               subject                     direction
=================  ==========================  ================================
``SIGNAL``         ``WORKER.<login>.SIGNAL``   in: signals of its strategies
``PRIVATE_ADMIN``  ``WORKER.<login>.ADMIN``    in: directives for this worker
``SYSTEM``         ``WORKER.<login>.SYSTEM``   in: configuration changes
``ADMIN``          ``ADMIN``                   in: directives for every worker
``TRADE``          ``TRADE.<login>``           out: position reports
``HANDSHAKE``      ``WORKER_CONNECTED.<login>``  out: request at every connect
=================  ==========================  ================================

There is no list of strategies here, or anywhere in the worker's settings: the
broker decides which signals a worker is sent.

``NatsSubjectEnum`` mixes in ``str``. That alone is not enough on Python 3.11+,
where ``Enum`` overrides ``__str__``/``__format__`` to print
``NatsSubjectEnum.SYSTEM`` instead of ``SYSTEM``: an f-string would build a
subject nobody publishes on, and nothing would ever report it. The two overrides
below restore ``str``'s behaviour.
"""

from enum import Enum


class NatsSubjectEnum(str, Enum):
  SIGNAL = "SIGNAL"
  ADMIN = "ADMIN"
  PRIVATE_ADMIN = "PRIVATE_ADMIN"
  SYSTEM = "SYSTEM"
  TRADE = "TRADE"
  HANDSHAKE = "WORKER_CONNECTED"

  # See the module docstring: without these, f"{NatsSubjectEnum.TRADE}" is
  # "NatsSubjectEnum.TRADE" on Python 3.11+.
  __str__ = str.__str__
  __format__ = str.__format__


# Last token of ``WORKER.<login>.<token>`` → what the message is.
_PRIVATE_KINDS = {
  "SIGNAL": NatsSubjectEnum.SIGNAL,
  "ADMIN": NatsSubjectEnum.PRIVATE_ADMIN,
  "SYSTEM": NatsSubjectEnum.SYSTEM,
}


def listening_subjects(login: str) -> list[str]:
  """What to subscribe to.

  One wildcard for everything private, not one subscription per kind: messages
  of a single subscription arrive in the order the broker sent them, so the
  magic number of a new strategy is always there before its first signal.
  """
  return [NatsSubjectEnum.ADMIN.value, f"WORKER.{login}.>"]


def kind_of(subject: str) -> NatsSubjectEnum | None:
  """The kind of a received message, or ``None`` for a subject of no known kind."""
  if subject == NatsSubjectEnum.ADMIN.value:
    return NatsSubjectEnum.ADMIN
  return _PRIVATE_KINDS.get(subject.rsplit(".", 1)[-1])


def publishing_subject(kind: NatsSubjectEnum, login: str) -> str:
  """The subject this worker sends *kind* on: ``TRADE`` or ``HANDSHAKE``."""
  return f"{kind.value}.{login}"
