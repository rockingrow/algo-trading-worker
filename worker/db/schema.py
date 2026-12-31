"""
worker/db/schema.py
────────────────────
Schema creation for the worker's SQLite database.

The ``positions`` / ``position_logs`` / ``notifications`` tables are shared by
every gateway (FOREX/MT5 and CRYPTO/CEX), so the columns are deliberately
**gateway-neutral**:

  * ``strategy_code``        INTEGER — broker-side isolation handle (MT5 magic
                             number; ``NULL`` for exchanges that have none).
  * ``gateway_return_code``  INTEGER — broker/exchange numeric status code.
  * ``gateway_message``      TEXT    — raw signal/event JSON kept for audit.
  * ``ref_id``               TEXT    — broker reference for the live order/deal
                             (MT5 ticket, exchange order id). Stored as text so
                             any gateway's id format fits; the repository parses
                             text↔int at the boundary.
  * ``ref_source_id``        TEXT    — the originating position reference (stable
                             across re-ticketing after a partial close).
  * ``market_type``          TEXT    — FOREX / CRYPTO tag.

Table creation uses CREATE TABLE IF NOT EXISTS, so a brand-new column added to
an existing table (e.g. ``signal_id``) won't retrofit onto a DB created before
that change. Those columns get a small ``ALTER TABLE ... ADD COLUMN`` guarded
by a ``PRAGMA table_info`` check in ``_create_tables`` below.

``notification_cycles`` / ``notification_cycle_chats`` back the one-message-per
-trade Telegram notification: a cycle keeps its own timeline and rendered body,
and each chat it addresses keeps the id of the message being edited in place.
They are notification state, not trade state — dropping them loses chat history
formatting, never a position.
"""

from worker.db.connection import _get_conn
from worker.logger import get_logger

logger = get_logger("worker.db.schema")


_POSITIONS_TABLE = """
    CREATE TABLE IF NOT EXISTS positions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ref_source_id TEXT NOT NULL,
        ref_id TEXT NOT NULL,
        signal_id TEXT,
        strategy TEXT NOT NULL,
        symbol TEXT NOT NULL,
        action TEXT NOT NULL,
        volume REAL NOT NULL,
        opened_price REAL NOT NULL,
        closed_price REAL,
        status TEXT NOT NULL DEFAULT 'OPENED',
        gateway_return_code INTEGER,
        comment TEXT,
        gateway_message TEXT,
        strategy_code INTEGER,
        market_type TEXT,
        sync_status TEXT NOT NULL DEFAULT 'PENDING',
        sync_time DATETIME,
        sync_version INTEGER NOT NULL DEFAULT 0,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )
"""

_DAILY_STATS_TABLE = """
    CREATE TABLE IF NOT EXISTS daily_stats (
        account_id TEXT NOT NULL,
        trading_day TEXT NOT NULL,
        currency TEXT NOT NULL,
        reference_balance REAL,
        opened_count INTEGER NOT NULL DEFAULT 0,
        closed_count INTEGER NOT NULL DEFAULT 0,
        exit_count INTEGER NOT NULL DEFAULT 0,
        gross_profit REAL DEFAULT 0,
        gross_loss REAL DEFAULT 0,
        net_pnl REAL DEFAULT 0,
        total_r REAL DEFAULT 0,
        total_loss_pct REAL DEFAULT 0,
        updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(account_id, trading_day)
    )
"""

_POSITION_LOGS_TABLE = """
    CREATE TABLE IF NOT EXISTS position_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        strategy TEXT NOT NULL,
        ref_id TEXT,
        ref_source_id TEXT,
        signal_id TEXT,
        symbol TEXT NOT NULL,
        action TEXT NOT NULL,
        volume REAL,
        price REAL,
        sl REAL,
        tp1 REAL,
        gateway_return_code INTEGER,
        comment TEXT,
        gateway_message TEXT,
        market_type TEXT,
        author TEXT NOT NULL DEFAULT 'broker',
        attempt_outcome TEXT NOT NULL DEFAULT 'EXECUTED',
        timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
    )
"""

_NOTIFICATIONS_TABLE = """
    CREATE TABLE IF NOT EXISTS notifications (
        id              INTEGER  PRIMARY KEY AUTOINCREMENT,
        platform        TEXT     NOT NULL,
        channel         TEXT     NOT NULL,
        category        TEXT,
        message_text    TEXT     NOT NULL,
        mode            TEXT     NOT NULL DEFAULT 'VERBOSE',
        attempts        INTEGER  NOT NULL DEFAULT 0,
        max_attempts    INTEGER  NOT NULL DEFAULT 5,
        last_error      TEXT,
        next_attempt_at DATETIME,
        created_at      DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at      DATETIME DEFAULT CURRENT_TIMESTAMP
    )
"""

_NOTIFICATIONS_INDEX = """
    CREATE INDEX IF NOT EXISTS idx_notifications_pending
        ON notifications (next_attempt_at, id)
"""

# ── Signal-cycle notifications ─────────────────────────────────────────────
#
# One row per trade cycle (the broker's ``signal_uxid``), holding the whole
# timeline plus the body last rendered from it. ``revision`` is bumped on every
# recorded action; each chat row remembers the highest revision it has been
# shown, which is what lets a slow edit never overwrite a newer body with an
# older one.
_NOTIFICATION_CYCLES_TABLE = """
    CREATE TABLE IF NOT EXISTS notification_cycles (
        id            INTEGER  PRIMARY KEY AUTOINCREMENT,
        signal_uxid   TEXT     NOT NULL,
        strategy      TEXT     NOT NULL,
        symbol        TEXT     NOT NULL,
        status        TEXT,
        events        TEXT     NOT NULL DEFAULT '[]',
        message_text  TEXT,
        revision      INTEGER  NOT NULL DEFAULT 0,
        created_at    DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at    DATETIME DEFAULT CURRENT_TIMESTAMP
    )
"""

# The cycle key. ``strategy`` is part of it because two strategies may trade the
# same instrument, and a uxid is only unique within the strategy that minted it.
_NOTIFICATION_CYCLES_KEY_INDEX = """
    CREATE UNIQUE INDEX IF NOT EXISTS uidx_notification_cycles_key
        ON notification_cycles (strategy, signal_uxid)
"""

# One row per (cycle, chat): a cycle addressed to several channel chats owns a
# separate Telegram message in each, so the message id — and the retry
# bookkeeping around editing it — is per chat, not per cycle.
_NOTIFICATION_CYCLE_CHATS_TABLE = """
    CREATE TABLE IF NOT EXISTS notification_cycle_chats (
        id                 INTEGER  PRIMARY KEY AUTOINCREMENT,
        cycle_id           INTEGER  NOT NULL,
        chat_id            TEXT     NOT NULL,
        message_id         TEXT,
        delivered_revision INTEGER  NOT NULL DEFAULT 0,
        attempts           INTEGER  NOT NULL DEFAULT 0,
        max_attempts       INTEGER  NOT NULL DEFAULT 5,
        last_error         TEXT,
        next_attempt_at    DATETIME,
        created_at         DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at         DATETIME DEFAULT CURRENT_TIMESTAMP
    )
"""

_NOTIFICATION_CYCLE_CHATS_KEY_INDEX = """
    CREATE UNIQUE INDEX IF NOT EXISTS uidx_notification_cycle_chats_key
        ON notification_cycle_chats (cycle_id, chat_id)
"""

# Drives the dispatcher's poll: undelivered chats, oldest first.
_NOTIFICATION_CYCLE_CHATS_PENDING_INDEX = """
    CREATE INDEX IF NOT EXISTS idx_notification_cycle_chats_pending
        ON notification_cycle_chats (delivered_revision, next_attempt_at, id)
"""

# At most one active (OPENED/TP1) position per (strategy, symbol). Shared by both
# markets — a crypto exchange in one-way mode also holds a single net position
# per symbol, so the same invariant applies.
# At most one active position per (strategy, symbol, signal_uxid) — the
# composite key a tracked position is addressed by. ``signal_uxid`` joined the
# key when FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL made several signals of one
# strategy able to hold the same symbol at once; ``COALESCE(signal_uxid, '')``
# folds every uxid-less row onto one key so a payload that carries no uxid
# still gets the original one-active-per-(strategy, symbol) guarantee (a plain
# column would let NULLs stack, since SQLite treats NULLs as distinct in a
# UNIQUE index).
#
# With the toggle OFF nothing changes in practice: the signal handler still
# replaces this strategy's existing position on the symbol whatever uxid it
# carries, so a second active row never reaches the index.
_ONE_ACTIVE_INDEX = """
    CREATE UNIQUE INDEX IF NOT EXISTS uidx_positions_one_active_per_signal
        ON positions (strategy, symbol, COALESCE(signal_uxid, ''))
        WHERE status = 'OPENED' OR status = 'TP1'
"""

# The pre-signal_uxid form of the index above. It is dropped before the new one
# is created so an existing database upgrades in place — left behind it would
# keep rejecting the second signal on a symbol that the new key allows.
_DROP_LEGACY_ONE_ACTIVE_INDEX = """
    DROP INDEX IF EXISTS uidx_positions_one_active_per_strategy_symbol
"""

# Fast dedup lookup for both the live signal path and the ACK replay: each
# incoming signal_id is checked against position_logs, where the row is written
# *before* the broker is called. The audit log is the single source of truth
# here — positions may or may not exist for a given signal_id (rejections have
# no OPENED row), while position_logs always does, and it survives a restart,
# which an in-process cache does not.
#
# The query filters on attempt_outcome, so the index stays covering for
# ``signal_id`` and SQLite reads the handful of matching rows to test it: a
# FAILED attempt is replayable, while EXECUTED (done) and ATTEMPTING (outcome
# never settled) both block a second send.
_POSITION_LOGS_SIGNAL_ID_INDEX = """
    CREATE INDEX IF NOT EXISTS idx_position_logs_signal_id
        ON position_logs (signal_id)
        WHERE signal_id IS NOT NULL
"""

# Exit signals whose position is still open: written before the broker is called
# and deleted once settled, so an exit survives a platform that is offline and a
# worker that restarts. ``position_id`` is ``positions.id``, not a broker ticket:
# it names one row for good, which is what keeps a late exit away from a position
# opened after it. ``attempts`` is raised before each send, so it also counts a
# send the worker died in.
_PENDING_EXITS_TABLE = """
    CREATE TABLE IF NOT EXISTS pending_exits (
        id              INTEGER  PRIMARY KEY AUTOINCREMENT,
        position_id     INTEGER  NOT NULL,
        market_type     TEXT     NOT NULL,
        signal_id       TEXT,
        signal          TEXT     NOT NULL,
        attempts        INTEGER  NOT NULL DEFAULT 0,
        next_attempt_at DATETIME,
        waiting_reason  TEXT,
        created_at      DATETIME DEFAULT CURRENT_TIMESTAMP
    )
"""

# One row per signal, however often it is delivered. SQLite keeps NULLs distinct,
# so signals without an id do not collide.
_PENDING_EXITS_SIGNAL_INDEX = """
    CREATE UNIQUE INDEX IF NOT EXISTS uidx_pending_exits_signal
        ON pending_exits (market_type, signal_id)
"""

# positions / position_logs gained ``signal_id`` and later ``signal_uxid`` after
# these tables first shipped, so a database created before either change has the
# tables but not the columns. ``positions.sync_version`` came later still: the
# counter every state change bumps, which the CDC compares before marking a row
# published (``updated_at`` has one-second resolution, so a change landing in the
# same second as the CDC's read used to be marked published unseen).
# ``position_logs.attempt_outcome`` is the newest: the signal path writes its
# audit row *before* it calls the broker, so the row is the durable record that
# an attempt exists at all, and this column says how it ended. It defaults to
# ``EXECUTED`` so every row written before this change — and every writer that
# records an event after the fact (reconcile closes, terminal closes, manual
# imports, ADMIN flat) — keeps the original "a logged signal is not replayed"
# behaviour untouched.
# CREATE TABLE IF NOT EXISTS won't retrofit any of them, and
# the index above requires position_logs.signal_id to exist — add the missing
# columns first, skipping the ones a from-scratch DB already got out of
# _POSITIONS_TABLE / _POSITION_LOGS_TABLE.
_RETROFIT_COLUMNS = (
  ("positions", "signal_id", "TEXT"),
  ("positions", "signal_uxid", "TEXT"),
  ("position_logs", "signal_id", "TEXT"),
  ("position_logs", "signal_uxid", "TEXT"),
  ("positions", "sync_version", "INTEGER NOT NULL DEFAULT 0"),
  # Entry size relative to the signal's own; NULL (an older row) reads as 1.
  ("positions", "quantity_scale", "REAL"),
  # The TP1 update overwrites gateway_message. Keep the original execution
  # terms separately so a later exit can still report its share of R.
  ("positions", "initial_sl", "REAL"),
  ("positions", "sizing_base", "REAL"),
  ("position_logs", "attempt_outcome", "TEXT NOT NULL DEFAULT 'EXECUTED'"),
)


def _ensure_column(conn, table: str, column: str, column_type: str) -> None:
  columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
  if column not in columns:
    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {column_type}")


def _ensure_retrofit_columns(conn) -> None:
  for table, column, column_type in _RETROFIT_COLUMNS:
    _ensure_column(conn, table, column, column_type)


def _create_tables(conn) -> None:
  conn.execute(_POSITIONS_TABLE)
  conn.execute(_DAILY_STATS_TABLE)
  conn.execute(_POSITION_LOGS_TABLE)
  conn.execute(_NOTIFICATIONS_TABLE)
  conn.execute(_NOTIFICATIONS_INDEX)
  conn.execute(_NOTIFICATION_CYCLES_TABLE)
  conn.execute(_NOTIFICATION_CYCLES_KEY_INDEX)
  conn.execute(_NOTIFICATION_CYCLE_CHATS_TABLE)
  conn.execute(_NOTIFICATION_CYCLE_CHATS_KEY_INDEX)
  conn.execute(_NOTIFICATION_CYCLE_CHATS_PENDING_INDEX)
  conn.execute(_PENDING_EXITS_TABLE)
  conn.execute(_PENDING_EXITS_SIGNAL_INDEX)
  _ensure_retrofit_columns(conn)
  conn.execute(_DROP_LEGACY_ONE_ACTIVE_INDEX)
  conn.execute(_ONE_ACTIVE_INDEX)
  conn.execute(_POSITION_LOGS_SIGNAL_ID_INDEX)


def db_init():
  try:
    conn = _get_conn()
    conn.execute("PRAGMA journal_mode=WAL")
    _create_tables(conn)
    conn.commit()
    conn.close()
    logger.info("Database initialized successfully.")
  except Exception as e:
    logger.exception(f"Database initialization failed: {e}")
