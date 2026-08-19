"""The index: schema, the cursor counter, and the queries that serve it.

`index.db` is **derived state**. The Maildir is the record; this file is a cache with a
rebuild button (`email-tracker reindex`). Every ordering decision below follows from that:
the filesystem is written first and the database second, and anything that cannot be
reconstructed from disk does not live here (tags live in `annotations.db`, which `reindex`
never touches).

Raw `sqlite3`, no ORM, schema as a SQL string with its reasoning in comments, and
migrations as `CREATE TABLE IF NOT EXISTS` plus an additive `_ADDED_COLUMNS` list — the
same shape as `jobtracker/store.py`, so a newer image upgrades the file in place and an
older one ignores what it does not know.
"""

from __future__ import annotations

import secrets
import sqlite3
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Iterator, Optional

SCHEMA_VERSION = "2"

# Tombstones are retained indefinitely by default. They are a few hundred bytes each,
# which is noise at mailbox scale, and with no consumer registry there is no safe way to
# garbage-collect by "the oldest cursor anyone still holds". `tombstone_floor` exists so
# that if a retention policy is ever turned on, a consumer older than it gets a 409
# rather than a silently short answer.
DEFAULT_TOMBSTONE_FLOOR = 0

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS folders (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT NOT NULL UNIQUE,
    rel_path      TEXT NOT NULL UNIQUE,
    first_seen_at TEXT NOT NULL,
    last_scan_at  TEXT,
    -- 0 means the last scan of this folder did not complete cleanly. The deletion sweep
    -- reads this: absence may only be concluded from a scan that finished.
    last_scan_ok  INTEGER NOT NULL DEFAULT 0,
    last_scan_id  INTEGER NOT NULL DEFAULT 0,
    uidvalidity   TEXT NOT NULL DEFAULT '',
    message_count INTEGER NOT NULL DEFAULT 0,
    unseen_count  INTEGER NOT NULL DEFAULT 0
);

-- One row per LOGICAL message. A message that exists in two folders (moved, or Sent plus
-- a self-Bcc) is one row here and two in message_files. That two-level split is what lets
-- a UIDVALIDITY reset -- which makes mbsync re-download a folder with entirely new
-- filenames -- churn the file rows while these survive.
CREATE TABLE IF NOT EXISTS messages (
    -- Internal, and the FTS rowid. AUTOINCREMENT so a deleted mid is never reused: FTS5
    -- external content keyed on a reused rowid returns the wrong message, months later.
    mid            INTEGER PRIMARY KEY AUTOINCREMENT,
    -- The PUBLIC id: Message-ID, else synth:<sha256[:16]>. See parse.public_id.
    id             TEXT NOT NULL UNIQUE,
    message_id_hdr TEXT NOT NULL DEFAULT '',
    synthetic      INTEGER NOT NULL DEFAULT 0,

    from_addr      TEXT NOT NULL DEFAULT '',
    from_name      TEXT NOT NULL DEFAULT '',
    to_json        TEXT NOT NULL DEFAULT '[]',
    cc_json        TEXT NOT NULL DEFAULT '[]',
    reply_to       TEXT NOT NULL DEFAULT '',
    subject        TEXT NOT NULL DEFAULT '',
    list_id        TEXT NOT NULL DEFAULT '',
    is_own_outbound INTEGER NOT NULL DEFAULT 0,

    -- The raw Date header. NOTHING may sort on it: Date headers arrive in a dozen
    -- timezone spellings and collate wrongly as text. sent_ts is the only sortable one,
    -- and NULL there means unparseable -- admitted anyway, sorted last, never dropped.
    sent_at        TEXT NOT NULL DEFAULT '',
    sent_on        TEXT,
    sent_ts        INTEGER,
    -- File mtime, which is IMAP INTERNALDATE when mbsync runs with CopyArrivalDate. That
    -- also means it is NOT "when we learned about this message", so it can never be a
    -- change-detection cursor.
    internal_ts    INTEGER,

    in_reply_to     TEXT NOT NULL DEFAULT '',
    references_json TEXT NOT NULL DEFAULT '[]',
    thread_id       TEXT,

    size_bytes      INTEGER NOT NULL DEFAULT 0,
    has_attachments INTEGER NOT NULL DEFAULT 0,
    body_text       TEXT NOT NULL DEFAULT '',
    body_html       TEXT NOT NULL DEFAULT '',
    body_truncated  INTEGER NOT NULL DEFAULT 0,

    -- Non-NULL means indexed but not understood. The row still exists, still gets a
    -- cursor, still appears in /v1/messages. Skipping it silently would turn a
    -- quarantined file into "no new mail".
    parse_error    TEXT,

    state          TEXT NOT NULL DEFAULT 'present',   -- present | deleted
    deleted_at     TEXT,
    deleted_reason TEXT,

    first_indexed_at  TEXT NOT NULL,
    first_indexed_seq INTEGER NOT NULL,
    updated_at        TEXT NOT NULL,

    -- THE CURSOR. Allocated from meta.cursor_seq inside the committing transaction.
    -- UNIQUE is load-bearing: `WHERE cursor_seq > ? ORDER BY cursor_seq LIMIT n` skips
    -- rows on a tie, silently and only under load.
    cursor_seq     INTEGER NOT NULL,

    -- Hash over everything a consumer can observe. Equal means the scan writes NOTHING
    -- and does not bump the cursor. Without it, a 5-minute sync re-delivers the whole
    -- mailbox 288 times a day.
    state_hash     TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_cursor ON messages(cursor_seq);
CREATE INDEX IF NOT EXISTS idx_messages_sent   ON messages(sent_ts DESC);
CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id);
CREATE INDEX IF NOT EXISTS idx_messages_from   ON messages(from_addr);
CREATE INDEX IF NOT EXISTS idx_messages_state  ON messages(state);

-- One row per PHYSICAL Maildir file.
CREATE TABLE IF NOT EXISTS message_files (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    mid       INTEGER NOT NULL REFERENCES messages(mid) ON DELETE CASCADE,
    folder_id INTEGER NOT NULL REFERENCES folders(id),
    subdir    TEXT NOT NULL,
    -- Filename up to ':'. Stable across flag changes, which rewrite only the suffix.
    uniq      TEXT NOT NULL,
    filename  TEXT NOT NULL,
    flags     TEXT NOT NULL DEFAULT '',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    mtime_ns   INTEGER NOT NULL DEFAULT 0,
    inode      INTEGER,
    content_sha256 TEXT NOT NULL DEFAULT '',

    first_seen_at  TEXT NOT NULL,
    -- Generation counter for the deletion sweep. A file not touched by a CLEAN scan of
    -- its folder is a candidate for a tombstone -- after a second consecutive clean scan
    -- also misses it, never on the first.
    last_seen_scan INTEGER NOT NULL DEFAULT 0,
    missing_since_scan INTEGER,
    deleted_at     TEXT,
    UNIQUE (folder_id, uniq)
);
CREATE INDEX IF NOT EXISTS idx_files_mid   ON message_files(mid);
CREATE INDEX IF NOT EXISTS idx_files_sweep ON message_files(folder_id, last_seen_scan);

-- Metadata only. The bytes stay in the Maildir file and are served on demand, so nothing
-- is stored twice and the index stays rebuildable.
CREATE TABLE IF NOT EXISTS attachments (
    mid          INTEGER NOT NULL REFERENCES messages(mid) ON DELETE CASCADE,
    part_path    TEXT NOT NULL,
    filename     TEXT NOT NULL DEFAULT '',
    content_type TEXT NOT NULL DEFAULT '',
    charset      TEXT NOT NULL DEFAULT '',
    content_id   TEXT NOT NULL DEFAULT '',
    disposition  TEXT NOT NULL DEFAULT '',
    size_bytes   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (mid, part_path)
) WITHOUT ROWID;

-- Sender and recipient addresses, split out so a query can filter on one exactly.
--
-- Derived from to_json/cc_json and rebuilt on every upsert, because those columns hold a
-- JSON array that no index can reach into. Matching a recipient there means a LIKE that
-- cannot be anchored at the end -- the JSON continues past the address -- so
-- `to_json LIKE '%@amazon.com%'` also matches `buyer@amazon.com.evil.tld`. That is a
-- filter which returns plausible, non-empty, wrong answers: the worst kind. An exact
-- match on a split-out column cannot do it.
CREATE TABLE IF NOT EXISTS message_addresses (
    mid    INTEGER NOT NULL REFERENCES messages(mid) ON DELETE CASCADE,
    role   TEXT NOT NULL,          -- from | to | cc | bcc | reply_to
    addr   TEXT NOT NULL,          -- already lowercased by parse.py
    domain TEXT NOT NULL,          -- everything after the last '@'; '' is not inserted
    PRIMARY KEY (mid, role, addr)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_addr_addr   ON message_addresses(addr, mid);
CREATE INDEX IF NOT EXISTS idx_addr_domain ON message_addresses(domain, mid);

-- A write that has been accepted by the mail server but is not yet visible in the local
-- Maildir, because only mbsync brings changes back down. Until the next sync confirms it,
-- responses overlay the intent onto the reported flags and say flags_pending -- which is
-- honest in both directions: the change really happened, and this copy has not caught up.
--
-- A write the server later reverts (a read-only mailbox, a message expunged elsewhere)
-- is marked reverted rather than quietly forgotten, and surfaces in /v1/status.
CREATE TABLE IF NOT EXISTS pending_writes (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    mid          INTEGER NOT NULL REFERENCES messages(mid) ON DELETE CASCADE,
    folder       TEXT NOT NULL,
    kind         TEXT NOT NULL,          -- flags | move
    add_flags    TEXT NOT NULL DEFAULT '',
    remove_flags TEXT NOT NULL DEFAULT '',
    destination  TEXT NOT NULL DEFAULT '',
    client       TEXT NOT NULL DEFAULT '',
    requested_at TEXT NOT NULL,
    requested_scan INTEGER NOT NULL DEFAULT 0,
    confirmed_at TEXT,
    reverted_at  TEXT
);
CREATE INDEX IF NOT EXISTS idx_pending_open ON pending_writes(mid)
    WHERE confirmed_at IS NULL AND reverted_at IS NULL;

-- The classification WORK QUEUE. Derived, and therefore here rather than in the label
-- store: it can be rebuilt by asking which messages have no judgement, or a judgement from
-- an older ruleset. The judgements themselves are not derived and live in annotations.db.
--
-- A row exists for every message from the moment it is indexed, and that is the point. A
-- message with NO row would be indistinguishable from one classified as nothing, which is
-- failure-as-absence in the one subsystem here whose answers are probabilistic.
CREATE TABLE IF NOT EXISTS classifications (
    mid             INTEGER PRIMARY KEY REFERENCES messages(mid) ON DELETE CASCADE,
    email_id        TEXT NOT NULL,
    -- pending    : indexed, not yet decided. NOT "has no labels".
    -- settled    : a deterministic rule was final; the model was deliberately not asked.
    -- classified : the model answered.
    -- rules_only : no model is configured here. Terminal and honest, and it flips back to
    --              pending if one is configured later.
    -- failed     : the model was tried and kept failing. Still visible, still re-runnable,
    --              counted in /v1/status -- never quietly dropped.
    -- skipped    : a tombstone, or something that was never mail.
    status          TEXT NOT NULL DEFAULT 'pending',
    ruleset_version INTEGER NOT NULL DEFAULT 0,
    model           TEXT NOT NULL DEFAULT '',
    prompt_version  TEXT NOT NULL DEFAULT '',
    -- sha256 of exactly the text sent to the model. A flag change does not move it, so
    -- flagging a message must not cost a GPU call; a body change does move it.
    input_hash      TEXT NOT NULL DEFAULT '',
    attempts        INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    next_attempt_at TEXT,
    enqueued_at     TEXT NOT NULL,
    decided_at      TEXT
);
CREATE INDEX IF NOT EXISTS idx_classifications_queue
    ON classifications(status, next_attempt_at);

-- The event log of record. Every row is appended in the SAME transaction that allocated
-- the cursor number it carries, which makes "an event exists for a change that rolled
-- back" unrepresentable rather than merely unlikely.
--
-- An OUTBOX, not a queue: `id` is a dense monotonic offset, subscribers hold a position in
-- it, and nothing is deleted on delivery. A broker added later reads this same table with
-- the same offsets, which is what makes it a swap rather than a migration.
CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    -- Public and derived: sha256(epoch:cursor_seq:type). A consumer that receives the same
    -- change over a webhook AND over the poll can tell it is one change, not two.
    event_id     TEXT NOT NULL UNIQUE,
    type         TEXT NOT NULL,   -- email.received | email.updated | email.classified
    occurred_at  TEXT NOT NULL,
    cursor_seq   INTEGER NOT NULL,
    mid          INTEGER NOT NULL REFERENCES messages(mid) ON DELETE CASCADE,
    email_id     TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_events_mid  ON events(mid, id);
CREATE INDEX IF NOT EXISTS idx_events_type ON events(type, id);

-- One row per configured subscriber. The NAME is the join key to clients.json: the
-- endpoint is CONFIGURATION and lives in the file, the offset is STATE and lives here --
-- so editing a URL does not reset a position and a restart does not replay a day of mail.
CREATE TABLE IF NOT EXISTS subscriptions (
    name              TEXT PRIMARY KEY,
    -- Where a new subscriber started. Recorded so "everything before this was never
    -- offered to you" is a stated fact rather than a silent gap.
    started_at_event  INTEGER NOT NULL DEFAULT 0,
    last_event_id     INTEGER NOT NULL DEFAULT 0,
    last_attempt_at   TEXT,
    last_success_at   TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    next_attempt_at   TEXT,
    last_error        TEXT,
    created_at        TEXT NOT NULL
);

-- An event a subscriber will never receive. Only ever a PERMANENT failure -- a 4xx, or a
-- redirect. A transient failure blocks the stream and retries instead, because dropping a
-- mail notification to keep a queue moving is the wrong trade in this service.
CREATE TABLE IF NOT EXISTS dead_letters (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    subscriber TEXT NOT NULL,
    event_id   INTEGER NOT NULL,
    failed_at  TEXT NOT NULL,
    attempts   INTEGER NOT NULL,
    status     INTEGER,
    last_error TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dead_sub ON dead_letters(subscriber, id);

CREATE TABLE IF NOT EXISTS sync_runs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    trigger      TEXT NOT NULL,
    started_at   TEXT NOT NULL,
    finished_at  TEXT,
    mbsync_exit  INTEGER,
    mbsync_ms    INTEGER,
    mbsync_error TEXT,
    scan_id      INTEGER,
    scan_ok      INTEGER NOT NULL DEFAULT 0,
    files_seen   INTEGER NOT NULL DEFAULT 0,
    created      INTEGER NOT NULL DEFAULT 0,
    updated      INTEGER NOT NULL DEFAULT 0,
    deleted      INTEGER NOT NULL DEFAULT 0,
    parse_failures INTEGER NOT NULL DEFAULT 0,
    read_errors  INTEGER NOT NULL DEFAULT 0,
    outcome      TEXT NOT NULL DEFAULT 'running'
);
CREATE INDEX IF NOT EXISTS idx_sync_runs_started ON sync_runs(started_at DESC);

-- Contentless, with contentless_delete so a row can be replaced when a message changes.
-- External-content FTS was the other option and is rejected on purpose: its 'delete'
-- command requires the OLD column values, so an update has to delete before the source
-- row changes. Getting that order wrong does not raise -- it corrupts the index, and the
-- symptom months later is a search returning a message whose subject changed long ago.
-- Contentless costs the built-in snippet(), which the API does not use: snippets are cut
-- from messages.body_text so their length is ours to choose.
CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    subject, from_text, to_text, body,
    content='',
    contentless_delete=1,
    tokenize='unicode61 remove_diacritics 2'
);
"""

# Additive only. Same convention as jobtracker/store.py: a newer image upgrades index.db
# in place, an older one ignores columns it does not know.
#
# The auth-result columns are NULLABLE with no default on purpose. NULL means the receiving
# server asserted nothing; 'fail' means it checked and the check failed. A NOT NULL DEFAULT
# would erase that distinction for every row that predates this migration, and the symptom
# would be a mailbox where most historical mail looks forged.
_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("messages", "bcc_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("messages", "return_path", "TEXT NOT NULL DEFAULT ''"),
    ("messages", "delivered_to", "TEXT NOT NULL DEFAULT ''"),
    ("messages", "auto_submitted", "TEXT NOT NULL DEFAULT ''"),
    ("messages", "precedence", "TEXT NOT NULL DEFAULT ''"),
    ("messages", "list_unsubscribe", "TEXT NOT NULL DEFAULT ''"),
    ("messages", "dkim", "TEXT"),
    ("messages", "spf", "TEXT"),
    ("messages", "dmarc", "TEXT"),
    ("messages", "sent_tz_offset", "INTEGER"),
    # A PROJECTION of annotations.db, kept separate from state_hash rather than folded
    # into it. If the label store is ever unreadable, one combined hash would compute
    # differently for every message in the mailbox and re-deliver all of it; two hashes
    # make "annotation state unknown" a skip instead.
    ("messages", "annotation_hash", "TEXT NOT NULL DEFAULT ''"),
)


class StoreError(Exception):
    pass


class BadCursor(StoreError):
    """The token is not a cursor at all. 400."""


class CursorEpochMismatch(StoreError):
    """The index was rebuilt under the consumer's feet. 409, never an empty 200 --
    an empty 200 here is total data loss that looks exactly like a quiet mailbox."""


class CursorTooOld(StoreError):
    """The consumer is behind the tombstone floor and can no longer be told what it
    missed. 409, for the same reason."""


class CursorAhead(StoreError):
    """`since` is past anything this index has issued. Happens when index.db is restored
    from a backup: the counter goes backwards and the consumer's position is now in the
    future. Loud 409, not silence forever."""


@dataclass(frozen=True)
class Cursor:
    epoch: str
    seq: int

    def __str__(self) -> str:
        return f"{self.epoch}.{self.seq}"


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def plus_seconds(seconds: int) -> str:
    """An ISO instant `seconds` from now, for scheduling a retry.

    Persisted rather than kept in memory so a restart does not hammer a router that is
    already struggling — the backoff has to survive the process that computed it.
    """
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def _open(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")   # index.db is rebuildable
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def connect(db_path: Path) -> sqlite3.Connection:
    """Open (creating if needed) and bring the schema up to date.

    This is the WRITER's connection. There is exactly one of them, held by the sync
    worker, and it is what makes the cursor's ordering guarantee hold: SQLite serializes
    write transactions, so a sequence number that is visible to a reader has every lower
    number committed behind it.
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = _open(db_path)
    conn.executescript(_SCHEMA)
    _apply_column_migrations(conn)
    _seed_meta(conn)
    # Seeded once by _seed_meta and then left behind by every subsequent upgrade, which
    # made the recorded version a claim about the file's birth rather than its shape.
    # Written after the migrations so it describes what is actually there.
    meta_set(conn, "schema_version", SCHEMA_VERSION)
    return conn


_readers = threading.local()

ANN = "ann"
_ATTACHED: set[int] = set()


def _deny_annotation_writes(action, arg1, arg2, db_name, trigger):
    """An authorizer that makes "readers do not write labels" a mechanism, not a comment.

    The label store is ATTACHed to every reader so a single query can filter on it. That
    also makes it writable through `ann.` by anyone who forgets, from a connection with no
    transaction discipline and no annotation log. Ten lines here removes the possibility
    rather than documenting it -- the same taste as the byte-for-byte snapshot that proves
    maildirfs never writes.
    """
    if db_name == ANN and action in (
        sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE,
        sqlite3.SQLITE_DROP_TABLE, sqlite3.SQLITE_DROP_INDEX,
        sqlite3.SQLITE_CREATE_TABLE, sqlite3.SQLITE_CREATE_INDEX,
        sqlite3.SQLITE_ALTER_TABLE,
    ):
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def attach_annotations(conn: sqlite3.Connection, path: Optional[Path]) -> bool:
    """ATTACH the label store for the cross-database filter joins, or report that it is not
    there. Returns False rather than raising: a reader with no label store must still serve
    every query that does not mention a label.

    Readers only. The writer must NOT attach, because `index.scan` runs inside
    `BEGIN IMMEDIATE` and that takes the write lock on every attached database -- a
    thirty-second scan would block every label write for thirty seconds, and start failing
    them five seconds later when the busy timeout expired.
    """
    if path is None or not Path(path).exists():
        return False
    try:
        conn.execute(f"ATTACH DATABASE ? AS {ANN}", (str(path),))
        conn.execute(f"SELECT 1 FROM {ANN}.message_labels LIMIT 1")
    except sqlite3.Error:
        try:
            conn.execute(f"DETACH DATABASE {ANN}")
        except sqlite3.Error:
            pass
        return False
    conn.set_authorizer(_deny_annotation_writes)
    _ATTACHED.add(id(conn))
    return True


def has_annotations(conn: sqlite3.Connection) -> bool:
    return id(conn) in _ATTACHED


def reader(db_path: Path, annotations_path: Optional[Path] = None) -> sqlite3.Connection:
    """A read connection belonging to the calling thread.

    SQLite objects are bound to the thread that created them, and the HTTP layer runs its
    blocking handlers in a threadpool — so one shared connection is not an option, and
    `check_same_thread=False` would only move the problem to "two threads using one
    connection at once". One connection per thread costs a file descriptor and removes the
    question. WAL means these never block behind the writer.
    """
    cache = getattr(_readers, "conns", None)
    if cache is None:
        cache = _readers.conns = {}
    key = (str(db_path), str(annotations_path or ""))
    conn = cache.get(key)
    if conn is None:
        conn = cache[key] = _open(db_path)
        attach_annotations(conn, annotations_path)
    return conn


def index_writer(db_path: Path) -> sqlite3.Connection:
    """A per-thread connection for short index writes, with NOTHING attached.

    Two reasons it is not `reader(db_path, annotations_path)` and not `app.state.conn`:

    - `app.state.conn` is created on the main thread, and SQLite objects belong to the
      thread that made them. HTTP handlers run in a threadpool, so using it there is a
      hard error -- which is why the read path already opens per-thread connections.
    - a reader has the label store ATTACHed so one query can span both files, and
      `BEGIN IMMEDIATE` takes the write lock on *every* attached database. Bumping a
      cursor through one would briefly lock the label store for no reason, and the
      classifier writing at that moment would queue behind an unrelated UPDATE.
    """
    return reader(db_path)


def _apply_column_migrations(conn: sqlite3.Connection) -> None:
    for table, column, ddl in _ADDED_COLUMNS:
        cols = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}
        if column not in cols:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")


def _seed_meta(conn: sqlite3.Connection) -> None:
    from . import parse as parse_mod

    defaults = {
        "schema_version": SCHEMA_VERSION,
        "index_epoch": secrets.token_hex(4),
        "cursor_seq": "0",
        "tombstone_floor": str(DEFAULT_TOMBSTONE_FLOOR),
        "synth_version": str(parse_mod.SYNTH_VERSION),
        "scan_id": "0",
        # How far into annotations.db's log this index has folded, and which incarnation of
        # that file the number refers to. Both are reset by `reindex`, which forces the
        # next scan to re-fold everything rather than trust a watermark against rows that
        # no longer exist.
        "annotation_log_seen": "0",
        "annotations_epoch": "",
    }
    for key, value in defaults.items():
        conn.execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
            (key, value),
        )


def meta_get(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def meta_set(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, str(value)),
    )


def epoch(conn: sqlite3.Connection) -> str:
    return meta_get(conn, "index_epoch")


def new_epoch(conn: sqlite3.Connection) -> str:
    """Re-mint the epoch. Called by any rebuild that reassigns cursor numbers.

    This is the single most important line in the cursor design. Without it, a rebuilt
    index restarts the counter near zero, and a consumer holding an old position polls
    forever receiving `200 []` -- silent, total, and indistinguishable from a mailbox
    where nothing happened.
    """
    value = secrets.token_hex(4)
    meta_set(conn, "index_epoch", value)
    return value


@contextmanager
def writing(conn: sqlite3.Connection, *,
            lock: Optional[threading.Lock] = None) -> Iterator[sqlite3.Connection]:
    """One write transaction -- and the only place a cursor number may legally be allocated.

    `BEGIN IMMEDIATE`, because `next_seq` is a read followed by a write. Connections here
    are opened with `isolation_level=None`, so in autocommit those are two transactions and
    two writers can read the same value and allocate the same number. The symptom is a
    UNIQUE violation on idx_messages_cursor, under load and nowhere else -- which is why the
    HTTP write path got away with it for as long as there was only one writer.

    Re-entrant on purpose: if the caller is already in a transaction this is a passthrough,
    so `index.scan`'s outer BEGIN composes with a `bump` nested inside it instead of
    fighting it.

    `lock` is the Syncer's. A background writer passes it so its commit queues behind a
    scan rather than racing one into the busy timeout.
    """
    if conn.in_transaction:
        yield conn                      # someone above us owns the transaction
        return

    if lock is not None:
        lock.acquire()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
    finally:
        if lock is not None:
            lock.release()


def bump(conn: sqlite3.Connection, mid: int, *,
         event_type: str = "email.updated", change_kind: str = "updated",
         lock: Optional[threading.Lock] = None) -> int:
    """Move a message in the cursor stream AND log the event, in one transaction.

    The only way to bump. There were two copies of "allocate a seq and update the row" --
    one here and one in the API layer -- and two copies is how one of them comes to forget
    a step the other remembers. Logging the event here rather than at each call site is the
    same argument one level up: an event missing for a change that happened is exactly as
    silent as an empty page for a consumer that is behind.
    """
    from . import events as events_mod

    with writing(conn, lock=lock):
        seq = next_seq(conn)
        now = utcnow()
        conn.execute(
            "UPDATE messages SET cursor_seq = ?, updated_at = ? WHERE mid = ?",
            (seq, now, mid),
        )
        row = conn.execute(
            "SELECT id, state FROM messages WHERE mid = ?", (mid,)
        ).fetchone()
        if row is not None:
            events_mod.append(
                conn, type=event_type, mid=mid, email_id=row["id"], cursor_seq=seq,
                epoch=epoch(conn), occurred_at=now,
                payload={"state": row["state"], "change_kind": change_kind},
            )
    return seq


def next_seq(conn: sqlite3.Connection) -> int:
    """Allocate the next cursor number.

    MUST be called inside the same transaction as the row write it labels. SQLite
    serializes write transactions globally, so if seq N is visible to a reader then every
    value below it is committed too -- which is what makes a separate watermark table
    unnecessary here. (The identical design on PostgreSQL would be broken: its sequences
    are explicitly non-transactional and gap-producing.)
    """
    value = int(meta_get(conn, "cursor_seq", "0")) + 1
    meta_set(conn, "cursor_seq", str(value))
    return value


def max_seq(conn: sqlite3.Connection) -> int:
    return int(meta_get(conn, "cursor_seq", "0"))


def next_scan_id(conn: sqlite3.Connection) -> int:
    value = int(meta_get(conn, "scan_id", "0")) + 1
    meta_set(conn, "scan_id", str(value))
    return value


def format_cursor(conn: sqlite3.Connection, seq: int) -> str:
    return f"{epoch(conn)}.{seq}"


def parse_cursor(conn: sqlite3.Connection, token: Optional[str]) -> int:
    """An opaque token back to a sequence number, or a specific 409.

    Consumers never construct these; they echo back `next_cursor`. Every way of falling
    behind gets its own loud error, because the alternative -- returning an empty page --
    is the one failure this service must never produce.
    """
    if token in (None, ""):
        return 0
    current = epoch(conn)
    token_epoch, sep, raw_seq = str(token).partition(".")
    if not sep or not raw_seq.isdigit():
        raise BadCursor(f"not a cursor: {token!r}")
    if token_epoch != current:
        raise CursorEpochMismatch(token_epoch)
    seq = int(raw_seq)
    if seq < int(meta_get(conn, "tombstone_floor", "0")):
        raise CursorTooOld(str(seq))
    if seq > max_seq(conn):
        raise CursorAhead(str(seq))
    return seq


# -- filters -----------------------------------------------------------------------------

# What counts as an attachment for the `has_attachment` filter, in one place so the filter
# and anything else that asks cannot drift apart.
#
# Deliberately NARROWER than the `has_attachments` column. parse._attachments returns every
# leaf part that is not the chosen body, which includes the inline tracking pixel in every
# HTML newsletter -- so the column is true for most marketing mail and a filter built on it
# would select nearly everything. Changing what the column MEANS would be a /v2 change, so
# the column keeps its value and the filter uses this instead.
#
# The second half of the disjunction matters: plenty of senders attach a PDF with only a
# `name=` parameter and no Content-Disposition at all. Requiring `disposition='attachment'`
# alone would miss exactly the receipts this filter exists to find.
_ATTACHMENT_PREDICATE = (
    "EXISTS (SELECT 1 FROM attachments a WHERE a.mid = m.mid AND ("
    "a.disposition = 'attachment' OR (a.filename <> '' AND a.content_id = '')))"
)

UNDATED_MODES = ("include", "exclude", "only")


@dataclass(frozen=True)
class MessageFilter:
    """A composable predicate over messages, shared by the poll and by search.

    One vocabulary defined once. Before this, `messages_since` and the search handler each
    built their own WHERE list and each had its own copy of the folder EXISTS clause -- and
    two copies of a filter is how the two endpoints come to disagree about what `folder=`
    means.

    Repeated values of ONE filter are OR; different filters are AND. `folder=A&folder=B`
    already meant OR, and having `label=A&label=B` mean AND instead would be a trap that
    produces plausible, non-empty, wrong answers rather than an error.
    """

    folders: tuple[str, ...] = ()
    state: str = "all"
    thread_ids: tuple[str, ...] = ()
    from_addrs: tuple[str, ...] = ()
    to_addrs: tuple[str, ...] = ()
    domains: tuple[str, ...] = ()
    from_domains: tuple[str, ...] = ()
    labels: tuple[str, ...] = ()
    entities: tuple[tuple[str, str], ...] = ()      # (entity_type, value)
    # The caller's grant, already intersected with anything it asked for. Separate from
    # `labels` because it is not optional: a restricted caller gets this clause whether or
    # not it filtered, and it is applied inside the same WHERE as the cursor predicate so
    # nothing can leak through a count, a has_more, or a gap in the stream.
    visible_labels: Optional[tuple[str, ...]] = None
    has_attachment: Optional[bool] = None
    after_ts: Optional[int] = None
    before_ts: Optional[int] = None
    undated: str = "include"
    q: str = ""

    @property
    def restricted(self) -> bool:
        return self.visible_labels is not None

    @property
    def needs_annotations(self) -> bool:
        """Whether answering this query requires the label store.

        The caller checks it before running, because a query that mentions a label and
        cannot reach the labels must be an error. Answering `200 []` would assert "there
        are no receipts", which is a claim nobody is in a position to make with the
        database shut.
        """
        return bool(self.labels or self.entities or self.restricted)

    @classmethod
    def of(cls, folders: Iterable[str] = (), state: str = "all", **kw) -> "MessageFilter":
        return cls(folders=tuple(folders), state=state, **kw)


def _in_clause(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({','.join('?' for _ in values)})"


def build_where(f: MessageFilter) -> tuple[list[str], list[object]]:
    """(clauses, params) for one filter. Every clause is an AND against alias `m`.

    Adding a filter is one entry here rather than one entry per endpoint.
    """
    where: list[str] = []
    params: list[object] = []

    if f.folders:
        # A message that MOVED OUT of a filtered folder must still reach a consumer
        # filtering on it, or that consumer never learns it left. The join is on the
        # message's files, and a tombstoned file still carries its folder.
        where.append(
            "EXISTS (SELECT 1 FROM message_files fl JOIN folders fo ON fo.id = fl.folder_id"
            f"        WHERE fl.mid = m.mid AND {_in_clause('fo.name', f.folders)})"
        )
        params.extend(f.folders)

    if f.state in ("present", "deleted"):
        where.append("m.state = ?")
        params.append(f.state)

    if f.thread_ids:
        where.append(_in_clause("m.thread_id", f.thread_ids))
        params.extend(f.thread_ids)

    if f.from_addrs:
        where.append(_in_clause("m.from_addr", f.from_addrs))
        params.extend(f.from_addrs)

    if f.to_addrs:
        # Recipients only -- `to=` asks who it was addressed to, and matching the sender
        # too would make `?to=me` return everything I ever sent.
        where.append(
            "EXISTS (SELECT 1 FROM message_addresses ma WHERE ma.mid = m.mid"
            "        AND ma.role IN ('to','cc','bcc')"
            f"       AND {_in_clause('ma.addr', f.to_addrs)})"
        )
        params.extend(f.to_addrs)

    if f.domains:
        # Any role: `?domain=amazon.com` means "this message involves amazon.com", which is
        # what makes `?label=receipt&domain=amazon.com` read the way a caller expects.
        where.append(
            "EXISTS (SELECT 1 FROM message_addresses ma WHERE ma.mid = m.mid"
            f"       AND {_in_clause('ma.domain', f.domains)})"
        )
        params.extend(f.domains)

    if f.from_domains:
        where.append(
            "EXISTS (SELECT 1 FROM message_addresses ma WHERE ma.mid = m.mid"
            f"       AND ma.role = 'from' AND {_in_clause('ma.domain', f.from_domains)})"
        )
        params.extend(f.from_domains)

    if f.visible_labels is not None:
        # A restricted caller sees only messages carrying one of its labels. Note this
        # matches removed rows too, exactly as `?label=` does: a client that could see a
        # message must keep being able to see its tombstone, or a deletion would present
        # to it as "this never existed" and the consumer doc's rule about not deleting
        # your own row on a tombstone would break for the consumers that most need it.
        if not f.visible_labels:
            where.append("0")
        else:
            where.append(
                f"EXISTS (SELECT 1 FROM {ANN}.message_labels vl WHERE vl.message_id = m.id"
                f"        AND {_in_clause('vl.label', f.visible_labels)})"
            )
            params.extend(f.visible_labels)

    if f.labels:
        # Removed labels are matched too, and that is the point rather than an oversight.
        # A consumer subscribed to `?label=receipt` has to learn when a message stops being
        # one, and the only message it can be told about is one the filter still matches --
        # exactly why the folder clause above matches tombstoned file rows. The response
        # carries the removal, so "still matching" and "still labelled" stay distinct.
        where.append(
            f"EXISTS (SELECT 1 FROM {ANN}.message_labels al WHERE al.message_id = m.id"
            f"        AND {_in_clause('al.label', f.labels)})"
        )
        params.extend(f.labels)

    if f.entities:
        pairs = " OR ".join(
            "(ae.entity_type = ? AND ae.value = ?)" for _ in f.entities
        )
        where.append(
            f"EXISTS (SELECT 1 FROM {ANN}.message_entities ae WHERE ae.message_id = m.id"
            f"        AND ae.removed_at IS NULL AND ({pairs}))"
        )
        for kind, value in f.entities:
            params.extend((kind, value))

    if f.has_attachment is True:
        where.append(_ATTACHMENT_PREDICATE)
    elif f.has_attachment is False:
        where.append(f"NOT {_ATTACHMENT_PREDICATE}")

    # NULL sent_ts means the Date header was unparseable. `sent_ts >= ?` evaluates to NULL
    # for those rows and drops them -- so a date filter would silently hide exactly the
    # mail parse.py goes out of its way to admit. Undated mail is INCLUDED by default and
    # dropped only when a caller says so out loud.
    if f.after_ts is not None:
        where.append("(m.sent_ts IS NULL OR m.sent_ts >= ?)")
        params.append(f.after_ts)
    if f.before_ts is not None:
        where.append("(m.sent_ts IS NULL OR m.sent_ts <= ?)")
        params.append(f.before_ts)

    if f.undated == "exclude":
        where.append("m.sent_ts IS NOT NULL")
    elif f.undated == "only":
        where.append("m.sent_ts IS NULL")

    if f.q:
        # A set-membership predicate, which imposes no order -- so this composes with the
        # cursor stream. The standing objection to mixing search with the poll is about
        # SORTING by relevance, where the sort key and the resume key would disagree.
        where.append("m.mid IN (SELECT rowid FROM messages_fts WHERE messages_fts MATCH ?)")
        params.append(f.q)

    return where, params


def fold_annotations(conn: sqlite3.Connection, ann_conn: sqlite3.Connection,
                     message_ids: Iterable[str], *,
                     lock: Optional[threading.Lock] = None) -> int:
    """Re-project named messages' annotation state and bump the ones that changed.

    The fast path. Without it a label written now would not move its message in the cursor
    stream until the next scan, which on the default interval is five minutes -- and would
    not move it at all while mbsync is failing, so a classification would become invisible
    because IMAP was down.

    Called AFTER the annotations.db transaction commits, never before and never inside it.
    That ordering is what makes the crash window cost latency instead of delivery: if this
    never runs, the next scan folds the same change from the log and reaches the identical
    result.

    Deliberately does NOT advance the watermark. This is a spot fix, not a full pass; the
    scan re-checks these messages later, finds the hashes already equal, and does nothing.
    Idempotent in the safe direction, which is the only direction that matters here.
    """
    from . import annotate
    from . import events as events_mod

    ids = [i for i in message_ids if i]
    if not ids:
        return 0

    fingerprints = annotate.fingerprints(ann_conn, ids)
    bumped = 0
    with writing(conn, lock=lock):
        for public in ids:
            row = conn.execute(
                "SELECT mid, annotation_hash FROM messages WHERE id = ?", (public,)
            ).fetchone()
            # No row is not an error: a label may be written for a message this index has
            # not seen yet, or has rebuilt away. The annotation keeps waiting for it.
            if row is None or row["annotation_hash"] == fingerprints.get(public, ""):
                continue
            seq = next_seq(conn)
            now = utcnow()
            conn.execute(
                "UPDATE messages SET annotation_hash = ?, cursor_seq = ?, updated_at = ?"
                " WHERE mid = ?",
                (fingerprints.get(public, ""), seq, now, row["mid"]),
            )
            state = conn.execute(
                "SELECT state FROM messages WHERE mid = ?", (row["mid"],)
            ).fetchone()["state"]
            events_mod.append(
                conn, type=events_mod.CLASSIFIED, mid=row["mid"], email_id=public,
                cursor_seq=seq, epoch=epoch(conn), occurred_at=now,
                payload={
                    "state": state, "change_kind": "updated",
                    # Live labels only. The removal is visible in the message itself; an
                    # event is a notification, not a data transfer.
                    "labels": sorted(
                        r["label"] for r in annotate.labels_of(ann_conn, public)
                    ),
                },
            )
            bumped += 1
    return bumped


def messages_since(
    conn: sqlite3.Connection,
    since: int,
    limit: int,
    folders: Iterable[str] = (),
    state: str = "all",
    filt: Optional[MessageFilter] = None,
) -> tuple[list[sqlite3.Row], bool, int]:
    """(rows, has_more, watermark). Ordered by cursor, always.

    There is deliberately no `order=` parameter on the poll endpoint this serves. A cursor
    stream sorted by anything other than the cursor silently skips messages, because the
    sort key and the resume key would disagree.

    `limit + 1` rows are fetched so that `has_more` is a fact rather than an inference
    from "the page came back full".
    """
    if filt is None:
        filt = MessageFilter.of(folders=folders, state=state)
    clauses, filt_params = build_where(filt)

    where = ["m.cursor_seq > ?", *clauses]
    params: list[object] = [since, *filt_params]

    # Read BEFORE the page query, and the order is load-bearing. A row committed after
    # this read gets a number above it, so resuming from it cannot skip that row. Read it
    # afterwards and a row committed during the query would be stepped over.
    watermark = max_seq(conn)

    params.append(limit + 1)
    rows = conn.execute(
        f"SELECT m.* FROM messages m WHERE {' AND '.join(where)} "
        f"ORDER BY m.cursor_seq LIMIT ?",
        params,
    ).fetchall()
    return rows[:limit], len(rows) > limit, watermark


SEARCH_ORDERS = {
    # NULL sent_ts means the Date header was unparseable. Such a message is admitted and
    # sorted last rather than dropped -- losing mail over a bad header is the failure this
    # service exists to prevent.
    "relevance": "m.mid DESC",
    "sent_desc": "m.sent_ts IS NULL, m.sent_ts DESC",
    "sent_asc": "m.sent_ts IS NULL, m.sent_ts ASC",
}


def search_page(conn: sqlite3.Connection, filt: MessageFilter, *, order: str,
                limit: int, offset: int,
                legacy_since_date: Optional[str] = None,
                legacy_until_date: Optional[str] = None,
                ) -> tuple[list[sqlite3.Row], int]:
    """(rows, total) for the offset-paginated query surface.

    Lives here rather than in the router for the same reason `build_where` does: it was the
    one place that assembled a WHERE clause inline, and an inline WHERE is a place a clause
    gets forgotten when a new one is added.

    Offset-paginated on purpose. Search is a different access pattern from the poll, and
    conflating them would hand out cursor tokens whose ordering does not match the cursor.
    """
    clauses, params = build_where(filt)

    # The original since_date/until_date pair, preserved bug-for-bug. They compare against
    # the `sent_on` TEXT column, so a NULL there -- an unparseable Date header -- fails the
    # comparison and the message is dropped. `after`/`before` on MessageFilter do not do
    # that. Changing these would change what an existing caller's query means, which is a
    # /v2 change, so they keep working exactly as they did.
    if legacy_since_date:
        clauses.append("m.sent_on >= ?")
        params.append(legacy_since_date)
    if legacy_until_date:
        clauses.append("m.sent_on <= ?")
        params.append(legacy_until_date)

    clause = " AND ".join(clauses) if clauses else "1"
    total = conn.execute(
        f"SELECT COUNT(*) FROM messages m WHERE {clause}", params
    ).fetchone()[0]
    rows = conn.execute(
        f"SELECT m.* FROM messages m WHERE {clause} "
        f"ORDER BY {SEARCH_ORDERS[order]} LIMIT ? OFFSET ?",
        (*params, limit, offset),
    ).fetchall()
    return rows, total


def next_cursor_of(rows: list[sqlite3.Row], since: int, watermark: int = 0) -> int:
    """The resume position, taken from the rows actually returned.

    Never `MAX(cursor_seq)` of the table: that skips everything between the end of this
    page and the table maximum, permanently and silently.

    An empty page advances to the watermark instead of standing still. That is safe for the
    same reason the watermark is read first -- nothing above `since` matched, so there is
    nothing to step over -- and it is necessary as soon as a filter exists that can reject
    every row: without it a consumer polling `?label=receipt` with no receipts re-scans the
    whole tail on every poll and its cursor never moves. `max()` because a caller may hold
    a position above a watermark this reader has not seen yet.
    """
    if rows:
        return rows[-1]["cursor_seq"]
    return max(since, watermark)


# How many completed scans a write may go unconfirmed before it is called reverted. Two,
# not one: a write issued while a sync was already running is not observable until the
# scan after it.
REVERT_AFTER_SCANS = 2


def record_pending_write(conn: sqlite3.Connection, mid: int, folder: str, kind: str,
                         *, add=(), remove=(), destination: str = "",
                         client: str = "") -> int:
    conn.execute(
        "INSERT INTO pending_writes (mid, folder, kind, add_flags, remove_flags,"
        " destination, client, requested_at, requested_scan) VALUES (?,?,?,?,?,?,?,?,?)",
        (mid, folder, kind, ",".join(sorted(add)), ",".join(sorted(remove)),
         destination, client, utcnow(), int(meta_get(conn, "scan_id", "0"))),
    )
    return conn.execute("SELECT last_insert_rowid()").fetchone()[0]


def open_writes(conn: sqlite3.Connection, mid: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM pending_writes WHERE mid = ? AND confirmed_at IS NULL "
        "AND reverted_at IS NULL ORDER BY id",
        (mid,),
    ).fetchall()


def overlay_flags(flags: set[str], writes: list[sqlite3.Row]) -> set[str]:
    """Apply accepted-but-not-yet-synced writes to what the Maildir currently says.

    Without this a consumer that just marked a message seen would read it back as unseen
    for up to one sync interval and reasonably conclude its write was lost.
    """
    out = set(flags)
    for w in writes:
        if w["kind"] != "flags":
            continue
        out |= {f for f in (w["add_flags"] or "").split(",") if f}
        out -= {f for f in (w["remove_flags"] or "").split(",") if f}
    return out


def message_by_id(conn: sqlite3.Connection, public: str, *,
                  visible: "MessageFilter | None" = None) -> Optional[sqlite3.Row]:
    """One message, or None -- including None for a message outside the caller's view.

    `visible` has no default at the call sites that matter (see api/deps.py), so the single
    lookup gate is the same for /messages/{id}, /raw, /attachments, /flags and /move. One
    place to get right rather than six places to remember.
    """
    row = _message_by_id(conn, public)
    if row is None or visible is None or not visible.restricted:
        return row
    if not visible.visible_labels:
        return None
    marks = ",".join("?" for _ in visible.visible_labels)
    hit = conn.execute(
        f"SELECT 1 FROM {ANN}.message_labels WHERE message_id = ? AND label IN ({marks})"
        " LIMIT 1",
        (public, *visible.visible_labels),
    ).fetchone()
    return row if hit else None


def _message_by_id(conn: sqlite3.Connection, public: str) -> Optional[sqlite3.Row]:
    return conn.execute("SELECT * FROM messages WHERE id = ?", (public,)).fetchone()


def files_of(conn: sqlite3.Connection, mid: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT f.*, fo.name AS folder, fo.rel_path AS folder_path "
        "FROM message_files f JOIN folders fo ON fo.id = f.folder_id "
        "WHERE f.mid = ? ORDER BY fo.name",
        (mid,),
    ).fetchall()


def attachments_of(conn: sqlite3.Connection, mid: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM attachments WHERE mid = ? ORDER BY part_path", (mid,)
    ).fetchall()


def folder_rows(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM folders ORDER BY name").fetchall()


def last_sync_run(conn: sqlite3.Connection) -> Optional[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM sync_runs ORDER BY id DESC LIMIT 1"
    ).fetchone()


def last_successful_sync(conn: sqlite3.Connection) -> Optional[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM sync_runs WHERE outcome = 'ok' ORDER BY id DESC LIMIT 1"
    ).fetchone()


def write_counts(conn: sqlite3.Connection) -> dict:
    """Open and recently-reverted write counts. A non-zero reverted count is the signal
    that the server is refusing writes -- the state that otherwise presents only as
    "my flags keep coming back"."""
    row = conn.execute(
        "SELECT SUM(confirmed_at IS NULL AND reverted_at IS NULL) AS open,"
        " SUM(reverted_at IS NOT NULL) AS reverted FROM pending_writes"
    ).fetchone()
    return {"pending": row["open"] or 0, "reverted": row["reverted"] or 0}


def consecutive_failures(conn: sqlite3.Connection) -> int:
    """How many runs since the last success.

    `last_success_at` alone cannot express "this has never worked" -- it is NULL both for
    a cold start and for a service that has been failing for a week. The streak counter
    is what distinguishes them.
    """
    count = 0
    for row in conn.execute(
        "SELECT outcome FROM sync_runs ORDER BY id DESC LIMIT 200"
    ):
        if row["outcome"] == "ok":
            break
        count += 1
    return count
