"""Labels, entities and where they came from — the one thing here that is not derived.

`index.db` is a cache with a rebuild button. Everything in it can be reconstructed by
walking the Maildir again, which is what makes `email-tracker reindex` a safe thing to
type. A label decided by a model on a GPU cannot be reconstructed from anything on disk,
so putting it there would quietly make that sentence false, and the cost of finding out
would be a `reindex` that destroyed months of classification.

So annotations live in their own file, which `reindex` never opens for writing:

    Maildir  ─────────┐
                      ├──▶  index.py  ──▶  index.db  ──▶  /v1
    annotations.db ───┘   (the only cursor allocator)

This file is a *record*, exactly as the Maildir is. `index.py` reads it and projects a
hash of it onto each message row; nothing here ever allocates a cursor number. That split
is what makes the two-database problem tractable at all: SQLite's atomic commit across
attached databases does not work in WAL mode, so "write the label and bump the cursor"
cannot be one transaction — but "write the label" and then "fold it in" can be two, in
that order, with the fold idempotent and re-attempted until it lands.

Two rules follow from being a record rather than a cache, and both are load-bearing:

1. **Everything is keyed on the public message id, never on `mid`.** `mid` is an
   AUTOINCREMENT rowid in the disposable database; after a rebuild the next scan hands
   them out in `scandir` order. A label keyed on mid 4711 would silently reattach to a
   different message. Not an error — a wrong answer, months later.
2. **Nothing is ever hard-deleted.** Removing a label is `removed_at`, for the same reason
   `message_files` keeps a tombstoned row: a consumer polling `?label=receipt` has to learn
   when a message *stops* being one, and it can only be told about a message the filter
   still matches.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
import threading
from pathlib import Path
from typing import Iterable, Optional

from .store import utcnow

ANNOTATIONS_SCHEMA_VERSION = "1"

# Sources, in ascending order of authority. A human outranks a model outranks a regex.
RULE = "rule"
LLM = "llm"
MANUAL = "manual"
IMPORT = "import"

# How much a confidence must move before it counts as a change worth telling anyone about.
# Without a floor, a model that answers 0.91 one night and 0.92 the next re-delivers the
# entire mailbox to every consumer. Lives in the write path so that "is this a real change"
# is decided in exactly one place.
CONFIDENCE_EPSILON = 0.05

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- One row per (message, label). `message_id` is the PUBLIC id -- see the module docstring
-- for why it cannot be mid.
--
-- A removed label keeps its row. `?label=receipt` matches removed rows as well as live
-- ones, which is what lets a consumer subscribed to that label find out when a message
-- stopped carrying it. Deleting the row instead would make the departure unobservable,
-- exactly as deleting a message_files row would hide a folder move.
CREATE TABLE IF NOT EXISTS message_labels (
    message_id     TEXT NOT NULL,
    label          TEXT NOT NULL,
    source         TEXT NOT NULL DEFAULT 'manual',   -- rule | llm | manual | import
    actor          TEXT NOT NULL DEFAULT '',         -- rule name, model tag, or client name
    confidence     REAL,                             -- NULL when the source has no notion
    rule_version   TEXT NOT NULL DEFAULT '',
    prompt_version TEXT NOT NULL DEFAULT '',
    model          TEXT NOT NULL DEFAULT '',
    added_at       TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    removed_at     TEXT,
    removed_by     TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (message_id, label)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_labels_label ON message_labels(label, message_id);

CREATE TABLE IF NOT EXISTS message_entities (
    message_id     TEXT NOT NULL,
    entity_type    TEXT NOT NULL,   -- company | domain | order_id | amount | plus_tag
    value          TEXT NOT NULL,   -- normalised; lowercased for domains and companies
    display        TEXT NOT NULL DEFAULT '',   -- as it appeared. Never logged.
    source         TEXT NOT NULL DEFAULT 'rule',
    actor          TEXT NOT NULL DEFAULT '',
    confidence     REAL,
    model          TEXT NOT NULL DEFAULT '',
    prompt_version TEXT NOT NULL DEFAULT '',
    rule_version   TEXT NOT NULL DEFAULT '',
    extracted_at   TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    removed_at     TEXT,
    PRIMARY KEY (message_id, entity_type, value)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_entities_value
    ON message_entities(entity_type, value, message_id);

-- What was decided about a message and by what. This is the row that makes the
-- classification work queue in index.db disposable: the queue can be rebuilt by asking
-- which messages have no judgement, or a judgement from an older prompt.
CREATE TABLE IF NOT EXISTS message_judgements (
    message_id      TEXT PRIMARY KEY,
    status          TEXT NOT NULL,             -- settled | classified | failed | skipped
    ruleset_version INTEGER NOT NULL DEFAULT 0,
    model           TEXT NOT NULL DEFAULT '',
    prompt_version  TEXT NOT NULL DEFAULT '',
    -- sha256 of exactly the text that was sent to the model. A flag change does not move
    -- it, so flagging a message must not cost a GPU call; a body change does.
    input_hash      TEXT NOT NULL DEFAULT '',
    decided_at      TEXT NOT NULL
) WITHOUT ROWID;

-- The dirty queue. Its only job is to let a scan ask "what changed since I last looked"
-- in O(changes) rather than re-hashing every annotated message in the mailbox.
--
-- AUTOINCREMENT is load-bearing: index.db holds a watermark and compares with `seq >`, so
-- a reused sequence number after a delete would make an unfolded change look already
-- folded. Silently, and only for the rows that were unlucky.
CREATE TABLE IF NOT EXISTS annotation_log (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL,
    kind       TEXT NOT NULL,      -- label | entity | judgement
    name       TEXT NOT NULL,      -- the label, or the entity type
    old_value  TEXT,
    new_value  TEXT,
    source     TEXT NOT NULL DEFAULT '',
    actor      TEXT NOT NULL DEFAULT '',
    run_id     INTEGER,
    at         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_annlog_message ON annotation_log(message_id);

-- Mirrors sync_runs, and exists for the same reason: "the classifier has been failing
-- since Thursday" must never reach a consumer as "there were no receipts this week".
CREATE TABLE IF NOT EXISTS annotation_runs (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    kind           TEXT NOT NULL,             -- rule | llm | manual | import
    actor          TEXT NOT NULL,
    model          TEXT NOT NULL DEFAULT '',
    prompt_version TEXT NOT NULL DEFAULT '',
    rule_version   TEXT NOT NULL DEFAULT '',
    started_at     TEXT NOT NULL,
    finished_at    TEXT,
    considered     INTEGER NOT NULL DEFAULT 0,
    changed        INTEGER NOT NULL DEFAULT 0,
    errors         INTEGER NOT NULL DEFAULT 0,
    outcome        TEXT NOT NULL DEFAULT 'running'
);
CREATE INDEX IF NOT EXISTS idx_annruns_started ON annotation_runs(started_at DESC);
"""

_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = ()


class AnnotationsUnavailable(Exception):
    """The label store could not be opened or read.

    Raised rather than returning an empty result, because "no labels" and "we could not
    look" are different answers and only one of them is safe to act on.
    """


def _open(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    # FULL, not NORMAL. store._open chooses NORMAL and says why: index.db is rebuildable.
    # This file is not, so it does not get to make that trade.
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def connect(db_path: Path) -> sqlite3.Connection:
    """Open, creating and migrating as needed. The writer's connection."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = _open(db_path)
    conn.executescript(_SCHEMA)
    for table, column, ddl in _ADDED_COLUMNS:
        cols = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}
        if column not in cols:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")
    _seed_meta(conn)
    return conn


_readers = threading.local()


def reader(db_path: Path) -> sqlite3.Connection:
    """A read connection belonging to the calling thread.

    Separate from the index's readers on purpose. `index.scan` runs inside
    `BEGIN IMMEDIATE`, which takes the write lock on every ATTACHed database — so if the
    scan's own connection had this file attached, a thirty-second scan would block every
    label write for thirty seconds and start failing them five seconds after that. The
    scan reads annotations through one of these instead, which takes no lock at all.
    """
    cache = getattr(_readers, "conns", None)
    if cache is None:
        cache = _readers.conns = {}
    key = str(db_path)
    conn = cache.get(key)
    if conn is None:
        if not Path(db_path).exists():
            raise AnnotationsUnavailable(f"no annotation store at {db_path}")
        conn = cache[key] = _open(db_path)
    return conn


def _seed_meta(conn: sqlite3.Connection) -> None:
    from . import parse as parse_mod

    defaults = {
        "schema_version": ANNOTATIONS_SCHEMA_VERSION,
        # Re-minted only if this file is ever rebuilt. index.db records the epoch it last
        # folded from; a mismatch means the file was replaced underneath us and every
        # annotation must be re-folded rather than trusted against a stale watermark.
        "annotations_epoch": secrets.token_hex(4),
        # A message with no Message-ID is identified by a hash of its content. Bumping
        # SYNTH_VERSION re-identifies every such message and orphans its annotations --
        # permanently, and with no error anywhere. Recorded so the drift is at least
        # detectable.
        "synth_version": str(parse_mod.SYNTH_VERSION),
        "created_at": utcnow(),
    }
    for key, value in defaults.items():
        conn.execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
            (key, value),
        )


def meta_get(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def epoch(conn: sqlite3.Connection) -> str:
    return meta_get(conn, "annotations_epoch")


def synth_version(conn: sqlite3.Connection) -> str:
    return meta_get(conn, "synth_version")


# -- reading -----------------------------------------------------------------------------

def max_log_seq(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT MAX(seq) AS s FROM annotation_log").fetchone()
    return int(row["s"] or 0)


def changed_since(conn: sqlite3.Connection, seq: int) -> set[str]:
    """Public ids touched after `seq`. The incremental half of the fold."""
    return {
        r["message_id"]
        for r in conn.execute(
            "SELECT DISTINCT message_id FROM annotation_log WHERE seq > ?", (seq,)
        )
    }


def annotated_ids(conn: sqlite3.Connection) -> set[str]:
    """Every id carrying any annotation. The full-sweep half of the fold."""
    out: set[str] = set()
    for table in ("message_labels", "message_entities"):
        out |= {r["message_id"] for r in conn.execute(f"SELECT DISTINCT message_id FROM {table}")}
    return out


def fingerprints(conn: sqlite3.Connection, ids: Iterable[str]) -> dict[str, str]:
    """A hash of each message's annotation state, for EVERY id asked about.

    An id with no annotations gets `""`, not a missing key. The caller uses the result to
    decide whether a message's stored hash is stale, and a missing key would have to be
    turned into some default at the call site — where "unannotated" and "not looked up"
    would become the same thing, and a message dirty for an unrelated reason would have
    its annotation hash silently cleared.

    Removed rows are inside the hash. Removal is an observable change and has to move the
    message in the cursor stream, or a consumer never learns the label went away.
    """
    ids = list(ids)
    if not ids:
        return {}
    parts: dict[str, list] = {i: [] for i in ids}

    # Chunked against SQLITE_MAX_VARIABLE_NUMBER: a full sweep passes the whole mailbox.
    for start in range(0, len(ids), 500):
        chunk = ids[start:start + 500]
        marks = ",".join("?" for _ in chunk)
        for r in conn.execute(
            f"SELECT message_id, label, source, confidence, removed_at FROM message_labels"
            f" WHERE message_id IN ({marks}) ORDER BY label",
            chunk,
        ):
            parts[r["message_id"]].append(
                ["l", r["label"], r["source"],
                 _quantise(r["confidence"]), r["removed_at"] or ""]
            )
        for r in conn.execute(
            f"SELECT message_id, entity_type, value, removed_at FROM message_entities"
            f" WHERE message_id IN ({marks}) ORDER BY entity_type, value",
            chunk,
        ):
            parts[r["message_id"]].append(
                ["e", r["entity_type"], r["value"], r["removed_at"] or ""]
            )

    return {
        mid: (
            hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
            if rows else ""
        )
        for mid, rows in parts.items()
    }


def _quantise(confidence: Optional[float]) -> Optional[float]:
    """Confidence, rounded to the noise floor before it reaches a hash.

    The write path already refuses a sub-epsilon change, but a sequence of them can drift
    a value past the threshold one hundredth at a time. Rounding here means the hash only
    moves when the confidence moves a bucket.
    """
    if confidence is None:
        return None
    return round(round(confidence / CONFIDENCE_EPSILON) * CONFIDENCE_EPSILON, 4)


def labels_of(conn: sqlite3.Connection, message_id: str, *,
              live_only: bool = True) -> list[sqlite3.Row]:
    sql = "SELECT * FROM message_labels WHERE message_id = ?"
    if live_only:
        sql += " AND removed_at IS NULL"
    return conn.execute(sql + " ORDER BY label", (message_id,)).fetchall()


def entities_of(conn: sqlite3.Connection, message_id: str) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM message_entities WHERE message_id = ? AND removed_at IS NULL"
        " ORDER BY entity_type, value",
        (message_id,),
    ).fetchall()


def judgement_of(conn: sqlite3.Connection, message_id: str) -> Optional[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM message_judgements WHERE message_id = ?", (message_id,)
    ).fetchone()


def annotations_of(conn: sqlite3.Connection, message_id: str) -> dict:
    """Everything known about one message, including what was removed."""
    return {
        "labels": [dict(r) for r in labels_of(conn, message_id, live_only=False)],
        "entities": [dict(r) for r in entities_of(conn, message_id)],
        "judgement": (lambda j: dict(j) if j else None)(judgement_of(conn, message_id)),
    }


def label_vocabulary(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT label,"
        " SUM(removed_at IS NULL) AS live_count,"
        " SUM(removed_at IS NOT NULL) AS removed_count"
        " FROM message_labels GROUP BY label ORDER BY label"
    ).fetchall()


# -- writing -----------------------------------------------------------------------------

def _log(conn, message_id: str, kind: str, name: str,
         old: Optional[str], new: Optional[str], source: str, actor: str,
         run_id: Optional[int]) -> None:
    conn.execute(
        "INSERT INTO annotation_log (message_id, kind, name, old_value, new_value,"
        " source, actor, run_id, at) VALUES (?,?,?,?,?,?,?,?,?)",
        (message_id, kind, name, old, new, source, actor, run_id, utcnow()),
    )


def set_label(conn: sqlite3.Connection, message_id: str, label: str, *,
              source: str = MANUAL, actor: str = "", confidence: Optional[float] = None,
              model: str = "", rule_version: str = "", prompt_version: str = "",
              run_id: Optional[int] = None) -> bool:
    """Add or update a label. Returns True only if something actually changed.

    That return value is the compaction primitive at this layer. A nightly reclassification
    re-decides every message and mostly re-decides them the same way; if each of those
    wrote a log row, the next scan would bump fifty thousand cursors and every consumer
    would re-process the whole mailbox, nightly.

    A machine source will not overwrite a human's decision, and will not resurrect a label
    a human removed. Without that rule the classifier silently undoes every correction ever
    made, and the only symptom anyone ever sees is "my labels keep coming back".
    """
    existing = conn.execute(
        "SELECT * FROM message_labels WHERE message_id = ? AND label = ?",
        (message_id, label),
    ).fetchone()
    now = utcnow()

    if existing is None:
        conn.execute(
            "INSERT INTO message_labels (message_id, label, source, actor, confidence,"
            " rule_version, prompt_version, model, added_at, updated_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?)",
            (message_id, label, source, actor, confidence, rule_version, prompt_version,
             model, now, now),
        )
        _log(conn, message_id, "label", label, None, "present", source, actor, run_id)
        return True

    if source != MANUAL:
        # A human's decision outranks a machine's, in both directions.
        if existing["source"] == MANUAL or existing["removed_by"] == MANUAL:
            return False

    was_removed = existing["removed_at"] is not None
    moved = _quantise(existing["confidence"]) != _quantise(confidence)
    if not was_removed and not moved and existing["source"] == source:
        return False

    conn.execute(
        "UPDATE message_labels SET source = ?, actor = ?, confidence = ?,"
        " rule_version = ?, prompt_version = ?, model = ?, updated_at = ?,"
        " removed_at = NULL, removed_by = '' WHERE message_id = ? AND label = ?",
        (source, actor, confidence, rule_version, prompt_version, model, now,
         message_id, label),
    )
    _log(conn, message_id, "label", label,
         "removed" if was_removed else "present", "present", source, actor, run_id)
    return True


def remove_label(conn: sqlite3.Connection, message_id: str, label: str, *,
                 source: str = MANUAL, actor: str = "",
                 run_id: Optional[int] = None) -> bool:
    """Soft-delete a label. Returns True only if it was live.

    The row stays. `?label=` matches removed rows, which is the only way a consumer
    subscribed to that label can be told the message no longer carries it — the same
    reasoning that keeps a tombstoned `message_files` row so a folder move stays visible.
    """
    existing = conn.execute(
        "SELECT * FROM message_labels WHERE message_id = ? AND label = ?"
        " AND removed_at IS NULL",
        (message_id, label),
    ).fetchone()
    if existing is None:
        return False
    if source != MANUAL and existing["source"] == MANUAL:
        return False

    conn.execute(
        "UPDATE message_labels SET removed_at = ?, removed_by = ?, updated_at = ?"
        " WHERE message_id = ? AND label = ?",
        (utcnow(), source, utcnow(), message_id, label),
    )
    _log(conn, message_id, "label", label, "present", "removed", source, actor, run_id)
    return True


def set_entity(conn: sqlite3.Connection, message_id: str, entity_type: str, value: str, *,
               display: str = "", source: str = RULE, actor: str = "",
               confidence: Optional[float] = None, model: str = "",
               rule_version: str = "", prompt_version: str = "",
               run_id: Optional[int] = None) -> bool:
    value = (value or "").strip()
    if not value:
        return False
    existing = conn.execute(
        "SELECT * FROM message_entities WHERE message_id = ? AND entity_type = ?"
        " AND value = ?",
        (message_id, entity_type, value),
    ).fetchone()
    now = utcnow()
    if existing is not None and existing["removed_at"] is None:
        return False
    if existing is None:
        conn.execute(
            "INSERT INTO message_entities (message_id, entity_type, value, display,"
            " source, actor, confidence, model, prompt_version, rule_version,"
            " extracted_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (message_id, entity_type, value, display, source, actor, confidence, model,
             prompt_version, rule_version, now, now),
        )
    else:
        conn.execute(
            "UPDATE message_entities SET removed_at = NULL, updated_at = ?"
            " WHERE message_id = ? AND entity_type = ? AND value = ?",
            (now, message_id, entity_type, value),
        )
    _log(conn, message_id, "entity", entity_type, None, value, source, actor, run_id)
    return True


def record_judgement(conn: sqlite3.Connection, message_id: str, *, status: str,
                     ruleset_version: int = 0, model: str = "", prompt_version: str = "",
                     input_hash: str = "") -> None:
    """What was decided about this message and by what.

    Not logged to annotation_log: a judgement with no label change is not observable to a
    consumer, and logging it would bump a cursor for a change nobody can see.
    """
    conn.execute(
        "INSERT INTO message_judgements (message_id, status, ruleset_version, model,"
        " prompt_version, input_hash, decided_at) VALUES (?,?,?,?,?,?,?)"
        " ON CONFLICT(message_id) DO UPDATE SET status = excluded.status,"
        " ruleset_version = excluded.ruleset_version, model = excluded.model,"
        " prompt_version = excluded.prompt_version, input_hash = excluded.input_hash,"
        " decided_at = excluded.decided_at",
        (message_id, status, ruleset_version, model, prompt_version, input_hash, utcnow()),
    )


# -- runs --------------------------------------------------------------------------------

def begin_run(conn: sqlite3.Connection, kind: str, actor: str, *, model: str = "",
              prompt_version: str = "", rule_version: str = "") -> int:
    cur = conn.execute(
        "INSERT INTO annotation_runs (kind, actor, model, prompt_version, rule_version,"
        " started_at) VALUES (?,?,?,?,?,?)",
        (kind, actor, model, prompt_version, rule_version, utcnow()),
    )
    return int(cur.lastrowid)


def finish_run(conn: sqlite3.Connection, run_id: int, outcome: str, *,
               considered: int = 0, changed: int = 0, errors: int = 0) -> None:
    conn.execute(
        "UPDATE annotation_runs SET finished_at = ?, outcome = ?, considered = ?,"
        " changed = ?, errors = ? WHERE id = ?",
        (utcnow(), outcome, considered, changed, errors, run_id),
    )


def recent_runs(conn: sqlite3.Connection, limit: int = 20) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM annotation_runs ORDER BY started_at DESC LIMIT ?", (limit,)
    ).fetchall()


def counts(conn: sqlite3.Connection) -> dict:
    labels = conn.execute(
        "SELECT SUM(removed_at IS NULL) AS live, SUM(removed_at IS NOT NULL) AS removed,"
        " COUNT(DISTINCT message_id) AS messages FROM message_labels"
    ).fetchone()
    return {
        "labels_live": labels["live"] or 0,
        "labels_removed": labels["removed"] or 0,
        "messages_labelled": labels["messages"] or 0,
        "entities": conn.execute(
            "SELECT COUNT(*) FROM message_entities WHERE removed_at IS NULL"
        ).fetchone()[0],
        "log_seq": max_log_seq(conn),
    }
