"""Is the mailbox we are serving actually current?

DESIGN.md principle 4 in job-tracker — *absence of data is never evidence of absence* — is
the whole reason this module exists. "No new mail", "mbsync has been failing since
Thursday", and "the volume is not mounted" are three different states, and a service that
returns an empty list for all three has told a consumer the same thing three times while
meaning something different each time.

So every list and get response carries a `sync` block built here, and `/readyz` reads the
same values. A consumer that looks only at `messages` has the bug this prevents; a
consumer that reads `sync.state` cannot.
"""

from __future__ import annotations

import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from . import config, maildirfs as md, store

OK = "ok"
DEGRADED = "degraded"       # it synced, but the scan could not read or parse everything
FAILED = "failed"           # mbsync itself failed
STALE = "stale"             # it last succeeded too long ago
NEVER_SYNCED = "never_synced"


@dataclass(frozen=True)
class SyncState:
    state: str
    last_attempt_at: Optional[str]
    last_success_at: Optional[str]
    age_seconds: Optional[int]
    consecutive_failures: int
    last_error: Optional[str]
    index_epoch: str

    def as_dict(self) -> dict:
        return asdict(self)


def _age(iso: Optional[str]) -> Optional[int]:
    if not iso:
        return None
    try:
        then = datetime.fromisoformat(iso)
    except ValueError:
        return None
    if then.tzinfo is None:
        then = then.replace(tzinfo=timezone.utc)
    return int((datetime.now(timezone.utc) - then).total_seconds())


def sync_state(conn: sqlite3.Connection, *, stale_after: Optional[int] = None) -> SyncState:
    stale_after = config.STALE_AFTER if stale_after is None else stale_after
    last = store.last_sync_run(conn)
    ok = store.last_successful_sync(conn)
    failures = store.consecutive_failures(conn)
    age = _age(ok["finished_at"] if ok else None)

    if last is None:
        state = NEVER_SYNCED
    elif ok is None:
        # Never once succeeded. This is NOT the same as "succeeded a while ago", and the
        # difference is invisible to a `last_success_at` comparison because both are NULL.
        state = FAILED
    elif last["outcome"] != "ok":
        state = FAILED
    elif age is not None and age > stale_after:
        state = STALE
    elif last["read_errors"] or last["parse_failures"]:
        state = DEGRADED
    else:
        state = OK

    return SyncState(
        state=state,
        last_attempt_at=last["started_at"] if last else None,
        last_success_at=ok["finished_at"] if ok else None,
        age_seconds=age,
        consecutive_failures=failures,
        last_error=(last["mbsync_error"] if last else None),
        index_epoch=store.epoch(conn),
    )


def warnings_for(state: SyncState, *, stale_after: Optional[int] = None) -> list[dict]:
    """What to attach to an otherwise ordinary 200 so an empty page is never mistaken for
    a quiet mailbox."""
    stale_after = config.STALE_AFTER if stale_after is None else stale_after
    out: list[dict] = []
    if state.state in (FAILED, NEVER_SYNCED):
        out.append({
            "code": "sync_failing",
            "message": "the mailbox is not being refreshed; results may be incomplete",
            "detail": {"state": state.state,
                       "consecutive_failures": state.consecutive_failures},
        })
    elif state.state == STALE:
        out.append({
            "code": "sync_stale",
            "message": f"last successful sync {state.age_seconds}s ago",
            "detail": {"age_seconds": state.age_seconds,
                       "threshold_seconds": stale_after},
        })
    elif state.state == DEGRADED:
        out.append({
            "code": "sync_degraded",
            "message": "the last scan could not read or parse every message",
            "detail": {},
        })
    return out


def classification_warnings(conn, *, stale_after: Optional[int] = None) -> list[dict]:
    """What to attach to a list response so an empty `?label=` page can be explained.

    This is the countermeasure that makes label filtering safe to rely on. Without it,
    "you have no receipts" and "the classifier has been down since Thursday" are the same
    200, and the consumer has no way to tell which one it received.

    Deliberately separate from `sync.state`: overloading that would make an mbsync failure
    and a GPU failure indistinguishable, and they need different responses.
    """
    from . import classifier as classifier_mod

    stale_after = config.CLASSIFY_STALE_AFTER if stale_after is None else stale_after
    try:
        stats = classifier_mod.queue_stats(conn)
    except sqlite3.Error:
        return []

    out: list[dict] = []
    if stats["failed"]:
        out.append({
            "code": "classification_failing",
            "message": "some messages could not be classified; labels may be incomplete",
            "detail": {"failed": stats["failed"], "last_error": stats["last_error"]},
        })
    age = _age(stats["oldest_pending_at"])
    if stats["pending"] and age is not None and age > stale_after:
        out.append({
            "code": "classification_backlog",
            "message": "messages are waiting to be classified; this is not 'no labels'",
            "detail": {"pending": stats["pending"], "oldest_pending_age_seconds": age},
        })
    return out


def readiness(conn: sqlite3.Connection, maildir: Optional[Path],
              *, uptime_seconds: float = 1e9) -> tuple[bool, dict]:
    """(ready, checks). 503 names what failed.

    A locked or missing database means "do not send traffic yet", not "kill the process" —
    the same distinction `jobtracker/server.py:_readiness` draws.

    Note what is deliberately NOT checked: whether there is any new mail. Zero new mail is
    a healthy Tuesday.
    """
    checks: dict[str, dict] = {}

    try:
        conn.execute("SELECT 1").fetchone()
        checks["db"] = {"ok": True}
    except sqlite3.Error as exc:
        checks["db"] = {"ok": False, "error": type(exc).__name__}

    if maildir is None:
        checks["maildir"] = {"ok": False, "error": "not configured"}
    elif not md.is_maildir(maildir):
        # Printing "0 messages" for an unmounted volume is the failure this whole service
        # is meant to make impossible.
        checks["maildir"] = {"ok": False, "error": "missing or not a Maildir",
                             "path": str(maildir)}
    else:
        checks["maildir"] = {"ok": True, "folders": len(md.discover_folders(maildir))}

    state = sync_state(conn)
    if state.state == NEVER_SYNCED and uptime_seconds < config.STARTUP_GRACE:
        # A cold start must not flap while the first sync runs. It must also never read as
        # fresh: NULL falling through a `>` comparison as if it were recent is how a
        # service that has never worked reports itself healthy.
        checks["sync"] = {"ok": True, "state": state.state, "note": "startup grace"}
    else:
        checks["sync"] = {
            "ok": state.state in (OK, DEGRADED),
            "state": state.state,
            "age_seconds": state.age_seconds,
        }

    return all(c["ok"] for c in checks.values()), checks
