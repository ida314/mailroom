"""Running mbsync, and turning what happened into evidence.

mbsync is a subprocess of this service rather than a sidecar container or a host timer,
and that is the decision the whole write story rests on. A sidecar sharing the Maildir
volume would need cross-container mutual exclusion invented from scratch; a host timer
would put the credential outside the service that is supposed to own mail access. As a
child process, its exit code, its stderr and its duration all become a `sync_runs` row —
which matters because the alternative is "IMAP auth is failing" degrading into "no new
mail", the exact failure this service exists to prevent.

One lock covers the whole cycle. Nothing else in the process may touch the Maildir while
mbsync is running, and since mbsync only runs from here, that is a `threading.Lock` rather
than a distributed problem.
"""

from __future__ import annotations

import logging
import os
import re
import signal
import sqlite3
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from . import annotate, config, index, maildirfs as md, store

# What is kept from a failed run. Enough to see an auth failure or a TLS error; not so
# much that a wall of protocol chatter lands in the database.
STDERR_TAIL = 4000

log = logging.getLogger("emailtracker.sync")

_USERINFO = re.compile(r"(?i)\b(imaps?|smtps?)://[^:\s]+:[^@\s]+@")
_PASSWORD_WORD = re.compile(r"(?i)(pass(word)?\s*[:=]\s*)\S+")


@dataclass(frozen=True)
class SyncOutcome:
    run_id: int
    outcome: str          # ok | mbsync_failed | scan_failed | timeout | cannot_run
    mbsync_exit: Optional[int] = None
    error: str = ""
    created: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def ok(self) -> bool:
        return self.outcome == "ok"


def scrub(text: str, secret: str = "") -> str:
    """Remove anything credential-shaped from text before it is stored or logged.

    mbsync echoes the connection URL in some error paths, and a password in a database row
    is a password on disk in a second place. The known secret is removed by value; the
    patterns catch the shapes it could take in text we have not seen.
    """
    out = text or ""
    if secret:
        out = out.replace(secret, "«redacted»")
    out = _USERINFO.sub(r"\1://«redacted»@", out)
    out = _PASSWORD_WORD.sub(r"\1«redacted»", out)
    return out


class Syncer:
    """Owns the mail cycle: preflight, mbsync, scan. Never runs two at once."""

    def __init__(
        self,
        db_path: Path,
        maildir: Optional[Path],
        *,
        mbsync_bin: str = "",
        config_path: Optional[Path] = None,
        channel: str = "",
        timeout: int = 0,
        account: str = "",
        password_file: Optional[Path] = None,
        annotations_path: Optional[Path] = None,
    ):
        self.db_path = Path(db_path)
        self.annotations_path = (
            annotations_path if annotations_path is not None else config.ANNOTATIONS_PATH
        )
        self.maildir = maildir
        self.mbsync_bin = mbsync_bin or config.MBSYNC_BIN
        self.config_path = config_path if config_path is not None else config.MBSYNC_CONFIG
        self.channel = channel or config.MBSYNC_CHANNEL
        self.timeout = timeout or config.SYNC_TIMEOUT
        self.account = account or config.ACCOUNT_ADDRESS
        self.password_file = (
            password_file if password_file is not None else config.IMAP_PASSWORD_FILE
        )

        # The one lock. Held across mbsync AND the scan, and it is the lock the write path
        # will take too, so a flag write can never land mid-sync.
        self.lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._running_id: Optional[int] = None
        self._conns = threading.local()
        self._crashes = 0

    def _annotations(self):
        """A READ connection onto the label store, or None if it is not there yet.

        None is a legitimate steady state, not an error: an instance that has never
        labelled anything has no such file, and mail must keep flowing regardless. What it
        must NOT do is look like "there are no labels" -- index.scan leaves every stored
        hash alone when this is None, and records that it did.
        """
        try:
            return annotate.reader(self.annotations_path)
        except annotate.AnnotationsUnavailable:
            return None
        except sqlite3.Error:
            return None

    @property
    def conn(self):
        """The writer connection, belonging to whichever thread is running the cycle.

        SQLite objects are bound to the thread that created them, so a connection opened
        in the main thread cannot be used by the sync worker. Opening it lazily, here,
        keeps "one writer at a time" true (the lock guarantees that) without requiring the
        connection to be created in the same place the loop happens to start.
        """
        conn = getattr(self._conns, "conn", None)
        if conn is None:
            conn = self._conns.conn = store.connect(self.db_path)
        return conn

    # -- the cycle ----------------------------------------------------------------------
    def run_once(self, trigger: str = "manual") -> SyncOutcome:
        with self.lock:
            return self._cycle(trigger)

    def _cycle(self, trigger: str) -> SyncOutcome:
        run_id = self._begin(trigger)
        self._running_id = run_id
        try:
            problem = self._preflight()
            if problem:
                return self._finish(run_id, "cannot_run", error=problem)

            code, err, elapsed_ms = self._run_mbsync()
            if code == "timeout":
                return self._finish(run_id, "timeout", error=err, mbsync_ms=elapsed_ms)
            if code not in (0, None):
                # Do NOT scan. mbsync may have stopped partway through a folder, and a
                # scan of a half-written store is exactly how a healthy message looks
                # like a vanished one.
                return self._finish(run_id, "mbsync_failed", mbsync_exit=code,
                                    error=err, mbsync_ms=elapsed_ms)

            try:
                result = index.scan(self.conn, self.maildir, account=self.account,
                                    ann=self._annotations())
            except Exception as exc:  # noqa: BLE001 — a scan crash is a run outcome
                return self._finish(run_id, "scan_failed", error=type(exc).__name__,
                                    mbsync_exit=code, mbsync_ms=elapsed_ms)

            return self._finish(
                run_id,
                "ok" if result.ok else "scan_failed",
                mbsync_exit=code,
                mbsync_ms=elapsed_ms,
                result=result,
            )
        finally:
            self._running_id = None

    def _preflight(self) -> str:
        """Refuse to run rather than run against something that is not the mailbox."""
        if self.maildir is None:
            return "no maildir configured"
        if not md.is_maildir(self.maildir):
            return f"not a Maildir: {self.maildir}"
        if self.password_file is not None and not self.password_file.exists():
            return f"password file missing: {self.password_file}"

        # The store looking empty when the index says otherwise means the volume did not
        # mount, or something removed the mail. Either way, running mbsync now is how a
        # local absence becomes a remote deletion under the wrong Remove setting -- and
        # scanning it is how every consumer gets told their mail is gone.
        indexed = self.conn.execute(
            "SELECT COUNT(*) FROM message_files WHERE deleted_at IS NULL"
        ).fetchone()[0]
        if indexed:
            on_disk = any(
                True
                for name, path in md.discover_folders(self.maildir)
                for _ in md.scan_folder(path, name)
            )
            if not on_disk:
                return (
                    f"{indexed} message(s) indexed but the Maildir is empty; refusing to "
                    f"sync or scan. Check the mount, then run `email-tracker doctor`."
                )
        return ""

    def _run_mbsync(self) -> tuple[object, str, int]:
        argv = [self.mbsync_bin]
        if self.config_path:
            argv += ["-c", str(self.config_path)]
        argv.append(self.channel or "-a")

        secret = ""
        if self.password_file is not None:
            try:
                secret = self.password_file.read_text().strip()
            except OSError:
                secret = ""

        started = time.monotonic()
        try:
            proc = subprocess.Popen(
                argv,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,  # its own process group, so a timeout kills children
                text=True,
            )
        except OSError as exc:
            return 127, scrub(f"{self.mbsync_bin}: {exc.strerror}", secret), 0

        try:
            _, err = proc.communicate(timeout=self.timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.wait(timeout=10)
            except (ProcessLookupError, OSError, subprocess.TimeoutExpired):
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, OSError):
                    pass
            elapsed = int((time.monotonic() - started) * 1000)
            return "timeout", f"exceeded {self.timeout}s", elapsed

        elapsed = int((time.monotonic() - started) * 1000)
        return proc.returncode, scrub((err or "")[-STDERR_TAIL:], secret), elapsed

    # -- bookkeeping --------------------------------------------------------------------
    def _begin(self, trigger: str) -> int:
        self.conn.execute(
            "INSERT INTO sync_runs (trigger, started_at, outcome) VALUES (?,?, 'running')",
            (trigger, store.utcnow()),
        )
        return self.conn.execute("SELECT last_insert_rowid()").fetchone()[0]

    def _finish(self, run_id: int, outcome: str, *, mbsync_exit=None, error: str = "",
                mbsync_ms: int = 0, result: Optional[index.ScanResult] = None
                ) -> SyncOutcome:
        self.conn.execute(
            "UPDATE sync_runs SET finished_at = ?, outcome = ?, mbsync_exit = ?,"
            " mbsync_ms = ?, mbsync_error = ?, scan_id = ?, scan_ok = ?, files_seen = ?,"
            " created = ?, updated = ?, deleted = ?, parse_failures = ?, read_errors = ?"
            " WHERE id = ?",
            (store.utcnow(), outcome,
             mbsync_exit if isinstance(mbsync_exit, int) else None,
             mbsync_ms, error or None,
             result.scan_id if result else None,
             1 if (result and result.ok) else 0,
             result.files_seen if result else 0,
             result.created if result else 0,
             result.updated if result else 0,
             result.deleted if result else 0,
             result.parse_failures if result else 0,
             result.read_errors if result else 0,
             run_id),
        )
        return SyncOutcome(
            run_id=run_id, outcome=outcome,
            mbsync_exit=mbsync_exit if isinstance(mbsync_exit, int) else None,
            error=error,
            created=result.created if result else 0,
            updated=result.updated if result else 0,
            deleted=result.deleted if result else 0,
        )

    # -- the loop -----------------------------------------------------------------------
    def start(self, interval: Optional[int] = None) -> None:
        interval = config.SYNC_INTERVAL if interval is None else interval
        if self._thread is not None:
            return

        def loop() -> None:
            # Sync once at startup so a restart does not wait a whole interval before the
            # mailbox is current -- and so a broken credential is visible immediately
            # rather than in five minutes.
            self._safe_cycle("startup")
            while not self._stop.is_set():
                self._wake.wait(timeout=interval)
                self._wake.clear()
                if self._stop.is_set():
                    return
                self._safe_cycle("timer")

        self._thread = threading.Thread(target=loop, name="sync", daemon=True)
        self._thread.start()

    def _safe_cycle(self, trigger: str) -> None:
        try:
            self.run_once(trigger)
        except Exception:  # noqa: BLE001 — the loop must outlive any one run
            # Logged, never swallowed. A sync loop that hides its own crashes is the
            # same failure this service exists to prevent, one level up: the mailbox
            # silently stops updating and every response still says 200. The traceback
            # carries source lines, not values, so no message content reaches the log.
            self._crashes += 1
            log.exception("sync cycle raised (%d consecutive)", self._crashes)
            return
        self._crashes = 0

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=5)

    def request(self) -> tuple[Optional[int], bool]:
        """Ask for a sync now. (run_id, started).

        A request arriving while a run is in flight coalesces onto it rather than queueing
        a second one: two consumers polling and both noticing staleness should not produce
        two syncs, and mbsync cannot usefully run twice at once anyway.
        """
        running = self._running_id
        if running is not None:
            return running, False
        self._wake.set()
        return None, True
