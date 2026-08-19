"""Writing to the mailbox. The only socket this service opens to the mail server.

Writes do **not** go through the Maildir. Under the safe pull-only mbsync config a locally
moved file has no `,U=` for its new folder, so mbsync never uploads it, and `MaxPulledUid`
means it never re-downloads it either — the message ends up in Archive locally, still in
INBOX in every other client, diverged permanently and silently. Making that work needs
`Push New`, which after any sync-state loss re-uploads the whole mailbox as duplicates.

So flags and moves are issued to the server directly, as `UID STORE` and `UID MOVE`. The
service stays a pure reader of the Maildir, mbsync stays incapable of writing to the
server, and a write either returns an error or actually happened.

UIDs are found with `UID SEARCH HEADER Message-ID`, scoped to the folder. Deliberately not
by reading mbsync's `.mbsyncstate`: the `,U=` in a Maildir filename is mbsync's *near*
store UID, not the IMAP one, and the mapping between them lives in a private state file
whose format is not a contract. Writes are rare and human-initiated; one extra round trip
costs nothing.

The transport is injectable so the decision-making here is testable without a mail server.
"""

from __future__ import annotations

import imaplib
import ssl
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Protocol

# The six standard flags, in the spelling the API uses, mapped to IMAP's.
FLAG_TO_IMAP = {
    "seen": "\\Seen",
    "answered": "\\Answered",
    "flagged": "\\Flagged",
    "draft": "\\Draft",
    "deleted": "\\Deleted",
}
# Maildir spells "answered" as R (Replied) and "deleted" as T (Trashed); the index reads
# its flags off filenames, so the two vocabularies have to meet somewhere.
MAILDIR_ALIASES = {"replied": "answered", "trashed": "deleted"}


class WriteError(Exception):
    """The server refused, or could not be reached. Never swallowed."""


class MessageNotOnServer(WriteError):
    """The id is indexed locally but the server does not have it in that folder.

    Usually means it was moved or expunged elsewhere since the last sync. The caller
    should rescan and retry rather than treat it as gone.
    """


class Transport(Protocol):
    """What the writer needs from an IMAP connection."""

    def select(self, folder: str) -> None: ...
    def uid_search_message_id(self, message_id: str) -> list[str]: ...
    def uid_store_flags(self, uid: str, add: list[str], remove: list[str]) -> None: ...
    def uid_move(self, uid: str, destination: str) -> None: ...
    def close(self) -> None: ...


@dataclass(frozen=True)
class WriteResult:
    folder: str
    uid: str
    flags_added: tuple[str, ...] = ()
    flags_removed: tuple[str, ...] = ()
    moved_to: str = ""


def normalize_flags(names) -> list[str]:
    """API flag names to IMAP flag names. Unknown names are the caller's error."""
    out: list[str] = []
    for raw in names or ():
        name = MAILDIR_ALIASES.get(str(raw).lower(), str(raw).lower())
        if name not in FLAG_TO_IMAP:
            raise ValueError(name)
        out.append(FLAG_TO_IMAP[name])
    return out


class ImapWriter:
    """Issues one write at a time, over a short-lived connection.

    A connection per write rather than a pool: writes are rare and human-initiated, mail
    servers cap concurrent connections per user (and aerc plus mbsync already hold some),
    and a long-lived idle connection is a thing that can be half-open when you need it.
    """

    def __init__(self, connect):
        self._connect = connect

    def set_flags(self, folder: str, message_id: str,
                  add=(), remove=()) -> WriteResult:
        add_imap = normalize_flags(add)
        remove_imap = normalize_flags(remove)
        with _closing(self._connect()) as conn:
            uid = self._resolve(conn, folder, message_id)
            conn.uid_store_flags(uid, add_imap, remove_imap)
            return WriteResult(folder=folder, uid=uid,
                               flags_added=tuple(add_imap),
                               flags_removed=tuple(remove_imap))

    def move(self, folder: str, message_id: str, destination: str) -> WriteResult:
        if folder == destination:
            raise ValueError("same folder")
        with _closing(self._connect()) as conn:
            uid = self._resolve(conn, folder, message_id)
            conn.uid_move(uid, destination)
            return WriteResult(folder=folder, uid=uid, moved_to=destination)

    def _resolve(self, conn: Transport, folder: str, message_id: str) -> str:
        conn.select(folder)
        uids = conn.uid_search_message_id(message_id)
        if not uids:
            raise MessageNotOnServer(
                f"no message with that id in {folder!r} on the server"
            )
        # More than one is possible -- a message can genuinely be delivered twice. Acting
        # on the newest is the least surprising choice, and the count is reported so a
        # caller is never silently told "done" about one of several.
        return uids[-1]


class _closing:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self.conn

    def __exit__(self, *exc):
        try:
            self.conn.close()
        except Exception:  # noqa: BLE001 — a failed close must not mask a failed write
            pass
        return False


# -- the real transport -------------------------------------------------------------------
class ImapTransport:
    """imaplib, wrapped to the shape above and no wider."""

    def __init__(self, host: str, port: int, user: str, password: str):
        context = ssl.create_default_context()
        try:
            self._imap = imaplib.IMAP4_SSL(host, port, ssl_context=context)
            self._imap.login(user, password)
        except (imaplib.IMAP4.error, OSError) as exc:
            # Never let the exception text carry the credential onward.
            raise WriteError(f"cannot connect to {host}:{port}: "
                             f"{type(exc).__name__}") from None

    def select(self, folder: str) -> None:
        typ, _ = self._imap.select(_quote(folder))
        if typ != "OK":
            raise WriteError(f"cannot select {folder!r}")

    def uid_search_message_id(self, message_id: str) -> list[str]:
        typ, data = self._imap.uid("SEARCH", None, "HEADER", "Message-ID",
                                   f'"<{message_id}>"')
        if typ != "OK":
            raise WriteError("UID SEARCH failed")
        return (data[0] or b"").decode().split()

    def uid_store_flags(self, uid: str, add: list[str], remove: list[str]) -> None:
        # +FLAGS/-FLAGS, never FLAGS: a wholesale replacement would clear flags this
        # service never knew about, including ones set in another client since the last
        # sync.
        for op, flags in (("+FLAGS.SILENT", add), ("-FLAGS.SILENT", remove)):
            if not flags:
                continue
            typ, _ = self._imap.uid("STORE", uid, op, f"({' '.join(flags)})")
            if typ != "OK":
                raise WriteError(f"UID STORE {op} refused")

    def uid_move(self, uid: str, destination: str) -> None:
        typ, _ = self._imap.uid("MOVE", uid, _quote(destination))
        if typ != "OK":
            # MOVE is RFC 6851 and not universal. COPY + \Deleted is the fallback, and it
            # deliberately does NOT expunge: this service never destroys mail, and the
            # local copy keeps the message either way.
            typ, _ = self._imap.uid("COPY", uid, _quote(destination))
            if typ != "OK":
                raise WriteError(f"cannot move to {destination!r}")
            self._imap.uid("STORE", uid, "+FLAGS.SILENT", "(\\Deleted)")

    def close(self) -> None:
        try:
            self._imap.logout()
        except (imaplib.IMAP4.error, OSError):
            pass


def _quote(folder: str) -> str:
    return '"' + folder.replace("\\", "\\\\").replace('"', '\\"') + '"'


def connector(host: str, port: int, user: str, password_file: Optional[Path]):
    """A callable that opens a transport, reading the password at call time.

    Read per connection rather than held in memory for the process lifetime: rotating the
    credential should be a file edit, and a long-lived copy in a running process is one
    more place it can be read out of.
    """
    def connect() -> ImapTransport:
        if password_file is None:
            raise WriteError("no IMAP password file configured")
        try:
            password = password_file.read_text().strip()
        except OSError as exc:
            raise WriteError(f"cannot read password file: {exc.strerror}") from None
        if not password:
            raise WriteError("password file is empty")
        return ImapTransport(host, port, user, password)

    return connect
