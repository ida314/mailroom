"""Reading a Maildir. Path in, bytes out. This module never writes.

That is the whole contract, and it is enforced three ways: there is no function here that
opens a file for writing, creates a directory, or renames anything; `mailbox.Maildir` is
never constructed (its `create` argument defaults to **True**, so a typo'd path would
silently manufacture directories inside — or beside — the mail store); and a test takes a
byte-for-byte snapshot of a fixture Maildir before and after a full scan.

job-tracker holds the same rule for a consumer (`jobtracker/maildir.py`). Here it holds
for the service that owns the mailbox, because writes go to IMAP directly rather than
through the Maildir — see docs/design.md. mbsync is the only writer of these files.

Enumeration covers `cur/` and `new/` **only**. The mailbox directory itself holds
mbsync's `.mbsyncstate`, `.mbsyncstate.journal` and `.uidvalidity`; a scanner that walked
one level too high would try to parse sync state as mail.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional

# The six flags Maildir defines. There are no others: arbitrary IMAP keywords have no
# on-disk encoding here, which is why tags are set over IMAP and never inferred from a
# filename. Order in a filename must be ASCII-ascending; every MUA assumes it.
FLAG_CHARS = {
    "D": "draft",
    "F": "flagged",
    "P": "passed",
    "R": "replied",
    "S": "seen",
    "T": "trashed",
}
FLAG_NAMES = {v: k for k, v in FLAG_CHARS.items()}

SUBDIRS = ("cur", "new")
_MAILDIR_MARKERS = ("cur", "new", "tmp")


@dataclass(frozen=True)
class MailFile:
    """One file in a Maildir, as the scanner sees it.

    `uniq` — everything before the ':' — is stable across flag changes, which rewrite only
    the info suffix. It is the natural key for a physical file. The full `name` is not: it
    changes every time a flag does.
    """

    folder: str
    subdir: str
    name: str
    uniq: str
    flags: frozenset[str]  # long names, e.g. {'seen', 'flagged'}
    size_bytes: int
    mtime_ns: int
    inode: int
    path: Path

    @property
    def seen(self) -> bool:
        return "seen" in self.flags

    @property
    def trashed(self) -> bool:
        """Deleted upstream. Under `Expunge None` mbsync never unlinks a file, so an
        upstream deletion arrives as this flag rather than as a vanish we must infer."""
        return "trashed" in self.flags


@dataclass(frozen=True)
class MailRead:
    """A read attempt. `error` non-empty means the file could not be read at all.

    Never an exception: one quarantined file must not hide the four thousand behind it,
    and a failed read must be counted rather than silently contribute to "no new mail".
    """

    file: MailFile
    raw: bytes = b""
    error: str = ""

    @property
    def ok(self) -> bool:
        return not self.error


def is_maildir(path: Optional[Path]) -> bool:
    """True when `path` is a Maildir folder — cur/, new/ and tmp/ all present."""
    if path is None:
        return False
    try:
        return all((path / d).is_dir() for d in _MAILDIR_MARKERS)
    except OSError:
        return False


def discover_folders(root: Path) -> list[tuple[str, Path]]:
    """(folder_name, directory) for every Maildir under `root`, sorted by name.

    Handles both layouts mbsync can produce without being told which is in use: `Verbatim`
    (a folder is a plain subdirectory) and `Maildir++` (a folder is a dotted subdirectory,
    `.Archive`). The leading dot is stripped from the reported name so a consumer sees
    'Archive' either way, and INBOX is reported as INBOX whether it is the root itself or
    a subdirectory of it.
    """
    found: list[tuple[str, Path]] = []
    if is_maildir(root):
        found.append(("INBOX", root))

    try:
        entries = sorted(os.scandir(root), key=lambda e: e.name)
    except OSError:
        return found

    for entry in entries:
        if not entry.is_dir(follow_symlinks=False):
            continue
        if entry.name in _MAILDIR_MARKERS:
            continue
        child = Path(entry.path)
        if is_maildir(child):
            found.append((entry.name.lstrip("."), child))
        # One level of nesting under Verbatim (INBOX/Archive). Deeper hierarchies are
        # reported by their leaf name only, which is what IMAP folder names look like
        # to a consumer anyway.
        found.extend(
            (name, path)
            for name, path in discover_folders(child)
            if name != "INBOX"
        )

    seen: set[Path] = set()
    unique: list[tuple[str, Path]] = []
    for name, path in found:
        if path not in seen:
            seen.add(path)
            unique.append((name, path))
    return sorted(unique, key=lambda pair: pair[0])


def parse_flags(name: str) -> frozenset[str]:
    """Flags out of a Maildir filename. A file in `new/` has no info section at all, so
    it necessarily has no flags — which is exactly what "unread" means on disk."""
    _, sep, info = name.partition(":")
    if not sep or not info.startswith("2,"):
        return frozenset()
    return frozenset(
        FLAG_CHARS[c] for c in info[2:] if c in FLAG_CHARS
    )


def uniq_of(name: str) -> str:
    """The part of the filename that survives a flag change."""
    return name.partition(":")[0]


def scan_folder(directory: Path, folder: str) -> Iterator[MailFile]:
    """Every message file in one folder's cur/ and new/.

    Deliberately does not `open()` anything. The flags, size and mtime a change-detection
    pass needs are all in the directory entry, so a full sweep of a large mailbox costs
    one `scandir` per folder and no reads at all — which is what makes "rescan everything
    after each sync" cheaper than watching the tree with inotify.

    **Raises OSError if a directory cannot be listed.** Swallowing that would report an
    unreadable folder as an empty one, and the caller would then conclude every message in
    it had been deleted. A single unreadable *entry* is still skipped rather than fatal —
    one quarantined file must not hide the four thousand behind it — but a folder that
    cannot be enumerated is not evidence about its contents.
    """
    for subdir in SUBDIRS:
        target = directory / subdir
        with os.scandir(target) as entries:
            for entry in entries:
                if entry.name.startswith("."):
                    continue  # mbsync state, and Maildir says nothing else lives here
                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    stat = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                yield MailFile(
                    folder=folder,
                    subdir=subdir,
                    name=entry.name,
                    uniq=uniq_of(entry.name),
                    flags=parse_flags(entry.name),
                    size_bytes=stat.st_size,
                    mtime_ns=stat.st_mtime_ns,
                    inode=stat.st_ino,
                    path=Path(entry.path),
                )


def read(mail_file: MailFile) -> MailRead:
    """The bytes of one message. Never raises."""
    try:
        return MailRead(file=mail_file, raw=mail_file.path.read_bytes())
    except OSError as exc:
        return MailRead(file=mail_file, error=f"{type(exc).__name__}: {exc.strerror}")
    except Exception as exc:  # noqa: BLE001 — a read must never end a scan
        return MailRead(file=mail_file, error=type(exc).__name__)
