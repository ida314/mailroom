from __future__ import annotations

import os
from pathlib import Path

import pytest


def make_maildir(root: Path, folders=("INBOX", "Archive")) -> Path:
    """A Maildir laid out the way mbsync's `SubFolders Verbatim` produces one."""
    root.mkdir(parents=True, exist_ok=True)
    for sub in ("cur", "new", "tmp"):
        (root / sub).mkdir(exist_ok=True)
    for folder in folders:
        if folder == "INBOX":
            continue
        for sub in ("cur", "new", "tmp"):
            (root / folder / sub).mkdir(parents=True, exist_ok=True)
    # mbsync keeps its sync state inside the mailbox directory (SyncState *). A scanner
    # that walked one level too high would try to parse these as mail.
    (root / ".mbsyncstate").write_text("FarUidValidity 1\n")
    (root / ".uidvalidity").write_text("1\n")
    return root


def deliver(folder: Path, raw: bytes, *, uniq: str, flags: str = "", subdir="cur") -> Path:
    name = uniq if subdir == "new" else f"{uniq}:2,{flags}"
    path = folder / subdir / name
    path.write_bytes(raw)
    return path


SIMPLE = b"""\
Message-ID: <abc123@example.com>
From: Example Recruiting <recruiting@example.com>
To: dylan@dodds.org
Subject: Your application
Date: Mon, 17 Aug 2026 09:12:44 -0400
Content-Type: text/plain; charset=utf-8

We would like to schedule a screen.
"""

MULTIPART = b"""\
Message-ID: <multi@example.com>
From: HR <hr@example.com>
To: dylan@dodds.org
Subject: Offer
Date: Tue, 18 Aug 2026 10:00:00 +0000
MIME-Version: 1.0
Content-Type: multipart/mixed; boundary="OUTER"

--OUTER
Content-Type: multipart/alternative; boundary="INNER"

--INNER
Content-Type: text/plain; charset=utf-8

Congratulations, the offer is attached.
--INNER
Content-Type: text/html; charset=utf-8

<html><body><p>Congratulations, the offer is attached.</p></body></html>
--INNER--
--OUTER
Content-Type: application/pdf; name="offer.pdf"
Content-Disposition: attachment; filename="offer.pdf"
Content-Transfer-Encoding: base64

JVBERi0xLjQK
--OUTER--
"""

NO_MESSAGE_ID = b"""\
From: newsletter@example.com
Subject: This week in tech
Date: Wed, 19 Aug 2026 08:00:00 +0000

Stripe, Ramp and more.
"""

NOT_MAIL = b"\x00\x01\x02 this was never a message \xff\xfe"


@pytest.fixture
def maildir(tmp_path: Path) -> Path:
    return make_maildir(tmp_path / "mail")


def snapshot(root: Path) -> dict:
    """Every path under root with its size, mtime and inode. Used to prove nothing wrote."""
    out = {}
    for dirpath, dirnames, filenames in os.walk(root):
        for name in list(dirnames) + list(filenames):
            p = Path(dirpath) / name
            st = p.lstat()
            out[str(p.relative_to(root))] = (st.st_size, st.st_mtime_ns, st.st_ino)
    return out
