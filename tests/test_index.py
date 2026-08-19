"""Reconciliation. Most of these tests describe a way to lose mail, and assert it does
not happen."""

from __future__ import annotations

from pathlib import Path

import pytest

from emailtracker import index, store
from tests.conftest import MULTIPART, NOT_MAIL, NO_MESSAGE_ID, SIMPLE, deliver, snapshot


@pytest.fixture
def db(tmp_path: Path):
    return store.connect(tmp_path / "index.db")


def scan(db, maildir):
    return index.scan(db, maildir, account="dylan@dodds.org")


def test_a_first_scan_indexes_every_message(db, maildir):
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    deliver(maildir / "Archive", MULTIPART, uniq="b,U=2")
    r = scan(db, maildir)

    assert r.created == 2
    assert r.files_seen == 2
    assert r.ok
    ids = {row["id"] for row in db.execute("SELECT id FROM messages")}
    assert ids == {"abc123@example.com", "multi@example.com"}


def test_rescanning_an_unchanged_mailbox_bumps_no_cursor(db, maildir):
    """Without a no-op check, a 5-minute sync re-delivers the whole mailbox 288 times a
    day and every consumer re-processes it."""
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    scan(db, maildir)
    before = store.max_seq(db)

    r = scan(db, maildir)
    assert r.created == 0
    assert store.max_seq(db) == before


def test_a_flag_change_is_delivered_without_rereading_the_file(db, maildir):
    """The common case: mbsync pulling a Seen flag that was set in aerc. A rename changes
    neither size, mtime nor inode, so the flags-only path is exact."""
    p = deliver(maildir, SIMPLE, uniq="a,U=1", flags="")
    scan(db, maildir)
    before = store.max_seq(db)

    p.rename(p.with_name("a,U=1:2,S"))
    scan(db, maildir)

    assert store.max_seq(db) > before
    row = store.message_by_id(db, "abc123@example.com")
    files = store.files_of(db, row["mid"])
    assert files[0]["flags"] == "seen"


def test_indexing_never_writes_to_the_maildir(db, maildir):
    """Writes go to IMAP directly; the Maildir is mbsync's alone. Byte-for-byte."""
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    deliver(maildir, NO_MESSAGE_ID, uniq="b,U=2", subdir="new")
    before = snapshot(maildir)
    scan(db, maildir)
    scan(db, maildir)
    assert snapshot(maildir) == before


def test_a_file_that_is_not_mail_is_counted_and_still_gets_a_cursor(db, maildir):
    """Skipping it silently is what turns a quarantined file into "no new mail"."""
    deliver(maildir, NOT_MAIL, uniq="junk,U=9", flags="")
    r = scan(db, maildir)

    assert r.parse_failures == 1
    assert r.degraded
    row = db.execute("SELECT * FROM messages WHERE parse_error IS NOT NULL").fetchone()
    assert row is not None
    assert row["cursor_seq"] > 0


def test_one_vanished_file_is_not_a_tombstone_until_a_second_clean_scan_misses_it(db, maildir):
    """POSIX permits readdir to omit entries being renamed while it runs — which is
    exactly what mbsync does — so a single miss is not evidence of deletion."""
    for i in range(20):
        deliver(maildir, SIMPLE.replace(b"abc123", b"id%03d" % i), uniq=f"m{i},U={i}")
    scan(db, maildir)
    (maildir / "cur" / "m0,U=0:2,").unlink()

    r = scan(db, maildir)
    assert r.deleted == 0
    assert store.message_by_id(db, "id000@example.com")["state"] == "present"

    r = scan(db, maildir)
    assert r.deleted == 1
    row = store.message_by_id(db, "id000@example.com")
    assert row["state"] == "deleted"
    assert row["deleted_at"] is not None


def test_a_tombstone_is_delivered_to_pollers(db, maildir):
    for i in range(20):
        deliver(maildir, SIMPLE.replace(b"abc123", b"id%03d" % i), uniq=f"m{i},U={i}")
    scan(db, maildir)
    cursor = store.max_seq(db)

    (maildir / "cur" / "m0,U=0:2,").unlink()
    scan(db, maildir)
    scan(db, maildir)

    rows, _, _wm = store.messages_since(db, since=cursor, limit=100)
    assert [r["id"] for r in rows] == ["id000@example.com"]
    assert rows[0]["state"] == "deleted"


def test_a_folder_that_loses_everything_at_once_halts_instead_of_tombstoning(db, maildir):
    """An unmounted volume, a UIDVALIDITY reset mid-flight, an rm -rf. Whatever it was, it
    is not a human deleting mail one message at a time, and telling every consumer their
    data is gone is not recoverable."""
    for i in range(20):
        deliver(maildir, SIMPLE.replace(b"abc123", b"id%03d" % i), uniq=f"m{i},U={i}")
    scan(db, maildir)

    for f in (maildir / "cur").iterdir():
        f.unlink()

    r = scan(db, maildir)
    assert r.sweep_halted == ["INBOX"]
    assert r.deleted == 0
    r = scan(db, maildir)
    assert r.deleted == 0
    assert store.message_by_id(db, "id000@example.com")["state"] == "present"


def test_a_message_that_reappears_is_resurrected_not_duplicated(db, maildir):
    """A move done in aerc arrives as a delete in one folder and a create in another, and
    the halves can land in different cycles. Two rows for one message would make every
    consumer see a spurious deletion."""
    for i in range(20):
        deliver(maildir, SIMPLE.replace(b"abc123", b"id%03d" % i), uniq=f"m{i},U={i}")
    scan(db, maildir)

    (maildir / "cur" / "m0,U=0:2,").unlink()
    scan(db, maildir)
    scan(db, maildir)
    assert store.message_by_id(db, "id000@example.com")["state"] == "deleted"

    deliver(maildir / "Archive", SIMPLE.replace(b"abc123", b"id000"), uniq="m0,U=77")
    scan(db, maildir)

    rows = db.execute(
        "SELECT * FROM messages WHERE id = 'id000@example.com'"
    ).fetchall()
    assert len(rows) == 1
    assert rows[0]["state"] == "present"


def test_mail_you_sent_yourself_is_flagged_as_outbound(db, maildir):
    """Sent is synced, and without this a consumer will propose an application stage from
    a message you wrote."""
    mine = SIMPLE.replace(b"recruiting@example.com", b"dylan@dodds.org")
    deliver(maildir / "Archive", mine, uniq="s,U=1")
    scan(db, maildir)
    assert store.message_by_id(db, "abc123@example.com")["is_own_outbound"] == 1


def test_a_reply_joins_its_parents_thread(db, maildir):
    deliver(maildir, SIMPLE, uniq="a,U=1")
    reply = SIMPLE.replace(b"<abc123@example.com>", b"<reply1@example.com>")
    reply = reply.replace(b"Subject:", b"In-Reply-To: <abc123@example.com>\nSubject:")
    deliver(maildir, reply, uniq="b,U=2")
    scan(db, maildir)

    parent = store.message_by_id(db, "abc123@example.com")
    child = store.message_by_id(db, "reply1@example.com")
    assert child["thread_id"] == parent["thread_id"] == "abc123@example.com"


def test_attachments_are_indexed_as_metadata_and_the_bytes_stay_on_disk(db, maildir):
    deliver(maildir, MULTIPART, uniq="a,U=1")
    scan(db, maildir)
    row = store.message_by_id(db, "multi@example.com")
    assert row["has_attachments"] == 1
    atts = store.attachments_of(db, row["mid"])
    assert [a["filename"] for a in atts] == ["offer.pdf"]


def test_full_text_search_finds_a_message_by_its_body(db, maildir):
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir)
    hits = db.execute(
        "SELECT m.id FROM messages_fts f JOIN messages m ON m.mid = f.rowid "
        "WHERE messages_fts MATCH 'screen'"
    ).fetchall()
    assert [h["id"] for h in hits] == ["abc123@example.com"]


def test_folder_counts_reflect_what_is_actually_there(db, maildir):
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    deliver(maildir, NO_MESSAGE_ID, uniq="b,U=2", subdir="new")
    scan(db, maildir)
    inbox = {r["name"]: r for r in store.folder_rows(db)}["INBOX"]
    assert inbox["message_count"] == 2
    assert inbox["unseen_count"] == 1


def test_a_reply_indexed_before_its_parent_still_joins_the_thread(db, maildir):
    """`scandir` returns no particular order, and mail arrives out of order anyway. If
    threading were first-seen-wins, which message led a thread would depend on directory
    layout — and a reply whose parent arrived a day later would be stranded forever."""
    reply = SIMPLE.replace(b"<abc123@example.com>", b"<reply1@example.com>")
    reply = reply.replace(b"Subject:", b"In-Reply-To: <abc123@example.com>\nSubject:")
    deliver(maildir, reply, uniq="z,U=2")
    scan(db, maildir)
    assert store.message_by_id(db, "reply1@example.com")["thread_id"] == "reply1@example.com"

    cursor = store.max_seq(db)
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir)

    child = store.message_by_id(db, "reply1@example.com")
    assert child["thread_id"] == "abc123@example.com"
    # The regrouping is a real change, so a poller is told about it.
    rows, _, _wm = store.messages_since(db, since=cursor, limit=10)
    assert "reply1@example.com" in {r["id"] for r in rows}


def test_a_new_message_consumes_exactly_one_cursor_number(db, maildir):
    """Indexing and settling are two halves of creating a row, not a create followed by a
    change. Two numbers per message would also report every first scan as N new and N
    changed, which reads as though something was modified on the way in."""
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    r = scan(db, maildir)
    assert (r.created, r.updated) == (1, 0)
    assert store.max_seq(db) == 1

    row = store.message_by_id(db, "abc123@example.com")
    assert row["cursor_seq"] == row["first_indexed_seq"] == 1


def test_a_created_message_is_labelled_created_and_a_flag_change_updated(db, maildir):
    p = deliver(maildir, SIMPLE, uniq="a,U=1", flags="")
    scan(db, maildir)
    cursor = store.max_seq(db)
    p.rename(p.with_name("a,U=1:2,S"))
    r = scan(db, maildir)
    assert (r.created, r.updated) == (0, 1)
    rows, _, _wm = store.messages_since(db, since=cursor, limit=10)
    assert [x["id"] for x in rows] == ["abc123@example.com"]
