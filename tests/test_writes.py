"""The write path. A fake transport records what was actually put on the wire, so the
decisions here are testable without a mail server."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emailtracker import imapwrite, index, store
from emailtracker.api.app import create_app
from tests.conftest import SIMPLE, deliver

TOKEN = "r" * 40
WRITE_TOKEN = "w" * 40


class FakeTransport:
    """An IMAP server that says yes, and remembers what it was asked."""

    def __init__(self, log: list, uids=("7",), fail_on: str = ""):
        self.log = log
        self.uids = list(uids)
        self.fail_on = fail_on
        self.selected = ""

    def select(self, folder):
        self.selected = folder
        self.log.append(("select", folder))

    def uid_search_message_id(self, message_id):
        self.log.append(("search", self.selected, message_id))
        return list(self.uids)

    def uid_store_flags(self, uid, add, remove):
        if self.fail_on == "store":
            raise imapwrite.WriteError("mailbox is read-only")
        self.log.append(("store", self.selected, uid, tuple(add), tuple(remove)))

    def uid_move(self, uid, destination):
        if self.fail_on == "move":
            raise imapwrite.WriteError("cannot move")
        self.log.append(("move", self.selected, uid, destination))

    def close(self):
        self.log.append(("close",))


@pytest.fixture
def clients_file(tmp_path: Path) -> Path:
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        {"name": "job-tracker", "token": TOKEN, "scopes": ["read"]},
        {"name": "cli", "token": WRITE_TOKEN, "scopes": ["read", "write"]},
    ]}))
    p.chmod(0o400)
    return p


@pytest.fixture
def wire() -> list:
    return []


@pytest.fixture
def build(tmp_path, maildir, clients_file, wire):
    def make(*, uids=("7",), fail_on="", with_writer=True):
        db = tmp_path / "index.db"
        conn = store.connect(db)
        index.scan(conn, maildir, account="dylan@dodds.org")
        conn.close()
        writer = (imapwrite.ImapWriter(lambda: FakeTransport(wire, uids, fail_on))
                  if with_writer else None)
        app = create_app(db_path=db, maildir=maildir, clients_file=clients_file,
                         writer=writer, allow_writes=with_writer)
        c = TestClient(app, raise_server_exceptions=False)
        c.headers["Authorization"] = f"Bearer {WRITE_TOKEN}"
        return c, app
    return make


@pytest.fixture
def one(maildir):
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="")
    return "abc123@example.com"


# -- what reaches the server -------------------------------------------------------------
def test_setting_a_flag_issues_uid_store_against_the_right_folder(build, one, wire):
    api, _ = build()
    r = api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    assert r.status_code == 200
    assert ("select", "INBOX") in wire
    assert ("search", "INBOX", one) in wire
    assert ("store", "INBOX", "7", ("\\Seen",), ()) in wire


def test_flags_are_added_and_removed_never_replaced_wholesale(build, one, wire):
    """A wholesale FLAGS would clear flags this service never knew about, including ones
    set in another client since the last sync."""
    api, _ = build()
    api.patch(f"/v1/messages/{one}/flags",
              json={"add": ["flagged"], "remove": ["seen"]})
    store_calls = [c for c in wire if c[0] == "store"]
    assert store_calls == [("store", "INBOX", "7", ("\\Flagged",), ("\\Seen",))]


def test_maildir_flag_spellings_are_accepted(build, one, wire):
    """The index reads flags off filenames, where "answered" is R and "deleted" is T, so
    the two vocabularies have to meet somewhere."""
    api, _ = build()
    api.patch(f"/v1/messages/{one}/flags", json={"add": ["replied", "trashed"]})
    call = [c for c in wire if c[0] == "store"][0]
    assert set(call[3]) == {"\\Answered", "\\Deleted"}


def test_an_unknown_flag_is_refused_before_anything_is_sent(build, one, wire):
    api, _ = build()
    r = api.patch(f"/v1/messages/{one}/flags", json={"add": ["important"]})
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "unknown_flag"
    assert not [c for c in wire if c[0] == "store"]


def test_moving_issues_uid_move(build, maildir, one, wire):
    api, _ = build()
    r = api.post(f"/v1/messages/{one}/move", json={"to": "Archive"})
    assert r.status_code == 200
    assert ("move", "INBOX", "7", "Archive") in wire


def test_moving_to_an_unknown_folder_is_a_404_and_sends_nothing(build, one, wire):
    api, _ = build()
    r = api.post(f"/v1/messages/{one}/move", json={"to": "Nowhere"})
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "folder_not_found"
    assert not [c for c in wire if c[0] == "move"]


def test_there_is_no_delete_endpoint(build, one):
    """Deletion is a move to Trash; expunging is the user's business in their own client.
    A dumb pipe should not be able to destroy mail in one HTTP call."""
    api, _ = build()
    assert api.delete(f"/v1/messages/{one}").status_code == 405


# -- what the caller is told ---------------------------------------------------------------
def test_a_write_is_visible_immediately_and_marked_not_yet_synced(build, one):
    """Only mbsync brings changes back down, so the Maildir still says unseen. Reporting
    that would make a consumer conclude its write was lost."""
    api, _ = build()
    body = api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]}).json()
    assert body["flags"] == ["seen"]
    assert body["flags_pending"] is True
    # And the local copy genuinely has not changed yet.
    assert body["locations"][0]["flags"] == []


def test_a_write_moves_the_message_in_the_stream(build, one):
    api, _ = build()
    before = api.get("/v1/messages").json()["next_cursor"]
    api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    page = api.get("/v1/messages", params={"since": before}).json()
    assert [m["id"] for m in page["messages"]] == [one]


def test_a_server_that_refuses_the_write_produces_an_error_not_a_silent_divergence(
    build, one
):
    """The whole reason writes go to IMAP rather than into the Maildir: a refused write
    is a status code, not something noticed days later because another client disagrees."""
    api, _ = build(fail_on="store")
    r = api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    assert r.status_code == 502
    assert r.json()["error"]["code"] == "upstream_write_failed"
    assert api.get(f"/v1/messages/{one}").json()["flags_pending"] is False


def test_a_message_the_server_no_longer_has_is_a_409_asking_for_a_resync(build, one):
    api, _ = build(uids=())
    r = api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "message_moved"


def test_a_message_in_two_folders_refuses_to_guess_which_one(build, maildir, one, wire):
    """A Sent copy, or a move mid-flight. Guessing would silently act on the wrong one."""
    deliver(maildir / "Archive", SIMPLE, uniq="b,U=2", flags="")
    api, _ = build()
    r = api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "folder_ambiguous"
    assert not [c for c in wire if c[0] == "store"]

    ok = api.patch(f"/v1/messages/{one}/flags",
                   json={"add": ["seen"], "folder": "Archive"})
    assert ok.status_code == 200
    assert ("store", "Archive", "7", ("\\Seen",), ()) in wire


def test_writing_needs_the_write_scope(build, one):
    api, _ = build()
    api.headers["Authorization"] = f"Bearer {TOKEN}"
    r = api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "insufficient_scope"


def test_an_instance_without_credentials_says_so_rather_than_failing_obscurely(build, one):
    api, _ = build(with_writer=False)
    r = api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "writes_not_configured"


# -- what happens next ----------------------------------------------------------------------
def test_a_write_is_confirmed_once_the_local_copy_catches_up(build, maildir, one, tmp_path):
    api, app = build()
    api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})
    assert api.get(f"/v1/messages/{one}").json()["flags_pending"] is True

    # mbsync pulls the flag back down.
    p = maildir / "cur" / "a,U=1:2,"
    p.rename(p.with_name("a,U=1:2,S"))
    index.scan(app.state.conn, maildir)

    body = api.get(f"/v1/messages/{one}").json()
    assert body["flags"] == ["seen"]
    assert body["flags_pending"] is False


def test_a_write_the_mailbox_never_applies_is_reported_as_reverted(build, maildir, one):
    """A read-only mailbox, or a message expunged from under us. Either way it is recorded
    as reverted rather than quietly forgotten -- otherwise the only symptom is 'my flags
    keep coming back'."""
    api, app = build()
    api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})

    for _ in range(3):
        index.scan(app.state.conn, maildir)

    body = api.get(f"/v1/messages/{one}").json()
    assert body["flags_pending"] is False
    assert body["flags"] == []
    assert api.get("/v1/status").json()["writes"]["reverted"] == 1


def test_a_degraded_scan_does_not_decide_a_write_was_reverted(build, maildir, one):
    """Same rule as deletions: a scan that could not read everything may update what is
    present, but may not conclude what is absent."""
    api, app = build()
    api.patch(f"/v1/messages/{one}/flags", json={"add": ["seen"]})

    (maildir / "Archive" / "cur").chmod(0o000)
    try:
        for _ in range(3):
            index.scan(app.state.conn, maildir)
        assert api.get(f"/v1/messages/{one}").json()["flags_pending"] is True
    finally:
        (maildir / "Archive" / "cur").chmod(0o755)
