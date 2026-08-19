"""Labels over HTTP: the filters, the writes, and what happens when the store is gone."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emailtracker import annotate, index, store
from emailtracker.api.app import create_app
from tests.conftest import SIMPLE, deliver

READ_TOKEN = "r" * 40
ANN_TOKEN = "n" * 40


@pytest.fixture
def clients_file(tmp_path: Path) -> Path:
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        {"name": "reader", "token": READ_TOKEN, "scopes": ["read"]},
        {"name": "classifier", "token": ANN_TOKEN, "scopes": ["read", "annotate"]},
    ]}))
    p.chmod(0o400)
    return p


@pytest.fixture
def ann_path(tmp_path: Path) -> Path:
    return tmp_path / "annotations.db"


@pytest.fixture
def build(tmp_path, maildir, clients_file, ann_path):
    def make(*, with_annotations: bool = True):
        deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
        other = SIMPLE.replace(b"<abc123@example.com>", b"<second@example.com>")
        deliver(maildir, other, uniq="b,U=2")

        if with_annotations:
            ann = annotate.connect(ann_path)
            annotate.set_label(ann, "abc123@example.com", "receipt",
                               source="rule", actor="receipt_shape", confidence=1.0)
            ann.close()

        db = tmp_path / "index.db"
        conn = store.connect(db)
        try:
            reader = annotate.reader(ann_path)
        except annotate.AnnotationsUnavailable:
            reader = None
        index.scan(conn, maildir, account="dylan@dodds.org", ann=reader)
        conn.close()

        app = create_app(db_path=db, maildir=maildir, clients_file=clients_file,
                         annotations_path=ann_path)
        c = TestClient(app, raise_server_exceptions=False)
        c.headers["Authorization"] = f"Bearer {ANN_TOKEN}"
        return c
    return make


# -- the failure that matters most --------------------------------------------------------

def test_a_label_filter_is_503_rather_than_an_empty_page_when_the_store_is_unreadable(build):
    """The headline test. `200 []` here reads as "there are no receipts", which is a claim
    about the mailbox; what actually happened is that a file could not be opened. A finance
    service acting on that answer concludes it has nothing to import, and nothing anywhere
    says otherwise."""
    api = build(with_annotations=False)
    r = api.get("/v1/messages", params={"label": "receipt"})
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "annotations_unavailable"


def test_a_poll_without_a_label_filter_still_serves_when_the_store_is_gone(build):
    """A missing label store must not take mail out of service. Everything that does not
    depend on a label still answers — and says it could not see labels rather than
    reporting that there are none."""
    api = build(with_annotations=False)
    r = api.get("/v1/messages")
    assert r.status_code == 200
    assert r.json()["messages"]
    for m in r.json()["messages"]:
        assert m["labels"] is None, "unreadable labels reported as 'this has no labels'"


def test_a_labelled_message_reports_a_list_and_an_unlabelled_one_reports_an_empty_list(build):
    """The other half of the same distinction: with the store open, [] is a real answer
    about the message and has to be told apart from null."""
    api = build()
    by_id = {m["id"]: m for m in api.get("/v1/messages").json()["messages"]}
    assert by_id["abc123@example.com"]["labels"] == ["receipt"]
    assert by_id["second@example.com"]["labels"] == []


# -- filtering -----------------------------------------------------------------------------

def test_a_label_filter_selects_only_labelled_messages(build):
    api = build()
    r = api.get("/v1/messages", params={"label": "receipt"})
    assert {m["id"] for m in r.json()["messages"]} == {"abc123@example.com"}


def test_a_label_filter_composes_with_the_other_filters(build):
    """The whole point of a generic vocabulary: `?label=receipt&has_attachment=true` must
    not need an endpoint of its own."""
    api = build()
    r = api.get("/v1/messages", params={"label": "receipt", "has_attachment": "false"})
    assert {m["id"] for m in r.json()["messages"]} == {"abc123@example.com"}
    r = api.get("/v1/messages", params={"label": "receipt", "has_attachment": "true"})
    assert r.json()["messages"] == []


def test_search_accepts_a_label_filter_too(build):
    api = build()
    r = api.get("/v1/search", params={"label": "receipt", "order": "sent_desc"})
    assert r.status_code == 200
    assert {m["id"] for m in r.json()["results"]} == {"abc123@example.com"}


# -- writes ---------------------------------------------------------------------------------

def test_labelling_a_message_moves_it_in_the_stream_so_a_poller_finds_out(build):
    """A consumer that has already polled past this message has to see it again, or the
    label it just gained is invisible to that consumer forever."""
    api = build()
    page = api.get("/v1/messages").json()
    caught_up = page["next_cursor"]
    assert api.get("/v1/messages", params={"since": caught_up}).json()["messages"] == []

    r = api.put("/v1/messages/second@example.com/labels/invoice")
    assert r.status_code == 200 and r.json()["changed"] is True

    fresh = api.get("/v1/messages", params={"since": caught_up}).json()["messages"]
    assert [m["id"] for m in fresh] == ["second@example.com"]
    assert fresh[0]["labels"] == ["invoice"]


def test_removing_a_label_still_reaches_a_consumer_filtered_on_that_label(build):
    """The `folder=` tombstone reasoning, one layer up. A consumer subscribed to
    `?label=receipt` must be told when a message stops being one — and the only message it
    can be told about is one its filter still matches, so the row survives removal and the
    filter matches removed rows."""
    api = build()
    page = api.get("/v1/messages", params={"label": "receipt"}).json()
    caught_up = page["next_cursor"]

    assert api.delete("/v1/messages/abc123@example.com/labels/receipt").json()["changed"]

    fresh = api.get("/v1/messages",
                    params={"label": "receipt", "since": caught_up}).json()["messages"]
    assert [m["id"] for m in fresh] == ["abc123@example.com"]
    assert fresh[0]["labels"] == [], "still reported as carrying the label it lost"
    removed = [a for a in fresh[0]["annotations"] if a["name"] == "receipt"]
    assert removed and removed[0]["removed_at"] is not None


def test_relabelling_with_no_change_does_not_move_the_message(build):
    """Compaction over HTTP. Without it a classifier re-running nightly would move every
    message it re-decided the same way, and every consumer would reprocess the mailbox."""
    api = build()
    caught_up = api.get("/v1/messages").json()["next_cursor"]
    r = api.put("/v1/messages/abc123@example.com/labels/receipt",
                params={"source": "rule", "confidence": 1.0})
    assert r.json()["changed"] is False
    assert api.get("/v1/messages", params={"since": caught_up}).json()["messages"] == []


def test_a_read_only_client_cannot_write_a_label(build):
    """`annotate` is a separate scope from `write`: `write` means it reaches the mail
    server, and a classifier that may label must not thereby be able to move mail."""
    api = build()
    api.headers["Authorization"] = f"Bearer {READ_TOKEN}"
    r = api.put("/v1/messages/abc123@example.com/labels/receipt")
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "insufficient_scope"


def test_a_classifier_holding_annotate_cannot_move_mail(build):
    """The other direction of the same separation."""
    api = build()
    r = api.post("/v1/messages/abc123@example.com/move", json={"to": "Archive"})
    assert r.status_code == 403


# -- routing ---------------------------------------------------------------------------------

def test_the_annotations_subpath_is_not_swallowed_by_the_message_catch_all(build):
    """`/messages/{id:path}` matches slashes, so a route declared after it would answer
    /messages/abc/annotations with id="abc/annotations" and a 404 — a wrong answer rather
    than an error. Declaration order is the only thing preventing that."""
    api = build()
    r = api.get("/v1/messages/abc123@example.com/annotations")
    assert r.status_code == 200, r.json()
    assert r.json()["id"] == "abc123@example.com"
    assert [l["name"] for l in r.json()["labels"]] == ["receipt"]


def test_the_label_vocabulary_reports_live_and_removed_separately(build):
    """A label applied and withdrawn is a different thing from one that never existed."""
    api = build()
    api.delete("/v1/messages/abc123@example.com/labels/receipt")
    body = api.get("/v1/labels").json()
    receipt = [l for l in body["labels"] if l["name"] == "receipt"][0]
    assert receipt == {"name": "receipt", "live_count": 0, "removed_count": 1}


# -- the reader may not write ------------------------------------------------------------------

def test_a_reader_connection_cannot_write_through_the_attached_label_store(build, ann_path,
                                                                          tmp_path):
    """The label store is attached to every reader so one query can join across both files.
    That also makes it writable through `ann.` by anyone who forgets — from a connection
    with no transaction discipline and no annotation log, so the change would be invisible
    to the fold and never reach a consumer."""
    import sqlite3
    build()
    conn = store.reader(tmp_path / "index.db", ann_path)
    assert store.has_annotations(conn)
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("DELETE FROM ann.message_labels")


def test_the_index_writer_has_no_label_store_attached(build, tmp_path):
    """`index.scan` runs inside BEGIN IMMEDIATE, which takes the write lock on every
    attached database. If the writer attached this one, a thirty-second scan would block
    every label write for thirty seconds and fail them five seconds after that."""
    api = build()
    attached = {r[1] for r in api.app.state.conn.execute("PRAGMA database_list")}
    assert attached == {"main"}
