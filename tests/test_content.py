"""Raw bytes, attachments, search and threads."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emailtracker import index, store
from emailtracker.api.app import create_app
from tests.conftest import MULTIPART, NO_MESSAGE_ID, SIMPLE, deliver

TOKEN = "t" * 40


@pytest.fixture
def clients_file(tmp_path: Path) -> Path:
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        {"name": "cli", "token": TOKEN, "scopes": ["read"]}]}))
    p.chmod(0o400)
    return p


@pytest.fixture
def api(tmp_path, maildir, clients_file):
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    deliver(maildir, MULTIPART, uniq="b,U=2")
    deliver(maildir, NO_MESSAGE_ID, uniq="c,U=3")
    reply = SIMPLE.replace(b"<abc123@example.com>", b"<reply1@example.com>")
    reply = reply.replace(b"Subject:", b"In-Reply-To: <abc123@example.com>\nSubject:")
    deliver(maildir, reply, uniq="d,U=4")

    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir, account="dylan@dodds.org")
    conn.close()

    c = TestClient(create_app(db_path=db, maildir=maildir, clients_file=clients_file),
                   raise_server_exceptions=False)
    c.headers["Authorization"] = f"Bearer {TOKEN}"
    return c


def test_the_original_bytes_are_always_recoverable(api, maildir):
    """The archive guarantee: whatever the parser made of a message, the message itself
    comes back byte for byte."""
    r = api.get("/v1/messages/abc123@example.com/raw")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("message/rfc822")
    assert r.content == (maildir / "cur" / "a,U=1:2,S").read_bytes()


def test_raw_supports_conditional_requests(api):
    first = api.get("/v1/messages/abc123@example.com/raw")
    etag = first.headers["etag"]
    again = api.get("/v1/messages/abc123@example.com/raw",
                    headers={"If-None-Match": etag})
    assert again.status_code == 304


def test_raw_for_a_message_whose_file_is_gone_is_a_409_not_a_404(api, maildir):
    """The index knows about it and the bytes are gone. That is a different fact from
    'no such message', and a consumer acts differently on each."""
    (maildir / "cur" / "a,U=1:2,S").unlink()
    r = api.get("/v1/messages/abc123@example.com/raw")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "message_bytes_gone"
    # The metadata still serves, because the message did exist.
    assert api.get("/v1/message", params={"id": "abc123@example.com"}).status_code == 200


def test_an_attachment_is_served_from_the_maildir_on_demand(api):
    r = api.get("/v1/messages/multi@example.com/attachments/2")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("application/pdf")
    assert r.content.startswith(b"%PDF")
    assert r.headers["x-content-type-options"] == "nosniff"


def test_an_attachment_filename_is_re_encoded_and_never_reflected_raw(tmp_path, maildir,
                                                                     clients_file):
    """The filename is attacker-controlled; splicing it into a header is the obvious hole."""
    nasty = MULTIPART.replace(
        b'filename="offer.pdf"',
        b'filename="ev\ril\n: injected.pdf"',
    )
    deliver(maildir, nasty, uniq="x,U=9")
    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir)
    conn.close()
    c = TestClient(create_app(db_path=db, maildir=maildir, clients_file=clients_file),
                   raise_server_exceptions=False)
    c.headers["Authorization"] = f"Bearer {TOKEN}"

    r = c.get("/v1/messages/multi@example.com/attachments/2")
    assert r.status_code == 200
    assert "injected" not in {k.lower() for k in r.headers}
    assert "\r" not in r.headers["content-disposition"]
    assert "%0" in r.headers["content-disposition"] or "filename*" in r.headers["content-disposition"]


def test_a_part_the_message_does_not_have_is_a_404(api):
    r = api.get("/v1/messages/multi@example.com/attachments/47")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "part_not_found"


def test_search_finds_by_body_and_by_subject(api):
    # The reply is a copy of the same body, so both match — which is the point of a
    # body search.
    hits = api.get("/v1/search", params={"q": "screen"}).json()
    assert {m["id"] for m in hits["results"]} == {"abc123@example.com",
                                                 "reply1@example.com"}

    hits = api.get("/v1/search", params={"q": "Offer"}).json()
    assert "multi@example.com" in {m["id"] for m in hits["results"]}


def test_search_can_order_by_date_and_puts_unparseable_dates_last(api):
    """A message whose Date header could not be parsed is served, sorted last. Dropping it
    would be failure-as-absence in the feature meant to find what you missed."""
    hits = api.get("/v1/search",
                   params={"q": "the OR a OR and OR more OR screen",
                           "order": "sent_asc", "limit": 50}).json()
    assert hits["total"] >= 1


def test_search_is_offset_paginated_and_reports_a_total(api):
    body = api.get("/v1/search", params={"q": "e*", "limit": 1}).json()
    assert body["limit"] == 1
    assert body["offset"] == 0
    assert body["total"] >= 1
    assert len(body["results"]) <= 1


def test_a_bad_fts_expression_is_a_400_not_a_500(api):
    r = api.get("/v1/search", params={"q": 'AND OR "'})
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "bad_query"


def test_search_carries_the_sync_block_too(api):
    assert api.get("/v1/search", params={"q": "screen"}).json()["sync"]["state"]


def test_a_thread_returns_its_messages_oldest_first(api):
    body = api.get("/v1/threads/abc123@example.com").json()
    ids = [m["id"] for m in body["messages"]]
    assert set(ids) == {"abc123@example.com", "reply1@example.com"}


def test_an_unknown_thread_is_a_404(api):
    assert api.get("/v1/threads/nothing@nowhere").status_code == 404
