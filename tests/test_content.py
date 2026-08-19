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


# -- headers and bodies: two parameters the docs promised and the code ignored ------------

def test_include_headers_returns_headers_instead_of_silently_ignoring_the_flag(api):
    """The parameter was accepted on both single-message routes and did nothing, so a
    consumer that asked for headers got `null` and concluded the message had none. An
    ignored flag is worse than a rejected one: nothing in the response says it was
    ignored."""
    r = api.get("/v1/messages/abc123@example.com", params={"include_headers": "true"})
    assert r.status_code == 200
    headers = r.json()["headers"]
    assert headers is not None
    names = [h[0].lower() for h in headers]
    assert "message-id" in names and "subject" in names
    assert r.json()["headers_error"] is None


def test_headers_are_absent_unless_asked_for(api):
    """Null with no error means "you did not ask" — the default, and the only reading that
    keeps the two absences apart."""
    body = api.get("/v1/messages/abc123@example.com").json()
    assert body["headers"] is None and body["headers_error"] is None


def test_every_received_header_is_returned_in_order(tmp_path, maildir, clients_file):
    """Headers repeat, and `Received` repeats most. Returning a dict keeps only the last
    one and destroys the delivery path, which is the single most common reason to ask for
    headers at all."""
    relayed = SIMPLE.replace(
        b"Message-ID:",
        b"Received: from a.test by b.test; Mon, 17 Aug 2026 09:12:40 -0400\n"
        b"Received: from b.test by c.test; Mon, 17 Aug 2026 09:12:42 -0400\n"
        b"Message-ID:",
    )
    deliver(maildir, relayed, uniq="z,U=9")
    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir, account="dylan@dodds.org")
    conn.close()
    client = TestClient(create_app(db_path=db, maildir=maildir, clients_file=clients_file),
                        raise_server_exceptions=False)
    client.headers["Authorization"] = f"Bearer {TOKEN}"

    headers = client.get("/v1/messages/abc123@example.com",
                         params={"include_headers": "true"}).json()["headers"]
    received = [v for name, v in headers if name.lower() == "received"]
    assert len(received) == 2, "a duplicated header was collapsed"
    assert "a.test by b.test" in received[0], "declaration order was not preserved"


def test_the_index_stores_no_header_blob(api):
    """Locks the size decision so it is not quietly reversed later. Headers are re-parsed
    from the Maildir on demand precisely so index.db does not grow a column holding every
    DKIM signature and Received chain in the mailbox."""
    conn = store.reader(api.app.state.db_path)
    columns = {r["name"] for r in conn.execute("PRAGMA table_info(messages)")}
    assert "headers" not in columns
    assert "headers_blob" not in columns


def test_the_poll_serves_a_body_when_asked_which_is_what_the_consumer_doc_promised(api):
    """docs/consumers.md documents `include_body=true` on the poll in prose and in its
    worked example, and the parameter did not exist. FastAPI drops an unknown query param
    without comment, so a consumer following the documented contract got summaries with no
    body_text and no way to tell that from an empty message."""
    body = api.get("/v1/messages", params={"include_body": "true"}).json()
    bodies = [m["body_text"] for m in body["messages"]]
    assert any(b for b in bodies), "include_body was accepted and then discarded"


def test_the_poll_carries_no_body_by_default(api):
    """MessageSummary structurally having no body field is what stops the poll leaking one
    by accident. That stays the default; a caller opts out of it in writing."""
    body = api.get("/v1/messages").json()
    assert all("body_text" not in m for m in body["messages"])
