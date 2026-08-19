"""The API's contract. Several of these assert on what the service must NOT do: return an
empty page for a broken pipeline, return 404 for a message it deleted, or answer at all
without a credential."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emailtracker import index, store
from emailtracker.api.app import create_app
from tests.conftest import MULTIPART, SIMPLE, deliver

TOKEN = "t" * 40
WRITE_TOKEN = "w" * 40


@pytest.fixture
def clients_file(tmp_path: Path) -> Path:
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        {"name": "job-tracker", "token": TOKEN, "scopes": ["read"]},
        {"name": "dylan-cli", "token": WRITE_TOKEN, "scopes": ["read", "write"]},
    ]}))
    p.chmod(0o400)
    return p


@pytest.fixture
def app(tmp_path, maildir, clients_file):
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    deliver(maildir / "Archive", MULTIPART, uniq="b,U=2")
    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir, account="dylan@dodds.org")
    conn.close()
    return create_app(db_path=db, maildir=maildir, clients_file=clients_file)


@pytest.fixture
def api(app):
    c = TestClient(app, raise_server_exceptions=False)
    c.headers["Authorization"] = f"Bearer {TOKEN}"
    return c


def test_healthz_needs_no_credential_and_touches_nothing(app):
    r = TestClient(app).get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_every_v1_endpoint_refuses_an_unauthenticated_call(app):
    anon = TestClient(app, raise_server_exceptions=False)
    for path in ("/v1/messages", "/v1/folders", "/v1/status",
                 "/v1/messages/abc123@example.com"):
        r = anon.get(path)
        assert r.status_code == 401, path
        assert r.json()["error"]["code"] == "unauthorized"


def test_a_wrong_token_is_rejected(app):
    c = TestClient(app, raise_server_exceptions=False)
    c.headers["Authorization"] = "Bearer " + "x" * 40
    assert c.get("/v1/messages").status_code == 401


def test_the_poll_returns_messages_and_a_resumable_cursor(api):
    r = api.get("/v1/messages", params={"limit": 1})
    assert r.status_code == 200
    body = r.json()
    assert body["count"] == 1
    assert body["has_more"] is True

    body2 = api.get("/v1/messages",
                    params={"since": body["next_cursor"], "limit": 10}).json()
    assert body2["has_more"] is False
    first = body["messages"][0]["id"]
    assert first not in {m["id"] for m in body2["messages"]}


def test_polling_to_the_end_then_polling_again_returns_an_empty_page(api):
    body = api.get("/v1/messages", params={"limit": 100}).json()
    again = api.get("/v1/messages", params={"since": body["next_cursor"]}).json()
    assert again["messages"] == []
    assert again["has_more"] is False
    assert again["next_cursor"] == body["next_cursor"]


def test_every_page_carries_the_sync_block_even_when_empty(api):
    """A consumer that gets `[]` must be able to tell a quiet mailbox from a pipeline that
    has not run since Thursday. That is the whole reason this block is mandatory."""
    body = api.get("/v1/messages").json()
    assert "sync" in body
    # Nothing has ever run mbsync in this fixture, and the API says so rather than
    # implying everything is fine.
    assert body["sync"]["state"] == "never_synced"
    assert body["warnings"][0]["code"] == "sync_failing"


def test_the_summary_carries_no_body(api):
    """MessageSummary structurally has no body field, so the poll cannot leak one."""
    m = api.get("/v1/messages").json()["messages"][0]
    assert "body_text" not in m
    assert "body_html" not in m
    assert m["snippet"]


def test_one_message_can_be_fetched_with_its_body_and_attachments(api):
    m = api.get("/v1/messages/multi@example.com").json()
    assert m["subject"] == "Offer"
    assert "Congratulations" in m["body_text"]
    assert m["attachments"][0]["filename"] == "offer.pdf"
    assert m["locations"][0]["folder"] == "Archive"


def test_the_query_param_twin_returns_the_same_message(api):
    """Ids contain '/', '%' and '='; some proxies mangle encoded slashes before the app
    ever sees them, so programmatic clients get a path-free form."""
    a = api.get("/v1/messages/abc123@example.com").json()
    b = api.get("/v1/message", params={"id": "abc123@example.com"}).json()
    assert a == b


def test_an_id_that_was_never_seen_is_a_404(api):
    r = api.get("/v1/message", params={"id": "nobody@nowhere"})
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "message_not_found"


def test_a_stale_epoch_is_a_409_and_never_an_empty_200(api, app):
    """Without this, a rebuilt index makes every consumer poll forever against `200 []` —
    silent, total, and indistinguishable from a mailbox where nothing happened."""
    token = api.get("/v1/messages").json()["next_cursor"]
    store.new_epoch(app.state.conn)

    r = api.get("/v1/messages", params={"since": token})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "cursor_epoch_mismatch"


def test_a_cursor_from_the_future_is_a_409(api, app):
    """The restore-from-backup case."""
    epoch = store.epoch(app.state.conn)
    r = api.get("/v1/messages", params={"since": f"{epoch}.999999"})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "cursor_ahead_of_index"


def test_a_malformed_cursor_is_a_400_not_a_409(api):
    """A consumer sending garbage has a bug; a consumer that fell behind does not."""
    r = api.get("/v1/messages", params={"since": "garbage"})
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "bad_cursor"


def test_readyz_is_503_when_the_mailbox_is_not_there(tmp_path, clients_file):
    """Printing '0 messages' for an unmounted volume is the failure this service exists to
    make impossible, so it refuses traffic instead."""
    app = create_app(db_path=tmp_path / "i.db", maildir=tmp_path / "gone",
                     clients_file=clients_file)
    c = TestClient(app, raise_server_exceptions=False)
    r = c.get("/readyz")
    assert r.status_code == 503
    assert r.json()["status"] == "not_ready"
    # The check map names paths and folders, so an unauthenticated probe does not get it.
    assert "checks" not in r.json()

    c.headers["Authorization"] = f"Bearer {TOKEN}"
    assert c.get("/readyz").json()["checks"]["maildir"]["ok"] is False


def test_folders_report_their_counts(api):
    body = api.get("/v1/folders").json()
    names = {f["name"]: f for f in body["folders"]}
    assert names["INBOX"]["message_count"] == 1
    assert names["Archive"]["message_count"] == 1


def test_status_reports_the_api_version_and_never_a_token(api):
    body = api.get("/v1/status").json()
    assert body["api_versions"] == ["v1"]
    assert body["clients"] == ["dylan-cli", "job-tracker"]
    assert TOKEN not in json.dumps(body)


def test_requesting_a_sync_needs_the_write_scope(app):
    """job-tracker holds read only, and least privilege costs about ten lines here."""
    reader = TestClient(app, raise_server_exceptions=False)
    reader.headers["Authorization"] = f"Bearer {TOKEN}"
    r = reader.post("/v1/sync")
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "insufficient_scope"


def test_an_instance_that_does_not_run_mbsync_says_so_rather_than_pretending(app):
    """503 with a reason, not a 202 that schedules nothing."""
    writer = TestClient(app, raise_server_exceptions=False)
    writer.headers["Authorization"] = f"Bearer {WRITE_TOKEN}"
    r = writer.post("/v1/sync")
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "sync_not_configured"


def test_sync_runs_are_readable(api):
    body = api.get("/v1/sync/runs").json()
    assert body["runs"] == []
    assert body["sync"]["state"] == "never_synced"
