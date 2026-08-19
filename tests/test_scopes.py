"""Scoped access: who may see which mail, and how that is enforced.

This is a read and write gateway to the mailbox that receives password resets for every
account this user owns, so the interesting failures here are not "a request was refused"
but "a request was answered that should not have been" — and, just as bad, "a refusal told
the caller something".
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emailtracker import annotate, auth, index, store
from emailtracker.api.app import create_app
from tests.conftest import SIMPLE, deliver

ALL_TOKEN = "a" * 40
FINANCE_TOKEN = "f" * 40

RECEIPT = "receipt@example.com"
PRIVATE = "private@example.com"


@pytest.fixture
def clients_file(tmp_path: Path) -> Path:
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        # No `labels` key at all — the existing shape, which must keep seeing everything.
        {"name": "search-service", "token": ALL_TOKEN, "scopes": ["read", "annotate"]},
        {"name": "finance-service", "token": FINANCE_TOKEN, "scopes": ["read"],
         "labels": ["receipt"]},
    ]}))
    p.chmod(0o400)
    return p


@pytest.fixture
def app(tmp_path, maildir, clients_file):
    receipt = SIMPLE.replace(b"<abc123@example.com>", f"<{RECEIPT}>".encode())
    private = SIMPLE.replace(b"<abc123@example.com>", f"<{PRIVATE}>".encode())
    private = private.replace(b"Subject: Your application", b"Subject: Medical results")
    deliver(maildir, receipt, uniq="a,U=1")
    deliver(maildir, private, uniq="b,U=2")

    ann_path = tmp_path / "annotations.db"
    ann = annotate.connect(ann_path)
    annotate.set_label(ann, RECEIPT, "receipt", source="rule", actor="r")

    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir, account="dylan@dodds.org", ann=annotate.reader(ann_path))
    conn.close()
    return create_app(db_path=db, maildir=maildir, clients_file=clients_file,
                      annotations_path=ann_path)


@pytest.fixture
def finance(app):
    c = TestClient(app, raise_server_exceptions=False)
    c.headers["Authorization"] = f"Bearer {FINANCE_TOKEN}"
    return c


@pytest.fixture
def unrestricted(app):
    c = TestClient(app, raise_server_exceptions=False)
    c.headers["Authorization"] = f"Bearer {ALL_TOKEN}"
    return c


def api_routes(app) -> list[tuple[str, str]]:
    """(method, path) for every route actually mounted under /v1.

    Not just `app.routes`: this FastAPI version wraps an included router in an
    `_IncludedRouter` rather than flattening its routes into the app, so walking
    `app.routes` alone finds `/healthz`, `/readyz` and nothing else. Both enumerating tests
    below were written that way first and passed while covering zero endpoints — which is
    exactly the kind of test that gives cover to the bug it was meant to catch.
    """
    out: list[tuple[str, str]] = []

    def walk(routes) -> None:
        for route in routes:
            inner = getattr(route, "original_router", None)
            if inner is not None:
                walk(inner.routes)
                continue
            path = getattr(route, "path", "")
            for method in sorted(getattr(route, "methods", set()) or set()):
                if method not in ("HEAD", "OPTIONS"):
                    out.append((method, path))

    walk(app.routes)
    return [(m, p) for m, p in out if p.startswith("/v1/")]


def fill(path: str, message_id: str) -> str:
    return (path
            .replace("{message_id:path}", message_id)
            .replace("{thread_id:path}", message_id)
            .replace("{part}", "1")
            .replace("{label}", "receipt"))


# -- backwards compatibility -----------------------------------------------------------------

def test_an_existing_client_with_no_labels_key_still_sees_everything(unrestricted):
    """Asserted rather than assumed. Every clients.json in existence predates this feature,
    and a restriction that switched on by default would take the mailbox away from
    job-tracker on an image upgrade."""
    ids = {m["id"] for m in unrestricted.get("/v1/messages").json()["messages"]}
    assert ids == {RECEIPT, PRIVATE}


# -- the restriction -------------------------------------------------------------------------

def test_a_restricted_client_sees_only_messages_carrying_its_labels(finance):
    ids = {m["id"] for m in finance.get("/v1/messages").json()["messages"]}
    assert ids == {RECEIPT}


def test_a_restricted_client_never_sees_a_forbidden_message_on_any_endpoint(app, finance):
    """Enumerates the routes rather than naming a few, so the next endpoint that forgets to
    pass the caller's view is caught by a test that already exists. The subject is checked
    as well as the id: a leak through a snippet is still a leak."""
    checked, leaked = 0, []
    for method, path in api_routes(app):
        if "{" not in path:
            continue
        url = fill(path, PRIVATE)
        if "{" in url:
            continue
        checked += 1
        r = finance.request(method, url, json={"to": "Archive"})
        if PRIVATE in r.text or "Medical results" in r.text:
            leaked.append((method, url, r.status_code))
    assert checked >= 6, f"the enumeration only reached {checked} routes, so it proves little"
    assert leaked == [], f"a forbidden message leaked through {leaked}"


def test_a_forbidden_message_is_a_404_identical_to_one_that_never_existed(finance):
    """A 403 here confirms the message exists, which turns `GET /v1/message?id=…` into an
    existence oracle over the whole mailbox — and existence is precisely what a label
    restriction protects. The bodies are compared byte for byte."""
    forbidden = finance.get("/v1/message", params={"id": PRIVATE})
    never = finance.get("/v1/message", params={"id": "no-such-message@nowhere.test"})
    assert forbidden.status_code == never.status_code == 404
    assert forbidden.content == never.content


def test_a_restricted_client_asking_for_a_label_it_lacks_gets_403_not_an_empty_page(finance):
    """An empty 200 would be a false statement about the mailbox. A 403 naming the
    permitted set leaks nothing — the client already knows its own permissions."""
    r = finance.get("/v1/messages", params={"label": "medical"})
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "label_not_permitted"
    assert r.json()["error"]["detail"]["permitted"] == ["receipt"]


def test_a_restricted_client_may_still_filter_within_its_grant(finance):
    r = finance.get("/v1/messages", params={"label": "receipt"})
    assert r.status_code == 200
    assert {m["id"] for m in r.json()["messages"]} == {RECEIPT}


def test_a_restricted_client_cannot_reach_a_forbidden_message_through_a_thread(app,
                                                                              finance):
    """A thread is a set of messages. Returning the ones a caller may not read because they
    share a thread id with one it may would be the widest hole here."""
    r = finance.get(f"/v1/threads/{PRIVATE}")
    assert r.status_code == 404


def test_a_restricted_client_cannot_search_its_way_to_a_forbidden_message(finance):
    """Search builds its own WHERE, which is exactly why it was moved into store.py — an
    inline WHERE is a place the restriction gets forgotten."""
    r = finance.get("/v1/search", params={"q": "Medical"})
    assert r.status_code == 200
    assert r.json()["results"] == []
    assert r.json()["total"] == 0


# -- the cursor ------------------------------------------------------------------------------

def test_a_restricted_clients_cursor_advances_past_messages_it_was_denied(finance):
    """Otherwise a client whose grant matches nothing rescans the whole tail on every poll
    and its cursor never moves — indistinguishable from being wedged."""
    first = finance.get("/v1/messages", params={"limit": 1}).json()
    assert int(first["next_cursor"].split(".")[1]) > 0


def test_a_restricted_client_polling_to_the_end_receives_every_permitted_message_once(
        finance):
    seen: list[str] = []
    cursor = None
    for _ in range(10):
        page = finance.get("/v1/messages",
                           params={"limit": 1, **({"since": cursor} if cursor else {})}
                           ).json()
        seen.extend(m["id"] for m in page["messages"])
        cursor = page["next_cursor"]
        if not page["has_more"]:
            break
    assert seen == [RECEIPT]


def test_a_message_becoming_visible_by_classification_arrives_in_the_stream(finance,
                                                                           unrestricted):
    """The invariant that makes a restricted stream gap-free: a label write always bumps the
    message's cursor. Without it a message would become visible at a position the client had
    already passed, and that client would never learn of it — silently, and permanently."""
    caught_up = finance.get("/v1/messages").json()["next_cursor"]
    assert finance.get("/v1/messages", params={"since": caught_up}).json()["messages"] == []

    assert unrestricted.put(f"/v1/messages/{PRIVATE}/labels/receipt").json()["changed"]

    fresh = finance.get("/v1/messages", params={"since": caught_up}).json()["messages"]
    assert [m["id"] for m in fresh] == [PRIVATE]


# -- the structural hole ----------------------------------------------------------------------

def test_every_v1_route_requires_a_credential(app):
    """Replaces a test that named four hardcoded paths. Authentication is a router-level
    dependency now, so this enumerates what is actually mounted and would catch the next
    endpoint added without one."""
    anon = TestClient(app, raise_server_exceptions=False)
    checked, unguarded = 0, []
    for method, path in api_routes(app):
        url = fill(path, RECEIPT)
        if "{" in url:
            continue
        checked += 1
        r = anon.request(method, url, json={"to": "Archive"})
        if r.status_code != 401:
            unguarded.append((method, url, r.status_code))
    assert checked >= 15, f"the enumeration only reached {checked} routes"
    assert unguarded == [], f"reachable without a credential: {unguarded}"


def test_the_public_router_is_empty(app):
    """The opt-out list is auditable in one place. A route that must be public has to be
    declared there deliberately, not by omitting an annotation."""
    from emailtracker.api import v1
    assert v1.public_router.routes == []


def test_a_client_without_the_read_scope_refuses_to_start(tmp_path):
    """What makes the router-level default safe: every client holds `read`, so requiring it
    at the router cannot lock anyone out. A config that violates that fails at boot, where
    it is visible, rather than at the first request."""
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        {"name": "odd", "token": "z" * 40, "scopes": ["write"]}]}))
    p.chmod(0o400)
    with pytest.raises(auth.AuthError):
        auth.load(p)


# -- the visibility object ---------------------------------------------------------------------

def test_an_unrestricted_visibility_narrows_to_exactly_what_was_asked_for():
    v = auth.Visibility(client_labels=frozenset(), requested_labels=frozenset({"receipt"}))
    assert v.labels == {"receipt"}
    assert v.restricted is False and v.denied is False


def test_a_restricted_visibility_intersects_rather_than_unions():
    """A union would hand a restricted client everything it asked for. This is the one
    place where getting the set operation backwards is a security bug rather than a
    usability one."""
    v = auth.Visibility(client_labels=frozenset({"receipt"}),
                        requested_labels=frozenset({"receipt", "medical"}))
    assert v.labels == {"receipt"}


def test_a_visibility_with_no_overlap_is_denied_rather_than_empty():
    v = auth.Visibility(client_labels=frozenset({"receipt"}),
                        requested_labels=frozenset({"medical"}))
    assert v.denied is True
