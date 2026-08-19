"""Composable filters on the poll and on search.

A filter is more dangerous than an endpoint, because a wrong one does not raise — it
returns a smaller set that looks like a working answer. Every test here is one way a
filter could quietly answer a question the caller did not ask.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emailtracker import index, store
from emailtracker.api.app import create_app
from tests.conftest import deliver

TOKEN = "t" * 40


def _message(*, mid_hdr: str, sender: str, to: str = "dylan@dodds.org",
             subject: str = "Your application", date: str = "Mon, 17 Aug 2026 09:12:44 -0400",
             cc: str = "", body: str = "We would like to schedule a screen.") -> bytes:
    """One message, built by hand so each test states the field it is about."""
    lines = [f"Message-ID: <{mid_hdr}>", f"From: {sender}", f"To: {to}"]
    if cc:
        lines.append(f"Cc: {cc}")
    if date:
        lines.append(f"Date: {date}")
    lines += ["Subject: " + subject, "Content-Type: text/plain; charset=utf-8", "", body]
    return ("\n".join(lines) + "\n").encode()


@pytest.fixture
def clients_file(tmp_path: Path) -> Path:
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        {"name": "cli", "token": TOKEN, "scopes": ["read"]}]}))
    p.chmod(0o400)
    return p


@pytest.fixture
def api(tmp_path, maildir, clients_file):
    deliver(maildir, _message(mid_hdr="plain@example.com",
                              sender="Example Recruiting <recruiting@example.com>"),
            uniq="a,U=1", flags="S")
    # The lookalikes, for any implementation that matches on a substring.
    deliver(maildir, _message(mid_hdr="real@amazon.com",
                              sender="Amazon <auto@amazon.com>", subject="Your order"),
            uniq="b,U=2")
    deliver(maildir, _message(mid_hdr="evil@x.test",
                              sender="Amazon <auto@amazon.com.evil.tld>",
                              subject="Your order"),
            uniq="c,U=3")
    deliver(maildir, _message(mid_hdr="computer@x.test",
                              sender="Repairs <sales@amazon.computer>"),
            uniq="d,U=4")
    # Addressed to someone else, with our address only on the Cc line.
    deliver(maildir, _message(mid_hdr="cc@example.com",
                              sender="PM <pm@example.com>",
                              to="someone@elsewhere.test", cc="dylan@dodds.org"),
            uniq="e,U=5")
    # No Date header at all: sent_ts is NULL and every date comparison is NULL with it.
    deliver(maildir, _message(mid_hdr="undated@example.com",
                              sender="Ghost <ghost@example.com>", date=""),
            uniq="f,U=6")
    # Older than the others, for the date window.
    deliver(maildir, _message(mid_hdr="old@example.com",
                              sender="Archive <old@example.com>",
                              date="Tue, 05 Mar 2019 11:00:00 -0500"),
            uniq="g,U=7")

    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir, account="dylan@dodds.org")
    conn.close()
    c = TestClient(create_app(db_path=db, maildir=maildir, clients_file=clients_file),
                   raise_server_exceptions=False)
    c.headers["Authorization"] = f"Bearer {TOKEN}"
    return c


def _ids(response) -> set[str]:
    body = response.json()
    return {m["id"] for m in body.get("messages", body.get("results", []))}


# -- addresses and domains ---------------------------------------------------------------

def test_a_domain_filter_does_not_match_a_lookalike_domain(api):
    """A filter that returns the phisher's mail alongside the real thing does not fail —
    it quietly answers a different question. `amazon.com.evil.tld` and `amazon.computer`
    are both here so that any substring implementation is caught."""
    ids = _ids(api.get("/v1/messages", params={"domain": "amazon.com"}))
    assert ids == {"real@amazon.com"}


def test_a_recipient_domain_filter_does_not_match_a_lookalike(tmp_path, maildir,
                                                              clients_file):
    """This is where the substring trap is unavoidable rather than merely tempting.
    Recipients live in a JSON array, so a LIKE against it cannot be anchored at the end —
    the JSON continues past the address — and `to_json LIKE '%@amazon.com%'` matches
    `buyer@amazon.com.evil.tld` too. Verified by hand: the naive query returns both rows."""
    deliver(maildir, _message(mid_hdr="real@x.test", sender="A <a@x.test>",
                              to="buyer@amazon.com"), uniq="a,U=1")
    deliver(maildir, _message(mid_hdr="evil@x.test", sender="A <a@x.test>",
                              to="buyer@amazon.com.evil.tld"), uniq="b,U=2")
    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir, account="dylan@dodds.org")
    conn.close()
    api = TestClient(create_app(db_path=db, maildir=maildir, clients_file=clients_file),
                     raise_server_exceptions=False)
    api.headers["Authorization"] = f"Bearer {TOKEN}"

    assert _ids(api.get("/v1/messages", params={"to": "buyer@amazon.com"})) == \
        {"real@x.test"}
    assert _ids(api.get("/v1/messages", params={"domain": "amazon.com"})) == \
        {"real@x.test"}


def test_a_recipient_filter_matches_cc_and_does_not_match_the_sender(api):
    """Recipients live in an opaque JSON column, so the tempting implementation is a LIKE
    over it — which matches the From line too and turns `?to=me` into `everything I ever
    sent`. Cc is a recipient; From is not."""
    ids = _ids(api.get("/v1/messages", params={"to": "dylan@dodds.org"}))
    assert "cc@example.com" in ids
    assert "plain@example.com" in ids

    # `from=` is the other direction, and must not pick up messages merely addressed to it.
    ids = _ids(api.get("/v1/messages", params={"from": "recruiting@example.com"}))
    assert ids == {"plain@example.com"}


def test_an_address_filter_ignores_the_callers_casing(api):
    """Addresses are stored lowercased. If the filter did not lowercase too, the same
    query would answer differently depending on how the caller typed it."""
    assert _ids(api.get("/v1/messages", params={"from": "Recruiting@Example.COM"})) == \
        {"plain@example.com"}


def test_a_from_domain_filter_is_narrower_than_a_domain_filter(api):
    """`domain=` asks whether a message involves a domain at all; `from_domain=` asks
    whether it came from one. Collapsing them would make it impossible to ask the second
    question."""
    assert _ids(api.get("/v1/messages", params={"domain": "dodds.org"})) != set()
    assert _ids(api.get("/v1/messages", params={"from_domain": "dodds.org"})) == set()


# -- dates -------------------------------------------------------------------------------

def test_a_message_with_an_unparseable_date_is_not_dropped_by_a_date_filter(api):
    """`sent_ts >= ?` evaluates to NULL for a message whose Date header could not be
    parsed, so the row silently disappears from every dated query. parse.py goes out of its
    way to admit that message rather than lose it; a date filter must not undo that."""
    ids = _ids(api.get("/v1/messages", params={"after": "2026-01-01"}))
    assert "undated@example.com" in ids
    assert "old@example.com" not in ids          # the filter still filters


def test_undated_exclude_is_the_only_way_to_drop_an_undated_message(api):
    """Dropping it has to be something the caller asked for out loud, not something the
    implementation did on their behalf."""
    ids = _ids(api.get("/v1/messages", params={"after": "2026-01-01",
                                               "undated": "exclude"}))
    assert "undated@example.com" not in ids

    ids = _ids(api.get("/v1/messages", params={"undated": "only"}))
    assert ids == {"undated@example.com"}


def test_a_date_window_narrows_from_both_ends(api):
    ids = _ids(api.get("/v1/messages", params={"after": "2019-01-01",
                                               "before": "2019-12-31",
                                               "undated": "exclude"}))
    assert ids == {"old@example.com"}


def test_an_unparseable_date_is_a_422_and_not_a_silently_ignored_filter(api):
    """A dropped filter returns a larger set than was asked for and looks like a working
    query — nothing in the response says the filter did not apply."""
    r = api.get("/v1/messages", params={"after": "last tuesday"})
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "bad_date"


def test_epoch_seconds_and_an_iso_datetime_are_both_accepted(api):
    """Consumers hold timestamps in whatever shape their own store uses; making them
    reformat is how an off-by-one-timezone bug gets written in three services."""
    by_iso = _ids(api.get("/v1/messages", params={"after": "2019-01-01T00:00:00+00:00",
                                                  "undated": "exclude"}))
    by_epoch = _ids(api.get("/v1/messages", params={"after": "1546300800",
                                                    "undated": "exclude"}))
    assert by_iso == by_epoch != set()


# -- attachments -------------------------------------------------------------------------

def test_has_attachment_is_false_for_a_message_whose_only_extra_part_is_inline(tmp_path,
                                                                              maildir,
                                                                              clients_file):
    """parse._attachments counts every leaf part that is not the body, which includes the
    tracking pixel in every HTML newsletter — so the `has_attachments` field is true for
    most marketing mail. A filter built on that field would select nearly everything, which
    is not an error anyone notices."""
    pixel = (
        b"Message-ID: <pixel@example.com>\n"
        b"From: Marketing <news@example.com>\n"
        b"To: dylan@dodds.org\n"
        b"Date: Mon, 17 Aug 2026 09:12:44 -0400\n"
        b'Content-Type: multipart/related; boundary="B"\n\n'
        b"--B\nContent-Type: text/plain\n\nhello\n"
        b"--B\nContent-Type: image/gif\nContent-ID: <px>\n"
        b"Content-Disposition: inline\n\nGIF89a\n"
        b"--B--\n"
    )
    real = (
        b"Message-ID: <pdf@example.com>\n"
        b"From: Billing <billing@example.com>\n"
        b"To: dylan@dodds.org\n"
        b"Date: Mon, 17 Aug 2026 09:12:44 -0400\n"
        b'Content-Type: multipart/mixed; boundary="B"\n\n'
        b"--B\nContent-Type: text/plain\n\nyour invoice\n"
        # A filename with no Content-Disposition at all, which plenty of senders do.
        b'--B\nContent-Type: application/pdf; name="invoice.pdf"\n\n%PDF-1.4\n'
        b"--B--\n"
    )
    deliver(maildir, pixel, uniq="p,U=1")
    deliver(maildir, real, uniq="r,U=2")
    db = tmp_path / "index.db"
    conn = store.connect(db)
    index.scan(conn, maildir, account="dylan@dodds.org")
    conn.close()
    api = TestClient(create_app(db_path=db, maildir=maildir, clients_file=clients_file),
                     raise_server_exceptions=False)
    api.headers["Authorization"] = f"Bearer {TOKEN}"

    ids = _ids(api.get("/v1/messages", params={"has_attachment": "true"}))
    assert ids == {"pdf@example.com"}, "the inline pixel counted as an attachment"


# -- composition -------------------------------------------------------------------------

def test_two_values_of_one_filter_are_or_and_two_filters_are_and(api):
    """The union and the intersection are both plausible non-empty answers, so nobody
    notices the wrong one. `folder=` has always meant OR; every filter follows it."""
    both = _ids(api.get("/v1/messages",
                        params=[("domain", "amazon.com"), ("domain", "example.com")]))
    assert "real@amazon.com" in both and "plain@example.com" in both

    # Different filters intersect: this sender is not at that domain.
    narrowed = _ids(api.get("/v1/messages", params={"domain": "amazon.com",
                                                    "from": "recruiting@example.com"}))
    assert narrowed == set()


def test_a_filtered_poll_drains_the_whole_stream_exactly_once(api):
    """A filter that quietly changes the query plan's ordering, or a next_cursor taken
    from anywhere but the returned rows, shows up here and almost nowhere else."""
    seen: list[str] = []
    cursor = None
    for _ in range(20):
        r = api.get("/v1/messages",
                    params={"limit": 2, "domain": "example.com",
                            **({"since": cursor} if cursor else {})})
        assert r.status_code == 200
        page = r.json()
        seen.extend(m["id"] for m in page["messages"])
        cursor = page["next_cursor"]
        if not page["has_more"]:
            break
    assert len(seen) == len(set(seen)), "a message was delivered twice"
    assert set(seen) == _ids(api.get("/v1/messages", params={"domain": "example.com"}))


def test_a_filtered_page_reports_has_more_from_a_fetched_row_not_from_page_fullness(api):
    """`has_more` is computed by fetching limit+1 rows. Inferring it from "the page came
    back full" is wrong exactly once per stream — on the last full page."""
    total = len(_ids(api.get("/v1/messages", params={"domain": "example.com"})))
    r = api.get("/v1/messages", params={"limit": total, "domain": "example.com"}).json()
    assert r["count"] == total
    assert r["has_more"] is False


# -- free text ---------------------------------------------------------------------------

def test_a_free_text_filter_narrows_the_poll_without_reordering_it(api):
    """`q` composes with the cursor because it is a set-membership predicate, not a sort.
    If it ever became an ORDER BY, the sort key and the resume key would disagree and the
    stream would skip messages."""
    r = api.get("/v1/messages", params={"q": "order"}).json()
    assert r["messages"], "the free-text filter matched nothing at all"
    seqs = [m["cursor"] for m in r["messages"]]
    assert seqs == sorted(seqs, key=lambda c: int(c.split(".")[1]))


def test_a_malformed_free_text_query_is_a_400_that_is_not_a_cursor_error(api):
    """A consumer that cannot tell "your query is malformed" from "you fell behind" will
    apply the wrong recovery — discard its cursor and replay the mailbox — forever."""
    r = api.get("/v1/messages", params={"q": 'unbalanced "'})
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "bad_query"


# -- search shares the vocabulary --------------------------------------------------------

def test_search_accepts_every_filter_the_poll_accepts(api):
    """One filter vocabulary, defined once. Two copies is how the two endpoints come to
    disagree about what `domain=` means."""
    r = api.get("/v1/search", params={"domain": "amazon.com", "order": "sent_desc"})
    assert r.status_code == 200
    assert _ids(r) == {"real@amazon.com"}


def test_search_without_a_query_answers_the_question_a_poll_cannot(api):
    """"Everything matching these filters, newest first" is exactly what a cursor stream
    must refuse to answer, because sorting by date would make it skip messages."""
    r = api.get("/v1/search", params={"order": "sent_desc", "undated": "exclude"})
    assert r.status_code == 200
    sent = [m["sent_ts"] for m in r.json()["results"]]
    assert sent == sorted(sent, reverse=True)


def test_the_older_date_pair_keeps_its_original_meaning(api):
    """since_date/until_date compare against a nullable text column and therefore drop
    undated mail. That is a bug, but it is a bug consumers may already be relying on, so
    fixing it in place would change what an existing query means — a /v2 change. The new
    pair is additive and correct; the old pair is preserved exactly."""
    kept = _ids(api.get("/v1/search", params={"since_date": "2026-01-01"}))
    assert "undated@example.com" not in kept

    fixed = _ids(api.get("/v1/search", params={"after": "2026-01-01"}))
    assert "undated@example.com" in fixed
