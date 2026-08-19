"""The outbox, and getting it to subscribers.

The receiver here is a real `ThreadingHTTPServer` on a loopback port, in the same spirit as
`test_sync.py` faking mbsync with a real shell script: the interesting failures are in the
HTTP, so mocking the HTTP away would test the wrong half.
"""

from __future__ import annotations

import hmac
import json
import threading
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from emailtracker import annotate, events, index, publish, store
from emailtracker.publish import Dispatcher, Subscriber, WebhookPublisher
from tests.conftest import SIMPLE, deliver

SECRET = b"s" * 40


class Receiver:
    """A subscriber that records what arrived, and can be told to misbehave."""

    def __init__(self, status: int = 200, location: str = ""):
        self.received: list[tuple[dict, dict]] = []
        self.status = status
        self.location = location
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):                       # noqa: N802
                length = int(self.headers.get("content-length", 0))
                raw = self.rfile.read(length)
                outer.received.append((dict(self.headers), json.loads(raw or b"{}")))
                self.send_response(outer.status)
                if outer.location:
                    self.send_header("Location", outer.location)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):            # noqa: A003 -- quiet in test output
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_port}/hook"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


class FakeDurablePublisher:
    """A broker that owns its own redelivery. The seam, proven before a broker exists."""

    name = "fake-broker"
    schemes = ("fake",)
    durable = True

    def __init__(self):
        self.published: list = []

    def publish(self, sub, rows):
        self.published.extend(rows)
        return events.Delivery(delivered=len(rows), ok=True)

    def close(self) -> None:
        pass


@pytest.fixture
def db(tmp_path: Path, maildir):
    deliver(maildir, SIMPLE, uniq="a,U=1")
    second = SIMPLE.replace(b"<abc123@example.com>", b"<second@example.com>")
    deliver(maildir, second, uniq="b,U=2")
    ann_path = tmp_path / "annotations.db"
    annotate.connect(ann_path).close()
    conn = store.connect(tmp_path / "index.db")
    index.scan(conn, maildir, account="dylan@dodds.org", ann=annotate.reader(ann_path))
    return conn


@pytest.fixture
def receiver():
    r = Receiver()
    yield r
    r.close()


def _sub(url: str, name: str = "finance", **kw) -> Subscriber:
    return Subscriber(name=name, url=url, events=frozenset(events.TYPES), secret=SECRET,
                      start_from="beginning", **kw)


# -- the log ---------------------------------------------------------------------------------

def test_an_event_cannot_be_appended_outside_a_transaction(db):
    """An event that outlives a rolled-back change is a consumer acting on mail that does
    not exist. A runtime check, because the comment version of this rule holds until
    someone adds a fourth writer."""
    with pytest.raises(events.EventOutsideTransaction):
        events.append(db, type=events.UPDATED, mid=1, email_id="x", cursor_seq=1,
                      epoch="e", occurred_at="now")


def test_a_scan_that_raises_leaves_no_events_behind(tmp_path, maildir, monkeypatch):
    """The whole argument for appending inside the scan's transaction. If the scan dies
    half way, a consumer must not be told about messages the index does not have."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    conn = store.connect(tmp_path / "index.db")

    boom = index._refresh_counts

    def explode(*args, **kwargs):
        raise RuntimeError("scan died")

    monkeypatch.setattr(index, "_refresh_counts", explode)
    with pytest.raises(RuntimeError):
        index.scan(conn, maildir, account="dylan@dodds.org")
    monkeypatch.setattr(index, "_refresh_counts", boom)

    assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0


def test_every_cursor_bump_produces_an_event(db):
    """Catches a future writer that moves a message without logging why. The two are done
    in one function precisely so they cannot drift, and this is what proves they have not."""
    seqs = {r["cursor_seq"] for r in db.execute("SELECT cursor_seq FROM messages")}
    logged = {r["cursor_seq"] for r in db.execute("SELECT cursor_seq FROM events")}
    assert seqs <= logged


def test_a_new_message_is_received_and_a_later_change_is_updated(db, maildir):
    kinds = {r["type"] for r in db.execute("SELECT type FROM events")}
    assert kinds == {events.RECEIVED}

    (maildir / "cur" / "a,U=1:2,").rename(maildir / "cur" / "a,U=1:2,S")
    index.scan(db, maildir, account="dylan@dodds.org")
    assert events.UPDATED in {r["type"] for r in db.execute("SELECT type FROM events")}


def test_an_event_id_is_derived_so_the_same_change_hashes_the_same_way_twice():
    """A consumer that sees one change over a webhook and again over the poll has to be
    able to tell it is one change. A random id would push that onto a heuristic."""
    a = events.event_id("epoch1", 42, events.CLASSIFIED)
    assert a == events.event_id("epoch1", 42, events.CLASSIFIED)
    assert a != events.event_id("epoch2", 42, events.CLASSIFIED)


def test_the_payload_has_no_field_that_could_carry_content(db):
    """An outbound POST leaves the box that holds the mailbox. This model has no subject,
    no address and no snippet for the same structural reason MessageSummary has no body —
    a field that does not exist cannot be filled in by a careless change."""
    row = db.execute("SELECT * FROM events LIMIT 1").fetchone()
    payload = publish.payload_of(row)
    assert set(payload) == {"event", "event_id", "occurred_at", "email_id", "cursor_seq",
                            "state", "change_kind", "labels"}


# -- delivery ---------------------------------------------------------------------------------

def test_a_delivered_webhook_carries_no_subject_body_or_address(db, tmp_path, receiver):
    d = Dispatcher(tmp_path / "index.db", [_sub(receiver.url)])
    d.run_once()

    assert receiver.received
    for _headers, body in receiver.received:
        text = json.dumps(body)
        for secret in ("Your application", "recruiting@example.com", "schedule a screen"):
            assert secret not in text


def test_the_signature_verifies_and_a_tampered_body_does_not(db, tmp_path, receiver):
    """Signing `timestamp.body` rather than the body alone is what makes a captured POST
    un-replayable: the attacker cannot move the clock without breaking the digest."""
    d = Dispatcher(tmp_path / "index.db", [_sub(receiver.url)])
    d.run_once()

    headers, body = receiver.received[0]
    timestamp = headers["X-EmailTracker-Timestamp"]
    raw = json.dumps(body, sort_keys=True).encode()
    expected = "v1=" + hmac.new(SECRET, f"{timestamp}.".encode() + raw, sha256).hexdigest()
    assert headers["X-EmailTracker-Signature"] == expected

    tampered = "v1=" + hmac.new(SECRET, f"{timestamp}.".encode() + raw + b"x",
                                sha256).hexdigest()
    assert not hmac.compare_digest(headers["X-EmailTracker-Signature"], tampered)


def test_a_subscriber_that_is_down_loses_nothing_and_drains_in_order_when_it_returns(
        db, tmp_path):
    """Its offset does not move while it is refusing, so nothing is SKIPPED.

    Delivery is at-least-once, deliberately and in the same sense the cursor stream is: an
    event whose POST was received and then answered 503 is sent again, because from here
    the two are indistinguishable. Consumers dedupe on `event_id`, which is derived rather
    than random exactly so that they can. What must never happen is a gap.
    """
    receiver = Receiver(status=503)
    try:
        d = Dispatcher(tmp_path / "index.db", [_sub(receiver.url)])
        d.run_once()
        offset = db.execute("SELECT last_event_id FROM subscriptions").fetchone()[0]
        assert offset == 0, "the offset advanced past an event that was not acknowledged"

        receiver.status = 200
        # Clear the backoff rather than waiting real seconds for it.
        db.execute("UPDATE subscriptions SET next_attempt_at = NULL")
        d.run_once()

        delivered = [b for _h, b in receiver.received]
        logged = {r["event_id"] for r in db.execute("SELECT event_id FROM events")}
        assert {b["event_id"] for b in delivered} == logged, "an event was never delivered"
        seqs = [b["cursor_seq"] for b in delivered]
        assert seqs == sorted(seqs), "events arrived out of order"
        assert db.execute("SELECT last_event_id FROM subscriptions").fetchone()[0] > offset
    finally:
        receiver.close()


def test_a_repeated_delivery_is_recognisable_as_one_change(db, tmp_path):
    """The other half of at-least-once: a duplicate has to be identifiable. The event id is
    derived from (epoch, cursor_seq, type), so the same change hashes the same way however
    many times it is sent."""
    receiver = Receiver(status=503)
    try:
        d = Dispatcher(tmp_path / "index.db", [_sub(receiver.url)])
        d.run_once()
        receiver.status = 200
        db.execute("UPDATE subscriptions SET next_attempt_at = NULL")
        d.run_once()

        ids = [b["event_id"] for _h, b in receiver.received]
        assert len(ids) > len(set(ids)), "this fixture was meant to force a repeat"
        first = [b for _h, b in receiver.received if b["event_id"] == ids[0]]
        assert all(b == first[0] for b in first), "the same event arrived with two bodies"
    finally:
        receiver.close()


def test_a_permanent_failure_dead_letters_and_moves_on(db, tmp_path):
    """Blocking forever on one poisoned event starves everything behind it. The drop is
    loud: a row, a count, and a warning — never a silent skip."""
    receiver = Receiver(status=400)
    try:
        d = Dispatcher(tmp_path / "index.db", [_sub(receiver.url)])
        d.run_once()
        d.run_once()
        dead = db.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]
        assert dead >= 1
        assert db.execute("SELECT last_event_id FROM subscriptions").fetchone()[0] > 0
    finally:
        receiver.close()


def test_a_redirect_is_never_followed(db, tmp_path):
    """A redirect that moves mail notifications to another host without anyone editing a
    config file is either an exfiltration attempt or a misconfiguration, and both deserve
    a dead-letter row rather than a silent follow."""
    elsewhere = Receiver()
    redirector = Receiver(status=302, location=elsewhere.url)
    try:
        d = Dispatcher(tmp_path / "index.db", [_sub(redirector.url)])
        d.run_once()
        assert elsewhere.received == [], "the redirect was followed"
        assert db.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0] >= 1
    finally:
        redirector.close()
        elsewhere.close()


def test_a_url_outside_the_allow_list_is_refused(db, tmp_path):
    """Checked at load and again at send time. A boot-time-only check is decoration: DNS
    can be re-pointed afterwards, and then a name that resolved to the tailnet at startup
    resolves somewhere else when notifications are actually leaving."""
    with pytest.raises(publish.UrlNotPermitted):
        publish.check_url("http://8.8.8.8/hook")
    with pytest.raises(publish.UrlNotPermitted):
        publish.check_url("file:///etc/passwd")
    publish.check_url("http://127.0.0.1:9/hook")          # loopback is fine


def test_a_subscriber_that_hangs_does_not_pin_the_dispatcher_forever(db, tmp_path):
    """A separate read timeout is the reason httpx is used rather than urllib, whose one
    coarse timeout lets a receiver accept a connection and then hold the thread."""
    import httpx

    class Hanging:
        name, schemes, durable = "hang", ("http",), False

        def publish(self, sub, rows):
            raise httpx.ReadTimeout("timed out")

        def close(self):
            pass

    d = Dispatcher(tmp_path / "index.db", [_sub("http://127.0.0.1:9/hook")], [Hanging()])
    d.run_once()
    row = db.execute("SELECT last_error, next_attempt_at FROM subscriptions").fetchone()
    assert row["last_error"] == "ReadTimeout"
    assert row["next_attempt_at"] is not None, "no backoff was recorded"


# -- restriction and the broker seam ------------------------------------------------------------

def test_a_restricted_subscriber_is_not_told_about_a_message_it_may_not_read(
        db, tmp_path, maildir, receiver):
    """An event naming a message is itself a disclosure that the message exists."""
    ann_path = tmp_path / "annotations.db"
    ann = annotate.connect(ann_path)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    store.fold_annotations(db, ann, ["abc123@example.com"])

    d = Dispatcher(tmp_path / "index.db",
                   [_sub(receiver.url, labels=frozenset({"receipt"}))],
                   annotations_path=ann_path)
    d.run_once()

    ids = {b["email_id"] for _h, b in receiver.received}
    assert ids == {"abc123@example.com"}
    assert "second@example.com" not in ids


def test_the_offset_advances_past_events_a_restricted_subscriber_cannot_see(
        db, tmp_path, receiver):
    """Otherwise it rescans the whole log every tick and its lag never falls — the
    event-log twin of a filtered poll whose cursor stands still."""
    ann_path = tmp_path / "annotations.db"
    annotate.connect(ann_path).close()
    d = Dispatcher(tmp_path / "index.db",
                   [_sub(receiver.url, labels=frozenset({"nothing-matches"}))],
                   annotations_path=ann_path)
    d.run_once()

    head = events.max_id(db)
    assert db.execute("SELECT last_event_id FROM subscriptions").fetchone()[0] == head


def test_a_publisher_that_owns_its_redelivery_is_not_also_retried_by_the_outbox(db,
                                                                               tmp_path):
    """The broker seam, proven before a broker exists. `durable` declares what advancing
    the offset MEANS — for a broker it means the broker accepted the publish, and the
    outbox must not also retry or every consumer sees each event twice."""
    broker = FakeDurablePublisher()
    sub = Subscriber(name="broker", url="fake://bus/emails",
                     events=frozenset(events.TYPES), secret=SECRET,
                     start_from="beginning")
    d = Dispatcher(tmp_path / "index.db", [sub], [broker])
    d.run_once()
    first = len(broker.published)
    assert first > 0

    d.run_once()
    assert len(broker.published) == first, "the outbox re-sent to a durable publisher"


def test_adding_a_second_publisher_needs_no_schema_change(db, tmp_path):
    """The point of routing on the URL scheme: a broker is a config edit and a class, not
    a migration."""
    before = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    broker = FakeDurablePublisher()
    sub = Subscriber(name="broker", url="fake://bus/x", events=frozenset(events.TYPES),
                     secret=SECRET, start_from="beginning")
    Dispatcher(tmp_path / "index.db", [sub], [broker, WebhookPublisher()]).run_once()
    after = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert before == after
    assert broker.published


def test_a_new_subscriber_starts_at_the_end_unless_it_asks_otherwise(db, tmp_path,
                                                                     receiver):
    """Replaying a year of mail at a service that was just switched on is rarely what
    anyone meant, and `from: beginning` is how you say it when it is."""
    sub = Subscriber(name="fresh", url=receiver.url, events=frozenset(events.TYPES),
                     secret=SECRET, start_from="now")
    Dispatcher(tmp_path / "index.db", [sub]).run_once()
    assert receiver.received == []
    row = db.execute("SELECT started_at_event, last_event_id FROM subscriptions").fetchone()
    assert row["started_at_event"] == row["last_event_id"] == events.max_id(db)
