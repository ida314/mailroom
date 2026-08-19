"""Getting events to subscribers, and the seam a broker would slot into.

`WebhookPublisher` is the only `Publisher` here. Everything above it — the outbox, the
per-subscriber offsets, the retry state, the dead-letter table — is publisher-agnostic, so
adding NATS later is one class and a registration.

The security posture is the reason this file is longer than it looks like it should be.
These are outbound HTTP requests made by the process that holds the IMAP credential, to
URLs read from a config file, on a box where every other service is one hop away. So:
redirects are never followed, destinations are allow-listed and re-checked at send time,
the body is signed with a timestamp, and no response body is ever logged.
"""

from __future__ import annotations

import hmac
import ipaddress
import json
import logging
import socket
import threading
import time
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Optional, Sequence
from urllib.parse import urlparse

from . import config, events as events_mod, store

log = logging.getLogger(__name__)

# Loopback and the tailnet's CGNAT range. Anything else has to be named deliberately.
DEFAULT_NETWORKS = ("127.0.0.0/8", "::1/128", "100.64.0.0/10")


class UrlNotPermitted(Exception):
    """A destination outside the allow-list.

    Raised at config load, so a mistake fails at boot where it is visible rather than at
    the first event -- the same argument auth.load makes for the token file.
    """


def allowed_networks() -> tuple:
    raw = config.WEBHOOK_NETWORKS or ",".join(DEFAULT_NETWORKS)
    return tuple(ipaddress.ip_network(n.strip()) for n in raw.split(",") if n.strip())


def check_url(url: str, networks=None) -> None:
    """Refuse a destination outside the allow-list.

    Checked at load AND again at send time. A boot-time-only check is decoration: DNS can
    be re-pointed afterwards, and then a name that resolved to the tailnet at startup
    resolves somewhere else when mail notifications are actually leaving the box.
    """
    networks = networks if networks is not None else allowed_networks()
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        raise UrlNotPermitted(f"scheme {parsed.scheme!r} is not http(s)")
    host = parsed.hostname
    if not host:
        raise UrlNotPermitted("no host")
    try:
        infos = socket.getaddrinfo(host, parsed.port or 80, proto=socket.IPPROTO_TCP)
    except socket.gaierror as exc:
        raise UrlNotPermitted(f"cannot resolve host: {type(exc).__name__}") from exc

    addresses = {ipaddress.ip_address(info[4][0]) for info in infos}
    if not addresses:
        raise UrlNotPermitted("host resolved to nothing")
    for address in addresses:
        # EVERY address, not any: a name resolving to one permitted and one arbitrary
        # address must not pass, because which one gets connected to is not ours to choose.
        if not any(address in network for network in networks):
            raise UrlNotPermitted(f"{address} is outside the permitted networks")


def sign(secret: bytes, timestamp: int, body: bytes) -> str:
    """`timestamp.body`, not the body alone.

    Signing the body by itself makes a captured POST replayable forever. With the timestamp
    inside the signature a subscriber can reject anything older than its skew window, and
    the attacker cannot move the clock without breaking the digest.
    """
    payload = f"{timestamp}.".encode() + body
    return "v1=" + hmac.new(secret, payload, sha256).hexdigest()


@dataclass(frozen=True)
class Subscriber:
    name: str
    url: str
    events: frozenset[str]
    secret: bytes
    labels: frozenset[str] = frozenset()
    start_from: str = "now"


def payload_of(row, labels: Optional[Sequence[str]] = None) -> dict:
    """A notification, not a data transfer.

    No subject, no address, no snippet, no entity value -- the same structural reason
    `MessageSummary` has no body field, one hop further out. This leaves the box that holds
    the mailbox, addressed to a URL in a config file. A subscriber that wants content
    fetches `/v1/messages/{id}` with its own token, which is also what stops a webhook
    handing a restricted subscriber something the read path would have refused it.
    """
    try:
        stored = json.loads(row["payload_json"] or "{}")
    except ValueError:
        stored = {}
    body = {
        "event": row["type"],
        "event_id": row["event_id"],
        "occurred_at": row["occurred_at"],
        "email_id": row["email_id"],
        "cursor_seq": row["cursor_seq"],
        "state": stored.get("state", "present"),
        "change_kind": stored.get("change_kind", "updated"),
        "labels": stored.get("labels", []),
    }
    if labels is not None:
        # Intersected with the subscriber's grant, so finance-service does not learn a
        # message's co-labels.
        body["labels"] = sorted(set(body["labels"]) & set(labels))
    return body


class WebhookPublisher:
    """One event per POST, over plain HTTP to the tailnet."""

    name = "webhook"
    schemes = ("http", "https")
    # The subscriber's ack IS the delivery. The outbox owns redelivery.
    durable = False

    def __init__(self, client=None, networks=None):
        self._client = client
        self._networks = networks

    @property
    def client(self):
        if self._client is None:
            import httpx

            self._client = httpx.Client(
                # Never. A redirect that moves mail notifications to another host without
                # anyone editing a config file is either an exfiltration attempt or a
                # misconfiguration, and both deserve a dead-letter row rather than a
                # silent follow.
                follow_redirects=False,
                timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0),
            )
        return self._client

    def publish(self, sub: Subscriber, rows: Sequence) -> events_mod.Delivery:
        delivered = 0
        for row in rows:
            body = json.dumps(payload_of(row, sub.labels or None),
                              sort_keys=True).encode()
            timestamp = int(time.time())
            try:
                check_url(sub.url, self._networks)
            except UrlNotPermitted as exc:
                return events_mod.Delivery(delivered=delivered, ok=False,
                                           error=f"url_not_permitted:{exc}",
                                           permanent=True)
            try:
                response = self.client.post(
                    sub.url, content=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-EmailTracker-Event": row["type"],
                        "X-EmailTracker-Event-Id": row["event_id"],
                        "X-EmailTracker-Timestamp": str(timestamp),
                        "X-EmailTracker-Signature": sign(sub.secret, timestamp, body),
                    },
                )
            except Exception as exc:  # noqa: BLE001 -- every transport error is transient
                return events_mod.Delivery(delivered=delivered, ok=False,
                                           error=type(exc).__name__)

            status = response.status_code
            # Read and discarded, never logged: a subscriber's error page can echo the
            # request it was sent, and that request names a message.
            _ = response.content

            if 200 <= status < 300:
                delivered += 1
                continue
            if status in (408, 429) or status >= 500:
                retry_after = None
                try:
                    retry_after = float(response.headers.get("retry-after", ""))
                except ValueError:
                    pass
                return events_mod.Delivery(delivered=delivered, ok=False,
                                           error=f"http_{status}",
                                           retry_after=retry_after)
            return events_mod.Delivery(delivered=delivered, ok=False,
                                       error=f"http_{status}", permanent=True)

        return events_mod.Delivery(delivered=delivered, ok=True)

    def close(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:  # noqa: BLE001
                pass


class Dispatcher:
    """Drains the outbox to every subscriber. Mirrors Syncer's shape, knows no HTTP."""

    def __init__(self, db_path: Path, subscribers: Sequence[Subscriber],
                 publishers: Sequence = (), *, annotations_path: Optional[Path] = None,
                 lock: Optional[threading.Lock] = None, batch: int = 0):
        self.db_path = Path(db_path)
        self.annotations_path = annotations_path
        self.subscribers = list(subscribers)
        self.publishers = list(publishers) or [WebhookPublisher()]
        self.lock = lock
        self.batch = batch or config.WEBHOOK_BATCH
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._conns = threading.local()

    @property
    def conn(self):
        conn = getattr(self._conns, "conn", None)
        if conn is None:
            conn = self._conns.conn = store.reader(self.db_path, self.annotations_path)
        return conn

    def _publisher_for(self, sub: Subscriber):
        scheme = urlparse(sub.url).scheme
        for publisher in self.publishers:
            if scheme in publisher.schemes:
                return publisher
        return None

    # -- lifecycle -----------------------------------------------------------------------
    def start(self, interval: Optional[int] = None) -> None:
        if self._thread is not None:
            return
        wait = interval or config.WEBHOOK_INTERVAL
        self._thread = threading.Thread(target=self._loop, args=(wait,),
                                        name="dispatch", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=10)
        for publisher in self.publishers:
            publisher.close()

    def nudge(self) -> None:
        self._wake.set()

    def _loop(self, interval: int) -> None:
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception:  # noqa: BLE001 -- the loop outlives any one failure
                log.exception("dispatch cycle failed")
            self._wake.wait(timeout=interval)
            self._wake.clear()

    # -- one pass ------------------------------------------------------------------------
    def _register(self, sub: Subscriber) -> None:
        row = self.conn.execute(
            "SELECT 1 FROM subscriptions WHERE name = ?", (sub.name,)
        ).fetchone()
        if row is not None:
            return
        # A new subscriber starts at the end by default. Replaying a year of mail at a
        # service that has just been switched on is rarely what anyone meant, and
        # `from: beginning` says so explicitly when it is.
        start = events_mod.max_id(self.conn) if sub.start_from == "now" else 0
        with store.writing(self.conn, lock=self.lock):
            self.conn.execute(
                "INSERT INTO subscriptions (name, started_at_event, last_event_id,"
                " created_at) VALUES (?,?,?,?)"
                " ON CONFLICT(name) DO NOTHING",
                (sub.name, start, start, store.utcnow()),
            )

    def run_once(self) -> dict:
        out: dict[str, int] = {}
        for sub in sorted(self.subscribers, key=lambda s: s.name):
            try:
                self._register(sub)
                out[sub.name] = self._drain(sub)
            except Exception as exc:  # noqa: BLE001
                # One subscriber must not stop the others. A Publisher is an injected
                # dependency and nothing forces it to return a Delivery rather than raise,
                # so a third-party one throwing would otherwise stall every consumer on the
                # box -- including the ones that were working.
                out[sub.name] = 0
                self._fail(sub.name, type(exc).__name__)
                log.warning("delivery to %s failed: %s", sub.name, type(exc).__name__)
        return out

    def _drain(self, sub: Subscriber) -> int:
        state = self.conn.execute(
            "SELECT * FROM subscriptions WHERE name = ?", (sub.name,)
        ).fetchone()
        if state is None:
            return 0
        now = store.utcnow()
        if state["next_attempt_at"] and state["next_attempt_at"] > now:
            return 0

        # Read BEFORE the batch query, same rule as the cursor's watermark: an event
        # committed after this read has a higher id and cannot be stepped over.
        watermark = events_mod.max_id(self.conn)
        rows = events_mod.after(
            self.conn, state["last_event_id"], self.batch,
            types=tuple(sub.events),
            visible_labels=tuple(sorted(sub.labels)) if sub.labels else None,
        )

        if not rows:
            # Advance anyway. Otherwise a subscriber whose filter matches nothing rescans
            # the whole log on every tick and its lag never falls -- the event-log twin of
            # the cursor stalling on a filtered poll.
            if watermark > state["last_event_id"]:
                self._advance(sub.name, watermark, ok=True)
            return 0

        publisher = self._publisher_for(sub)
        if publisher is None:
            self._fail(sub.name, "no_publisher_for_scheme", permanent=False)
            return 0

        try:
            delivery = publisher.publish(sub, rows)
        except Exception as exc:  # noqa: BLE001 -- see run_once
            delivery = events_mod.Delivery(delivered=0, ok=False,
                                           error=type(exc).__name__)
        if delivery.delivered:
            self._advance(sub.name, rows[delivery.delivered - 1]["id"], ok=delivery.ok)

        if delivery.ok:
            return delivery.delivered

        if delivery.permanent:
            # Dead-letter exactly the one that failed and step over it. Blocking forever on
            # one poisoned event starves everything behind it -- and the drop is loud: a
            # row here, a count in /v1/status, a warning on every list response.
            poisoned = rows[delivery.delivered]
            with store.writing(self.conn, lock=self.lock):
                self.conn.execute(
                    "INSERT INTO dead_letters (subscriber, event_id, failed_at, attempts,"
                    " last_error) VALUES (?,?,?,?,?)",
                    (sub.name, poisoned["id"], store.utcnow(),
                     (state["consecutive_failures"] or 0) + 1, delivery.error),
                )
            self._advance(sub.name, poisoned["id"], ok=True)
            return delivery.delivered

        self._fail(sub.name, delivery.error, retry_after=delivery.retry_after)
        return delivery.delivered

    def _advance(self, name: str, event_id: int, *, ok: bool) -> None:
        with store.writing(self.conn, lock=self.lock):
            self.conn.execute(
                "UPDATE subscriptions SET last_event_id = ?, last_attempt_at = ?,"
                " last_success_at = ?, consecutive_failures = 0, next_attempt_at = NULL,"
                " last_error = NULL WHERE name = ?",
                (event_id, store.utcnow(), store.utcnow() if ok else None, name),
            )

    def _fail(self, name: str, error: str, *, retry_after: Optional[float] = None,
              permanent: bool = False) -> None:
        row = self.conn.execute(
            "SELECT consecutive_failures FROM subscriptions WHERE name = ?", (name,)
        ).fetchone()
        failures = (row["consecutive_failures"] if row else 0) + 1
        delay = retry_after or min(2 ** failures, config.WEBHOOK_BACKOFF_MAX)
        with store.writing(self.conn, lock=self.lock):
            self.conn.execute(
                "UPDATE subscriptions SET last_attempt_at = ?, consecutive_failures = ?,"
                " next_attempt_at = ?, last_error = ? WHERE name = ?",
                (store.utcnow(), failures, store.plus_seconds(int(delay)), error, name),
            )


def subscription_status(conn, names: Optional[Sequence[str]] = None) -> list[dict]:
    """Per-subscriber lag and health, for /v1/subscriptions and /v1/status."""
    head = events_mod.max_id(conn)
    where, params = "1", []
    if names is not None:
        marks = ",".join("?" for _ in names) or "NULL"
        where, params = f"name IN ({marks})", list(names)
    out = []
    for row in conn.execute(f"SELECT * FROM subscriptions WHERE {where}", params):
        dead = conn.execute(
            "SELECT COUNT(*) FROM dead_letters WHERE subscriber = ?", (row["name"],)
        ).fetchone()[0]
        out.append({
            "name": row["name"],
            "lag": max(0, head - row["last_event_id"]),
            "last_event_id": row["last_event_id"],
            "last_success_at": row["last_success_at"],
            "consecutive_failures": row["consecutive_failures"],
            "last_error": row["last_error"],
            "dead_letters": dead,
        })
    return out
