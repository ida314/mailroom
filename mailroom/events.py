"""The event log, and the shape a place-to-send-events has to have.

An outbox rather than a queue. Rows are appended in the same transaction that allocated the
cursor number they describe, and nothing is deleted on delivery — so the log is a second
view of exactly what the cursor stream says, and a subscriber holds an offset into it the
way a consumer holds a cursor.

That choice is what makes a broker a swap rather than a migration. `Publisher` is where one
would go; the log, the offsets and the retry state do not move.

**Polling remains the guaranteed path.** Webhooks are an optimisation on top of a contract
that already works without them, which is why a subscriber being down costs latency and
never delivery.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass, field
from typing import Any, Optional, Protocol, Sequence

RECEIVED = "email.received"
UPDATED = "email.updated"
CLASSIFIED = "email.classified"

TYPES = (RECEIVED, UPDATED, CLASSIFIED)
"""Three, not four.

A deletion is `email.updated` carrying `state: "deleted"` — consistent with
`MessageSummary.change_kind`, and with the rule that a tombstone is a 200 rather than a
404. A separate `email.deleted` would invite a consumer to treat it as "this never
existed", which is the belief the tombstone design exists to prevent.
"""


class EventOutsideTransaction(Exception):
    """`append` was called in autocommit.

    That would let an event outlive a change that rolled back, which is the one thing the
    outbox exists to make impossible. A runtime check rather than a comment, because the
    comment version of this rule is obeyed until the day someone adds a fourth writer.
    """


def event_id(epoch: str, cursor_seq: int, type_: str) -> str:
    """Derived, not random, so the same change hashes the same way twice.

    A consumer that receives one change over a webhook and again over the poll can
    recognise it as one change. A UUID would make that impossible and push deduplication
    onto a heuristic.
    """
    return "evt_" + hashlib.sha256(
        f"{epoch}:{cursor_seq}:{type_}".encode()
    ).hexdigest()[:24]


def append(conn: sqlite3.Connection, *, type: str, mid: int, email_id: str,
           cursor_seq: int, epoch: str, occurred_at: str,
           payload: Optional[dict] = None) -> str:
    """Log one event. Must be inside the transaction that allocated `cursor_seq`."""
    if not conn.in_transaction:
        raise EventOutsideTransaction(type)
    ident = event_id(epoch, cursor_seq, type)
    conn.execute(
        "INSERT INTO events (event_id, type, occurred_at, cursor_seq, mid, email_id,"
        " payload_json) VALUES (?,?,?,?,?,?,?)"
        # A retried fold can reach the same (epoch, seq, type) twice. That is one event,
        # not two, and the derived id is what lets the second one be a no-op.
        " ON CONFLICT(event_id) DO NOTHING",
        (ident, type, occurred_at, cursor_seq, mid, email_id,
         json.dumps(payload or {}, sort_keys=True)),
    )
    return ident


def after(conn: sqlite3.Connection, offset: int, limit: int,
          types: Sequence[str] = (), visible_labels: Optional[Sequence[str]] = None,
          ) -> list[sqlite3.Row]:
    """Events above `offset`, restricted to what a caller may see.

    The restriction is the same clause the read path uses, applied here rather than after
    the fact — an event naming a message a subscriber may not read is itself a disclosure
    that the message exists.
    """
    where = ["e.id > ?"]
    params: list[Any] = [offset]
    if types:
        where.append(f"e.type IN ({','.join('?' for _ in types)})")
        params.extend(types)
    if visible_labels is not None:
        if not visible_labels:
            where.append("0")
        else:
            marks = ",".join("?" for _ in visible_labels)
            where.append(
                "EXISTS (SELECT 1 FROM ann.message_labels vl"
                f" WHERE vl.message_id = e.email_id AND vl.label IN ({marks}))"
            )
            params.extend(visible_labels)
    params.append(limit)
    return conn.execute(
        f"SELECT e.* FROM events e WHERE {' AND '.join(where)} ORDER BY e.id LIMIT ?",
        params,
    ).fetchall()


def max_id(conn: sqlite3.Connection) -> int:
    return int(conn.execute("SELECT MAX(id) AS m FROM events").fetchone()["m"] or 0)


# -- where events go -----------------------------------------------------------------------

@dataclass(frozen=True)
class Delivery:
    """What one publish attempt achieved."""

    delivered: int = 0          # how many of the batch were accepted, IN ORDER
    ok: bool = True
    error: str = ""             # a status code and a type name. Never content.
    retry_after: Optional[float] = None
    permanent: bool = False     # will never succeed -> dead-letter rather than spin


class Publisher(Protocol):
    """A place events go.

    `WebhookPublisher` is the only implementation today. A `NatsPublisher` later is one new
    class: no schema change, no consumer-visible change, no migration. `schemes` is how a
    subscriber's endpoint URL routes to one, so adding a broker is a config edit
    (`nats://…`) plus a registration.

    `durable` is the field that keeps a broker from fighting the outbox. It declares what
    advancing the offset MEANS:

      durable=False (webhook) -- the offset moved because the SUBSCRIBER acked. Handoff and
                                 delivery are the same event, and the outbox owns redelivery.
      durable=True  (NATS)    -- the offset moved because the BROKER accepted the publish.
                                 The broker owns redelivery from there, and the outbox must
                                 not also retry or every consumer sees each event twice.

    `/v1/subscriptions` reports it, so `lag: 0` never silently means "delivered" when what
    it means is "handed to a broker that has delivered nothing yet".
    """

    name: str
    schemes: tuple[str, ...]
    durable: bool

    def publish(self, sub, events: Sequence[sqlite3.Row]) -> Delivery: ...

    def close(self) -> None: ...
