"""Deciding what a message *is*, from what the index already knows.

Pure, in the same sense `parse.py` is pure: no sqlite, no network, no filesystem. A rule
takes a `Facts` and returns labels. That is what makes the interesting half of
classification testable from a literal, with no directory to build and no model to run.

Two disciplines run through everything below, and both exist because a label is a claim
this service makes on behalf of every consumer that reads it.

**Confidence 1.0 is reserved for facts, never for guesses.** `plus_address` is 1.0 because
the user chose the address themselves — it is not an inference at all. `receipt_shape`
spots a keyword next to a currency amount, which is a guess, so it never becomes a stored
label; it becomes a *hint* handed to the model. A stored 0.6 `receipt` would mean
`?label=receipt` returns keyword matches, and a finance service would ingest them as
purchases without anything looking wrong.

**Absent evidence never settles anything.** A rule that needs a header it cannot see does
not fire, and the message goes to the model. It must never conclude the negative — "this
row has no automation headers stored" is not the same fact as "this message is not
automated", and treating them alike mislabels every message indexed before a migration.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Optional

RULESET_VERSION = 1
"""Versioned for the same reason `parse.SYNTH_VERSION` is.

A label is a claim recorded against a message, and `receipt` decided by ruleset 1 is not
necessarily the same claim as `receipt` decided by ruleset 3. Without a version on the row,
editing one regex silently re-means every label already stored, and there is no way to ask
which messages were decided by the old rules in order to re-run just those.

The corollary is that the rules live here, in code, and not in a TOML an operator edits: a
rules file that can change without this number changing is exactly the silent re-meaning
the number exists to prevent.
"""

# How much of a body is ever considered -- by the queue fingerprint and by the prompt
# alike, so that "the text changed" and "the text we would send changed" are the same
# question. Taken from the HEAD: receipts, notifications and calls to action are at the
# top, and the tail is signatures and unsubscribe boilerplate.
INPUT_CHARS = 4000

# The closed set of labels a rule or the model may produce. Closed on purpose -- an open
# vocabulary means `?label=reciept` returns nothing and looks like "no receipts".
VOCABULARY = frozenset({
    "sent-by-me", "automated", "newsletter", "bulk", "receipt", "invoice", "purchase",
    "travel", "shipping", "notification", "security", "personal", "unparseable",
    "has-pdf", "has-invite", "has-image",
})

# Sender domains whose mail is reliably one thing. Small and literal: a large table here
# would be a rules file in disguise, changing without the version changing.
DOMAIN_LABELS: dict[str, tuple[str, ...]] = {
    "github.com": ("notification",),
    "stripe.com": ("receipt",),
    "notifications.stripe.com": ("receipt",),
    "paypal.com": ("receipt",),
    "e.usps.com": ("shipping",),
}

_PLUS_ADDRESS = re.compile(r"^[^+@\s]+\+([^@\s]{1,64})@")
_RECEIPT_WORD = re.compile(
    r"\b(receipt|invoice|order\s+(?:confirmation|number)|your\s+order|payment\s+received"
    r"|purchase|billed|statement)\b",
    re.IGNORECASE,
)
# Currency BEFORE the number, or an amount followed by an ISO code. Requiring two decimal
# places is what keeps "order 12345" from reading as money.
_AMOUNT = re.compile(
    r"(?:[$£€]\s?\d[\d,]*\.\d{2})|(?:\b\d[\d,]*\.\d{2}\s?(?:USD|EUR|GBP)\b)"
)
_AUTO_SUBMITTED = re.compile(r"^auto-")


@dataclass(frozen=True)
class Facts:
    """Everything a rule is allowed to look at.

    Built from a `messages` row plus its attachment rows. No rule ever touches a
    connection, which is what keeps this module honest about being pure.
    """

    from_addr: str = ""
    from_domain: str = ""
    recipients: tuple[str, ...] = ()      # to + cc + bcc + Delivered-To, lowercased
    subject: str = ""
    list_id: str = ""
    list_unsubscribe: str = ""
    auto_submitted: str = ""
    precedence: str = ""
    is_own_outbound: bool = False
    body_text: str = ""
    attachment_types: tuple[str, ...] = ()
    attachment_names: tuple[str, ...] = ()
    state: str = "present"
    parse_error: Optional[str] = None
    # False when the row predates the header migration, so the automation rules must not
    # conclude anything from their absence.
    headers_known: bool = True


@dataclass(frozen=True)
class Label:
    name: str
    confidence: float
    rule: str
    settles: bool = False


@dataclass(frozen=True)
class Verdict:
    labels: tuple[Label, ...] = ()
    entities: tuple[tuple[str, str], ...] = ()   # (type, value)
    ruleset_version: int = RULESET_VERSION
    settled: bool = False
    skip: bool = False
    # Low-confidence candidates. Handed to the model as context; never stored as labels.
    hints: tuple[str, ...] = ()


def facts_from_row(row, attachments=(), recipients=()) -> Facts:
    """Adapt an index row into the pure input. The only impure-adjacent thing here, and it
    does no I/O — the caller has already done the reading."""
    def get(key, default=""):
        try:
            value = row[key]
        except (IndexError, KeyError):
            return default
        return default if value is None else value

    from_addr = (get("from_addr") or "").lower()
    return Facts(
        from_addr=from_addr,
        from_domain=from_addr.rpartition("@")[2],
        recipients=tuple(r.lower() for r in recipients),
        subject=get("subject"),
        list_id=get("list_id"),
        list_unsubscribe=get("list_unsubscribe"),
        auto_submitted=get("auto_submitted"),
        precedence=get("precedence"),
        is_own_outbound=bool(get("is_own_outbound", 0)),
        body_text=get("body_text"),
        attachment_types=tuple((a["content_type"] or "").lower() for a in attachments),
        attachment_names=tuple((a["filename"] or "") for a in attachments),
        state=get("state", "present"),
        parse_error=row["parse_error"] if "parse_error" in row.keys() else None,
        headers_known=True,
    )


def content_fingerprint(facts: Facts) -> str:
    """A hash of everything a decision about this message depends on.

    ONE definition, used by the scan to decide whether to requeue and by the classifier to
    record what it decided about. Two hashes for this question is a bug that presents as a
    GPU call on every sync tick: the scan compares its own fingerprint against whatever the
    classifier stored, and if those are computed differently they never agree.

    Flags, folders and read state are deliberately absent. Marking a message read does not
    change what it is, and if it did, every `PATCH /flags` would cost a model call.
    """
    return hashlib.sha256("\0".join([
        facts.from_addr, facts.subject, facts.list_id,
        (facts.body_text or "")[:INPUT_CHARS],
        ",".join(facts.attachment_types), facts.state, facts.parse_error or "",
        str(RULESET_VERSION),
    ]).encode()).hexdigest()


def apply(facts: Facts) -> Verdict:
    """Run every rule. Returns what was decided and whether the model is still needed."""
    labels: list[Label] = []
    entities: list[tuple[str, str]] = []
    hints: list[str] = []

    # A message that is gone, or was never mail, must never reach a GPU. Both are settled
    # facts and neither has anything a model could add.
    if facts.state == "deleted":
        return Verdict(settled=True, skip=True)
    if facts.parse_error:
        return Verdict(labels=(Label("unparseable", 1.0, "unparseable", settles=True),),
                       settled=True, skip=True)

    if facts.is_own_outbound:
        labels.append(Label("sent-by-me", 1.0, "own_outbound", settles=True))

    # The highest-precision signal available, because the user chose it themselves. This is
    # exactly how spend-tracker intends to find receipts, and answering it with a regex
    # costs nothing where answering it with a model costs a model swap.
    for addr in facts.recipients:
        match = _PLUS_ADDRESS.match(addr)
        if match:
            tag = match.group(1).lower()
            entities.append(("plus_tag", tag))
            if tag in VOCABULARY:
                labels.append(Label(tag, 1.0, "plus_address", settles=True))
            else:
                labels.append(Label("notification", 1.0, "plus_address", settles=True))

    if facts.list_id:
        labels.append(Label("newsletter", 1.0, "list_id"))
        labels.append(Label("bulk", 1.0, "list_id"))

    # Only when the headers were actually captured. Concluding "not automated" from a row
    # that predates the migration would mislabel the entire historical mailbox.
    if facts.headers_known:
        automated = (
            _AUTO_SUBMITTED.match(facts.auto_submitted or "")
            or facts.precedence in ("bulk", "list", "junk")
            or bool(facts.list_unsubscribe)
        )
        if automated:
            labels.append(Label("automated", 1.0, "auto_submitted"))

    for content_type in facts.attachment_types:
        if content_type == "application/pdf":
            labels.append(Label("has-pdf", 1.0, "attachment_kind"))
        elif content_type == "text/calendar":
            labels.append(Label("has-invite", 1.0, "attachment_kind"))
        elif content_type.startswith("image/"):
            labels.append(Label("has-image", 1.0, "attachment_kind"))

    if facts.from_domain:
        entities.append(("domain", facts.from_domain))
        for name in DOMAIN_LABELS.get(facts.from_domain, ()):
            labels.append(Label(name, 0.9, "sender_domain"))

    # A guess, and it stays a guess. Never a stored label -- see the module docstring.
    if _RECEIPT_WORD.search(facts.subject or "") and _AMOUNT.search(
        f"{facts.subject}\n{facts.body_text}"
    ):
        hints.append("receipt")

    deduped: dict[str, Label] = {}
    for label in labels:
        keep = deduped.get(label.name)
        if keep is None or label.confidence > keep.confidence:
            deduped[label.name] = label

    settled = any(l.settles for l in deduped.values())
    return Verdict(
        labels=tuple(sorted(deduped.values(), key=lambda l: l.name)),
        entities=tuple(sorted(set(entities))),
        settled=settled,
        hints=tuple(sorted(set(hints))),
    )


def needs_model(verdict: Verdict) -> bool:
    """Whether this message still has a question a model could answer.

    A settled message never reaches one. That is the cost control that matters most: the
    GPU is shared with every other service on the box, and a rule that already knows the
    answer must not queue behind a model swap to be told it again.
    """
    return not verdict.settled and not verdict.skip
