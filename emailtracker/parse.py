"""Bytes to a ParsedMessage. Pure.

No filesystem, no SQL, no network — `maildirfs.py` does the reading and `store.py` the
writing. That split is inherited from job-tracker (`jobtracker/mail.py` vs
`jobtracker/maildir.py`) for the same reason: it makes the interesting half testable from
a byte string, with no directory to build first.

Two rules here are load-bearing and both are borrowed with their reasoning intact:

1. **`parse` never raises.** Mail in a real mailbox is malformed in ways no specification
   predicts, and a scan that dies on message 3,000 of 50,000 has silently reported the
   other 2,000 as the whole story. Failures come back as a value the caller must count.

2. **`sent_at` is the raw Date header; `sent_on`/`sent_ts` are normalized.** Date headers
   arrive in a dozen timezone spellings and collate wrongly as text. An unparseable one is
   admitted anyway and sorts last, because dropping mail over a bad header is
   failure-as-absence in the one system whose job is not to lose mail.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from email import message_from_bytes, policy
from email.utils import getaddresses, parsedate_to_datetime
from typing import Optional

# The identity function's version. Recorded in `meta` so that changing this function is a
# detectable event rather than a silent mass re-identification of every headerless
# message in the mailbox.
#
# v1 was job-tracker's: sha1(from \0 date \0 subject \0 len(raw)). It hashed the on-disk
# byte length, which differs between an mbsync-written file and an aerc-written one (line
# endings, added Status:/X-Keywords: headers), so the same message could get two
# identities depending on who wrote it down. v2 hashes the decoded body instead.
SYNTH_VERSION = 2

# How much body text is indexed and served. The tail of a long mail is signatures, legal
# footers and unsubscribe boilerplate. Full text is always recoverable from
# `GET /v1/messages/{id}/raw`, which streams the original bytes off disk.
MAX_BODY_CHARS = 200_000

_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


@dataclass(frozen=True)
class Attachment:
    """One MIME part worth telling a consumer about. Metadata only — the bytes stay in
    the Maildir file and are served on demand, so nothing is stored twice."""

    part_path: str  # MIME part address, '2' or '1.3'
    filename: str = ""
    content_type: str = ""
    charset: str = ""
    content_id: str = ""
    disposition: str = ""
    size_bytes: int = 0


@dataclass(frozen=True)
class ParsedMessage:
    """Everything the index knows about a message that came from its bytes."""

    message_id_hdr: str = ""  # raw header, '' when the sender omitted it
    from_addr: str = ""
    from_name: str = ""
    to: tuple[tuple[str, str], ...] = ()  # (name, addr)
    cc: tuple[tuple[str, str], ...] = ()
    reply_to: str = ""
    bcc: tuple[tuple[str, str], ...] = ()  # present on a Sent copy; absent elsewhere
    subject: str = ""
    list_id: str = ""

    # Signals a classifier can act on that no amount of body text answers. Empty means the
    # sender did not assert it -- never "no", which for auth results is a different claim
    # entirely and a much more serious one.
    return_path: str = ""
    delivered_to: str = ""      # which alias received this, when it differs from To
    auto_submitted: str = ""    # RFC 3834
    precedence: str = ""        # bulk | list | junk -- the older spelling of the same idea
    list_unsubscribe: str = ""
    # pass | fail | none, from Authentication-Results. None means NOT ASSERTED: a server
    # that does not stamp the header must not make every message it relays look forged.
    dkim: Optional[str] = None
    spf: Optional[str] = None
    dmarc: Optional[str] = None
    # The sender's own UTC offset in seconds, which normalising to epoch destroys. "Sent at
    # 3am their time" is a real signal and it is unrecoverable from sent_ts.
    sent_tz_offset: Optional[int] = None
    sent_at: str = ""  # the raw Date header. Nothing may sort on this.
    sent_on: Optional[str] = None  # ISO day
    sent_ts: Optional[int] = None  # epoch seconds UTC; the only sortable one
    in_reply_to: str = ""
    references: tuple[str, ...] = ()
    body_text: str = ""
    body_html: str = ""
    body_truncated: bool = False
    attachments: tuple[Attachment, ...] = ()
    headers: tuple[tuple[str, str], ...] = ()

    @property
    def has_attachments(self) -> bool:
        return bool(self.attachments)


@dataclass(frozen=True)
class ParseResult:
    """A parse attempt. `error` non-empty means indexed but not understood.

    The row still exists, still gets a cursor, still appears in `/v1/messages`. This is
    `jobtracker/maildir.py`'s `MailRead.error` one layer up: an unreadable message must be
    *counted*, because skipping it silently turns a quarantined file into "no new mail".
    """

    message: Optional[ParsedMessage] = None
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.message is not None and not self.error


def synthetic_id(from_addr: str, sent_at: str, subject: str, body: str) -> str:
    """An identity for a message whose sender omitted Message-ID.

    Absent must not mean "new on every scan", and the Maildir filename cannot stand in —
    it is rewritten the moment a flag changes, and rewritten again wholesale after a
    UIDVALIDITY reset. So the identity has to come from content that does not move.

    Hashes the *decoded* body rather than the raw byte length (see SYNTH_VERSION), so two
    encodings of the same message agree. The body is whitespace-normalized first, because
    otherwise CRLF and LF versions of one message hash differently — which is the same
    class of bug v1 had, just moved one layer down.
    """
    digest = hashlib.sha256(
        b"\x00".join(
            part.encode("utf-8", "replace")
            for part in (from_addr, sent_at, subject, _WS.sub(" ", body or "").strip())
        )
    ).hexdigest()[:16]
    return f"synth:{digest}"


def public_id(parsed: ParsedMessage) -> str:
    """The id a consumer sees. Message-ID when the sender supplied one, else synthetic."""
    mid = parsed.message_id_hdr.strip().strip("<>").strip()
    return mid or synthetic_id(
        parsed.from_addr, parsed.sent_at, parsed.subject, parsed.body_text
    )


def parse(raw: bytes) -> ParseResult:
    """Bytes to a ParsedMessage. Never raises."""
    try:
        msg = message_from_bytes(raw, policy=policy.default)
    except Exception as exc:  # noqa: BLE001 — email's parsers raise a wide variety
        return ParseResult(error=f"message_from_bytes: {type(exc).__name__}")

    def header(name: str) -> str:
        try:
            return str(msg.get(name, "") or "").strip()
        except Exception:  # noqa: BLE001 — a malformed header raises on access, not parse
            return ""

    def addrs(name: str) -> tuple[tuple[str, str], ...]:
        try:
            return tuple(
                (n, a.lower()) for n, a in getaddresses([header(name)]) if n or a
            )
        except Exception:  # noqa: BLE001
            return ()

    from_pairs = addrs("From")
    from_name, from_addr = from_pairs[0] if from_pairs else ("", "")

    sent_at = header("Date")
    sent_on, sent_ts, sent_tz_offset = None, None, None
    if sent_at:
        try:
            dt = parsedate_to_datetime(sent_at)
            sent_on = dt.date().isoformat()
            sent_ts = int(dt.timestamp())
            if dt.utcoffset() is not None:
                sent_tz_offset = int(dt.utcoffset().total_seconds())
        except (TypeError, ValueError, OverflowError):
            # Admitted anyway, sorted last. See the module docstring.
            pass

    reply_to_pairs = addrs("Reply-To")
    body_text, body_html, truncated = _bodies(msg)

    # `email` is tolerant to a fault: it turns an arbitrary byte string into a Message
    # with no headers rather than raising, so "it parsed" is not evidence that this was
    # mail. A file with none of From/Subject/Date/Message-ID is a truncated spool file or
    # something that was never mail, and it must be *counted* rather than skipped —
    # otherwise the degraded state can never fire.
    mid_hdr = header("Message-ID")
    if not any((from_addr, header("Subject"), sent_at, mid_hdr)):
        return ParseResult(error="no_recognizable_headers")

    return ParseResult(
        message=ParsedMessage(
            message_id_hdr=mid_hdr,
            from_addr=from_addr,
            from_name=from_name,
            to=addrs("To"),
            cc=addrs("Cc"),
            reply_to=(reply_to_pairs[0][1] if reply_to_pairs else ""),
            bcc=addrs("Bcc"),
            return_path=header("Return-Path").strip("<>").lower(),
            delivered_to=header("Delivered-To").strip("<>").lower(),
            auto_submitted=header("Auto-Submitted").split(";")[0].strip().lower(),
            precedence=header("Precedence").lower(),
            list_unsubscribe=header("List-Unsubscribe"),
            sent_tz_offset=sent_tz_offset,
            **_auth_results(header("Authentication-Results")),
            subject=_WS.sub(" ", header("Subject")).strip(),
            list_id=header("List-Id"),
            sent_at=sent_at,
            sent_on=sent_on,
            sent_ts=sent_ts,
            in_reply_to=header("In-Reply-To").strip("<>").strip(),
            references=_references(header("References")),
            body_text=body_text,
            body_html=body_html,
            body_truncated=truncated,
            attachments=_attachments(msg),
            headers=_headers(msg),
        )
    )


def _references(value: str) -> tuple[str, ...]:
    """The References header, as ids. Senders separate them with whitespace, commas, or
    nothing at all, so split on the angle brackets rather than trusting the separator."""
    return tuple(m.strip() for m in re.findall(r"<([^<>]+)>", value or "") if m.strip())


def _bodies(msg) -> tuple[str, str, bool]:
    """(text, html, truncated). Prefers a real text/plain part; falls back to stripping
    tags out of the HTML when that is all the sender provided."""
    text, html = "", ""
    try:
        plain_part = msg.get_body(preferencelist=("plain",))
        html_part = msg.get_body(preferencelist=("html",))
    except Exception:  # noqa: BLE001 — email's walkers raise a wide variety
        plain_part = html_part = None

    if plain_part is not None:
        text = _content_of(plain_part)
    if html_part is not None:
        html = _content_of(html_part)
    if not text and html:
        text = _WS.sub(" ", _TAG.sub(" ", html)).strip()

    truncated = len(text) > MAX_BODY_CHARS or len(html) > MAX_BODY_CHARS
    return text[:MAX_BODY_CHARS], html[:MAX_BODY_CHARS], truncated


def _content_of(part) -> str:
    try:
        return str(part.get_content())
    except Exception:  # noqa: BLE001 — an unknown charset raises here, not at parse time
        try:
            return part.get_payload(decode=True).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return ""


def _attachments(msg) -> tuple[Attachment, ...]:
    """Every leaf part that is not the message's own text. Metadata only."""
    try:
        bodies = {id(p) for p in (
            msg.get_body(preferencelist=("plain",)),
            msg.get_body(preferencelist=("html",)),
        ) if p is not None}
    except Exception:  # noqa: BLE001
        bodies = set()

    out: list[Attachment] = []
    for path, part in leaf_parts(msg):
        try:
            if id(part) in bodies:
                continue
            payload = part.get_payload(decode=True) or b""
            out.append(Attachment(
                part_path=path,
                filename=str(part.get_filename() or ""),
                content_type=str(part.get_content_type() or ""),
                charset=str(part.get_content_charset() or ""),
                content_id=str(part.get("Content-ID", "") or "").strip("<>"),
                disposition=str(part.get_content_disposition() or ""),
                size_bytes=len(payload),
            ))
        except Exception:  # noqa: BLE001 — one bad part must not lose the other twelve
            continue
    return tuple(out)


def leaf_parts(part, prefix: str = "") -> list[tuple[str, object]]:
    """Leaf MIME parts with their RFC 3501 part addresses ('1', '2.1').

    Public because the API serves attachment bytes by the same address the index recorded,
    and computing it twice in two places is how the two come to disagree.

    Children of a multipart are numbered from 1; a non-multipart message is part '1'.
    Recursing explicitly is what gets nesting right — `walk()` flattens the tree, and the
    depth information needed to rebuild the address is gone by the time you see it.
    """
    out: list[tuple[str, object]] = []
    try:
        multipart = part.is_multipart()
    except Exception:  # noqa: BLE001
        return out

    if not multipart:
        out.append((prefix or "1", part))
        return out

    try:
        subs = list(part.iter_parts())
    except Exception:  # noqa: BLE001
        return out

    for i, sub in enumerate(subs, start=1):
        path = str(i) if not prefix else f"{prefix}.{i}"
        out.extend(leaf_parts(sub, path))
    return out


_AUTH_METHOD = re.compile(
    r"\b(dkim|spf|dmarc)\s*=\s*([a-z]+)", re.IGNORECASE
)


def _auth_results(raw: str) -> dict[str, Optional[str]]:
    """DKIM/SPF/DMARC verdicts out of an Authentication-Results header.

    Tri-state, and the third state is the point. `None` means the receiving server did not
    assert anything -- not that the check failed. Collapsing "not asserted" into "fail"
    would make every message relayed by a server that does not stamp this header look
    forged, which is a filter that quietly indicts most of a mailbox.

    Only the first verdict per method is taken. A header may carry several, and the leftmost
    is the one added by the closest trusted hop.
    """
    out: dict[str, Optional[str]] = {"dkim": None, "spf": None, "dmarc": None}
    if not raw:
        return out
    for method, verdict in _AUTH_METHOD.findall(raw):
        key = method.lower()
        if out[key] is None:
            out[key] = verdict.lower()
    return out


def _headers(msg) -> tuple[tuple[str, str], ...]:
    try:
        return tuple((str(k), str(v)) for k, v in msg.items())
    except Exception:  # noqa: BLE001
        return ()
