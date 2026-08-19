"""The /v1 router.

Frozen once a consumer codes against it. Within v1 only additive change is allowed — new
endpoints, new optional query params, new response fields — and consumers are required to
ignore fields they do not know. Anything that removes a field, changes a type, or changes
what an existing field means is /v2, served alongside until every consumer has moved.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from email import message_from_bytes, policy
from pathlib import Path
from typing import Annotated, Optional
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from .. import (annotate, classifier as classifier_mod, config, events as events_mod,
                health, imapwrite, parse as parse_mod, publish, store)
from ..auth import ANNOTATE, READ, WRITE, Client, Visibility
from . import schemas as S
from .deps import require_scope

router = APIRouter(prefix="/v1", dependencies=[Depends(require_scope(READ))])
"""Authentication is the router's default, not each route's decision.

`require_scope` used to be per-route, which meant a new endpoint that forgot the annotation
was silently public -- and the only thing standing between that and production was a test
listing four hardcoded paths. `read` is the baseline every client holds (`auth.load`
refuses one without it), so a write route simply adds `require_scope(WRITE)` on top.

FastAPI cannot drop a router-level dependency for one route, and that is a feature here: a
route that genuinely must be public has to be declared on `public_router`, where it is
visible in one place and enumerable by a test. That list is currently empty, and
/healthz and /readyz live outside /v1 entirely.
"""

# Nothing yet, and a test asserts it stays that way.
public_router = APIRouter(prefix="/v1")

MAX_LIMIT = 1000
SNIPPET_CHARS = 300


def _conn(request: Request) -> sqlite3.Connection:
    return store.reader(request.app.state.db_path,
                        getattr(request.app.state, "annotations_path", None))


def _require_annotations(conn, filt: store.MessageFilter) -> None:
    """503 rather than an empty page when a label query cannot reach the labels.

    This is the whole design in one branch. `200 []` here reads as "there are no receipts",
    which is a claim about the mailbox; what actually happened is that a file could not be
    opened. Every other absence in this service is loud for the same reason, and a label
    filter is the one place where a silent empty answer would be most convincing and most
    wrong.
    """
    if filt.needs_annotations and not store.has_annotations(conn):
        raise HTTPException(503, {
            "code": "annotations_unavailable",
            "message": "the label store could not be read; this is not 'no matches'",
            "detail": {},
        })


def _annotations_conn(request: Request):
    """A read connection onto the label store, or None."""
    path = getattr(request.app.state, "annotations_path", None)
    if path is None:
        return None
    try:
        return annotate.reader(path)
    except (annotate.AnnotationsUnavailable, sqlite3.Error):
        return None


def _sync_block(conn) -> tuple[S.SyncBlock, list[S.Warning_]]:
    state = health.sync_state(conn)
    warnings = health.warnings_for(state) + health.classification_warnings(conn)
    return S.SyncBlock(**state.as_dict()), [S.Warning_(**w) for w in warnings]


def _addresses(raw: str) -> list[S.Address]:
    try:
        return [S.Address(name=n, addr=a) for n, a in json.loads(raw or "[]")]
    except (ValueError, TypeError):
        return []


def _labels_for(ann, public: str):
    """(live names, every row) for one message, or (None, None) if there is no store.

    None rather than empty lists. `labels: []` is a statement about the message; `null` is
    a statement about our ability to answer, and collapsing the two is the failure this
    whole service is arranged against.
    """
    if ann is None:
        return None, None
    try:
        rows = annotate.labels_of(ann, public, live_only=False)
    except sqlite3.Error:
        return None, None
    return (
        sorted(r["label"] for r in rows if r["removed_at"] is None),
        [S.LabelOut(name=r["label"], confidence=r["confidence"], source=r["source"],
                    origin=r["actor"], removed_at=r["removed_at"]) for r in rows],
    )


def _summary(conn, row: sqlite3.Row, since: int, ann=None) -> S.MessageSummary:
    files = store.files_of(conn, row["mid"])
    locations = [
        S.Location(
            folder=f["folder"],
            flags=sorted(x for x in (f["flags"] or "").split(",") if x),
            deleted=f["deleted_at"] is not None,
        )
        for f in files
    ]
    pending = store.open_writes(conn, row["mid"])
    flags = sorted(store.overlay_flags(
        {flag for loc in locations if not loc.deleted for flag in loc.flags}, pending
    ))

    labels, annotations = _labels_for(ann, row["id"])

    if row["state"] == "deleted":
        change_kind = "deleted"
    elif row["first_indexed_seq"] > since:
        change_kind = "created"
    else:
        change_kind = "updated"

    return S.MessageSummary(
        id=row["id"],
        message_id=(row["message_id_hdr"] or None),
        synthetic=bool(row["synthetic"]),
        state=row["state"],
        change_kind=change_kind,
        cursor=store.format_cursor(conn, row["cursor_seq"]),
        **{"from": S.Address(addr=row["from_addr"], name=row["from_name"])},
        to=_addresses(row["to_json"]),
        cc=_addresses(row["cc_json"]),
        reply_to=row["reply_to"] or "",
        bcc=_addresses(row["bcc_json"]),
        subject=row["subject"] or "",
        return_path=row["return_path"] or "",
        delivered_to=row["delivered_to"] or "",
        auto_submitted=row["auto_submitted"] or "",
        precedence=row["precedence"] or "",
        list_unsubscribe=row["list_unsubscribe"] or "",
        dkim=row["dkim"],
        spf=row["spf"],
        dmarc=row["dmarc"],
        sent_tz_offset=row["sent_tz_offset"],
        list_id=row["list_id"] or "",
        is_own_outbound=bool(row["is_own_outbound"]),
        sent_at=row["sent_at"] or "",
        sent_on=row["sent_on"],
        sent_ts=row["sent_ts"],
        internal_ts=row["internal_ts"],
        in_reply_to=row["in_reply_to"] or "",
        references=json.loads(row["references_json"] or "[]"),
        thread_id=row["thread_id"],
        size_bytes=row["size_bytes"],
        flags=flags,
        flags_pending=bool(pending),
        locations=locations,
        has_attachments=bool(row["has_attachments"]),
        attachments=[
            S.AttachmentOut(part=a["part_path"], filename=a["filename"],
                            content_type=a["content_type"], size_bytes=a["size_bytes"])
            for a in store.attachments_of(conn, row["mid"])
        ],
        # Cut here rather than by FTS5's snippet(): the search index is contentless, and
        # the length is ours to choose either way.
        snippet=(row["body_text"] or "")[:SNIPPET_CHARS],
        labels=labels,
        annotations=annotations,
        parse_error=row["parse_error"],
        body_truncated=bool(row["body_truncated"]),
        deleted_at=row["deleted_at"],
        deleted_reason=row["deleted_reason"],
    )


def _detail_of(conn, row: sqlite3.Row, since: int, ann=None) -> S.MessageDetail:
    """A summary plus its body. Headers are deliberately not offered here — they are a
    per-message read of the Maildir, and doing that for a thousand-message page would turn
    one poll into a thousand file reads."""
    detail = S.MessageDetail(
        **_summary(conn, row, since, ann).model_dump(by_alias=True)
    )
    if row["state"] != "deleted":
        detail.body_text = row["body_text"] or ""
        detail.body_html = row["body_html"] or ""
    return detail


def _cursor_error(exc: Exception, conn) -> HTTPException:
    """Every way of falling behind gets its own loud status.

    The alternative — an empty page — is the one response this service must never produce
    for a consumer that is not actually caught up.
    """
    if isinstance(exc, store.BadCursor):
        return HTTPException(400, {
            "code": "bad_cursor",
            "message": "cursor tokens are opaque; send back the next_cursor you were given",
            "detail": {},
        })
    if isinstance(exc, store.CursorEpochMismatch):
        return HTTPException(409, {
            "code": "cursor_epoch_mismatch",
            "message": "the index was rebuilt; restart from the beginning",
            "detail": {"current_epoch": store.epoch(conn), "reset": True},
        })
    if isinstance(exc, store.CursorTooOld):
        return HTTPException(409, {
            "code": "cursor_too_old",
            "message": "tombstones before this point have been pruned; resync",
            "detail": {"tombstone_floor": store.meta_get(conn, "tombstone_floor", "0")},
        })
    return HTTPException(409, {
        "code": "cursor_ahead_of_index",
        "message": "this cursor is past anything the index has issued, which usually "
                   "means index.db was restored from a backup",
        "detail": {"max_seq": store.max_seq(conn)},
    })


def _instant(value: Optional[str], field: str) -> Optional[int]:
    """An ISO day, an ISO datetime, or epoch seconds -> epoch seconds.

    422 on anything else, rather than ignoring it. A silently dropped date filter returns a
    larger set than the caller asked for and looks like a working query -- which is worse
    than a rejected one, because nothing about the response says the filter did not apply.
    """
    if value is None or value == "":
        return None
    raw = value.strip()
    if raw.isdigit() or (raw.startswith("-") and raw[1:].isdigit()):
        return int(raw)
    text = raw
    if len(text) == 10:                       # a bare day means midnight local
        text += "T00:00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise HTTPException(422, {
            "code": "bad_date",
            "message": "expected an ISO date, an ISO datetime, or epoch seconds",
            "detail": {"field": field},
        }) from None
    if parsed.tzinfo is None:
        parsed = parsed.astimezone()          # TZ is deliberately required of the container
    return int(parsed.timestamp())


def _entity_pairs(values) -> tuple[tuple[str, str], ...]:
    """`?entity=company:Amazon` -> ('company', 'amazon'). A bare value means any type."""
    out = []
    for raw in values or ():
        kind, sep, value = str(raw).partition(":")
        if not sep:
            kind, value = "company", kind
        value = value.strip().lower()
        if value:
            out.append((kind.strip().lower(), value))
    return tuple(out)


def _filter(
    client: Client, *, folder, state, thread_id, from_, to, domain, from_domain,
    has_attachment, after, before, undated, q, label=None, entity=None,
) -> store.MessageFilter:
    """Every filter parameter, parsed once, for both the poll and search.

    Repeated values of one parameter are OR; different parameters are AND. `folder=` has
    always meant OR, and a second parameter meaning AND would be a trap that returns
    plausible non-empty wrong answers instead of an error.
    """
    view = Visibility.of(client, label or ())
    if view.denied:
        # Not an empty 200. The client already knows its own permissions, so naming them
        # leaks nothing -- and an empty page here would be a false statement about the
        # mailbox rather than a true one about the request.
        raise HTTPException(403, {
            "code": "label_not_permitted",
            "message": f"client {client.name!r} may not read those labels",
            "detail": {"permitted": sorted(client.labels)},
        })

    return store.MessageFilter(
        visible_labels=tuple(sorted(view.client_labels)) if view.restricted else None,
        folders=tuple(folder or ()),
        state=state,
        thread_ids=tuple(thread_id or ()),
        # Addresses are stored lowercased, so a caller's casing must not decide the answer.
        from_addrs=tuple(a.strip().lower() for a in (from_ or ()) if a.strip()),
        to_addrs=tuple(a.strip().lower() for a in (to or ()) if a.strip()),
        domains=tuple(d.strip().lower().lstrip("@") for d in (domain or ()) if d.strip()),
        from_domains=tuple(
            d.strip().lower().lstrip("@") for d in (from_domain or ()) if d.strip()
        ),
        labels=tuple(x.strip() for x in (label or ()) if x.strip()),
        entities=_entity_pairs(entity),
        has_attachment=has_attachment,
        after_ts=_instant(after, "after"),
        before_ts=_instant(before, "before"),
        undated=undated,
        q=(q or "").strip(),
    )


def _bad_query(exc: Exception, q: str) -> HTTPException:
    """FTS5 rejects a malformed MATCH expression.

    400 and not a 409: a consumer must be able to tell "your query is malformed" from "you
    fell behind", because the recovery for the second one is to discard its cursor and
    replay, and doing that on every poll forever is what happens if the two are confused.
    SQLite's own message is the most useful thing to hand back -- swallowing it would leave
    the caller guessing which half of the query was wrong.
    """
    return HTTPException(400, {
        "code": "bad_query", "message": str(exc), "detail": {"q": q},
    })


# response_model=None is load-bearing, not laziness. Declaring MessagePage here makes
# pydantic coerce whatever the handler returns INTO it on the way out -- and since
# MessagePage types `messages` as list[MessageSummary], returning details would strip every
# body and answer 200 with the field silently missing. That is the same class of bug as the
# missing parameter this endpoint is being fixed for, so the response shape is chosen by the
# handler and the two page models are declared in `responses` for the schema.
@router.get("/messages", response_model=None, responses={
    200: {"model": S.MessagePage, "description": "default; no body"},
})
def list_messages(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
    since: Optional[str] = None,
    limit: int = Query(100, ge=1, le=MAX_LIMIT),
    folder: Annotated[list[str], Query()] = None,
    state: str = Query("all", pattern="^(all|present|deleted)$"),
    thread_id: Annotated[list[str], Query()] = None,
    from_: Annotated[list[str], Query(alias="from")] = None,
    to: Annotated[list[str], Query()] = None,
    domain: Annotated[list[str], Query()] = None,
    from_domain: Annotated[list[str], Query()] = None,
    has_attachment: Optional[bool] = None,
    after: Optional[str] = None,
    before: Optional[str] = None,
    label: Annotated[list[str], Query()] = None,
    entity: Annotated[list[str], Query()] = None,
    undated: str = Query("include", pattern="^(include|exclude|only)$"),
    q: Optional[str] = None,
    include_body: bool = False,
) -> "S.MessagePage | S.MessageDetailPage":
    """The poll.

    Ordered by cursor, always — there is deliberately no `order=` parameter. A stream
    sorted by anything other than its resume key silently skips messages. Sorting by date
    is what /v1/search is for.

    Every filter here narrows the stream without reordering it, which is why they compose
    with the cursor at all. Two consequences worth knowing, both documented for consumers:
    a filtered stream still delivers a message that STOPS matching `folder=` (the file row
    is tombstoned, not deleted), but `q=` cannot promise that — there is no tombstone for
    "used to match this text".
    """
    conn = _conn(request)
    try:
        since_seq = store.parse_cursor(conn, since)
    except store.StoreError as exc:
        raise _cursor_error(exc, conn) from exc

    filt = _filter(
        client,
        folder=folder, state=state, thread_id=thread_id, from_=from_, to=to,
        domain=domain, from_domain=from_domain, has_attachment=has_attachment,
        after=after, before=before, undated=undated, q=q, label=label, entity=entity,
    )
    _require_annotations(conn, filt)
    ann = _annotations_conn(request)
    try:
        rows, has_more, watermark = store.messages_since(
            conn, since=since_seq, limit=limit, filt=filt
        )
    except sqlite3.OperationalError as exc:
        raise _bad_query(exc, filt.q) from exc
    sync, warnings = _sync_block(conn)
    page = dict(
        next_cursor=store.format_cursor(
            conn, store.next_cursor_of(rows, since_seq, watermark)
        ),
        has_more=has_more,
        count=len(rows),
        sync=sync,
        warnings=warnings,
    )
    if not include_body:
        return S.MessagePage(messages=[_summary(conn, r, since_seq, ann) for r in rows], **page)

    # docs/consumers.md has documented this parameter since the day it was written, in
    # prose and in its worked example, and it never existed -- FastAPI drops an unknown
    # query param without comment, so a consumer following the contract got summaries with
    # no body, no error, and nothing to indicate which of the two had gone wrong.
    #
    # Off by default. MessageSummary having no body field is what stops the poll leaking
    # one by accident, and that stays the default shape; a caller now opts out of it in
    # writing.
    return S.MessageDetailPage(
        messages=[_detail_of(conn, r, since_seq, ann) for r in rows], **page
    )


def _lookup(conn, message_id: str, client: Optional[Client] = None) -> sqlite3.Row:
    """The single gate for every per-message route.

    A message outside a restricted client's view is a 404 with the SAME body as one that
    never existed. A 403 would confirm the message is there, which turns
    `GET /v1/message?id=…` into an existence oracle over the whole mailbox — and existence
    is exactly what a label restriction protects. The rule generalises rather than breaks:
    404 means "not in *your* view of the index"; 200 with state:"deleted" still means "was
    in your view and is gone".
    """
    view = None
    if client is not None and client.restricted:
        view = store.MessageFilter(visible_labels=tuple(sorted(client.labels)))
    row = store.message_by_id(conn, message_id, visible=view)
    if row is None:
        # 404 is reserved for an id that was never seen. A message that existed and is now
        # gone returns 200 with a tombstone — collapsing the two would make "you are
        # wrong, that never existed" and "it existed and I acted on it" identical.
        raise HTTPException(404, {
            "code": "message_not_found",
            "message": "no message with that id has ever been indexed",
            "detail": {},
        })
    return row


# Declared before the catch-all below. `:path` matches slashes, so
# `/messages/{id}` would otherwise swallow `/messages/{id}/raw` whole and look up a
# message whose id ends in "/raw".
@router.get("/messages/{message_id:path}/raw", include_in_schema=True)
def get_raw(
    request: Request,
    message_id: str,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> Response:
    """The original bytes, exactly as they arrived.

    This is the archive guarantee: whatever the parser made of a message, the message
    itself is always recoverable.
    """
    conn = _conn(request)
    row = _lookup(conn, message_id, client)
    raw, sha = _raw_bytes(conn, row)

    etag = f'"{sha}"' if sha else None
    if etag and request.headers.get("if-none-match") == etag:
        return Response(status_code=304)

    headers = {"Content-Length": str(len(raw))}
    if etag:
        headers["ETag"] = etag
    return Response(content=raw, media_type="message/rfc822", headers=headers)


@router.get("/messages/{message_id:path}/attachments/{part}")
def get_attachment(
    request: Request,
    message_id: str,
    part: str,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> Response:
    """One MIME part's decoded bytes, read from the Maildir file on demand.

    Nothing is stored twice: the index holds the metadata, the mail file holds the bytes.
    """
    conn = _conn(request)
    row = _lookup(conn, message_id, client)
    meta = conn.execute(
        "SELECT * FROM attachments WHERE mid = ? AND part_path = ?",
        (row["mid"], part),
    ).fetchone()
    if meta is None:
        raise HTTPException(404, {
            "code": "part_not_found",
            "message": f"message has no MIME part {part!r}",
            "detail": {},
        })

    raw, _ = _raw_bytes(conn, row)
    try:
        msg = message_from_bytes(raw, policy=policy.default)
        found = dict(parse_mod.leaf_parts(msg)).get(part)
        payload = found.get_payload(decode=True) if found is not None else None
    except Exception as exc:  # noqa: BLE001 — a MIME structure nobody anticipated
        raise HTTPException(409, {
            "code": "part_undecodable", "message": type(exc).__name__, "detail": {},
        }) from exc
    if payload is None:
        raise HTTPException(409, {
            "code": "part_undecodable",
            "message": "the part is present in the index but could not be decoded now",
            "detail": {},
        })

    # The filename is attacker-controlled, so it is re-encoded from the stored value via
    # RFC 5987 rather than reflected into the header. nosniff because the declared type is
    # the sender's claim, not ours.
    disposition = "attachment"
    if meta["filename"]:
        disposition += f"; filename*=UTF-8''{quote(meta['filename'], safe='')}"
    return Response(
        content=payload,
        media_type=meta["content_type"] or "application/octet-stream",
        headers={
            "Content-Disposition": disposition,
            "X-Content-Type-Options": "nosniff",
            "Content-Length": str(len(payload)),
        },
    )


def _writer(request: Request) -> imapwrite.ImapWriter:
    writer = getattr(request.app.state, "writer", None)
    if writer is None:
        raise HTTPException(503, {
            "code": "writes_not_configured",
            "message": "this instance has no IMAP credentials and cannot write",
            "detail": {},
        })
    return writer


def _target_folder(conn, row: sqlite3.Row, requested: Optional[str]) -> str:
    live = [f["folder"] for f in store.files_of(conn, row["mid"])
            if f["deleted_at"] is None]
    if requested:
        if requested not in live:
            raise HTTPException(409, {
                "code": "message_moved",
                "message": f"this message is not in {requested!r} any more",
                "detail": {"folders": live},
            })
        return requested
    if not live:
        raise HTTPException(409, {
            "code": "message_gone",
            "message": "this message has no live copy to write to",
            "detail": {},
        })
    if len(live) > 1:
        # It exists in more than one folder -- a Sent copy, or a move mid-flight. Guessing
        # would silently act on the wrong one.
        raise HTTPException(409, {
            "code": "folder_ambiguous",
            "message": "this message exists in more than one folder; name one",
            "detail": {"folders": live},
        })
    return live[0]


def _write_failed(exc: Exception):
    if isinstance(exc, imapwrite.MessageNotOnServer):
        return HTTPException(409, {
            "code": "message_moved",
            "message": str(exc),
            "detail": {"retry_after_sync": True},
        })
    return HTTPException(502, {
        "code": "upstream_write_failed",
        "message": str(exc),
        "detail": {},
    })


# Declared BEFORE the /messages/{message_id:path} catch-all below. `:path` matches
# slashes, so that route would otherwise answer /messages/abc/annotations with
# message_id="abc/annotations" and a 404 -- a silently wrong answer, not an error.
@router.get("/messages/{message_id:path}/annotations")
def get_annotations(
    request: Request,
    message_id: str,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> dict:
    conn = _conn(request)
    row = _lookup(conn, message_id, client)
    ann = _annotations_conn(request)
    if ann is None:
        raise HTTPException(503, {
            "code": "annotations_unavailable",
            "message": "the label store could not be read",
            "detail": {},
        })
    detail = annotate.annotations_of(ann, row["id"])
    return {
        "id": row["id"],
        # `name`, not `label`, so this agrees with the `annotations` field on a message.
        # Two spellings of one concept is how a consumer comes to handle only one of them.
        "labels": [
            {"name": l["label"], "confidence": l["confidence"], "source": l["source"],
             "origin": l["actor"], "removed_at": l["removed_at"],
             "added_at": l["added_at"], "updated_at": l["updated_at"]}
            for l in detail["labels"]
        ],
        "entities": [
            {"type": e["entity_type"], "value": e["value"], "source": e["source"],
             "confidence": e["confidence"]}
            for e in detail["entities"]
        ],
        "judgement": detail["judgement"],
    }


@router.put("/messages/{message_id:path}/labels/{label}")
def put_label(
    request: Request,
    message_id: str,
    label: str,
    client: Annotated[Client, Depends(require_scope(ANNOTATE))],
    confidence: Optional[float] = None,
    source: str = Query("manual", pattern="^(manual|rule|llm|import)$"),
) -> dict:
    conn = _conn(request)
    row = _lookup(conn, message_id, client)
    ann_conn = _writable_annotations(request)
    changed = annotate.set_label(ann_conn, row["id"], label, source=source,
                                 actor=client.name, confidence=confidence)
    if changed:
        _fold(request, ann_conn, row["id"])
    return {"id": row["id"], "label": label, "changed": changed}


@router.delete("/messages/{message_id:path}/labels/{label}")
def delete_label(
    request: Request,
    message_id: str,
    label: str,
    client: Annotated[Client, Depends(require_scope(ANNOTATE))],
    source: str = Query("manual", pattern="^(manual|rule|llm|import)$"),
) -> dict:
    """Withdraw a label. The row is kept, not deleted.

    A consumer polling `?label=receipt` can only be told about a message its filter still
    matches, so the row has to survive for the withdrawal to be deliverable at all -- the
    same reason a tombstoned message_files row keeps its folder.
    """
    conn = _conn(request)
    row = _lookup(conn, message_id, client)
    ann_conn = _writable_annotations(request)
    changed = annotate.remove_label(ann_conn, row["id"], label, source=source,
                                    actor=client.name)
    if changed:
        _fold(request, ann_conn, row["id"])
    return {"id": row["id"], "label": label, "changed": changed}


@router.patch("/messages/{message_id:path}/flags", response_model=S.MessageDetail)
def set_flags(
    request: Request,
    message_id: str,
    body: S.FlagChange,
    client: Annotated[Client, Depends(require_scope(WRITE))],
) -> S.MessageDetail:
    """Set or clear IMAP flags.

    The change is issued to the mail server, not written into the Maildir — see
    emailtracker/imapwrite.py for why a Maildir write silently diverges. So this either
    returns an error or actually happened; there is no "queued and hopefully applied".

    What it is NOT yet is *locally* visible: only mbsync brings changes back down. Until
    the next sync the response overlays the change and reports `flags_pending: true`.
    """
    conn = store.reader(request.app.state.db_path)
    row = _lookup(conn, message_id, client)
    writer = _writer(request)
    folder = _target_folder(conn, row, body.folder)

    try:
        imapwrite.normalize_flags(body.add)
        imapwrite.normalize_flags(body.remove)
    except ValueError as exc:
        raise HTTPException(422, {
            "code": "unknown_flag",
            "message": f"not a flag this mailbox can carry: {exc}",
            "detail": {"known": sorted(imapwrite.FLAG_TO_IMAP)},
        }) from exc

    if not body.add and not body.remove:
        return get_message(request, message_id, client)

    try:
        writer.set_flags(folder, message_id, add=body.add, remove=body.remove)
    except Exception as exc:  # noqa: BLE001 — every failure becomes a status
        raise _write_failed(exc) from exc

    canonical = lambda names: {imapwrite.MAILDIR_ALIASES.get(n.lower(), n.lower())
                               for n in names}
    store.record_pending_write(
        conn, row["mid"], folder, "flags",
        add=canonical(body.add), remove=canonical(body.remove), client=client.name,
    )
    store.bump(store.index_writer(request.app.state.db_path), row["mid"])
    return get_message(request, message_id, client)


@router.post("/messages/{message_id:path}/move", response_model=S.MessageDetail)
def move_message(
    request: Request,
    message_id: str,
    body: S.MoveRequest,
    client: Annotated[Client, Depends(require_scope(WRITE))],
) -> S.MessageDetail:
    """Move a message between folders. Archiving is a move.

    There is deliberately no delete endpoint: deletion is a move to Trash, and expunging
    is the user's business in their own mail client. A dumb pipe should not be able to
    destroy mail in one HTTP call.
    """
    conn = store.reader(request.app.state.db_path)
    row = _lookup(conn, message_id, client)
    writer = _writer(request)
    source = _target_folder(conn, row, body.source)

    known = {f["name"] for f in store.folder_rows(conn)}
    if body.to not in known:
        raise HTTPException(404, {
            "code": "folder_not_found",
            "message": f"no folder named {body.to!r}",
            "detail": {"folders": sorted(known)},
        })
    if body.to == source:
        raise HTTPException(422, {
            "code": "same_folder", "message": "already there", "detail": {},
        })

    try:
        writer.move(source, message_id, body.to)
    except Exception as exc:  # noqa: BLE001
        raise _write_failed(exc) from exc

    store.record_pending_write(conn, row["mid"], source, "move",
                               destination=body.to, client=client.name)
    store.bump(store.index_writer(request.app.state.db_path), row["mid"])
    return get_message(request, message_id, client)


@router.get("/messages/{message_id:path}", response_model=S.MessageDetail)
def get_message(
    request: Request,
    message_id: str,
    client: Annotated[Client, Depends(require_scope(READ))],
    include_body: bool = True,
    include_headers: bool = False,
) -> S.MessageDetail:
    conn = _conn(request)
    row = _lookup(conn, message_id, client)
    base = _summary(conn, row, since=-1,
                    ann=_annotations_conn(request)).model_dump(by_alias=True)
    detail = S.MessageDetail(**base)
    if include_body and row["state"] != "deleted":
        detail.body_text = row["body_text"] or ""
        detail.body_html = row["body_html"] or ""
    if include_headers:
        detail.headers, detail.headers_error = _headers_of(conn, row)
    return detail


def _headers_of(conn, row: sqlite3.Row) -> tuple[Optional[list[list[str]]], Optional[str]]:
    """Every header, re-parsed from the Maildir file on demand.

    Not stored. A real mailbox's headers are dominated by DKIM/ARC signatures and the
    Received chain -- kilobytes per message, tens of kilobytes for anything that crossed
    several relays -- and at mailbox scale that roughly doubles index.db for data nothing
    queries and that /raw can reconstruct by definition. This is the decision already made
    for attachments: the bytes stay in the file and are served on demand, so nothing is
    stored twice and the index stays rebuildable.

    Returned in declaration order WITH duplicates. A dict keeps only the last `Received`,
    which destroys the delivery path -- which is the most common reason to ask for headers
    at all.

    A missing or unreadable file is not a failure of the whole request: the caller asked
    for a message and headers were an extra. But `null` alone would be indistinguishable
    from "you did not ask for them", so the reason travels beside it.
    """
    if row["state"] == "deleted":
        return None, "bytes_gone"
    f, path = _live_file(conn, row)
    if path is None:
        return None, "bytes_gone"
    try:
        raw = path.read_bytes()
    except OSError:
        return None, "unreadable"
    parsed = parse_mod.parse(raw)
    if parsed.message is None:
        return None, "unparseable"
    return [[name, value] for name, value in parsed.message.headers], None


@router.get("/message", response_model=S.MessageDetail)
def get_message_by_query(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
    id: str = Query(...),
    include_body: bool = True,
    include_headers: bool = False,
) -> S.MessageDetail:
    """The path-free twin.

    Message ids contain `/`, `%` and `=`, and some proxies mangle percent-encoded slashes
    before the application ever sees them. This is the safe form for programmatic clients.
    """
    return get_message(request, id, client, include_body, include_headers)


def _live_file(conn, row: sqlite3.Row):
    """The Maildir file to read this message's bytes from, or None if it is gone.

    Preferred over any cached path: the filename changes every time a flag does, so the
    one recorded at index time may already be stale.
    """
    for f in store.files_of(conn, row["mid"]):
        if f["deleted_at"] is not None:
            continue
        path = Path(f["folder_path"]) / f["subdir"] / f["filename"]
        if path.exists():
            return f, path
    return None, None


def _raw_bytes(conn, row: sqlite3.Row) -> tuple[bytes, str]:
    f, path = _live_file(conn, row)
    if path is None:
        # The index knows about this message; the bytes are gone. That is a different
        # fact from "no such message", and the status says which.
        raise HTTPException(409, {
            "code": "message_bytes_gone",
            "message": "this message is indexed but its file is no longer on disk",
            "detail": {"state": row["state"]},
        })
    try:
        return path.read_bytes(), (f["content_sha256"] or "")
    except OSError as exc:
        raise HTTPException(409, {
            "code": "message_bytes_unreadable",
            "message": type(exc).__name__,
            "detail": {},
        }) from exc


@router.get("/search")
def search(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
    q: Optional[str] = Query(None, min_length=1),
    folder: Annotated[list[str], Query()] = None,
    state: str = Query("all", pattern="^(all|present|deleted)$"),
    thread_id: Annotated[list[str], Query()] = None,
    from_: Annotated[list[str], Query(alias="from")] = None,
    to: Annotated[list[str], Query()] = None,
    domain: Annotated[list[str], Query()] = None,
    from_domain: Annotated[list[str], Query()] = None,
    has_attachment: Optional[bool] = None,
    after: Optional[str] = None,
    before: Optional[str] = None,
    label: Annotated[list[str], Query()] = None,
    entity: Annotated[list[str], Query()] = None,
    undated: str = Query("include", pattern="^(include|exclude|only)$"),
    since_date: Optional[str] = None,
    until_date: Optional[str] = None,
    order: str = Query("relevance", pattern="^(relevance|sent_desc|sent_asc)$"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict:
    """The general query surface: every filter the poll has, plus date sorting.

    Offset-paginated on purpose. Search is a different access pattern from the poll, and
    conflating them would hand out cursor tokens whose ordering does not match the cursor.

    `q` is optional, so this also answers "everything matching these filters, newest
    first" — the question a poll deliberately cannot answer, because a cursor stream
    sorted by date silently skips messages.

    `since_date`/`until_date` are the older pair and keep their exact behaviour: they
    compare against the `sent_on` text column and therefore DROP a message whose Date
    header could not be parsed. `after`/`before` are the ones to use — they keep undated
    mail unless you exclude it out loud. Changing what the old pair means would be a /v2
    change, so both are served.
    """
    conn = _conn(request)
    filt = _filter(
        client,
        folder=folder, state=state, thread_id=thread_id, from_=from_, to=to,
        domain=domain, from_domain=from_domain, has_attachment=has_attachment,
        after=after, before=before, undated=undated, q=q, label=label, entity=entity,
    )
    _require_annotations(conn, filt)
    ann = _annotations_conn(request)

    try:
        rows, total = store.search_page(
            conn, filt, order=order, limit=limit, offset=offset,
            legacy_since_date=since_date, legacy_until_date=until_date,
        )
    except sqlite3.OperationalError as exc:
        raise _bad_query(exc, filt.q) from exc

    sync, _ = _sync_block(conn)
    return {
        "results": [_summary(conn, r, since=-1, ann=ann).model_dump(by_alias=True)
                    for r in rows],
        "total": total,
        "limit": limit,
        "offset": offset,
        "sync": sync.model_dump(),
    }


@router.get("/threads/{thread_id:path}")
def get_thread(
    request: Request,
    thread_id: str,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> dict:
    conn = _conn(request)
    # Restricted the same way as everything else, and in the query rather than after it: a
    # thread is a set of messages, and returning the ones a caller may not read because
    # they happen to share a thread id with one it may would be the widest hole here.
    filt = store.MessageFilter(
        thread_ids=(thread_id,),
        visible_labels=tuple(sorted(client.labels)) if client.restricted else None,
    )
    _require_annotations(conn, filt)
    clauses, params = store.build_where(filt)
    rows = conn.execute(
        f"SELECT m.* FROM messages m WHERE {' AND '.join(clauses)} "
        "ORDER BY m.sent_ts IS NULL, m.sent_ts, m.mid",
        params,
    ).fetchall()
    if not rows:
        raise HTTPException(404, {
            "code": "thread_not_found", "message": "no such thread", "detail": {},
        })
    ann = _annotations_conn(request)
    sync, _ = _sync_block(conn)
    return {
        "thread_id": thread_id,
        "messages": [_summary(conn, r, since=-1, ann=ann).model_dump(by_alias=True)
                     for r in rows],
        "sync": sync.model_dump(),
    }


# -- labels ------------------------------------------------------------------------------

def _writable_annotations(request: Request):
    """The label store, opened for writing, creating it on first use.

    Its own connection, never the index writer with the file attached: a write here must
    not queue behind a thirty-second directory walk, and a scan must not be able to hold
    the label store's write lock while it runs.
    """
    path = getattr(request.app.state, "annotations_path", None)
    if path is None:
        raise HTTPException(503, {
            "code": "annotations_unavailable",
            "message": "no annotation store is configured",
            "detail": {},
        })
    return annotate.connect(Path(path))


def _fold(request: Request, ann_conn, public: str) -> None:
    """Project a label change onto the cursor, so a polling consumer finds out.

    Called AFTER the annotation has committed, and deliberately not inside its
    transaction: the two databases are both WAL, and SQLite's atomic commit across
    attached databases does not work in WAL mode, so one transaction spanning them is not
    available at any price. This ordering makes the crash window cost latency instead of
    delivery -- if this never runs, the next scan folds the same change from the log and
    reaches an identical result.
    """
    store.fold_annotations(
        store.index_writer(request.app.state.db_path), ann_conn, [public]
    )


@router.get("/labels")
def list_labels(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> dict:
    """The label vocabulary, with how many messages carry each.

    `removed_count` is reported beside `live_count` because a label that was applied and
    withdrawn is a different thing from one that never existed, and a consumer deciding
    what to filter on should be able to see both.
    """
    ann = _annotations_conn(request)
    if ann is None:
        raise HTTPException(503, {
            "code": "annotations_unavailable",
            "message": "the label store could not be read; this is not 'no labels'",
            "detail": {},
        })
    conn = _conn(request)
    sync, warnings = _sync_block(conn)
    return {
        "labels": [
            {"name": r["label"], "live_count": r["live_count"] or 0,
             "removed_count": r["removed_count"] or 0}
            for r in annotate.label_vocabulary(ann)
        ],
        "sync": sync.model_dump(),
        "warnings": [w.model_dump() for w in warnings],
    }


@router.get("/annotations/runs")
def annotation_runs(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
    limit: int = Query(20, ge=1, le=200),
) -> dict:
    ann = _annotations_conn(request)
    runs = [] if ann is None else [dict(r) for r in annotate.recent_runs(ann, limit)]
    return {"runs": runs, "available": ann is not None}


# -- events --------------------------------------------------------------------------------

@router.get("/events")
def list_events(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
    since: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=MAX_LIMIT),
    type: Annotated[list[str], Query()] = None,
) -> dict:
    """The outbox as a stream, and the reason a broker is an optimisation rather than a
    requirement: a consumer can get every event here without one.

    `since` is a plain offset, not a cursor token — the event log is append-only and never
    renumbered, so it needs no epoch. Note that this is a different sequence from the
    message cursor and the two must not be mixed.
    """
    conn = _conn(request)
    types = tuple(t for t in (type or ()) if t in events_mod.TYPES)
    visible = tuple(sorted(client.labels)) if client.restricted else None
    if visible is not None and not store.has_annotations(conn):
        raise HTTPException(503, {
            "code": "annotations_unavailable",
            "message": "cannot determine what this client may see",
            "detail": {},
        })

    rows = events_mod.after(conn, since, limit, types=types, visible_labels=visible)
    head = events_mod.max_id(conn)
    sync, warnings = _sync_block(conn)
    return {
        "events": [publish.payload_of(r, client.labels or None) for r in rows],
        # From the rows returned when there are any, and only from the head when there are
        # not -- the same rule the message cursor follows, for the same reason.
        "next_since": rows[-1]["id"] if rows else max(since, head),
        "has_more": bool(rows) and rows[-1]["id"] < head,
        "sync": sync.model_dump(),
        "warnings": [w.model_dump() for w in warnings],
    }


@router.get("/subscriptions")
def list_subscriptions(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> dict:
    """Per-subscriber lag and health. A restricted client sees only its own row."""
    conn = _conn(request)
    names = None if not client.restricted else [client.name]
    dispatcher = getattr(request.app.state, "dispatcher", None)
    return {
        "subscriptions": publish.subscription_status(conn, names),
        "delivery_enabled": dispatcher is not None,
        # What advancing an offset MEANS for each publisher, so `lag: 0` is never read as
        # "delivered" when it means "handed to a broker that has delivered nothing".
        "publishers": [
            {"name": p.name, "schemes": list(p.schemes), "durable": p.durable}
            for p in (dispatcher.publishers if dispatcher else [])
        ],
    }


@router.get("/folders", response_model=S.FolderList)
def list_folders(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> S.FolderList:
    conn = _conn(request)
    sync, _ = _sync_block(conn)
    return S.FolderList(
        folders=[
            S.FolderOut(
                name=r["name"],
                message_count=r["message_count"],
                unseen_count=r["unseen_count"],
                last_scan_at=r["last_scan_at"],
                last_scan_ok=bool(r["last_scan_ok"]),
            )
            for r in store.folder_rows(conn)
        ],
        sync=sync,
    )


@router.post("/sync", status_code=202)
def request_sync(
    request: Request,
    client: Annotated[Client, Depends(require_scope(WRITE))],
) -> dict:
    """Ask for a sync now.

    202 rather than 200: this schedules work, it does not do it. A request arriving while
    a run is already in flight coalesces onto that run — two consumers noticing staleness
    at the same moment should not produce two syncs.
    """
    syncer = getattr(request.app.state, "syncer", None)
    if syncer is None:
        raise HTTPException(503, {
            "code": "sync_not_configured",
            "message": "this instance does not run mbsync; it is serving a static index",
            "detail": {},
        })
    run_id, started = syncer.request()
    if started:
        return {"started": True, "run_id": None}
    return {"started": False, "coalesced_onto": run_id}


@router.get("/sync/runs")
def sync_runs(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
    limit: int = Query(20, ge=1, le=200),
) -> dict:
    """Recent runs, verbatim. This is the endpoint you curl at 2am."""
    conn = _conn(request)
    rows = conn.execute(
        "SELECT * FROM sync_runs ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    sync, _ = _sync_block(conn)
    return {"runs": [dict(r) for r in rows], "sync": sync.model_dump()}


def _annotation_status(request: Request, conn) -> dict:
    """Whether the label store is readable, and what is in it.

    `available: false` is the thing a consumer needs, because it is the difference between
    "you have no receipts" and "we could not open the file that would know".
    """
    ann = _annotations_conn(request)
    if ann is None:
        return {"available": False}
    try:
        drift = annotate.synth_version(ann) != store.meta_get(conn, "synth_version")
        return {
            "available": True,
            "epoch": annotate.epoch(ann),
            "watermark": int(store.meta_get(conn, "annotation_log_seen", "0")),
            # A content-derived id changes when SYNTH_VERSION does, which orphans every
            # annotation on a headerless message -- permanently, and with no error anywhere
            # unless it is reported here.
            "synth_version_drift": drift,
            **annotate.counts(ann),
        }
    except sqlite3.Error:
        return {"available": False}


@router.get("/status")
def status(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
) -> dict:
    conn = _conn(request)
    sync, warnings = _sync_block(conn)
    counts = conn.execute(
        "SELECT COUNT(*) AS total,"
        " SUM(state = 'deleted') AS tombstones,"
        " SUM(parse_error IS NOT NULL) AS unparseable FROM messages"
    ).fetchone()
    return {
        "api_versions": ["v1"],
        "sync": sync.model_dump(),
        "warnings": [w.model_dump() for w in warnings],
        "index": {
            "epoch": store.epoch(conn),
            "cursor_seq": store.max_seq(conn),
            "tombstone_floor": int(store.meta_get(conn, "tombstone_floor", "0")),
            "synth_version": store.meta_get(conn, "synth_version"),
            "message_count": counts["total"] or 0,
            "tombstone_count": counts["tombstones"] or 0,
            "unparseable_count": counts["unparseable"] or 0,
        },
        "maildir": {"path": str(request.app.state.maildir)
                    if request.app.state.maildir else None},
        "mbsync": {"enabled": getattr(request.app.state, "syncer", None) is not None,
                   "interval_seconds": config.SYNC_INTERVAL},
        "classification": {
            **classifier_mod.queue_stats(conn),
            # A wedged inference router must never take the mail API out of rotation, so
            # this is reported and never allowed to affect sync.state or /readyz.
            "model_stage": (
                "enabled" if getattr(request.app.state, "classifier", None) is not None
                and request.app.state.classifier.labeller is not None else "disabled"
            ),
        },
        "annotations": _annotation_status(request, conn),
        "clients": request.app.state.clients.names,
        "writes": {
            "enabled": getattr(request.app.state, "writer", None) is not None,
            **store.write_counts(conn),
        },
        "build": {
            "version": request.app.state.version,
            "revision": config.REVISION or None,
        },
    }
