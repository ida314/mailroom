"""The /v1 router.

Frozen once a consumer codes against it. Within v1 only additive change is allowed — new
endpoints, new optional query params, new response fields — and consumers are required to
ignore fields they do not know. Anything that removes a field, changes a type, or changes
what an existing field means is /v2, served alongside until every consumer has moved.
"""

from __future__ import annotations

import json
import sqlite3
from email import message_from_bytes, policy
from pathlib import Path
from typing import Annotated, Optional
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from .. import config, health, imapwrite, parse as parse_mod, store
from ..auth import READ, WRITE, Client
from . import schemas as S
from .deps import require_scope

router = APIRouter(prefix="/v1")

MAX_LIMIT = 1000
SNIPPET_CHARS = 300


def _conn(request: Request) -> sqlite3.Connection:
    return store.reader(request.app.state.db_path)


def _sync_block(conn) -> tuple[S.SyncBlock, list[S.Warning_]]:
    state = health.sync_state(conn)
    return (
        S.SyncBlock(**state.as_dict()),
        [S.Warning_(**w) for w in health.warnings_for(state)],
    )


def _addresses(raw: str) -> list[S.Address]:
    try:
        return [S.Address(name=n, addr=a) for n, a in json.loads(raw or "[]")]
    except (ValueError, TypeError):
        return []


def _summary(conn, row: sqlite3.Row, since: int) -> S.MessageSummary:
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
        subject=row["subject"] or "",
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
        parse_error=row["parse_error"],
        body_truncated=bool(row["body_truncated"]),
        deleted_at=row["deleted_at"],
        deleted_reason=row["deleted_reason"],
    )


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


@router.get("/messages", response_model=S.MessagePage)
def list_messages(
    request: Request,
    client: Annotated[Client, Depends(require_scope(READ))],
    since: Optional[str] = None,
    limit: int = Query(100, ge=1, le=MAX_LIMIT),
    folder: Annotated[list[str], Query()] = None,
    state: str = Query("all", pattern="^(all|present|deleted)$"),
) -> S.MessagePage:
    """The poll.

    Ordered by cursor, always — there is deliberately no `order=` parameter. A stream
    sorted by anything other than its resume key silently skips messages. Sorting by date
    is what /v1/search is for.
    """
    conn = _conn(request)
    try:
        since_seq = store.parse_cursor(conn, since)
    except store.StoreError as exc:
        raise _cursor_error(exc, conn) from exc

    rows, has_more = store.messages_since(
        conn, since=since_seq, limit=limit, folders=folder or (), state=state
    )
    sync, warnings = _sync_block(conn)
    return S.MessagePage(
        messages=[_summary(conn, r, since_seq) for r in rows],
        next_cursor=store.format_cursor(conn, store.next_cursor_of(rows, since_seq)),
        has_more=has_more,
        count=len(rows),
        sync=sync,
        warnings=warnings,
    )


def _lookup(conn, message_id: str) -> sqlite3.Row:
    row = store.message_by_id(conn, message_id)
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
    row = _lookup(conn, message_id)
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
    row = _lookup(conn, message_id)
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
    row = _lookup(conn, message_id)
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
    _bump(conn, row["mid"])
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
    row = _lookup(conn, message_id)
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
    _bump(conn, row["mid"])
    return get_message(request, message_id, client)


def _bump(conn, mid: int) -> None:
    """A write changes what a consumer would observe, so it moves in the stream."""
    conn.execute(
        "UPDATE messages SET cursor_seq = ?, updated_at = ? WHERE mid = ?",
        (store.next_seq(conn), store.utcnow(), mid),
    )


@router.get("/messages/{message_id:path}", response_model=S.MessageDetail)
def get_message(
    request: Request,
    message_id: str,
    client: Annotated[Client, Depends(require_scope(READ))],
    include_body: bool = True,
    include_headers: bool = False,
) -> S.MessageDetail:
    conn = _conn(request)
    row = _lookup(conn, message_id)
    base = _summary(conn, row, since=-1).model_dump(by_alias=True)
    detail = S.MessageDetail(**base)
    if include_body and row["state"] != "deleted":
        detail.body_text = row["body_text"] or ""
        detail.body_html = row["body_html"] or ""
    return detail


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
    q: str = Query(..., min_length=1),
    folder: Annotated[list[str], Query()] = None,
    since_date: Optional[str] = None,
    until_date: Optional[str] = None,
    order: str = Query("relevance", pattern="^(relevance|sent_desc|sent_asc)$"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict:
    """Full-text search.

    Offset-paginated on purpose. Search is a different access pattern from the poll, and
    conflating them would hand out cursor tokens whose ordering does not match the cursor.
    """
    conn = _conn(request)
    where = ["m.mid IN (SELECT rowid FROM messages_fts WHERE messages_fts MATCH ?)"]
    params: list[object] = [q]

    if folder:
        marks = ",".join("?" for _ in folder)
        where.append(
            f"EXISTS (SELECT 1 FROM message_files f JOIN folders fo ON fo.id = f.folder_id"
            f" WHERE f.mid = m.mid AND fo.name IN ({marks}))"
        )
        params.extend(folder)
    if since_date:
        where.append("m.sent_on >= ?")
        params.append(since_date)
    if until_date:
        where.append("m.sent_on <= ?")
        params.append(until_date)

    # NULL sent_ts means the Date header was unparseable. Such a message is admitted and
    # sorted last rather than dropped -- losing mail over a bad header is the failure this
    # service exists to prevent.
    ordering = {
        "relevance": "m.mid DESC",
        "sent_desc": "m.sent_ts IS NULL, m.sent_ts DESC",
        "sent_asc": "m.sent_ts IS NULL, m.sent_ts ASC",
    }[order]

    clause = " AND ".join(where)
    try:
        total = conn.execute(
            f"SELECT COUNT(*) FROM messages m WHERE {clause}", params
        ).fetchone()[0]
        rows = conn.execute(
            f"SELECT m.* FROM messages m WHERE {clause} ORDER BY {ordering} "
            f"LIMIT ? OFFSET ?",
            (*params, limit, offset),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        # FTS5 rejects malformed MATCH expressions. That is the caller's mistake, and
        # SQLite's own message is the most useful thing to hand back — swallowing it
        # would leave them guessing which half of the query was wrong.
        raise HTTPException(400, {
            "code": "bad_query", "message": str(exc), "detail": {"q": q},
        }) from exc

    sync, _ = _sync_block(conn)
    return {
        "results": [_summary(conn, r, since=-1).model_dump(by_alias=True) for r in rows],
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
    rows = conn.execute(
        "SELECT * FROM messages WHERE thread_id = ? "
        "ORDER BY sent_ts IS NULL, sent_ts, mid",
        (thread_id,),
    ).fetchall()
    if not rows:
        raise HTTPException(404, {
            "code": "thread_not_found", "message": "no such thread", "detail": {},
        })
    sync, _ = _sync_block(conn)
    return {
        "thread_id": thread_id,
        "messages": [_summary(conn, r, since=-1).model_dump(by_alias=True) for r in rows],
        "sync": sync.model_dump(),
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
