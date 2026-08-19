"""The /v1 router.

Frozen once a consumer codes against it. Within v1 only additive change is allowed — new
endpoints, new optional query params, new response fields — and consumers are required to
ignore fields they do not know. Anything that removes a field, changes a type, or changes
what an existing field means is /v2, served alongside until every consumer has moved.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Annotated, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from .. import config, health, store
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
    flags = sorted({flag for loc in locations if not loc.deleted for flag in loc.flags})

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
        "build": {
            "version": request.app.state.version,
            "revision": config.REVISION or None,
        },
    }
