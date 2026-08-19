"""Response shapes.

These models are also the privacy boundary. `MessageSummary` structurally has no `body`
field, so the poll endpoint cannot leak one by accident — a field that does not exist
cannot be added by a careless `**row`.
"""

from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, Field


class Address(BaseModel):
    addr: str = ""
    name: str = ""


class AttachmentOut(BaseModel):
    part: str
    filename: str = ""
    content_type: str = ""
    size_bytes: int = 0


class Location(BaseModel):
    folder: str
    flags: list[str] = Field(default_factory=list)
    deleted: bool = False


class MessageSummary(BaseModel):
    id: str
    message_id: Optional[str] = None
    synthetic: bool = False
    state: str = "present"
    change_kind: str = "updated"  # created | updated | deleted
    cursor: str

    from_: Address = Field(alias="from", default_factory=Address)
    to: list[Address] = Field(default_factory=list)
    cc: list[Address] = Field(default_factory=list)
    reply_to: str = ""
    subject: str = ""
    list_id: str = ""
    is_own_outbound: bool = False

    # The raw Date header, kept verbatim. Do not sort on it; sent_ts is the sortable one,
    # and null there means the header was unparseable — the message is served anyway.
    sent_at: str = ""
    sent_on: Optional[str] = None
    sent_ts: Optional[int] = None
    internal_ts: Optional[int] = None

    in_reply_to: str = ""
    references: list[str] = Field(default_factory=list)
    thread_id: Optional[str] = None

    size_bytes: int = 0
    flags: list[str] = Field(default_factory=list)
    # True when a write was accepted by the mail server but this local copy has not caught
    # up yet. The flags above already reflect the change.
    flags_pending: bool = False
    locations: list[Location] = Field(default_factory=list)
    has_attachments: bool = False
    attachments: list[AttachmentOut] = Field(default_factory=list)
    snippet: str = ""
    parse_error: Optional[str] = None
    body_truncated: bool = False
    deleted_at: Optional[str] = None
    deleted_reason: Optional[str] = None

    model_config = {"populate_by_name": True}


class MessageDetail(MessageSummary):
    body_text: str = ""
    body_html: str = ""
    headers: Optional[list[list[str]]] = None


class FlagChange(BaseModel):
    add: list[str] = Field(default_factory=list)
    remove: list[str] = Field(default_factory=list)
    # Optional while a message lives in exactly one folder. Required when it does not,
    # because guessing would silently act on the wrong copy.
    folder: Optional[str] = None


class MoveRequest(BaseModel):
    to: str
    source: Optional[str] = None


class SyncBlock(BaseModel):
    state: str
    last_attempt_at: Optional[str] = None
    last_success_at: Optional[str] = None
    age_seconds: Optional[int] = None
    consecutive_failures: int = 0
    last_error: Optional[str] = None
    index_epoch: str = ""


class Warning_(BaseModel):
    code: str
    message: str
    detail: dict[str, Any] = Field(default_factory=dict)


class MessagePage(BaseModel):
    messages: list[MessageSummary]
    next_cursor: str
    has_more: bool
    count: int
    sync: SyncBlock
    warnings: list[Warning_] = Field(default_factory=list)


class FolderOut(BaseModel):
    name: str
    message_count: int = 0
    unseen_count: int = 0
    last_scan_at: Optional[str] = None
    last_scan_ok: bool = False


class FolderList(BaseModel):
    folders: list[FolderOut]
    sync: SyncBlock


class ErrorDetail(BaseModel):
    code: str
    message: str
    detail: dict[str, Any] = Field(default_factory=dict)


class ErrorOut(BaseModel):
    error: ErrorDetail
