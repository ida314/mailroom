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


class LabelOut(BaseModel):
    name: str
    confidence: Optional[float] = None
    source: str = "rule"
    origin: str = ""                     # the rule name, the model tag, or a client name
    removed_at: Optional[str] = None     # set means it USED to carry this label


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
    bcc: list[Address] = Field(default_factory=list)
    subject: str = ""
    list_id: str = ""
    is_own_outbound: bool = False

    return_path: str = ""
    delivered_to: str = ""
    auto_submitted: str = ""
    precedence: str = ""
    list_unsubscribe: str = ""
    # Tri-state. Null means the receiving server asserted nothing, which is not the same
    # claim as "fail" and must not be read as one.
    dkim: Optional[str] = None
    spf: Optional[str] = None
    dmarc: Optional[str] = None
    sent_tz_offset: Optional[int] = None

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

    # Live labels only, mirroring `flags`. NULL is not the same as []: null means the label
    # store could not be read, [] means this message genuinely carries no labels. Every
    # other absence in this API is explicit for the same reason.
    labels: Optional[list[str]] = None
    # The full picture including removals, mirroring `locations`. A label with removed_at
    # set is how a consumer filtering on it learns the message stopped carrying it.
    annotations: Optional[list[LabelOut]] = None

    parse_error: Optional[str] = None

    body_truncated: bool = False
    deleted_at: Optional[str] = None
    deleted_reason: Optional[str] = None

    model_config = {"populate_by_name": True}


class MessageDetail(MessageSummary):
    body_text: str = ""
    body_html: str = ""
    # In declaration order, with duplicates preserved: a dict would keep only the last
    # `Received` and lose the delivery path. Null means either "not requested" or "could
    # not be read", and headers_error is what tells those two apart.
    headers: Optional[list[list[str]]] = None
    headers_error: Optional[str] = None      # bytes_gone | unreadable | unparseable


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


class MessageDetailPage(MessagePage):
    """The poll with `include_body=true`.

    A separate model rather than a flag on MessagePage, because `messages` is typed there
    and pydantic enforces that type on the way out: handing MessagePage a list of
    MessageDetail coerces every one of them back down to MessageSummary and drops the body
    on the floor. Silently, with a 200. Redeclaring the field is what makes the body
    actually reach the wire.
    """
    messages: list[MessageDetail]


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
