"""Scanning the Maildir and reconciling it into the index. The only writer of derived
state, and the only place a cursor number is ever allocated.

The scan is a full directory walk after every sync rather than an inotify watch. That is
a deliberate choice, and it is cheap for a reason worth stating: **the flags are in the
filename**, so a complete change-detection pass over a large mailbox is one `scandir` per
folder and zero `open()` calls for anything that did not change. inotify would not remove
this path either — an `IN_Q_OVERFLOW` forces a full rescan anyway — so it would add a
second code path rather than replace one.

Three rules here exist because getting them wrong loses mail:

1. **The sweep only runs on a folder that scanned cleanly.** If `scandir` raised, or the
   mount vanished, presence may be updated but absence may not be concluded. Otherwise an
   unmounted volume tombstones the entire mailbox in a single pass.
2. **A tombstone needs two consecutive clean misses.** POSIX permits `readdir` to omit
   entries created or removed during iteration, so one miss is not evidence.
3. **The sweep and the inserts commit in one transaction.** A folder move is a delete in
   A and a create in B; committing them separately would show a consumer a message being
   deleted and then reappearing, and a consumer that acted on the delete has already
   acted wrongly.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from . import (annotate, classify, config, events, maildirfs as md,
               parse as parse_mod, store)


@dataclass
class ScanResult:
    scan_id: int = 0
    files_seen: int = 0
    created: int = 0
    updated: int = 0
    deleted: int = 0
    parse_failures: int = 0
    read_errors: int = 0
    folders_ok: int = 0
    folders_failed: list[str] = field(default_factory=list)
    sweep_halted: list[str] = field(default_factory=list)
    # False means the label store could not be read this pass. Not the same as "there are
    # no labels", and the difference decides whether the fold runs at all.
    annotations_available: bool = True
    annotations_folded: int = 0

    @property
    def ok(self) -> bool:
        return not self.folders_failed

    @property
    def degraded(self) -> bool:
        return bool(self.read_errors or self.parse_failures or self.sweep_halted)


def scan(conn: sqlite3.Connection, root: Path,
         account: str = "", *, ann: Optional[sqlite3.Connection] = None) -> ScanResult:
    """One full reconciliation pass. Everything commits together, or nothing does.

    `ann` is a READ connection onto annotations.db, and it is deliberately not this
    connection with the file attached: the `BEGIN IMMEDIATE` below would then take the
    write lock on the label store for the whole scan, and every label write would queue
    behind a directory walk.
    """

    account = (account or config.ACCOUNT_ADDRESS).lower()
    result = ScanResult()

    conn.execute("BEGIN IMMEDIATE")
    try:
        result.scan_id = store.next_scan_id(conn)
        dirty: set[int] = set()

        for name, path in md.discover_folders(root):
            folder_id = _folder_id(conn, name, str(path))
            try:
                files = list(md.scan_folder(path, name))
            except OSError:
                result.folders_failed.append(name)
                conn.execute(
                    "UPDATE folders SET last_scan_ok = 0, last_scan_id = ? WHERE id = ?",
                    (result.scan_id, folder_id),
                )
                continue

            folder_ok = True
            for mail_file in files:
                result.files_seen += 1
                outcome = _reconcile_file(
                    conn, folder_id, mail_file, result, account, dirty
                )
                if outcome == "read_error":
                    folder_ok = False

            if folder_ok:
                result.folders_ok += 1
                _sweep(conn, folder_id, name, result, dirty)
            else:
                result.folders_failed.append(name)

            conn.execute(
                "UPDATE folders SET last_scan_ok = ?, last_scan_id = ?, "
                "last_scan_at = ? WHERE id = ?",
                (1 if folder_ok else 0, result.scan_id, store.utcnow(), folder_id),
            )

        _resolve_threads(conn, dirty)

        ann_seq, ann_fp = _annotation_inputs(conn, ann, dirty, result)
        for mid in dirty:
            _settle(conn, mid, result, ann_fp)

        if result.annotations_available and ann is not None:
            store.meta_set(conn, "annotation_log_seen", str(ann_seq))
            store.meta_set(conn, "annotations_epoch", annotate.epoch(ann))

        _reconcile_writes(conn, result)
        _refresh_counts(conn)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return result


# -- one file ---------------------------------------------------------------------------
def _reconcile_file(conn, folder_id: int, mail_file: md.MailFile,
                    result: ScanResult, account: str, dirty: set[int]) -> str:
    flags = ",".join(sorted(mail_file.flags))
    row = conn.execute(
        "SELECT * FROM message_files WHERE folder_id = ? AND uniq = ?",
        (folder_id, mail_file.uniq),
    ).fetchone()

    if row is not None:
        unchanged = (
            row["size_bytes"] == mail_file.size_bytes
            and row["mtime_ns"] == mail_file.mtime_ns
            and row["inode"] == mail_file.inode
        )
        if unchanged and row["flags"] == flags and row["deleted_at"] is None:
            # Nothing observable changed. No read, no parse, no cursor bump. Without this
            # branch a 5-minute sync re-delivers the whole mailbox 288 times a day.
            conn.execute(
                "UPDATE message_files SET last_seen_scan = ?, missing_since_scan = NULL "
                "WHERE id = ?",
                (result.scan_id, row["id"]),
            )
            return "unchanged"

        if unchanged:
            # Flags-only. A rename changes neither size, mtime nor inode, so this is
            # exact — and it is the common case, mbsync pulling a Seen flag set in aerc.
            conn.execute(
                "UPDATE message_files SET flags = ?, filename = ?, subdir = ?, "
                "last_seen_scan = ?, missing_since_scan = NULL, deleted_at = NULL "
                "WHERE id = ?",
                (flags, mail_file.name, mail_file.subdir, result.scan_id, row["id"]),
            )
            dirty.add(row["mid"])
            return "flags"

    read = md.read(mail_file)
    if not read.ok:
        result.read_errors += 1
        return "read_error"

    parsed = parse_mod.parse(read.raw)
    if parsed.message is None:
        result.parse_failures += 1
        mid = _upsert_unparseable(conn, mail_file, read.raw, parsed.error, result)
    else:
        mid = _upsert_message(conn, parsed.message, mail_file, account, result)

    content_sha = hashlib.sha256(read.raw).hexdigest()
    if row is None:
        conn.execute(
            "INSERT INTO message_files (mid, folder_id, subdir, uniq, filename, flags,"
            " size_bytes, mtime_ns, inode, content_sha256, first_seen_at, last_seen_scan)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (mid, folder_id, mail_file.subdir, mail_file.uniq, mail_file.name, flags,
             mail_file.size_bytes, mail_file.mtime_ns, mail_file.inode, content_sha,
             store.utcnow(), result.scan_id),
        )
    else:
        conn.execute(
            "UPDATE message_files SET mid = ?, subdir = ?, filename = ?, flags = ?,"
            " size_bytes = ?, mtime_ns = ?, inode = ?, content_sha256 = ?,"
            " last_seen_scan = ?, missing_since_scan = NULL, deleted_at = NULL"
            " WHERE id = ?",
            (mid, mail_file.subdir, mail_file.name, flags, mail_file.size_bytes,
             mail_file.mtime_ns, mail_file.inode, content_sha, result.scan_id, row["id"]),
        )
    dirty.add(mid)
    return "indexed"


def _upsert_message(conn, parsed: parse_mod.ParsedMessage, mail_file: md.MailFile,
                    account: str, result: ScanResult) -> int:
    public = parse_mod.public_id(parsed)
    existing = store.message_by_id(conn, public)
    now = store.utcnow()

    values = {
        "message_id_hdr": parsed.message_id_hdr,
        "synthetic": 1 if public.startswith("synth:") else 0,
        "from_addr": parsed.from_addr,
        "from_name": parsed.from_name,
        "to_json": json.dumps([list(p) for p in parsed.to]),
        "cc_json": json.dumps([list(p) for p in parsed.cc]),
        "reply_to": parsed.reply_to,
        "subject": parsed.subject,
        "list_id": parsed.list_id,
        "bcc_json": json.dumps([list(pair) for pair in parsed.bcc]),
        "return_path": parsed.return_path,
        "delivered_to": parsed.delivered_to,
        "auto_submitted": parsed.auto_submitted,
        "precedence": parsed.precedence,
        "list_unsubscribe": parsed.list_unsubscribe,
        "dkim": parsed.dkim,
        "spf": parsed.spf,
        "dmarc": parsed.dmarc,
        "sent_tz_offset": parsed.sent_tz_offset,
        "is_own_outbound": 1 if account and parsed.from_addr == account else 0,
        "is_own_outbound": 1 if account and parsed.from_addr == account else 0,
        "sent_at": parsed.sent_at,
        "sent_on": parsed.sent_on,
        "sent_ts": parsed.sent_ts,
        "internal_ts": mail_file.mtime_ns // 1_000_000_000,
        "in_reply_to": parsed.in_reply_to,
        "references_json": json.dumps(list(parsed.references)),
        "size_bytes": mail_file.size_bytes,
        "has_attachments": 1 if parsed.attachments else 0,
        "body_text": parsed.body_text,
        "body_html": parsed.body_html,
        "body_truncated": 1 if parsed.body_truncated else 0,
        "parse_error": None,
        "state": "present",
        "deleted_at": None,
        "deleted_reason": None,
        "updated_at": now,
    }

    if existing is None:
        seq = store.next_seq(conn)
        values["thread_id"] = _thread_for(conn, public, parsed)
        cols = ", ".join(["id", "first_indexed_at", "first_indexed_seq", "cursor_seq",
                          *values.keys()])
        marks = ", ".join("?" for _ in range(len(values) + 4))
        conn.execute(
            f"INSERT INTO messages ({cols}) VALUES ({marks})",
            (public, now, seq, seq, *values.values()),
        )
        result.created += 1
        mid = conn.execute("SELECT mid FROM messages WHERE id = ?", (public,)).fetchone()[0]
    else:
        mid = existing["mid"]
        sets = ", ".join(f"{k} = ?" for k in values)
        conn.execute(f"UPDATE messages SET {sets} WHERE mid = ?",
                     (*values.values(), mid))

    _replace_attachments(conn, mid, parsed.attachments)
    _replace_addresses(conn, mid, parsed)
    return mid


def _upsert_unparseable(conn, mail_file: md.MailFile, raw: bytes,
                        error: str, result: ScanResult) -> int:
    """A file that is not mail still gets a row, a cursor and a place in the stream.

    Skipping it silently is what turns a quarantined file into "no new mail". The id is
    derived from the file's own content so it is stable across scans.
    """
    public = f"unparsed:{hashlib.sha256(raw).hexdigest()[:16]}"
    existing = store.message_by_id(conn, public)
    now = store.utcnow()
    if existing is not None:
        conn.execute(
            "UPDATE messages SET parse_error = ?, updated_at = ?, state = 'present',"
            " deleted_at = NULL WHERE mid = ?",
            (error, now, existing["mid"]),
        )
        return existing["mid"]

    seq = store.next_seq(conn)
    conn.execute(
        "INSERT INTO messages (id, parse_error, size_bytes, internal_ts, thread_id,"
        " first_indexed_at, first_indexed_seq, updated_at, cursor_seq)"
        " VALUES (?,?,?,?,?,?,?,?,?)",
        (public, error, mail_file.size_bytes, mail_file.mtime_ns // 1_000_000_000,
         public, now, seq, now, seq),
    )
    result.created += 1
    return conn.execute("SELECT mid FROM messages WHERE id = ?", (public,)).fetchone()[0]


def _replace_addresses(conn, mid: int, parsed: parse_mod.ParsedMessage) -> None:
    """Split every address on the message into its own indexable row.

    Derived, and rebuilt wholesale rather than diffed: the addresses on a message do not
    change without the message changing, and a DELETE plus re-INSERT cannot drift the way
    an incremental update can.

    The domain is stored beside the address because the useful question is `?domain=`, and
    answering it against to_json/cc_json means a LIKE that cannot be anchored at the end --
    the JSON continues past the address. `to_json LIKE '%@amazon.com%'` therefore also
    matches `buyer@amazon.com.evil.tld`. An exact match on a split-out column cannot.
    """
    conn.execute("DELETE FROM message_addresses WHERE mid = ?", (mid,))
    rows: list[tuple[int, str, str, str]] = []
    seen: set[tuple[str, str]] = set()

    def add(role: str, addr: str) -> None:
        addr = (addr or "").strip().lower()
        if not addr or (role, addr) in seen:
            return
        seen.add((role, addr))
        # rpartition, not split: a quoted local part may legally contain '@'.
        rows.append((mid, role, addr, addr.rpartition("@")[2]))

    add("from", parsed.from_addr)
    add("reply_to", parsed.reply_to)
    for _name, addr in parsed.to:
        add("to", addr)
    for _name, addr in parsed.cc:
        add("cc", addr)
    for _name, addr in parsed.bcc:
        add("bcc", addr)

    conn.executemany(
        "INSERT INTO message_addresses (mid, role, addr, domain) VALUES (?,?,?,?)", rows
    )


def _replace_attachments(conn, mid: int, attachments) -> None:
    conn.execute("DELETE FROM attachments WHERE mid = ?", (mid,))
    for a in attachments:
        conn.execute(
            "INSERT INTO attachments (mid, part_path, filename, content_type, charset,"
            " content_id, disposition, size_bytes) VALUES (?,?,?,?,?,?,?,?)",
            (mid, a.part_path, a.filename, a.content_type, a.charset, a.content_id,
             a.disposition, a.size_bytes),
        )


def _thread_for(conn, public: str, parsed: parse_mod.ParsedMessage) -> str:
    """Best-effort threading over In-Reply-To and References.

    Deliberately no subject-based grouping: stripping `Re:`/`Fwd:` and grouping by what is
    left is a domain opinion, and this service does not hold those.

    A message whose parent is not indexed yet starts its own thread; `_resolve_threads`
    adopts it once the parent shows up. Mail arrives out of order constantly — a reply can
    be indexed before the message it answers, in the same scan, because `scandir` returns
    no particular order — so first-seen-wins would make threads depend on directory layout.
    """
    for ref in (parsed.in_reply_to, *reversed(parsed.references)):
        if not ref:
            continue
        row = conn.execute(
            "SELECT thread_id FROM messages WHERE id = ? AND thread_id IS NOT NULL",
            (ref,),
        ).fetchone()
        if row is not None:
            return row["thread_id"]
    return public


def _resolve_threads(conn, dirty: set[int]) -> None:
    """Adopt a parent's thread for any message that was orphaned when it was indexed.

    Runs over messages still in a thread of their own that name a parent — a set that
    shrinks to nothing once a mailbox is caught up. A thread id that changes is a real
    change, so it bumps the cursor and consumers are told; leaving a reply stranded in its
    own thread forever would be the quieter and wronger option.
    """
    orphans = conn.execute(
        "SELECT mid, id, in_reply_to, references_json, thread_id FROM messages "
        "WHERE thread_id = id AND (in_reply_to != '' OR references_json != '[]')"
    ).fetchall()
    for row in orphans:
        try:
            refs = json.loads(row["references_json"] or "[]")
        except ValueError:
            refs = []
        for ref in (row["in_reply_to"], *reversed(refs)):
            if not ref or ref == row["id"]:
                continue
            parent = conn.execute(
                "SELECT thread_id FROM messages WHERE id = ? AND thread_id IS NOT NULL",
                (ref,),
            ).fetchone()
            if parent is not None and parent["thread_id"] != row["thread_id"]:
                conn.execute("UPDATE messages SET thread_id = ? WHERE mid = ?",
                             (parent["thread_id"], row["mid"]))
                dirty.add(row["mid"])
                break


# -- deletions --------------------------------------------------------------------------
def _sweep(conn, folder_id: int, folder: str, result: ScanResult,
           dirty: set[int]) -> None:
    """Two-phase deletion detection for one folder that scanned cleanly."""
    missing = conn.execute(
        "SELECT id, mid, missing_since_scan FROM message_files "
        "WHERE folder_id = ? AND last_seen_scan < ? AND deleted_at IS NULL",
        (folder_id, result.scan_id),
    ).fetchall()
    if not missing:
        return

    total = conn.execute(
        "SELECT COUNT(*) FROM message_files WHERE folder_id = ? AND deleted_at IS NULL",
        (folder_id,),
    ).fetchone()[0]

    # Circuit breaker. Whatever caused a whole folder to disappear at once, it is not a
    # human deleting mail one message at a time — and under `Expunge None` a genuine
    # upstream deletion arrives as a T flag, not as a vanish. Halt rather than tell every
    # consumer their data is gone.
    if total and (
        len(missing) > config.SWEEP_MAX_LOSS_FILES
        or len(missing) / total > config.SWEEP_MAX_LOSS_FRACTION
    ):
        result.sweep_halted.append(folder)
        return

    for row in missing:
        if row["missing_since_scan"] is None:
            # First miss is not evidence: POSIX permits readdir to omit entries that were
            # being renamed while it ran, which is exactly what mbsync does.
            conn.execute(
                "UPDATE message_files SET missing_since_scan = ? WHERE id = ?",
                (result.scan_id, row["id"]),
            )
            continue
        conn.execute(
            "UPDATE message_files SET deleted_at = ? WHERE id = ?",
            (store.utcnow(), row["id"]),
        )
        dirty.add(row["mid"])


# -- settling ---------------------------------------------------------------------------
def _annotation_inputs(conn, ann, dirty: set[int],
                       result: ScanResult) -> tuple[int, Optional[dict[str, str]]]:
    """(watermark to record, {public_id: fingerprint}) -- or (0, None) when unreadable.

    THE ORDERING RULE, and it is the entire crash-safety argument for splitting labels into
    a second database: **read the log watermark BEFORE reading the fingerprints.**

    In that order, an annotation written between the two reads is folded now and re-read
    next pass, where the hashes agree and nothing happens. In the reverse order it is
    folded never: the watermark would already be past it, and the message would sit at a
    cursor position every consumer had gone by. Silently, and permanently.

    The returned map carries a key for EVERY id in the dirty set, not only the changed
    ones. A message dirty because its file changed must not have its annotation hash
    recomputed from an empty dict and quietly cleared, so the absence of a key is made
    impossible rather than defended against at the call site.
    """
    if ann is None:
        result.annotations_available = False
        return 0, None

    try:
        watermark = annotate.max_log_seq(ann)          # first. See above.
        seen = int(store.meta_get(conn, "annotation_log_seen", "0"))
        stored_epoch = store.meta_get(conn, "annotations_epoch", "")
        current_epoch = annotate.epoch(ann)

        # A full sweep when the watermark cannot be trusted:
        #   - nothing folded yet, or the index was rebuilt (both reset it to 0);
        #   - the log went backwards, which means annotations.db was restored from backup;
        #   - the epoch changed, which means the file was replaced underneath us.
        # Each of those would otherwise leave real annotations permanently unfolded, and
        # the symptom is a label nobody is ever told about.
        full = (seen == 0 or seen > watermark or stored_epoch != current_epoch)
        touched = annotate.annotated_ids(ann) if full else annotate.changed_since(ann, seen)

        wanted: set[str] = set(touched)
        if touched:
            marks = ",".join("?" for _ in touched)
            for r in conn.execute(
                f"SELECT mid, id FROM messages WHERE id IN ({marks})", list(touched)
            ):
                dirty.add(r["mid"])
        for mid in dirty:
            row = conn.execute("SELECT id FROM messages WHERE mid = ?", (mid,)).fetchone()
            if row is not None:
                wanted.add(row["id"])

        return watermark, annotate.fingerprints(ann, wanted)
    except (sqlite3.Error, annotate.AnnotationsUnavailable):
        # Presence may be updated; absence may not be concluded. Same rule as a folder
        # whose scandir raised -- the hashes are left exactly as stored and the watermark
        # does not move, so the fold simply happens next pass.
        result.annotations_available = False
        return 0, None


def _settle(conn, mid: int, result: ScanResult,
            ann_fp: Optional[dict[str, str]] = None) -> None:
    """Recompute a message's observable state; bump the cursor only if it changed."""
    row = conn.execute("SELECT * FROM messages WHERE mid = ?", (mid,)).fetchone()
    if row is None:
        return

    files = conn.execute(
        "SELECT f.flags, f.content_sha256, f.deleted_at, fo.name AS folder "
        "FROM message_files f JOIN folders fo ON fo.id = f.folder_id "
        "WHERE f.mid = ? ORDER BY fo.name, f.uniq",
        (mid,),
    ).fetchall()

    live = [f for f in files if f["deleted_at"] is None]
    state = "present" if live else "deleted"
    fingerprint = hashlib.sha256(
        json.dumps(
            [[f["folder"], f["flags"], f["content_sha256"]] for f in live]
            + [state, row["thread_id"] or "", row["parse_error"] or "",
               str(parse_mod.SYNTH_VERSION)],
            sort_keys=True,
        ).encode()
    ).hexdigest()

    # None means the label store could not be read, so the stored value stands. Clearing
    # it instead would bump every annotated message in the mailbox on a pass that learned
    # nothing about any of them.
    ann_hash = row["annotation_hash"] if ann_fp is None else ann_fp[row["id"]]

    if fingerprint == row["state_hash"] and ann_hash == row["annotation_hash"]:
        return
    if ann_hash != row["annotation_hash"]:
        result.annotations_folded += 1

    # A row inserted earlier in this same scan already holds a freshly allocated number,
    # and settling is the other half of creating it rather than a later change. Allocating
    # again would burn two numbers per new message and report every first scan as N new
    # and N changed.
    just_created = (
        row["state_hash"] == ""
        and row["annotation_hash"] == ""
        and row["cursor_seq"] == row["first_indexed_seq"]
    )
    seq = row["cursor_seq"] if just_created else store.next_seq(conn)
    deleted_at = row["deleted_at"]
    reason = row["deleted_reason"]
    if state == "deleted" and row["state"] != "deleted":
        deleted_at = store.utcnow()
        # Under `Expunge None` mbsync never unlinks, so a file that vanished was removed
        # by something other than an upstream delete. Say which, rather than guessing.
        reason = "vanished"
        result.deleted += 1
    elif state == "present":
        deleted_at, reason = None, None
        # If the row was 'deleted', this is the other half of a cross-folder move
        # arriving in a later cycle: resurrect it rather than minting a second row for
        # the same message.

    conn.execute(
        "UPDATE messages SET state = ?, deleted_at = ?, deleted_reason = ?,"
        " state_hash = ?, annotation_hash = ?, cursor_seq = ?, updated_at = ?"
        " WHERE mid = ?",
        (state, deleted_at, reason, fingerprint, ann_hash, seq, store.utcnow(), mid),
    )
    fresh = conn.execute("SELECT * FROM messages WHERE mid = ?", (mid,)).fetchone()
    _enqueue_classification(conn, mid, fresh)

    # Inside the scan's transaction, so an event cannot outlive a scan that rolled back.
    # A deletion is `updated` carrying state:"deleted" -- there is no email.deleted, for
    # the same reason a tombstone is a 200 and not a 404.
    events.append(
        conn,
        type=events.RECEIVED if just_created else events.UPDATED,
        mid=mid, email_id=row["id"], cursor_seq=seq, epoch=store.epoch(conn),
        occurred_at=store.utcnow(),
        payload={"state": state,
                 "change_kind": "created" if just_created
                 else ("deleted" if state == "deleted" else "updated")},
    )


    if not just_created and state != "deleted":
        result.updated += 1
    if fingerprint != row["state_hash"]:
        # Gated: a label changed, the text did not. Re-tokenising the body for an
        # annotation change would be pure work with no result.
        _reindex_fts(conn, mid)


def _enqueue_classification(conn, mid: int, row) -> None:
    """Put a message in the classification queue, or requeue it if its text changed.

    The scan ENQUEUES; it does not classify. Rule labels are still labels, and labels live
    in annotations.db, which this pass must never write to -- the whole reason they are in
    a separate file is that a rebuild of this one must not touch them. So the decision and
    the writing of it belong to the classifier, and all the scan owes is a row saying the
    question has not been answered yet.

    The queue key is a hash of what the model would be shown, so a flag change or a folder
    move costs nothing and a body change requeues. Every message gets a row immediately,
    because a message with no row would look exactly like one classified as nothing.
    """
    # The SAME function the classifier records its answer with. Two spellings of "what did
    # we decide about" would never agree, and the symptom is a model call on every tick.
    fingerprint = classify.content_fingerprint(
        classify.facts_from_row(row, store.attachments_of(conn, mid))
    )

    existing = conn.execute(
        "SELECT status, input_hash FROM classifications WHERE mid = ?", (mid,)
    ).fetchone()
    if existing is None:
        conn.execute(
            "INSERT INTO classifications (mid, email_id, status, enqueued_at)"
            " VALUES (?,?,'pending',?)",
            (mid, row["id"], store.utcnow()),
        )
        return
    if existing["input_hash"] and existing["input_hash"] != fingerprint:
        # The text a decision was made about is no longer the text that is there.
        conn.execute(
            "UPDATE classifications SET status = 'pending', attempts = 0,"
            " next_attempt_at = NULL, enqueued_at = ? WHERE mid = ?",
            (store.utcnow(), mid),
        )


def _reconcile_writes(conn, result: ScanResult) -> None:
    """Decide what became of writes the server accepted but the Maildir had not caught up
    with yet.

    Confirmed when the local copy now agrees. Reverted when it still does not after a
    couple of clean scans -- which is what a read-only mailbox, or a message expunged
    from under us, actually looks like from here. Neither outcome is inferred silently:
    the row records which it was, and /v1/status counts them.
    """
    if result.folders_failed:
        # A degraded scan cannot conclude that a write failed to land, for the same
        # reason it cannot conclude that a message was deleted.
        return

    for w in conn.execute(
        "SELECT * FROM pending_writes WHERE confirmed_at IS NULL AND reverted_at IS NULL"
    ).fetchall():
        files = conn.execute(
            "SELECT f.flags, fo.name AS folder FROM message_files f "
            "JOIN folders fo ON fo.id = f.folder_id "
            "WHERE f.mid = ? AND f.deleted_at IS NULL",
            (w["mid"],),
        ).fetchall()

        if w["kind"] == "move":
            landed = any(f["folder"] == w["destination"] for f in files)
        else:
            add = {f for f in (w["add_flags"] or "").split(",") if f}
            remove = {f for f in (w["remove_flags"] or "").split(",") if f}
            here = [f for f in files if f["folder"] == w["folder"]]
            landed = bool(here) and all(
                add <= set(filter(None, f["flags"].split(",")))
                and not (remove & set(filter(None, f["flags"].split(","))))
                for f in here
            )

        if landed:
            conn.execute("UPDATE pending_writes SET confirmed_at = ? WHERE id = ?",
                         (store.utcnow(), w["id"]))
            dirty_mid = w["mid"]
        elif result.scan_id - w["requested_scan"] >= store.REVERT_AFTER_SCANS:
            conn.execute("UPDATE pending_writes SET reverted_at = ? WHERE id = ?",
                         (store.utcnow(), w["id"]))
            dirty_mid = w["mid"]
        else:
            continue
        # The overlay just changed, so the message's observable state did too.
        # store.bump is a passthrough here -- scan already owns the transaction.
        store.bump(conn, dirty_mid)


def _reindex_fts(conn, mid: int) -> None:
    """Maintain the search index by hand, delete half first.

    Skipping the delete is the classic FTS5 bug where a search keeps returning a message
    whose subject changed months ago. Both halves are here, and the table is contentless
    (see store._SCHEMA) so the delete needs only the rowid rather than the values the row
    used to hold.
    """
    row = conn.execute(
        "SELECT subject, from_addr, from_name, to_json, body_text FROM messages "
        "WHERE mid = ?", (mid,),
    ).fetchone()
    if row is None:
        return
    conn.execute("DELETE FROM messages_fts WHERE rowid = ?", (mid,))
    conn.execute(
        "INSERT INTO messages_fts (rowid, subject, from_text, to_text, body)"
        " VALUES (?,?,?,?,?)",
        (mid, row["subject"], f"{row['from_name']} {row['from_addr']}",
         row["to_json"], row["body_text"]),
    )


def _folder_id(conn, name: str, rel_path: str) -> int:
    row = conn.execute("SELECT id FROM folders WHERE name = ?", (name,)).fetchone()
    if row is not None:
        return row["id"]
    conn.execute(
        "INSERT INTO folders (name, rel_path, first_seen_at) VALUES (?,?,?)",
        (name, rel_path, store.utcnow()),
    )
    return conn.execute("SELECT id FROM folders WHERE name = ?", (name,)).fetchone()[0]


def _refresh_counts(conn) -> None:
    conn.execute("""
        UPDATE folders SET
          message_count = (SELECT COUNT(*) FROM message_files f
                           WHERE f.folder_id = folders.id AND f.deleted_at IS NULL),
          unseen_count  = (SELECT COUNT(*) FROM message_files f
                           WHERE f.folder_id = folders.id AND f.deleted_at IS NULL
                             AND f.flags NOT LIKE '%seen%')
    """)
