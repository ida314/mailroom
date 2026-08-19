"""Command line. One argparse parser, one `cmd_*(args) -> int` per subcommand.

Exit codes carry meaning, the same three job-tracker uses, because the distinction is the
point of this service:

    0  it ran and the answer is trustworthy. Zero new messages is a healthy Tuesday.
    1  it could not run: no maildir configured, the path is missing, it is not a Maildir.
    2  degraded: at least one message could not be read or parsed. A failed read must
       never contribute to "no new mail today".
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Optional

from . import (__version__, classifier, classify, config, health, index,
               maildirfs as md, store, sync as sync_mod)

EXIT_OK = 0
EXIT_CANNOT_RUN = 1
EXIT_DEGRADED = 2


def _maildir(args) -> Optional[Path]:
    return Path(args.maildir).expanduser() if args.maildir else config.MAILDIR


def _require_maildir(args) -> Optional[Path]:
    path = _maildir(args)
    if path is None:
        print("no maildir configured; set EMAILTRACKER_MAILDIR or pass --maildir",
              file=sys.stderr)
        return None
    if not md.is_maildir(path):
        # Not "0 messages". An unmounted volume and an empty inbox are different facts.
        print(f"not a Maildir: {path}", file=sys.stderr)
        return None
    return path


def cmd_index(args) -> int:
    """Scan the Maildir into the index. No server, no mbsync."""
    path = _require_maildir(args)
    if path is None:
        return EXIT_CANNOT_RUN

    conn = store.connect(Path(args.db) if args.db else config.DB_PATH)
    result = index.scan(conn, path, account=args.account or config.ACCOUNT_ADDRESS)

    print(f"{result.files_seen} file(s) · {result.created} new · "
          f"{result.updated} changed · {result.deleted} tombstoned")
    if result.read_errors or result.parse_failures:
        print(f"  {result.read_errors} unreadable · "
              f"{result.parse_failures} unparseable", file=sys.stderr)
    for folder in result.folders_failed:
        print(f"  folder did not scan cleanly, deletions not swept: {folder}",
              file=sys.stderr)
    for folder in result.sweep_halted:
        print(f"  bulk disappearance in {folder}; refusing to tombstone. "
              f"Investigate, then run `email-tracker doctor`.", file=sys.stderr)

    if result.folders_failed:
        return EXIT_CANNOT_RUN
    return EXIT_DEGRADED if result.degraded else EXIT_OK


def cmd_reindex(args) -> int:
    """Throw the index away and rebuild it from the Maildir.

    Re-mints the epoch, so every consumer gets a 409 and restarts from the beginning.
    That is the honest outcome and it is why there is no `--preserve-cursors`: keeping the
    old numbers over renumbered rows would be a way to lie to consumers silently.
    """
    path = _require_maildir(args)
    if path is None:
        return EXIT_CANNOT_RUN

    db_path = Path(args.db) if args.db else config.DB_PATH
    conn = store.connect(db_path)
    count = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    if not args.yes:
        print(f"would discard {count} indexed message(s) and reset every consumer's "
              f"cursor.\nRe-run with --yes.", file=sys.stderr)
        return EXIT_CANNOT_RUN

    conn.execute("BEGIN IMMEDIATE")
    # events and subscriber offsets go too: the epoch is re-minted below, so every
    # consumer resyncs anyway, and a delivery buffer for a cursor space that no
    # longer exists is worse than none.
    for table in ("attachments", "message_addresses", "classifications", "events",
                  "subscriptions", "dead_letters", "message_files", "messages_fts",
                  "messages", "folders"):
        conn.execute(f"DELETE FROM {table}")
    store.meta_set(conn, "cursor_seq", "0")
    store.meta_set(conn, "scan_id", "0")
    # annotations.db is NOT touched -- it is a record, not a cache. But every projection of
    # it in here just went away with the rows, so the watermark has to go back to zero or
    # the next scan would trust it against annotations it has not actually folded.
    store.meta_set(conn, "annotation_log_seen", "0")
    store.meta_set(conn, "annotations_epoch", "")
    epoch = store.new_epoch(conn)
    conn.execute("COMMIT")

    print(f"index cleared · new epoch {epoch}")
    return cmd_index(args)


def cmd_classify(args) -> int:
    """Run the classifier over the queue once, or until it is empty.

    `sir` not being reachable is not a failure of this command. Messages it could not reach
    stay pending and are reported as such -- exit 2, degraded, the same code `doctor` uses
    for "serving, but not everything worked".
    """
    db_path = Path(args.db) if args.db else config.DB_PATH
    ann_path = Path(args.annotations) if args.annotations else config.ANNOTATIONS_PATH

    labeller = None
    if not args.rules_only and config.CLASSIFY_ENABLED:
        labeller = classifier.SirLabeller()

    worker = classifier.Classifier(db_path, ann_path, labeller=labeller,
                                   batch=args.limit or 0)
    totals = classifier.CycleResult()
    rounds = 1 if args.once else 100
    for _ in range(rounds):
        result = worker.run_once()
        if not result.considered:
            break
        for attr in ("considered", "settled", "classified", "failed", "skipped", "changed"):
            setattr(totals, attr, getattr(totals, attr) + getattr(result, attr))
        totals.errors.extend(result.errors)

    conn = store.reader(db_path)
    stats = classifier.queue_stats(conn)
    print(f"considered {totals.considered} · settled {totals.settled} · "
          f"classified {totals.classified} · failed {totals.failed} · "
          f"changed {totals.changed}")
    print(f"queue: pending {stats['pending']} · failed {stats['failed']} · "
          f"rules_only {stats['rules_only']}")
    if labeller is not None:
        labeller.close()
    return EXIT_DEGRADED if (totals.failed or stats["failed"]) else EXIT_OK


def cmd_reclassify(args) -> int:
    """Put messages back in the queue so they are decided again.

    Requires --yes for the same reason `reindex` does. A prompt or ruleset change can put
    tens of thousands of messages through a GPU that other services share, and that should
    cost a keystroke rather than happening because a constant moved.
    """
    db_path = Path(args.db) if args.db else config.DB_PATH
    conn = store.connect(db_path)

    where, params = "1", []
    if args.stale:
        where, params = "ruleset_version != ?", [classify.RULESET_VERSION]

    count = conn.execute(
        f"SELECT COUNT(*) FROM classifications WHERE {where}", params
    ).fetchone()[0]
    if not args.yes:
        print(f"would requeue {count} message(s) for classification.\nRe-run with --yes.",
              file=sys.stderr)
        return EXIT_CANNOT_RUN

    with store.writing(conn):
        conn.execute(
            f"UPDATE classifications SET status = 'pending', attempts = 0,"
            f" next_attempt_at = NULL, enqueued_at = ? WHERE {where}",
            (store.utcnow(), *params),
        )
    print(f"requeued {count} message(s)")
    return EXIT_OK


def cmd_doctor(args) -> int:
    """Read-only. Does every indexed file still exist, and is every file indexed?"""
    path = _require_maildir(args)
    if path is None:
        return EXIT_CANNOT_RUN

    conn = store.connect(Path(args.db) if args.db else config.DB_PATH)
    on_disk: set[tuple[str, str]] = set()
    for name, folder_path in md.discover_folders(path):
        for f in md.scan_folder(folder_path, name):
            on_disk.add((name, f.uniq))

    indexed = {
        (r["folder"], r["uniq"])
        for r in conn.execute(
            "SELECT fo.name AS folder, f.uniq FROM message_files f "
            "JOIN folders fo ON fo.id = f.folder_id WHERE f.deleted_at IS NULL"
        )
    }

    missing = indexed - on_disk
    unindexed = on_disk - indexed
    print(f"{len(on_disk)} file(s) on disk · {len(indexed)} indexed")
    if missing:
        print(f"  {len(missing)} indexed file(s) no longer on disk", file=sys.stderr)
    if unindexed:
        print(f"  {len(unindexed)} file(s) on disk not in the index; run "
              f"`email-tracker index`", file=sys.stderr)

    state = health.sync_state(conn)
    print(f"sync: {state.state}"
          + (f" · {state.age_seconds}s since last success"
             if state.age_seconds is not None else ""))
    return EXIT_DEGRADED if (missing or unindexed) else EXIT_OK


def cmd_sync(args) -> int:
    """Run mbsync once, then scan. What the daemon does on its timer."""
    db_path = Path(args.db) if args.db else config.DB_PATH
    syncer = sync_mod.Syncer(db_path, _maildir(args), account=args.account)
    outcome = syncer.run_once(trigger="cli")

    print(f"run {outcome.run_id}: {outcome.outcome}"
          + (f" (mbsync exit {outcome.mbsync_exit})"
             if outcome.mbsync_exit not in (None, 0) else ""))
    if outcome.ok:
        print(f"  {outcome.created} new · {outcome.updated} changed · "
              f"{outcome.deleted} tombstoned")
        return EXIT_OK
    if outcome.error:
        print(f"  {outcome.error}", file=sys.stderr)
    return EXIT_CANNOT_RUN if outcome.outcome == "cannot_run" else EXIT_DEGRADED


def cmd_serve(args) -> int:
    import uvicorn

    from .api.app import create_app

    app = create_app(
        db_path=Path(args.db) if args.db else None,
        maildir=_maildir(args),
        clients_file=Path(args.clients) if args.clients else None,
        run_sync=not args.no_sync,
        sync_interval=args.interval,
        allow_writes=not args.read_only,
    )
    uvicorn.run(app, host=args.host or config.HOST, port=args.port or config.PORT,
                access_log=False)  # access logs would record /v1/search?q=
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="email-tracker", description=__doc__)
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument("--db", help="index.db path")
    parser.add_argument("--maildir", help="Maildir root")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("index", help="scan the Maildir into the index")
    p.add_argument("--account", help="this account's address, for is_own_outbound")
    p.set_defaults(func=cmd_index)

    p = sub.add_parser("reindex", help="discard the index and rebuild it")
    p.add_argument("--account")
    p.add_argument("--yes", action="store_true")
    p.set_defaults(func=cmd_reindex)

    p = sub.add_parser("classify", help="decide what queued messages are")
    p.add_argument("--once", action="store_true",
                   help="one batch and stop, rather than draining the queue")
    p.add_argument("--rules-only", action="store_true",
                   help="skip the model even if one is configured")
    p.add_argument("--limit", type=int, default=0, help="messages per batch")
    p.add_argument("--annotations", help="path to annotations.db")
    p.set_defaults(func=cmd_classify)

    p = sub.add_parser("reclassify", help="put messages back in the classification queue")
    p.add_argument("--stale", action="store_true",
                   help="only those decided by an older ruleset")
    p.add_argument("--yes", action="store_true")
    p.add_argument("--annotations", help="path to annotations.db")
    p.set_defaults(func=cmd_reclassify)

    p = sub.add_parser("doctor", help="check the index against the Maildir. Read-only.")
    p.set_defaults(func=cmd_doctor)

    p = sub.add_parser("sync", help="run mbsync once, then scan")
    p.add_argument("--account", default="")
    p.set_defaults(func=cmd_sync)

    p = sub.add_parser("serve", help="run the HTTP API")
    p.add_argument("--host")
    p.add_argument("--port", type=int)
    p.add_argument("--clients", help="path to clients.json")
    p.add_argument("--interval", type=int, help="seconds between syncs")
    p.add_argument("--no-sync", action="store_true",
                   help="serve the index without running mbsync")
    p.add_argument("--read-only", action="store_true",
                   help="serve without IMAP write credentials")
    p.set_defaults(func=cmd_serve)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
