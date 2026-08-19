# email-tracker

The one service on this box that holds IMAP credentials. It keeps a durable local copy of
the mailbox, indexes it, and serves it over HTTP so that every other service reads mail
from here and holds no credential of its own.

It is also the **record** of the mail: nothing is ever expunged, deletions upstream become
tombstones, and the index can be thrown away and rebuilt from disk at any time.

```
Hover IMAP ──mbsync (pull only)──▶ /mail/…/{cur,new}  ──scan──▶ index.db ──▶ HTTP API
     ▲                                                                          │
     └────────────── UID STORE / UID MOVE (writes) ◀───────────────────────────┘
```

## Why writes do not go through the Maildir

The obvious design — set a flag by renaming the file, let mbsync push it up — works for
seen/unseen and silently fails for everything else:

- **Archive/move diverges.** Under a pull-only config a locally-moved file has no `,U=`
  for the destination folder, so mbsync never uploads it; and `MaxPulledUid` means it
  never re-downloads it either. The message sits in Archive locally, still in INBOX in
  aerc, forever, with no error anywhere.
- **Tags cannot exist.** Maildir defines exactly six flag characters (`D F P R S T`).
  Arbitrary IMAP keywords have no on-disk encoding and mbsync does not sync them.

Making moves work through mbsync needs `Sync All` — specifically `Push New` — which after
any sync-state loss re-uploads the entire mailbox to the server as duplicates.

So mbsync is **strictly pull-only** and writes go straight to IMAP. Every destructive
mbsync setting becomes unreachable, the concurrent-rename races disappear, writes get real
errors instead of silent divergence, and this service is a **pure reader of the Maildir**.

## Layout

| module | |
|---|---|
| `parse.py` | bytes → `ParsedMessage`. Pure: no filesystem, no SQL. Never raises. |
| `maildirfs.py` | path in, bytes out. Read-only; there is a test that proves it. |
| `store.py` | schema, the cursor counter, the queries. Raw `sqlite3`. |
| `index.py` | scan and reconcile. The only writer of derived state. |
| `health.py` | is what we are serving actually current? |
| `annotate.py` | `annotations.db`: labels, entities, provenance. The one non-derived store. |
| `classify.py` | rules: `Facts` → labels. Pure, like `parse.py`. Versioned ruleset. |
| `classifier.py` | the worker, and the only place `sir` is spoken to. |
| `events.py` | the outbox, and the `Publisher` protocol a broker would implement. |
| `publish.py` | webhook delivery: allow-list, signing, retry, dead-letter. |
| `auth.py` | per-client bearer tokens, scopes and label grants, from a 0400 file. |
| `api/` | FastAPI. `app.py` owns auth and the probes; `v1.py` is the contract. |
| `cli.py` | `index · reindex · classify · reclassify · doctor · sync · serve` |

## Commands

```bash
export EMAILTRACKER_MAILDIR=/srv/mail/hover
export EMAILTRACKER_DB=/var/lib/email-tracker/index.db
export EMAILTRACKER_ACCOUNT=you@example.com

email-tracker index      # scan into the index. No server, no mbsync.
email-tracker sync       # run mbsync once, then scan. What the daemon does on its timer.
email-tracker doctor     # read-only: does the index match the disk?
email-tracker reindex --yes   # discard and rebuild. Resets every consumer's cursor.
email-tracker serve --clients /run/secrets/clients.json
```

Exit codes mean something: **0** ran and the answer is trustworthy (zero new messages is a
healthy Tuesday), **1** could not run (no maildir, wrong path, not a Maildir), **2**
degraded (at least one message could not be read or parsed). A failed read must never
contribute to "no new mail today".

## The API

Everything lives under `/v1` and needs `Authorization: Bearer <token>`. `/healthz` and
`/readyz` are unversioned and unauthenticated — they are for systemd and podman, and an
orchestrator probe should not break on an API version bump or need a credential.

```
GET  /healthz                     constant; touches nothing
GET  /readyz                      200/503; the checks map only when authenticated
GET  /v1/status                   sync, index, clients, build
GET  /v1/folders
GET  /v1/messages?since=&limit=&…  the poll, with composable filters (see below)
GET  /v1/messages/{id}            or /v1/message?id=…  (the proxy-safe twin)
GET  /v1/messages/{id}/raw        the original bytes, with ETag
GET  /v1/messages/{id}/attachments/{part}
GET  /v1/messages/{id}/annotations   labels, entities, and what decided them
PUT  /v1/messages/{id}/labels/{label}     scope: annotate
DELETE /v1/messages/{id}/labels/{label}   a soft delete; the row survives
GET  /v1/labels                   the vocabulary, with live and withdrawn counts
GET  /v1/search?q=                every filter plus date ordering; offset-paginated
GET  /v1/threads/{thread_id}
GET  /v1/events?since=            the outbox as a stream. A plain offset, not a cursor.
GET  /v1/subscriptions            per-subscriber lag, failures, dead letters
GET  /v1/annotations/runs         classification runs, verbatim
PATCH /v1/messages/{id}/flags     {"add": ["seen"], "remove": [], "folder": "INBOX"}
POST /v1/messages/{id}/move       {"to": "Archive"}
POST /v1/sync                     ask for a sync now; 202, coalesces onto a run in flight
GET  /v1/sync/runs                recent runs, verbatim

Filters on /v1/messages and /v1/search, freely combined:
  label= entity= folder= state= from= to= domain= from_domain= thread_id=
  has_attachment= after= before= undated= q=
Repeating one is OR; combining different ones is AND.
```

`serve` runs mbsync on a timer by default and syncs once at startup, so a restart does not
wait a whole interval and a broken credential is visible immediately. `--no-sync` serves a
static index without touching the network.

### Polling

```bash
curl -H "Authorization: Bearer $TOKEN" \
     "localhost:8088/v1/messages?since=$CURSOR&limit=100"
```

The guarantee is **at-least-once, compacted, ordered by learning-time**:

- Poll until `has_more` is false; you then have the current state of everything that
  changed. You may see a message twice — be idempotent, keyed on `id`.
- You will not see intermediate states. A message that changed three times appears once.
  You cannot reconstruct history from this stream.
- **Advance your cursor only after durably processing the batch.** This is the mistake
  everyone makes.
- Cursor order has nothing to do with `Date`. A 2019 message backfilled today gets
  today's highest number.
- You cannot silently miss a message. The only ways to fall behind are 409s:
  `cursor_epoch_mismatch` (the index was rebuilt) and `cursor_ahead_of_index` (index.db
  was restored from a backup). Neither is ever an empty 200.

### Writing

`PATCH /flags` and `POST /move` go straight to the mail server as `UID STORE` and
`UID MOVE`. A write either returns an error or actually happened — there is no "queued and
hopefully applied".

What it is *not* immediately is locally visible, because only mbsync brings changes back
down. Until the next sync the response overlays the change onto `flags` and reports
`flags_pending: true`; `locations[].flags` still shows what the Maildir says. Once the
sync confirms it, `flags_pending` clears. A change the mailbox never applies — a read-only
folder, a message expunged elsewhere — is marked **reverted** after a couple of clean
scans and counted in `/v1/status`, rather than quietly forgotten. Without that, the only
symptom is "my flags keep coming back".

There is no delete endpoint. Deletion is a move to Trash; expunging is your business in
your own mail client.

### An empty page is not proof of a quiet mailbox

Every list response carries a mandatory `sync` block. Read it.

| `sync.state` | meaning |
|---|---|
| `ok` | synced recently and cleanly |
| `degraded` | synced, but the scan could not read or parse everything |
| `failed` | mbsync is failing — results are whatever we already had |
| `stale` | last success is older than the threshold |
| `never_synced` | it has never worked. Not the same as "worked a while ago" |

A message that was indexed and is now gone returns **200 with `state: "deleted"`**, not
404. `404` is reserved for an id that was never seen — collapsing the two would make "that
never existed" and "it existed and you acted on it" identical.

## Deployment

The IMAP password is read from a **file**, never an environment variable (`podman inspect`
prints those and every child inherits them) and never a build arg. mbsync reads it via
`PassCmd`. Client tokens live in a 0400 `clients.json`; the service refuses to start if
anyone but the owner can read it.

```json
{"clients": [
  {"name": "job-tracker", "token": "…32+ bytes…", "scopes": ["read"]},
  {"name": "finance-service", "token": "…", "scopes": ["read"], "labels": ["receipt"],
   "deliver": {"url": "http://100.71.4.9:9310/hooks/email",
               "events": ["email.classified"],
               "secret_file": "/run/secrets/finance-webhook.key"}}
]}
```

`labels` restricts a client to messages carrying one of them — enforced in the query, not
after it, so counts and cursors reflect only what that client may see. A message outside its
view is a `404` identical to one that never existed; a `403` would confirm the message is
there, and existence is what the restriction protects. Omitting `labels` means unrestricted,
which is what every client that predates this does.

Scopes are separate from that: `read`, `annotate` (write labels — reaches nothing upstream)
and `write` (flags and moves — reaches the mail server). A classifier gets `read` and
`annotate` and therefore cannot move mail.

One token per consumer, so revocation is granular. Scopes from day one — a consumer that
only reads gets `read` only. Bind to loopback and reach it over the tailnet.

See `docs/mbsyncrc.example` for the sync configuration, including the four settings that
can destroy real mail on the server and must never be used here.

## Status

- mbsync spike against the real server — *not started; do this first*
- index + read API + auth — **done**
- the daemon owns mbsync — **done**
- raw, attachments, search, threads — **done**
- writes via `imapwrite.py` — **done** (flags and move)
- composable filters on the poll and on search — **done**
- labels and entities in `annotations.db` — **done**
- classification: rules, then the local model behind `sir` — **done**, rules untuned
- the event outbox and webhook delivery — **done**
- label-scoped client access — **done**
- container, quadlet, OpenTelemetry

Nothing above has yet seen real mail. The classification rules in particular are a first
draft: the keyword and sender-domain heuristics need a real mailbox to tune against, and
until the mbsync spike happens there is none.

## What it knows about a message

Beyond the parsed headers, bodies and attachments, each message carries reusable metadata
that any consumer can filter on rather than re-derive:

```
GET /v1/messages?label=receipt&has_attachment=true&after=2026-01-01
GET /v1/messages?domain=amazon.com
GET /v1/messages?entity=domain:github.com
```

Deliberately **not** `/finance/get-receipts`. If several unrelated services could plausibly
care about a property of an email, it belongs here; if it describes what one service wants
to *do* with the email, it belongs in that service.

Labels come from two places. Deterministic rules run at classification time and are certain
by construction — a `+receipt` plus-address, a `List-Id`, a PDF part. Anything they do not
settle goes to the box's own model through `sir`, with a strict JSON schema and a closed
label vocabulary. `sir` is **not a dependency**: a message the model has not reached is
`pending`, not unlabelled, and every read endpoint works with no inference at all.

Labels live in `annotations.db`, which `reindex` never touches. That is what keeps
`index.db` disposable — a GPU-derived label cannot be reconstructed from the Maildir, so it
does not live in the database with the rebuild button.
