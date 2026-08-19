# Reading mail from email-tracker

For services that want mail and should not hold an IMAP credential. Written against
`job-tracker` as the first consumer, but nothing here is specific to it.

**No code in this document belongs in email-tracker.** It goes in the consumer.

## The shape

```python
GET /v1/messages?since=<cursor>&limit=100&include_body=true
Authorization: Bearer <your token>
```

You keep a cursor in your own database, hand it back next time, and process what comes.
That is the whole protocol.

## The five rules

**1. Advance your cursor only after you have durably processed the batch.**
This is the mistake everyone makes. If you save the cursor first and then crash, those
messages are gone as far as you are concerned — email-tracker considers them delivered.

**2. Be idempotent, keyed on `id`.** Delivery is at-least-once. You will occasionally see
a message twice: after a retry, after any change to it, after an epoch reset. job-tracker
already has the right shape — `mail_candidates` has `message_id` as its primary key and
`record_mail_candidate` is an `INSERT OR IGNORE`, so a repeat is free.

**3. Handle the two 409s.** They are the only ways to fall behind, and both are loud
precisely so they are not silent:

| code | what happened | what to do |
|---|---|---|
| `cursor_epoch_mismatch` | the index was rebuilt | discard your cursor, start from the beginning |
| `cursor_ahead_of_index` | `index.db` was restored from a backup | same |

Both are safe to recover from automatically, because rule 2 makes a full replay harmless.

**4. Read `sync.state` before you trust an empty page.** Every response carries it.

```python
page = get("/v1/messages", since=cursor)
if page["sync"]["state"] not in ("ok", "degraded"):
    # The mailbox is not being refreshed. This is not "no new mail".
    ...
```

`ok` and `degraded` mean the answer is current enough to act on. `failed`, `stale` and
`never_synced` mean it is not, and `[]` means nothing at all.

**5. Ignore fields you do not recognise.** `/v1` only ever gains fields. Anything that
removes one or changes its meaning becomes `/v2`, served alongside until you have moved.

## Replacing a Maildir reader

job-tracker's `jobtracker/maildir.py` is 79 lines that turn a path into an iterator of
`{raw bytes | error}`. The API replaces exactly that, and one layer higher: messages come
back already parsed, so `mail.parse()` has nothing left to do.

What `jobtracker/mail.Message` needs, and where it now comes from:

| `Message` field | response field |
|---|---|
| `message_id` | `id` |
| `from_addr` | `from.addr` (already lowercased) |
| `from_name` | `from.name` |
| `subject` | `subject` |
| `sent_at` | `sent_at` — still the raw header, still not sortable |
| `sent_on` | `sent_on` |
| `body` | `body_text` with `include_body=true` (truncate to your own `MAX_MAIL_CHARS`) |
| `urls` | regex the body as before; the API does not extract them |

The narrowing (`build_index`, `narrow`) does not move. It matches against rows in
`applications`, which email-tracker cannot see and should not — that is the property
`docs/mail.md` calls load-bearing: *a message can never be a candidate for a company you
never applied to*. Keep it where the data is.

Two fields worth using that the Maildir never offered:

- **`is_own_outbound`** — true when the sender is your own address. `Sent` is synced, so
  without checking this a narrower will happily propose an application stage from a
  message you wrote yourself.
- **`change_kind`** — `created`, `updated` or `deleted`. A message whose only change was a
  flag does not need re-narrowing.

## Keeping the exit codes

`jobtracker mail` documents 0 scanned / 1 cannot run / 2 degraded. Nothing about that has
to change:

```python
if response.status_code in (401, 403) or connection_failed:
    return EXIT_CANNOT_RUN          # 1
if page["sync"]["state"] not in ("ok", "degraded"):
    return EXIT_DEGRADED            # 2 — do not report this as "no new mail"
```

## A minimal consumer

```python
cursor = load_cursor()               # your DB, not ours
while True:
    r = get("/v1/messages", params={"since": cursor, "include_body": "true"})

    if r.status_code == 409 and r.json()["error"]["code"] in (
        "cursor_epoch_mismatch", "cursor_ahead_of_index"
    ):
        cursor = None                # rule 3; rule 2 makes the replay harmless
        continue
    r.raise_for_status()
    page = r.json()

    for m in page["messages"]:
        if m["state"] == "deleted":
            continue                 # a tombstone. Stop proposing it; keep your row.
        ingest(m)                    # INSERT OR IGNORE on m["id"]

    commit()                         # rule 1: durable BEFORE the cursor moves
    cursor = page["next_cursor"]
    save_cursor(cursor)

    if not page["has_more"]:
        break
```

## Things that will surprise you

- **Cursor order has nothing to do with `Date`.** It is the order email-tracker *learned*
  things. A 2019 message that mbsync backfills today arrives at today's position. Never
  filter or sort a cursor stream by date.
- **You see current state, not history.** A message that changed three times appears once,
  at its latest position. You cannot build an audit log on this stream.
- **A deleted message is `200` with `state: "deleted"`, not `404`.** `404` means the id was
  never seen at all. Do not delete your own row on a tombstone — it means "stop proposing
  this", not "this never happened".
- **`sent_ts` can be null.** The Date header was unparseable. The message is served anyway
  and sorts last; dropping it would lose exactly the mail you most wanted to catch.
- **`flags` may be ahead of the mailbox.** If `flags_pending` is true, someone set a flag
  that the mail server accepted but this copy has not pulled back down yet.
