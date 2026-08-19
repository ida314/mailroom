# Reading mail from email-tracker

For services that want mail and should not hold an IMAP credential. Written against
`job-tracker` as the first consumer, but nothing here is specific to it.

**No code in this document belongs in email-tracker.** It goes in the consumer.

## The shape

```python
GET /v1/messages?since=<cursor>&limit=100&include_body=true
Authorization: Bearer <your token>
```

> **`include_body` on this endpoint did not exist until recently.** It was documented here
> from the first version and silently ignored by the service — FastAPI drops an unknown
> query parameter without comment, so a consumer following this page got summaries with no
> `body_text` and no way to tell that from an empty message. It works now, and it defaults
> to `false`.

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


## Filtering

`/v1/messages` takes composable filters. They narrow the stream; they never reorder it,
which is why they are safe to combine with a cursor.

| parameter | repeatable | meaning |
|---|---|---|
| `folder` | yes (OR) | in any of these folders, *including* ones it has left |
| `state` | no | `all` \| `present` \| `deleted` |
| `label` | yes (OR) | carries any of these labels, *including* ones withdrawn |
| `entity` | yes (OR) | `type:value`, e.g. `domain:amazon.com` |
| `from`, `to` | yes (OR) | exact address match |
| `domain` | yes (OR) | any address on the message is at this domain |
| `from_domain` | yes (OR) | the *sender* is at this domain |
| `thread_id` | yes (OR) | |
| `has_attachment` | no | stricter than the `has_attachments` field — see below |
| `after`, `before` | no | ISO day, ISO datetime, or epoch seconds |
| `undated` | no | `include` (default) \| `exclude` \| `only` |
| `q` | no | FTS5 over subject, addresses and body |

**Repeating one parameter is OR; combining different ones is AND.** `?label=receipt&label=invoice`
is "either"; `?label=receipt&domain=amazon.com` is "both".

**Undated mail is included by default.** A message whose `Date` header could not be parsed
has `sent_ts: null`, and `sent_ts >= X` is null for it — so a naive date filter would drop
exactly the mail most worth catching. `after`/`before` keep it; say `undated=exclude` if you
genuinely want it gone. (The older `since_date`/`until_date` on `/v1/search` do drop it.
They are kept unchanged because changing what an existing query means would be a `/v2`
change.)

**`has_attachment=true` is narrower than the `has_attachments` field.** The field counts
every MIME part that is not the body, which includes the tracking pixel in most HTML
newsletters. The filter requires a real attachment disposition or a filename with no
content-id.

**Three things `q` cannot promise.** `folder=` and `label=` deliver a message that *stops*
matching, because a departure leaves a tombstone behind. There is no tombstone for "used to
match this text", so a message whose bytes change under a stable Message-ID can leave a
`q=`-filtered stream silently. Use `q=` to narrow, not to subscribe.

**`/v1/search` takes every filter above plus date ordering**, offset-paginated. `q` is
optional there, so it answers "everything matching these filters, newest first" — the
question a cursor stream deliberately cannot answer.

## Labels

Labels are the reusable half of what this service knows: `receipt`, `newsletter`,
`automated`, `has-pdf`. They come from deterministic rules where the evidence is a fact
(a `+receipt` plus-address, a `List-Id`, a PDF attachment) and from a local model where it
is a judgement. Confidence and provenance travel with each one.

Three fields on every message, and the distinction between two of them matters:

- `labels` — live label names. **`null` means the label store could not be read**, `[]`
  means the message genuinely carries none. Do not collapse them.
- `annotations` — every label including withdrawn ones, with `source`, `confidence`,
  `origin` and `removed_at`.
- `classification` context lives on `/v1/status`.

**A label filter never returns an empty page for a missing label store.** It returns
`503 annotations_unavailable`. An empty page there would assert "there are no receipts",
which is a claim about the mailbox rather than about a file that would not open.

**Check the classification warnings before trusting an empty label page.** Same rule as
`sync.state`, one layer up:

```python
page = get("/v1/messages", params={"label": "receipt", "since": cursor})
codes = {w["code"] for w in page["warnings"]}
if "classification_backlog" in codes or "classification_failing" in codes:
    # Messages are waiting to be classified. This is not "no receipts".
    ...
```

**A label change moves the message in the cursor stream**, so polling finds it. A message
that loses a label is redelivered too, still matching `?label=`, with the label absent from
`labels` and present in `annotations` with `removed_at` set — the same shape as a folder it
has left.

## Events

Polling is still the guaranteed path. Webhooks are an optimisation on top of it.

`GET /v1/events?since=<offset>` is the log as a stream. **`since` here is a plain integer
offset, not a cursor token, and it is a different sequence from the message cursor.** The
event log is append-only and never renumbered, so it needs no epoch — but do not feed one
sequence to the other.

Three types: `email.received`, `email.updated`, `email.classified`. A deletion is
`email.updated` carrying `state: "deleted"`, matching the rule that a tombstone is a 200
rather than a 404.

To be pushed instead, add a `deliver` block to your entry in `clients.json`:

```json
{"name": "finance-service", "token": "…", "scopes": ["read"], "labels": ["receipt"],
 "deliver": {"url": "http://100.71.4.9:9310/hooks/email",
             "events": ["email.classified"],
             "secret_file": "/run/secrets/finance-webhook.key",
             "from": "now"}}
```

Each event is one POST. Verify it:

```python
ts = request.headers["X-EmailTracker-Timestamp"]
expected = "v1=" + hmac.new(secret, f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()
if not hmac.compare_digest(request.headers["X-EmailTracker-Signature"], expected):
    return 401
if abs(time.time() - int(ts)) > 300:
    return 401                      # the timestamp is inside the signature for this reason
```

**The payload is a notification, not the message.** It carries `event`, `event_id`,
`occurred_at`, `email_id`, `cursor_seq`, `state`, `change_kind` and `labels` — no subject,
no addresses, no body. Fetch `/v1/messages/{id}` with your own token if you want content;
that also means a webhook can never hand you something the read path would have refused.

**Delivery is at-least-once, and `event_id` is derived** from the change rather than random,
so the same change hashes the same way every time it is sent — including when you also see
it through the poll. Dedupe on it. Answer 2xx only after you have durably handled the
event; a non-2xx means it is sent again, which is the intended behaviour and not a bug.

A permanent failure (any 4xx, or a redirect — which is never followed) dead-letters that one
event and moves on, rather than blocking everything behind it. `GET /v1/subscriptions` shows
your `lag`, `consecutive_failures` and `dead_letters`.

## Scoped access

A client may be restricted to labels:

```json
{"name": "finance-service", "token": "…", "scopes": ["read"], "labels": ["receipt"]}
```

Omit `labels` and the client sees everything, which is what every existing client does.

For a restricted client:

- Every endpoint is filtered in the query, not afterwards — counts, `has_more` and the
  cursor stream all reflect only what you may see.
- **A message outside your view is a `404`, byte-identical to one that never existed.** A
  403 would confirm it is there, and existence is what the restriction protects.
- Asking for a label outside your grant is `403 label_not_permitted`, listing what you do
  hold. That is not an empty page, because an empty page would be a false statement.
- Your cursor still advances past messages you were denied, so it never stalls.
- **You will usually receive `email.classified` for a message and never `email.received`** —
  at the moment it arrived, nobody yet knew whether it matched your labels.
- One thing this does *not* hide: the size of the jumps in your cursor lets you infer the
  *rate* of mail you cannot see. Closing that needs a per-client cursor space, which is not
  worth its failure modes at this scale.

Scopes are separate from label grants: `read`, `annotate` (write labels — touches nothing
upstream), and `write` (flags and moves — reaches the mail server). A classifier gets
`["read", "annotate"]` and cannot move mail.
