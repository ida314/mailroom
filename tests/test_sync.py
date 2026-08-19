"""The sync cycle. A stand-in mbsync makes the paths that matter — the failing ones —
testable without a mail server."""

from __future__ import annotations

import json
import stat
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emailtracker import health, store, sync as sync_mod
from emailtracker.api.app import create_app
from tests.conftest import SIMPLE, deliver

TOKEN = "t" * 40


@pytest.fixture
def clients_file(tmp_path: Path) -> Path:
    p = tmp_path / "clients.json"
    p.write_text(json.dumps({"clients": [
        {"name": "cli", "token": TOKEN, "scopes": ["read", "write"]},
    ]}))
    p.chmod(0o400)
    return p


def fake_mbsync(tmp_path: Path, script: str) -> Path:
    p = tmp_path / "fake-mbsync"
    p.write_text("#!/bin/sh\n" + script)
    p.chmod(p.stat().st_mode | stat.S_IEXEC)
    return p


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "index.db"


@pytest.fixture
def db(db_path: Path):
    """A reader for assertions. The Syncer opens its own writer, in its own thread."""
    store.connect(db_path).close()
    return store.reader(db_path)


def syncer(db_path: Path, maildir, binary: Path, **kw) -> sync_mod.Syncer:
    return sync_mod.Syncer(db_path, maildir, mbsync_bin=str(binary),
                           account="dylan@dodds.org", **kw)


def test_a_successful_run_scans_what_mbsync_delivered(db, db_path, maildir, tmp_path):
    target = maildir / "cur" / "new,U=1:2,"
    binary = fake_mbsync(tmp_path, f"cat > '{target}' <<'EOF'\n"
                         + SIMPLE.decode() + "EOF\nexit 0\n")
    out = syncer(db_path, maildir, binary).run_once("test")

    assert out.ok
    assert out.created == 1
    assert store.message_by_id(db, "abc123@example.com") is not None
    assert health.sync_state(db).state == health.OK


def test_a_failing_mbsync_does_not_scan(db, db_path, maildir, tmp_path):
    """mbsync may have stopped partway through a folder, and scanning a half-written store
    is exactly how a healthy message comes to look like a vanished one."""
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    binary = fake_mbsync(tmp_path, "echo 'IMAP command AUTHENTICATE failed' >&2\nexit 1\n")
    out = syncer(db_path, maildir, binary).run_once("test")

    assert out.outcome == "mbsync_failed"
    assert out.mbsync_exit == 1
    # The file was sitting there the whole time and is still not indexed.
    assert store.message_by_id(db, "abc123@example.com") is None


def test_a_failing_sync_is_visible_as_failed_not_as_an_empty_mailbox(db, db_path, maildir, tmp_path):
    binary = fake_mbsync(tmp_path, "echo boom >&2\nexit 1\n")
    syncer(db_path, maildir, binary).run_once("test")

    state = health.sync_state(db)
    assert state.state == health.FAILED
    assert state.consecutive_failures == 1
    assert health.warnings_for(state)[0]["code"] == "sync_failing"


def test_a_run_that_never_succeeded_is_not_reported_as_merely_stale(db, db_path, maildir, tmp_path):
    """`last_success_at` is NULL both for a cold start and for a service that has been
    broken for a week. A comparison on it alone cannot tell them apart."""
    binary = fake_mbsync(tmp_path, "exit 1\n")
    s = syncer(db_path, maildir, binary)
    s.run_once("test")
    s.run_once("test")

    state = health.sync_state(db)
    assert state.state == health.FAILED
    assert state.last_success_at is None
    assert state.consecutive_failures == 2


def test_a_hanging_mbsync_is_killed_and_recorded_as_a_timeout(db, db_path, maildir, tmp_path):
    binary = fake_mbsync(tmp_path, "sleep 30\n")
    out = syncer(db_path, maildir, binary, timeout=1).run_once("test")

    assert out.outcome == "timeout"
    assert health.sync_state(db).state == health.FAILED


def test_a_missing_binary_is_a_run_outcome_not_a_crash(db, db_path, maildir, tmp_path):
    s = sync_mod.Syncer(db_path, maildir, mbsync_bin=str(tmp_path / "nope"))
    out = s.run_once("test")
    assert out.outcome == "mbsync_failed"


def test_an_unmounted_maildir_refuses_before_running_anything(db, db_path, tmp_path):
    binary = fake_mbsync(tmp_path, "echo SHOULD NOT RUN > '%s'\nexit 0\n"
                         % (tmp_path / "ran"))
    out = sync_mod.Syncer(db_path, tmp_path / "gone",
                          mbsync_bin=str(binary)).run_once("test")

    assert out.outcome == "cannot_run"
    assert not (tmp_path / "ran").exists()


def test_an_empty_store_with_a_populated_index_halts_instead_of_syncing(db, db_path, maildir, tmp_path):
    """The volume did not mount, or something removed the mail. Running mbsync now is how
    a local absence becomes a remote deletion under the wrong Remove setting, and scanning
    it is how every consumer gets told their mail is gone."""
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    marker = tmp_path / "ran"
    binary = fake_mbsync(tmp_path, f"touch '{marker}'\nexit 0\n")
    s = syncer(db_path, maildir, binary)
    assert s.run_once("test").ok
    marker.unlink()

    for f in (maildir / "cur").iterdir():
        f.unlink()
    out = s.run_once("test")

    assert out.outcome == "cannot_run"
    assert "refusing" in out.error
    assert not marker.exists()
    assert store.message_by_id(db, "abc123@example.com")["state"] == "present"


def test_the_password_never_reaches_the_stored_error(db, db_path, maildir, tmp_path):
    """A password in a database row is a password on disk in a second place."""
    secret = "hunter2-correct-horse"
    pw = tmp_path / "imap-password"
    pw.write_text(secret + "\n")
    binary = fake_mbsync(
        tmp_path,
        f"echo 'cannot connect to imaps://you%40example.com:{secret}@mail.example.com' >&2\n"
        "exit 1\n",
    )
    out = syncer(db_path, maildir, binary, password_file=pw).run_once("test")

    assert out.outcome == "mbsync_failed"
    stored = db.execute("SELECT mbsync_error FROM sync_runs").fetchone()["mbsync_error"]
    assert secret not in stored
    assert secret not in out.error
    assert "redacted" in stored


def test_scrub_removes_credential_shapes_it_has_not_seen():
    assert "s3cret" not in sync_mod.scrub("imaps://u:s3cret@host")
    assert "s3cret" not in sync_mod.scrub("Password: s3cret")
    assert "s3cret" not in sync_mod.scrub("anything s3cret anything", secret="s3cret")
    assert sync_mod.scrub("ordinary text") == "ordinary text"


def test_a_sync_requested_while_one_is_running_coalesces(db, db_path, maildir, tmp_path):
    """Two consumers noticing staleness at the same moment should not produce two syncs,
    and mbsync cannot usefully run twice at once anyway."""
    binary = fake_mbsync(tmp_path, "exit 0\n")
    s = syncer(db_path, maildir, binary)
    s._running_id = 42
    run_id, started = s.request()
    assert (run_id, started) == (42, False)

    s._running_id = None
    run_id, started = s.request()
    assert started is True


def _await_run(conn, *, outcome: str = "ok", timeout: float = 10.0):
    """Wait for a sync run to land. Polls rather than sleeping a fixed amount, so the test
    is neither flaky on a slow machine nor slow on a fast one."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        row = conn.execute(
            "SELECT * FROM sync_runs WHERE outcome = ? ORDER BY id DESC LIMIT 1",
            (outcome,),
        ).fetchone()
        if row is not None:
            return row
        time.sleep(0.02)
    raise AssertionError(f"no sync run with outcome {outcome!r} within {timeout}s")


def test_the_running_service_syncs_on_startup_and_serves_what_arrived(
    db, db_path, maildir, tmp_path, clients_file
):
    """The whole daemon, through the real lifespan: mbsync runs, the scan picks up what it
    delivered, and a consumer polling the API sees it."""
    target = maildir / "cur" / "delivered,U=1:2,"
    binary = fake_mbsync(tmp_path, f"cat > '{target}' <<'EOF'\n"
                         + SIMPLE.decode() + "EOF\nexit 0\n")

    app = create_app(db_path=db_path, maildir=maildir, clients_file=clients_file,
                     run_sync=True, sync_interval=3600)
    app.state.syncer.mbsync_bin = str(binary)
    app.state.syncer.account = "dylan@dodds.org"

    with TestClient(app) as client:
        client.headers["Authorization"] = f"Bearer {TOKEN}"
        _await_run(db)
        body = client.get("/v1/messages").json()

    assert [m["subject"] for m in body["messages"]] == ["Your application"]
    # And now that a sync has actually succeeded, the block says so.
    assert body["sync"]["state"] == "ok"
    assert body["warnings"] == []


def test_a_service_whose_sync_is_failing_still_serves_and_says_so(
    db, db_path, maildir, tmp_path, clients_file
):
    """The mailbox is not being refreshed, but what was already indexed is still the best
    answer available — and the response must not let that pass as current."""
    deliver(maildir, SIMPLE, uniq="old,U=1", flags="S")
    good = fake_mbsync(tmp_path, "exit 0\n")
    app = create_app(db_path=db_path, maildir=maildir, clients_file=clients_file,
                     run_sync=True, sync_interval=3600)
    app.state.syncer.mbsync_bin = str(good)
    app.state.syncer.account = "dylan@dodds.org"

    with TestClient(app) as client:
        client.headers["Authorization"] = f"Bearer {TOKEN}"
        _await_run(db)
        assert client.get("/readyz").status_code == 200

        # Now the server goes away.
        app.state.syncer.mbsync_bin = str(fake_mbsync(tmp_path, "echo nope >&2\nexit 1\n"))
        app.state.syncer.run_once("test")

        body = client.get("/v1/messages").json()
        assert [m["subject"] for m in body["messages"]] == ["Your application"]
        assert body["sync"]["state"] == "failed"
        assert body["warnings"][0]["code"] == "sync_failing"


def test_a_sync_can_be_requested_over_http_and_delivers_new_mail(
    db, db_path, maildir, tmp_path, clients_file
):
    # Each run "delivers" one more message, the way a real sync would.
    counter = tmp_path / "n"
    binary = fake_mbsync(tmp_path, f"""
N=$(cat '{counter}' 2>/dev/null || echo 0)
N=$((N+1))
echo $N > '{counter}'
{{
  echo "Message-ID: <msg$N@example.com>"
  echo "From: Sender <s@acme.com>"
  echo "To: dylan@dodds.org"
  echo "Subject: Message number $N"
  echo "Date: Mon, 17 Aug 2026 09:12:44 -0400"
  echo ""
  echo "Body $N."
}} > '{maildir}/cur/m$N,U=$N:2,'
exit 0
""")
    app = create_app(db_path=db_path, maildir=maildir, clients_file=clients_file,
                     run_sync=True, sync_interval=3600)
    app.state.syncer.mbsync_bin = str(binary)
    app.state.syncer.account = "dylan@dodds.org"

    with TestClient(app) as client:
        client.headers["Authorization"] = f"Bearer {TOKEN}"
        _await_run(db)
        first = client.get("/v1/messages").json()
        assert [m["subject"] for m in first["messages"]] == ["Message number 1"]

        r = client.post("/v1/sync")
        assert r.status_code == 202
        assert r.json()["started"] is True

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            page = client.get("/v1/messages",
                              params={"since": first["next_cursor"]}).json()
            if page["messages"]:
                break
            time.sleep(0.02)

    assert [m["subject"] for m in page["messages"]] == ["Message number 2"]
    assert page["messages"][0]["change_kind"] == "created"
