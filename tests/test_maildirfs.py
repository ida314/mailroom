"""The invariant this module exists to hold: reading a mailbox changes nothing in it."""

from __future__ import annotations

import ast
import inspect
import textwrap
from pathlib import Path

import pytest

from emailtracker import maildirfs as md
from tests.conftest import SIMPLE, deliver, snapshot


def _code_only(source: str) -> str:
    """Executable source only, with comments and docstrings removed.

    The prose in this module names the very calls it promises not to make, and a naive
    substring check would fail on the explanation rather than on the code. Round-tripping
    through the AST drops both, so what is left is only what actually runs.
    """
    tree = ast.parse(textwrap.dedent(source))
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Module, ast.ClassDef,
                                 ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        body = node.body
        if (body and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)):
            node.body = body[1:] or [ast.Pass()]
    return ast.unparse(ast.fix_missing_locations(tree))


def test_a_missing_or_typoed_path_is_not_a_maildir_and_creates_nothing(tmp_path: Path):
    """`mailbox.Maildir`'s `create` argument defaults to True, so the obvious way to write
    this module would silently manufacture directories inside — or beside — a real mail
    store on one typo'd env var. Nothing here constructs it at all."""
    ghost = tmp_path / "not" / "there"
    assert md.is_maildir(ghost) is False
    assert md.is_maildir(None) is False
    # Scanning it raises rather than returning an empty list: "there is nothing here" and
    # "there is no here" are different answers, and only one of them means no mail.
    with pytest.raises(OSError):
        list(md.scan_folder(ghost, "INBOX"))
    assert not ghost.exists()


def test_nothing_in_this_module_can_write(maildir: Path):
    """Checked twice, as job-tracker does for the same rule: once against the source
    text, once against a byte-for-byte snapshot of the directory."""
    source = _code_only(inspect.getsource(md))
    for forbidden in ("mailbox.Maildir", "open(", ".write", ".mkdir", "os.rename",
                      "os.link", "os.unlink", "shutil"):
        assert forbidden not in source, forbidden

    deliver(maildir, SIMPLE, uniq="1755436401.M1P1.host,U=1,S=200", flags="S")
    deliver(maildir / "Archive", SIMPLE, uniq="1755436402.M2P1.host,U=2,S=200")
    before = snapshot(maildir)
    for name, path in md.discover_folders(maildir):
        for f in md.scan_folder(path, name):
            md.read(f)
    assert snapshot(maildir) == before


def test_folders_are_discovered_under_both_mbsync_layouts(tmp_path: Path):
    """`SubFolders Verbatim` gives plain subdirectories; Maildir++ gives dotted ones. M0
    decides which Hover produces, and this module should not have to be told."""
    root = tmp_path / "mail"
    for sub in ("cur", "new", "tmp"):
        (root / sub).mkdir(parents=True)
        (root / "Archive" / sub).mkdir(parents=True)
        (root / ".Sent" / sub).mkdir(parents=True)
    names = [n for n, _ in md.discover_folders(root)]
    assert names == ["Archive", "INBOX", "Sent"]


def test_mbsync_state_files_are_never_offered_as_messages(maildir: Path):
    """mbsync keeps .mbsyncstate and .uidvalidity inside the mailbox directory (SyncState
    *). Enumerating one level too high would hand sync state to the parser as mail."""
    deliver(maildir, SIMPLE, uniq="1755436401.M1P1.host,U=1,S=200", flags="S")
    (maildir / "cur" / ".mbsyncstate.journal").write_text("junk")
    names = [f.name for f in md.scan_folder(maildir, "INBOX")]
    assert names == ["1755436401.M1P1.host,U=1,S=200:2,S"]


def test_flags_are_read_off_the_filename_and_new_means_unread(maildir: Path):
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="FS")
    deliver(maildir, SIMPLE, uniq="b,U=2", subdir="new")
    by_uniq = {f.uniq: f for f in md.scan_folder(maildir, "INBOX")}

    assert by_uniq["a,U=1"].flags == {"flagged", "seen"}
    assert by_uniq["a,U=1"].seen is True
    # A file in new/ has no info section at all, so it necessarily has no flags. That is
    # what "unread" is on disk; there is no separate unread bit to consult.
    assert by_uniq["b,U=2"].flags == frozenset()
    assert by_uniq["b,U=2"].seen is False


def test_the_uniq_survives_a_flag_change_but_the_filename_does_not(maildir: Path):
    """Which is why `uniq` keys a physical file and the full name never can."""
    assert md.uniq_of("1755436401.M1P1.host,U=5183,S=18442:2,FS") == \
           md.uniq_of("1755436401.M1P1.host,U=5183,S=18442:2,S")


def test_an_upstream_deletion_arrives_as_the_trashed_flag(maildir: Path):
    """Under `Expunge None` mbsync never unlinks a file, so a message deleted at Hover
    shows up as T appearing — an ordinary flag change, not a vanish to be inferred."""
    deliver(maildir, SIMPLE, uniq="c,U=3", flags="ST")
    f = next(iter(md.scan_folder(maildir, "INBOX")))
    assert f.trashed is True


def test_an_unreadable_file_is_an_error_value_not_an_exception(maildir: Path):
    """One quarantined file must not hide the four thousand behind it."""
    p = deliver(maildir, SIMPLE, uniq="d,U=4", flags="S")
    f = next(iter(md.scan_folder(maildir, "INBOX")))
    p.unlink()
    r = md.read(f)
    assert not r.ok
    assert "FileNotFoundError" in r.error


def test_a_folder_that_cannot_be_listed_raises_rather_than_reporting_empty(maildir: Path):
    """An unreadable directory is not an empty one. Swallowing the error here would make
    the caller conclude every message in the folder had been deleted — the exact
    absence-as-evidence failure the rest of this service is built to avoid."""
    deliver(maildir, SIMPLE, uniq="a,U=1", flags="S")
    (maildir / "cur").chmod(0o000)
    try:
        with pytest.raises(OSError):
            list(md.scan_folder(maildir, "INBOX"))
    finally:
        (maildir / "cur").chmod(0o755)
