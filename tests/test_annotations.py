"""The label store, and the fold that projects it onto the cursor.

Labels are the only state here that cannot be rebuilt from disk, so they live in their own
database and a reconciler folds them into the index. Every test below is one way that
arrangement could lose a label, resurrect one nobody wanted, or fail to tell a consumer
that something changed.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from emailtracker import annotate, index, store
from tests.conftest import SIMPLE, deliver, snapshot


@pytest.fixture
def db(tmp_path: Path):
    return store.connect(tmp_path / "index.db")


@pytest.fixture
def ann_path(tmp_path: Path) -> Path:
    """In its own directory so a snapshot of it watches the label store and nothing else."""
    return tmp_path / "labels" / "annotations.db"


@pytest.fixture
def ann(ann_path: Path):
    return annotate.connect(ann_path)


def store_snapshot(ann_path: Path) -> dict:
    """The label store's files, minus the shared-memory index.

    `-shm` is excluded because SQLite touches it while *reading* a WAL database, so
    including it would make this assert that nothing read either — which is both false and
    flaky. `-wal` is kept: that one only moves when something writes.
    """
    return {k: v for k, v in snapshot(ann_path.parent).items() if not k.endswith("-shm")}


def scan(db, maildir, ann=None):
    return index.scan(db, maildir, account="dylan@dodds.org", ann=ann)


def _cursor_of(db, public: str) -> int:
    return db.execute("SELECT cursor_seq FROM messages WHERE id = ?", (public,)).fetchone()[0]


# -- the record ---------------------------------------------------------------------------

def test_a_label_is_keyed_on_the_public_id_so_it_survives_a_rebuilt_index(db, ann, maildir):
    """`mid` is an AUTOINCREMENT rowid in a database whose whole point is that it can be
    thrown away. After a rebuild the next scan hands out mids in scandir order, so a label
    keyed on mid 4711 would reattach to whichever different message inherited that number
    — not an error, a wrong answer, months later."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="manual", actor="dylan")

    # Rebuild the index from scratch, exactly as `reindex` does.
    for table in ("attachments", "message_addresses", "message_files", "messages_fts",
                  "messages", "folders"):
        db.execute(f"DELETE FROM {table}")
    store.meta_set(db, "cursor_seq", "0")
    store.meta_set(db, "scan_id", "0")
    store.meta_set(db, "annotation_log_seen", "0")
    store.meta_set(db, "annotations_epoch", "")
    scan(db, maildir, ann)

    assert [r["label"] for r in annotate.labels_of(ann, "abc123@example.com")] == ["receipt"]
    fp = annotate.fingerprints(ann, ["abc123@example.com"])["abc123@example.com"]
    stored = db.execute("SELECT annotation_hash FROM messages WHERE id = ?",
                        ("abc123@example.com",)).fetchone()[0]
    assert stored == fp, "the rebuilt index did not re-fold the surviving label"


def test_a_scan_never_writes_to_the_annotation_store(db, ann, ann_path, maildir):
    """"The index is disposable" is only true while nothing irreplaceable is inside it, and
    the mirror of that is that the reconciler must never write to the record it reads. A
    file-level comparison rather than a promise, in the same spirit as the Maildir snapshot
    test."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    annotate.set_label(ann, "abc123@example.com", "receipt", source="manual", actor="dylan")

    before = store_snapshot(ann_path)
    assert before, "the snapshot saw no files at all, so it proves nothing"
    scan(db, maildir, ann)
    scan(db, maildir, ann)
    assert store_snapshot(ann_path) == before


def test_a_label_for_a_message_the_index_has_never_seen_is_kept_not_discarded(db, ann,
                                                                             maildir):
    """A classifier that runs while the index is being rebuilt would otherwise lose every
    judgement it made. The annotation waits for the message rather than the other way
    round."""
    annotate.set_label(ann, "notyet@example.com", "receipt", source="llm", actor="model")
    scan(db, maildir, ann)
    assert annotate.labels_of(ann, "notyet@example.com")

    deliver(maildir, SIMPLE.replace(b"abc123@", b"notyet@"), uniq="a,U=1")
    scan(db, maildir, ann)
    fp = annotate.fingerprints(ann, ["notyet@example.com"])["notyet@example.com"]
    assert db.execute("SELECT annotation_hash FROM messages WHERE id = ?",
                      ("notyet@example.com",)).fetchone()[0] == fp


# -- compaction ---------------------------------------------------------------------------

def test_writing_an_identical_label_writes_no_log_row(ann):
    """The compaction primitive. A nightly reclassification re-decides every message and
    mostly reaches the same answer; if each of those wrote a log row, the next scan would
    bump fifty thousand cursors and every consumer would reprocess the mailbox, nightly."""
    annotate.set_label(ann, "m1", "receipt", source="rule", actor="r", confidence=1.0)
    first = annotate.max_log_seq(ann)
    assert annotate.set_label(ann, "m1", "receipt", source="rule", actor="r",
                              confidence=1.0) is False
    assert annotate.max_log_seq(ann) == first


def test_a_confidence_change_below_the_noise_floor_changes_nothing(ann):
    """A model that answers 0.91 one night and 0.92 the next has not learned anything, and
    re-delivering the mailbox to say so would be pure noise."""
    annotate.set_label(ann, "m1", "receipt", source="llm", actor="model", confidence=0.90)
    before = annotate.fingerprints(ann, ["m1"])["m1"]
    assert annotate.set_label(ann, "m1", "receipt", source="llm", actor="model",
                              confidence=0.92) is False
    assert annotate.fingerprints(ann, ["m1"])["m1"] == before


def test_a_rule_does_not_resurrect_a_label_a_human_removed(ann):
    """Without this the nightly classifier silently undoes every correction ever made, and
    the only symptom anyone ever sees is "my labels keep coming back"."""
    annotate.set_label(ann, "m1", "receipt", source="rule", actor="r")
    annotate.remove_label(ann, "m1", "receipt", source="manual", actor="dylan")
    assert annotate.set_label(ann, "m1", "receipt", source="rule", actor="r") is False
    assert annotate.labels_of(ann, "m1") == []


def test_a_rule_does_not_overwrite_a_label_a_human_set(ann):
    annotate.set_label(ann, "m1", "receipt", source="manual", actor="dylan")
    assert annotate.set_label(ann, "m1", "receipt", source="llm", actor="model",
                              confidence=0.4) is False
    assert annotate.labels_of(ann, "m1")[0]["source"] == "manual"


def test_a_human_may_always_override_a_machine(ann):
    """Authority runs one way. A human correcting a model must always take."""
    annotate.set_label(ann, "m1", "receipt", source="llm", actor="model", confidence=0.9)
    assert annotate.set_label(ann, "m1", "receipt", source="manual", actor="dylan") is True
    assert annotate.labels_of(ann, "m1")[0]["source"] == "manual"


# -- the fold -----------------------------------------------------------------------------

def test_applying_a_label_moves_the_message_in_the_cursor_stream(db, ann, maildir):
    """The whole point. A consumer polling for receipts has to be told when a message
    becomes one, and the only way it can be told is for the message to move."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    before = _cursor_of(db, "abc123@example.com")

    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    store.fold_annotations(db, ann, ["abc123@example.com"])

    assert _cursor_of(db, "abc123@example.com") > before


def test_removing_a_label_also_moves_the_message(db, ann, maildir):
    """Removal is as observable as addition. A consumer told a message became a receipt and
    never told it stopped being one holds a wrong belief forever."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    store.fold_annotations(db, ann, ["abc123@example.com"])
    after_add = _cursor_of(db, "abc123@example.com")

    annotate.remove_label(ann, "abc123@example.com", "receipt", source="manual", actor="d")
    store.fold_annotations(db, ann, ["abc123@example.com"])
    assert _cursor_of(db, "abc123@example.com") > after_add


def test_a_scan_that_changes_no_annotation_bumps_no_cursor(db, ann, maildir):
    """The 288-times-a-day redelivery, extended to the new hash. A five-minute sync that
    re-folded unchanged labels would move every annotated message on every tick."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    scan(db, maildir, ann)
    settled = _cursor_of(db, "abc123@example.com")

    for _ in range(3):
        scan(db, maildir, ann)
    assert _cursor_of(db, "abc123@example.com") == settled


def test_a_message_created_with_labels_already_present_burns_one_cursor_number(db, ann,
                                                                              maildir):
    """Otherwise the first scan after a rebuild reports N created and N updated, and every
    consumer processes the mailbox twice."""
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    deliver(maildir, SIMPLE, uniq="a,U=1")
    result = scan(db, maildir, ann)

    assert result.created == 1
    assert result.updated == 0
    row = db.execute("SELECT cursor_seq, first_indexed_seq FROM messages").fetchone()
    assert row["cursor_seq"] == row["first_indexed_seq"]


def test_a_label_written_between_the_watermark_read_and_the_fingerprint_read_is_not_lost(
        db, ann, ann_path, maildir):
    """The mandatory ordering rule, exercised directly. The watermark is read first, so an
    annotation written after it is folded on this pass and re-read on the next, where the
    hashes agree. Read the fingerprints first and the watermark would advance past a change
    that was never folded — invisible, and permanent."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    before = _cursor_of(db, "abc123@example.com")

    watermark = annotate.max_log_seq(ann)                 # what the scan would read first
    # A second connection writes while the scan is between its two reads.
    other = annotate.connect(ann_path)
    annotate.set_label(other, "abc123@example.com", "receipt", source="rule", actor="r")

    fps = annotate.fingerprints(ann, ["abc123@example.com"])   # read second: sees the write
    assert fps["abc123@example.com"] != ""

    # Recording the earlier watermark is what makes the next pass re-examine the message.
    store.meta_set(db, "annotation_log_seen", str(watermark))
    scan(db, maildir, ann)
    assert _cursor_of(db, "abc123@example.com") > before


def test_a_restored_annotation_store_forces_a_full_resweep(db, ann, maildir):
    """If annotations.db is restored from a backup its log goes backwards, and a watermark
    from the future would mark every pre-restore change as already folded. Every one of
    those labels would then be invisible to consumers forever."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    scan(db, maildir, ann)
    folded = _cursor_of(db, "abc123@example.com")

    # Simulate the restore: the index believes it has folded further than the log reaches.
    store.meta_set(db, "annotation_log_seen", "9999")
    db.execute("UPDATE messages SET annotation_hash = ''")
    scan(db, maildir, ann)

    fp = annotate.fingerprints(ann, ["abc123@example.com"])["abc123@example.com"]
    assert db.execute("SELECT annotation_hash FROM messages").fetchone()[0] == fp
    assert _cursor_of(db, "abc123@example.com") > folded


def test_a_replaced_annotation_store_is_detected_by_its_epoch(db, ann, maildir):
    """A different file with a plausible-looking log is the case a watermark alone cannot
    catch, which is why the epoch travels with it."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    scan(db, maildir, ann)

    assert store.meta_get(db, "annotations_epoch") == annotate.epoch(ann)
    store.meta_set(db, "annotations_epoch", "deadbeef")
    db.execute("UPDATE messages SET annotation_hash = ''")
    result = scan(db, maildir, ann)
    assert result.annotations_folded == 1, "a replaced store was trusted rather than swept"


# -- unavailability -----------------------------------------------------------------------

def test_a_scan_with_no_annotation_store_leaves_every_hash_alone(db, ann, maildir):
    """Presence may be updated; absence may not be concluded. Recomputing the hashes as
    empty would bump every annotated message in the mailbox on a pass that learned nothing
    about any of them — the folder-sweep rule, one layer up."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    scan(db, maildir, ann)
    folded = _cursor_of(db, "abc123@example.com")
    stored = db.execute("SELECT annotation_hash FROM messages").fetchone()[0]
    assert stored != ""

    result = scan(db, maildir, ann=None)               # the store is not readable
    assert result.annotations_available is False
    assert db.execute("SELECT annotation_hash FROM messages").fetchone()[0] == stored
    assert _cursor_of(db, "abc123@example.com") == folded


def test_an_unreadable_annotation_store_does_not_advance_the_watermark(db, ann, maildir):
    """The watermark may only ever move behind a fold that actually happened."""
    deliver(maildir, SIMPLE, uniq="a,U=1")
    scan(db, maildir, ann)
    annotate.set_label(ann, "abc123@example.com", "receipt", source="rule", actor="r")
    scan(db, maildir, ann)
    seen = store.meta_get(db, "annotation_log_seen")

    scan(db, maildir, ann=None)
    assert store.meta_get(db, "annotation_log_seen") == seen


def test_fingerprints_answers_for_every_id_it_was_asked_about(ann):
    """A missing key would have to be defaulted at the call site, where "has no labels" and
    "was not looked up" would become the same value — and a message dirty for an unrelated
    reason would have its annotation hash silently cleared."""
    annotate.set_label(ann, "m1", "receipt", source="rule", actor="r")
    fps = annotate.fingerprints(ann, ["m1", "m2", "m3"])
    assert set(fps) == {"m1", "m2", "m3"}
    assert fps["m1"] != "" and fps["m2"] == "" and fps["m3"] == ""
