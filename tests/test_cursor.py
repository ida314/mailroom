"""The cursor's guarantee: a consumer that polls with tokens it was given can be told
"nothing new", or be told loudly that it fell behind — but must never be silently skipped
past a message. Every test here is one way that guarantee could break."""

from __future__ import annotations

from pathlib import Path

import pytest

from emailtracker import store


@pytest.fixture
def conn(tmp_path: Path):
    return store.connect(tmp_path / "index.db")


def _row(conn, seq: int, public: str):
    conn.execute(
        "INSERT INTO messages (id, first_indexed_at, first_indexed_seq, updated_at,"
        " cursor_seq) VALUES (?, '2026-08-18T00:00:00+00:00', ?, "
        "'2026-08-18T00:00:00+00:00', ?)",
        (public, seq, seq),
    )


def test_the_sequence_is_allocated_monotonically(conn):
    assert [store.next_seq(conn) for _ in range(3)] == [1, 2, 3]
    assert store.max_seq(conn) == 3


def test_an_empty_page_returns_the_requests_own_since_not_the_table_maximum(conn):
    """Taking MAX(cursor_seq) as next_cursor skips everything between the end of the page
    and the table maximum. This is the single most likely way to break the design, so it
    is a function with a name rather than an expression at a call site."""
    for seq in (1, 2, 3):
        _row(conn, seq, f"m{seq}")
    rows, has_more = store.messages_since(conn, since=3, limit=10)
    assert rows == []
    assert store.next_cursor_of(rows, since=3) == 3


def test_next_cursor_comes_from_the_last_row_returned(conn):
    for seq in range(1, 8):
        _row(conn, seq, f"m{seq}")
    rows, has_more = store.messages_since(conn, since=0, limit=3)
    assert [r["id"] for r in rows] == ["m1", "m2", "m3"]
    assert has_more is True
    assert store.next_cursor_of(rows, since=0) == 3

    rows, has_more = store.messages_since(conn, since=3, limit=3)
    assert [r["id"] for r in rows] == ["m4", "m5", "m6"]
    assert has_more is True


def test_has_more_is_computed_not_inferred_from_a_full_page(conn):
    """"The array came back full" is not the same fact as "there is more", and a consumer
    that guesses from page size stops one poll early on an exact multiple."""
    for seq in (1, 2, 3):
        _row(conn, seq, f"m{seq}")
    rows, has_more = store.messages_since(conn, since=0, limit=3)
    assert len(rows) == 3
    assert has_more is False


def test_polling_the_whole_stream_yields_every_message_exactly_once(conn):
    for seq in range(1, 26):
        _row(conn, seq, f"m{seq}")
    seen, cursor = [], 0
    while True:
        rows, has_more = store.messages_since(conn, since=cursor, limit=7)
        seen.extend(r["id"] for r in rows)
        cursor = store.next_cursor_of(rows, since=cursor)
        if not has_more:
            break
    assert seen == [f"m{i}" for i in range(1, 26)]


def test_a_rebuilt_index_gives_the_old_consumer_a_409_and_never_an_empty_200(conn):
    """Without the epoch, a rebuild restarts the counter near zero and a consumer holding
    an old position polls forever getting `200 []` — total data loss, perfectly silent,
    indistinguishable from a mailbox where nothing happened."""
    _row(conn, 1, "m1")
    store.meta_set(conn, "cursor_seq", "1")
    token = store.format_cursor(conn, 1)

    store.new_epoch(conn)
    store.meta_set(conn, "cursor_seq", "0")

    with pytest.raises(store.CursorEpochMismatch):
        store.parse_cursor(conn, token)


def test_a_cursor_from_the_future_is_a_409_not_silence(conn):
    """This is the restore-from-backup case: index.db goes back to yesterday, the counter
    goes backwards, and the consumer's position is now ahead of the watermark. Every poll
    would return an empty page, forever, with a 200."""
    _row(conn, 1, "m1")
    store.meta_set(conn, "cursor_seq", "1")
    with pytest.raises(store.CursorAhead):
        store.parse_cursor(conn, store.format_cursor(conn, 99))


def test_a_cursor_below_the_tombstone_floor_is_a_409(conn):
    store.meta_set(conn, "cursor_seq", "500")
    store.meta_set(conn, "tombstone_floor", "100")
    with pytest.raises(store.CursorTooOld):
        store.parse_cursor(conn, store.format_cursor(conn, 50))
    assert store.parse_cursor(conn, store.format_cursor(conn, 150)) == 150


def test_a_malformed_token_is_a_400_not_a_409(conn):
    """A consumer that sends garbage has a bug; a consumer that fell behind does not.
    Collapsing them would make the second one look like the first."""
    for bad in ("garbage", "abc.def", "12345", ".", "e7c1f0a2."):
        with pytest.raises(store.BadCursor):
            store.parse_cursor(conn, bad)


def test_no_cursor_means_from_the_beginning(conn):
    assert store.parse_cursor(conn, None) == 0
    assert store.parse_cursor(conn, "") == 0
