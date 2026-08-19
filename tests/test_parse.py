"""What `parse` must guarantee: it never raises, it never drops a message it could not
fully understand, and the identity it mints is stable across the things that move."""

from __future__ import annotations

from emailtracker import parse as p
from tests.conftest import MULTIPART, NOT_MAIL, NO_MESSAGE_ID, SIMPLE


def test_a_plain_message_yields_its_headers_and_body():
    r = p.parse(SIMPLE)
    assert r.ok
    m = r.message
    assert m.message_id_hdr == "<abc123@example.com>"
    assert p.public_id(m) == "abc123@example.com"
    assert m.from_addr == "recruiting@example.com"
    assert m.from_name == "Example Recruiting"
    assert m.subject == "Your application"
    assert m.to == (("", "dylan@dodds.org"),)
    assert "schedule a screen" in m.body_text


def test_the_raw_date_header_is_kept_verbatim_alongside_the_normalized_one():
    """docs/design.md: nothing may sort on `sent_at`. Date headers arrive in a dozen
    timezone spellings and collate wrongly as text, so the comparable forms are separate
    fields — and the raw one is preserved so a consumer can recompute the identity."""
    m = p.parse(SIMPLE).message
    assert m.sent_at == "Mon, 17 Aug 2026 09:12:44 -0400"
    assert m.sent_on == "2026-08-17"
    assert m.sent_ts == 1786972364


def test_an_unparseable_date_is_admitted_anyway_rather_than_dropped():
    """Dropping mail over a bad header is failure-as-absence in the one system whose job
    is not to lose mail. The message is kept; only the sortable fields go NULL."""
    raw = SIMPLE.replace(b"Mon, 17 Aug 2026 09:12:44 -0400", b"whenever, sometime")
    r = p.parse(raw)
    assert r.ok
    assert r.message.sent_at == "whenever, sometime"
    assert r.message.sent_on is None
    assert r.message.sent_ts is None


def test_a_file_that_was_never_mail_is_reported_as_an_error_not_as_none():
    """`email` turns arbitrary bytes into a Message with no headers rather than raising,
    so "it parsed" is not evidence this was mail. It must be COUNTED — a silently skipped
    file is indistinguishable from an empty mailbox."""
    r = p.parse(NOT_MAIL)
    assert not r.ok
    assert r.error == "no_recognizable_headers"


def test_parse_never_raises_on_any_byte_string():
    for raw in (b"", b"\n\n\n", b"From:", b"\xff" * 500, SIMPLE[:40]):
        p.parse(raw)  # the assertion is that this line returns


def test_a_message_without_a_message_id_gets_a_stable_synthetic_one():
    """Absent must not mean "new on every scan"."""
    first = p.public_id(p.parse(NO_MESSAGE_ID).message)
    second = p.public_id(p.parse(NO_MESSAGE_ID).message)
    assert first == second
    assert first.startswith("synth:")


def test_the_synthetic_id_survives_a_change_in_line_endings():
    """v1 of this function hashed len(raw), so the same message written by mbsync and by
    aerc could get two identities. v2 hashes the whitespace-normalized decoded body, so
    neither the transfer encoding nor CRLF-vs-LF can split one message into two."""
    crlf = NO_MESSAGE_ID.replace(b"\n", b"\r\n")
    assert p.public_id(p.parse(NO_MESSAGE_ID).message) == \
           p.public_id(p.parse(crlf).message)


def test_nested_multipart_attachments_get_real_mime_part_addresses():
    """`walk()` flattens the tree and loses the depth needed to rebuild the address, so
    the parts here are walked explicitly. offer.pdf is the second child of the outer
    multipart, hence '2' — not '4', which a flat enumeration would produce."""
    m = p.parse(MULTIPART).message
    assert [a.part_path for a in m.attachments] == ["2"]
    a = m.attachments[0]
    assert a.filename == "offer.pdf"
    assert a.content_type == "application/pdf"
    assert a.disposition == "attachment"
    assert a.size_bytes > 0


def test_the_text_body_is_preferred_and_the_html_one_is_kept_separately():
    m = p.parse(MULTIPART).message
    assert m.body_text.strip() == "Congratulations, the offer is attached."
    assert "<p>" in m.body_html
    assert not m.has_attachments or m.attachments[0].filename == "offer.pdf"


def test_html_only_mail_falls_back_to_stripped_tags():
    raw = (b"Message-ID: <h@x>\nFrom: a@b.c\nSubject: S\n"
           b"Date: Mon, 17 Aug 2026 09:12:44 -0400\n"
           b"Content-Type: text/html; charset=utf-8\n\n"
           b"<html><body><p>Hello <b>there</b></p></body></html>\n")
    m = p.parse(raw).message
    assert "Hello there" in m.body_text


def test_an_unasserted_auth_result_is_none_and_not_a_failure():
    """A server that does not stamp Authentication-Results has not said the message failed
    DKIM — it has said nothing. Collapsing the two into `fail` would make most of a real
    mailbox look forged, and any filter built on it would indict the wrong senders."""
    r = p.parse(SIMPLE)
    assert r.ok
    assert r.message.dkim is None
    assert r.message.spf is None
    assert r.message.dmarc is None


def test_auth_results_are_read_when_the_server_does_assert_them():
    stamped = SIMPLE.replace(
        b"Message-ID:",
        b"Authentication-Results: mx.test; dkim=pass header.d=example.com;\n"
        b"  spf=fail smtp.mailfrom=example.com; dmarc=pass\n"
        b"Message-ID:",
    )
    m = p.parse(stamped).message
    assert (m.dkim, m.spf, m.dmarc) == ("pass", "fail", "pass")


def test_only_the_first_verdict_per_method_is_taken():
    """A header can carry several verdicts for one method. The leftmost is the one added by
    the closest trusted hop; a later one may have been written by a relay upstream of it."""
    stamped = SIMPLE.replace(
        b"Message-ID:",
        b"Authentication-Results: mx.test; dkim=pass; dkim=fail\nMessage-ID:",
    )
    assert p.parse(stamped).message.dkim == "pass"


def test_the_senders_own_utc_offset_survives_normalisation_to_epoch():
    """sent_ts is UTC, which throws away the fact that this was sent at 09:12 in the
    sender's own morning. That is a real signal and nothing else in the row carries it."""
    assert p.parse(SIMPLE).message.sent_tz_offset == -4 * 3600


def test_a_message_with_no_date_has_no_offset_rather_than_a_zero_one():
    """Zero is a real offset — UTC. Using it to mean "unknown" would make every undated
    message look like it was sent from Greenwich."""
    m = p.parse(SIMPLE.replace(b"Date: Mon, 17 Aug 2026 09:12:44 -0400\n", b"")).message
    assert m.sent_tz_offset is None


def test_the_automation_headers_are_captured_verbatim_enough_to_act_on():
    """The rules engine decides "is this a robot" from these, and no body heuristic beats
    them. Auto-Submitted carries parameters after a semicolon that are not part of the
    verdict."""
    bulk = SIMPLE.replace(
        b"Message-ID:",
        b"Auto-Submitted: auto-replied; owner=list\n"
        b"Precedence: Bulk\n"
        b"List-Unsubscribe: <https://example.com/u>\n"
        b"Delivered-To: dylan+receipts@dodds.org\n"
        b"Return-Path: <bounce@example.com>\n"
        b"Message-ID:",
    )
    m = p.parse(bulk).message
    assert m.auto_submitted == "auto-replied"
    assert m.precedence == "bulk"
    assert m.list_unsubscribe == "<https://example.com/u>"
    assert m.delivered_to == "dylan+receipts@dodds.org"
    assert m.return_path == "bounce@example.com"


def test_a_message_without_automation_headers_reports_empty_not_a_guess():
    m = p.parse(SIMPLE).message
    assert (m.auto_submitted, m.precedence, m.list_unsubscribe) == ("", "", "")
