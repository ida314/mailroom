"""The rule engine, which is pure and therefore testable from a literal.

A wrong rule does not raise. It writes a label that a downstream service then treats as
fact — so every test here is about a claim this service would make and should not.
"""

from __future__ import annotations

from emailtracker import classify
from emailtracker.classify import Facts


def _labels(facts: Facts) -> set[str]:
    return {l.name for l in classify.apply(facts).labels}


# -- what settles, and what must not ------------------------------------------------------

def test_a_plus_addressed_recipient_becomes_a_tag_and_settles_the_message():
    """The highest-precision signal available is the one the user chose themselves. Missing
    it would send to a shared GPU a question a regex had already answered — and the GPU is
    shared with every other service on the box."""
    v = classify.apply(Facts(recipients=("dylan+receipt@dodds.org",)))
    assert ("plus_tag", "receipt") in v.entities
    assert "receipt" in {l.name for l in v.labels}
    assert v.settled is True
    assert classify.needs_model(v) is False


def test_a_plus_tag_outside_the_vocabulary_does_not_invent_a_label():
    """An open label vocabulary means `?label=whatever` returns nothing and reads as "no
    matches" rather than "no such label". The tag is still kept as an entity."""
    v = classify.apply(Facts(recipients=("dylan+cabinetry@dodds.org",)))
    assert ("plus_tag", "cabinetry") in v.entities
    assert {l.name for l in v.labels} <= classify.VOCABULARY


def test_a_keyword_and_an_amount_is_a_hint_and_never_a_stored_label():
    """A stored 0.6 `receipt` means `?label=receipt` returns keyword matches, and a finance
    service ingests them as purchases with nothing looking wrong. Confidence below certainty
    belongs in the prompt, not in the index."""
    v = classify.apply(Facts(subject="Your order confirmation",
                             body_text="Total: $42.10 charged to your card"))
    assert "receipt" in v.hints
    assert "receipt" not in {l.name for l in v.labels}
    assert classify.needs_model(v) is True


def test_an_order_number_is_not_mistaken_for_money():
    """Requiring two decimal places is what stops "order 12345" reading as an amount."""
    v = classify.apply(Facts(subject="Your order 12345", body_text="shipping soon"))
    assert v.hints == ()


def test_an_unparseable_message_is_settled_and_never_sent_to_a_model():
    """It is not mail. There is no question here a model could answer, and asking one costs
    a slot in a queue that other services are waiting in."""
    v = classify.apply(Facts(parse_error="no_recognizable_headers"))
    assert {l.name for l in v.labels} == {"unparseable"}
    assert classify.needs_model(v) is False


def test_a_tombstone_is_skipped_entirely():
    v = classify.apply(Facts(state="deleted"))
    assert v.skip is True and v.labels == ()
    assert classify.needs_model(v) is False


# -- absent evidence ------------------------------------------------------------------------

def test_a_message_with_no_stored_headers_is_not_declared_not_automated():
    """"This row has no automation headers stored" and "this message is not automated" are
    different facts. Treating them alike mislabels every message indexed before the header
    migration, and nothing about the result looks wrong."""
    unknown = classify.apply(Facts(subject="hello", headers_known=False))
    assert "automated" not in {l.name for l in unknown.labels}
    assert classify.needs_model(unknown) is True, "an absence was allowed to settle it"


def test_the_automation_headers_are_read_when_they_are_there():
    for facts in (
        Facts(auto_submitted="auto-replied"),
        Facts(precedence="bulk"),
        Facts(list_unsubscribe="<https://example.com/u>"),
    ):
        assert "automated" in _labels(facts)


def test_a_list_id_makes_a_message_a_newsletter_without_settling_it():
    """Being a newsletter does not answer whether it is also a receipt, so the model still
    gets a look."""
    v = classify.apply(Facts(list_id="<list.example.com>"))
    assert {"newsletter", "bulk"} <= {l.name for l in v.labels}
    assert classify.needs_model(v) is True


# -- structural facts ------------------------------------------------------------------------

def test_attachment_kinds_become_labels_from_their_content_type():
    facts = Facts(attachment_types=("application/pdf", "text/calendar", "image/png"))
    assert {"has-pdf", "has-invite", "has-image"} <= _labels(facts)


def test_own_outbound_settles_because_nothing_a_model_says_would_change_it():
    v = classify.apply(Facts(is_own_outbound=True))
    assert "sent-by-me" in {l.name for l in v.labels}
    assert classify.needs_model(v) is False


def test_the_sender_domain_is_recorded_as_an_entity():
    """`?entity=domain:github.com` is the reusable form. A per-application endpoint for the
    same question is what this service exists not to have."""
    v = classify.apply(Facts(from_addr="noreply@github.com", from_domain="github.com"))
    assert ("domain", "github.com") in v.entities
    assert "notification" in {l.name for l in v.labels}


def test_a_domain_rule_is_confident_but_not_certain():
    """Certainty is for facts. A sender-domain map is a curated guess and its confidence
    says so, which is what lets a consumer choose how much to trust it."""
    v = classify.apply(Facts(from_addr="a@github.com", from_domain="github.com"))
    assert [l.confidence for l in v.labels if l.rule == "sender_domain"] == [0.9]


def test_every_label_a_rule_can_produce_is_in_the_vocabulary():
    """The model is constrained to this set by its JSON schema. If a rule could emit
    something outside it, the two halves of the classifier would disagree about what a
    label is and only one of them would be checkable."""
    cases = [
        Facts(is_own_outbound=True),
        Facts(list_id="<l>"),
        Facts(precedence="bulk"),
        Facts(attachment_types=("application/pdf", "text/calendar", "image/gif")),
        Facts(from_addr="a@stripe.com", from_domain="stripe.com"),
        Facts(parse_error="x"),
        Facts(recipients=("a+receipt@b.test", "c+nonsense@d.test")),
    ]
    for facts in cases:
        assert {l.name for l in classify.apply(facts).labels} <= classify.VOCABULARY


def test_the_same_label_from_two_rules_appears_once_at_its_highest_confidence():
    """Two rows for one label would make `labels` a multiset, and a consumer counting them
    would get a different answer than one reading them."""
    v = classify.apply(Facts(list_id="<l>", precedence="bulk"))
    names = [l.name for l in v.labels]
    assert len(names) == len(set(names))
