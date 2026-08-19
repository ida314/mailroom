"""Who may call this service, and what they may do.

This is a read *and* write gateway to the mailbox that receives password-reset mail for
every account this user owns, so "bind it to the tailnet and trust the network" is not
sufficient on its own: any code execution in any container on the host, and any device on
the tailnet, would then own the mailbox. Two cheap layers instead — a loopback bind, and a
per-client bearer token.

Tokens live in a 0400 JSON file whose path is configured; the value is never an
environment variable, because `podman inspect` prints those and children inherit them.

    {"clients": [{"name": "job-tracker", "token": "...", "scopes": ["read"]}]}

One token per consumer, so revocation is granular and `/v1/status` can report which client
last polled and how far behind it is — by *name*. The token itself is never logged, never
returned, and never used as a span or metric attribute.
"""

from __future__ import annotations

import hmac
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

READ = "read"
WRITE = "write"
# Separate from WRITE on purpose. WRITE means "this reaches the mail server" -- flags and
# moves go out over IMAP. Labelling touches nothing upstream, so a classifier that may
# label must not thereby be able to move mail out of the inbox.
ANNOTATE = "annotate"


@dataclass(frozen=True)
class Client:
    name: str
    scopes: frozenset[str]
    # Which labels this client may see. Empty means unrestricted, so every existing
    # clients.json keeps working unchanged and there is a test that says so.
    #
    # A sibling key rather than an encoded scope like "read:label:receipt". `scopes` are
    # verbs -- what you may DO. A label restriction is a row filter -- what you may SEE.
    # Encoding one as the other makes `client.may("read")` false for a restricted client
    # and turns every existing check into a parse, and a parse in the auth path that can
    # fail open is the wrong shape in the wrong place.
    labels: frozenset[str] = frozenset()
    # Where to push events for this client, if it wants them. None means poll-only, which
    # is the default and remains the guaranteed path.
    deliver: Optional["object"] = None

    def may(self, scope: str) -> bool:
        return scope in self.scopes

    @property
    def restricted(self) -> bool:
        return bool(self.labels)


@dataclass(frozen=True)
class Visibility:
    """What one caller may see, built once per request and passed into every query.

    Never applied after the fact. A post-filter leaks the existence of what it removed --
    through `count`, through `has_more`, and through the gaps it leaves in a cursor stream --
    and existence is precisely what a label restriction is protecting.
    """

    client_labels: frozenset[str] = frozenset()
    requested_labels: frozenset[str] = frozenset()

    @property
    def labels(self) -> frozenset[str]:
        """The set actually filtered on: the caller's request, narrowed by its grant."""
        if not self.client_labels:
            return self.requested_labels
        if not self.requested_labels:
            return self.client_labels
        return self.client_labels & self.requested_labels

    @property
    def restricted(self) -> bool:
        return bool(self.client_labels)

    @property
    def denied(self) -> bool:
        """The caller asked only for labels it does not hold."""
        return bool(self.client_labels and self.requested_labels
                    and not (self.client_labels & self.requested_labels))

    @classmethod
    def unrestricted(cls) -> "Visibility":
        return cls()

    @classmethod
    def of(cls, client: "Client", requested=()) -> "Visibility":
        return cls(client_labels=client.labels,
                   requested_labels=frozenset(requested))


class AuthError(Exception):
    pass


class Registry:
    """The clients this service will answer to.

    Loaded once at startup. A change to the file is a restart, deliberately: reloading
    credentials from disk on every request turns a file-permission mistake into a live
    authentication bypass rather than something that fails at boot where you can see it.
    """

    def __init__(self, clients: dict[str, Client], tokens: dict[str, str]):
        self._clients = clients
        self._tokens = tokens  # token -> client name

    @property
    def names(self) -> list[str]:
        return sorted(self._clients)

    @property
    def clients(self) -> list[Client]:
        return [self._clients[n] for n in sorted(self._clients)]

    @property
    def empty(self) -> bool:
        return not self._clients

    def authenticate(self, header: Optional[str]) -> Client:
        if not header or not header.lower().startswith("bearer "):
            raise AuthError("missing bearer token")
        presented = header.split(None, 1)[1].strip()
        # Compared against every known token with a constant-time comparison, so the
        # rejection cannot be timed to recover a prefix.
        matched: Optional[str] = None
        for token, name in self._tokens.items():
            if hmac.compare_digest(token, presented):
                matched = name
        if matched is None:
            raise AuthError("unknown token")
        return self._clients[matched]


def _subscriber(name: str, spec, labels: frozenset[str]):
    """Validate a `deliver` block at load, or refuse to start.

    A bad webhook destination should fail at boot where it is visible, not at the first
    event. Same argument this module already makes for the token file: a configuration
    mistake that surfaces later surfaces as silence.
    """
    if not spec:
        return None
    from . import events as events_mod, publish

    url = str(spec.get("url", "")).strip()
    if not url:
        raise AuthError(f"client {name} has a deliver block with no url")
    try:
        publish.check_url(url)
    except publish.UrlNotPermitted as exc:
        raise AuthError(f"client {name} delivers to a URL that is not permitted: {exc}") from exc

    wanted = frozenset(str(e) for e in spec.get("events", events_mod.TYPES))
    unknown = wanted - set(events_mod.TYPES)
    if unknown:
        raise AuthError(f"client {name} subscribes to unknown events: {sorted(unknown)}")

    secret_file = spec.get("secret_file")
    if not secret_file:
        raise AuthError(f"client {name} has a deliver block with no secret_file")
    secret_path = Path(str(secret_file))
    if not secret_path.exists():
        raise AuthError(f"client {name} secret file not found: {secret_path}")
    mode = stat.S_IMODE(os.stat(secret_path).st_mode)
    if mode & 0o077:
        raise AuthError(
            f"client {name} secret file is readable beyond its owner (mode {mode:04o})"
        )
    secret = secret_path.read_bytes().strip()
    if len(secret) < 32:
        raise AuthError(f"client {name} webhook secret is too short to be random")

    start_from = str(spec.get("from", "now"))
    if start_from not in ("now", "beginning"):
        raise AuthError(f"client {name} has an unknown deliver.from: {start_from!r}")

    return publish.Subscriber(name=name, url=url, events=wanted, secret=secret,
                              labels=labels, start_from=start_from)


def subscribers(registry: "Registry") -> list:
    return [c.deliver for c in registry.clients if c.deliver is not None]


def load(path: Optional[Path]) -> Registry:
    """Read the client file. Refuses a file anyone but its owner can read."""
    if path is None:
        raise AuthError(
            "no client file configured; set EMAILTRACKER_CLIENTS_FILE"
        )
    if not path.exists():
        raise AuthError(f"client file not found: {path}")

    mode = stat.S_IMODE(os.stat(path).st_mode)
    if mode & 0o077:
        raise AuthError(
            f"client file {path} is readable beyond its owner (mode {mode:04o}); "
            "chmod 400 it"
        )

    try:
        payload = json.loads(path.read_text())
    except ValueError as exc:
        raise AuthError(f"client file is not valid JSON: {exc}") from exc

    clients: dict[str, Client] = {}
    tokens: dict[str, str] = {}
    for entry in payload.get("clients", []):
        name = str(entry.get("name", "")).strip()
        token = str(entry.get("token", "")).strip()
        if not name or not token:
            raise AuthError("every client needs a name and a token")
        if len(token) < 32:
            raise AuthError(f"token for {name} is too short to be random")
        if token in tokens:
            raise AuthError("two clients share a token")
        scopes = frozenset(str(s) for s in entry.get("scopes", [READ]))
        if READ not in scopes:
            # Every client holds `read`. That is what lets authentication be the router's
            # default instead of each route's decision -- and "write but not read" is not
            # something this API can express anyway.
            raise AuthError(f"client {name} has no {READ!r} scope")
        labels = frozenset(str(x).strip() for x in entry.get("labels", []) if str(x).strip())
        deliver = _subscriber(name, entry.get("deliver"), labels)
        clients[name] = Client(name=name, scopes=scopes, labels=labels, deliver=deliver)
        tokens[token] = name

    if not clients:
        raise AuthError("client file defines no clients")
    return Registry(clients, tokens)
