"""Configuration, from the environment, evaluated at import.

Plain module-level constants rather than a settings class — the same shape as
`jobtracker/config.py`, so the two services read the same way. Naming is
`EMAILTRACKER_*`.

The one rule that is not a convention: **no secret is ever read from an environment
variable.** `podman inspect` prints the environment, it lands in crash dumps, and every
child process inherits it. Secrets are read from files whose paths are configured here.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parent.parent


def _path(name: str, default: Optional[Path]) -> Optional[Path]:
    raw = os.environ.get(name, "").strip()
    if raw:
        return Path(raw).expanduser()
    return default


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


# The Maildir mbsync writes and this service only ever reads.
MAILDIR: Optional[Path] = _path("EMAILTRACKER_MAILDIR", None)

# Derived state. Rebuildable from MAILDIR; holds the full text of personal mail.
DB_PATH: Path = _path("EMAILTRACKER_DB", ROOT / "data" / "index.db")

# Local annotations. Deliberately a separate file: tags are the only state here that
# cannot be reconstructed from disk, and putting them in index.db would make "the index
# is disposable" false.
ANNOTATIONS_PATH: Path = _path("EMAILTRACKER_ANNOTATIONS", ROOT / "data" / "annotations.db")

# The account's own address, so a message can be marked is_own_outbound. Sent is synced,
# and without this flag a consumer will happily propose a job-application stage from mail
# you wrote yourself.
ACCOUNT_ADDRESS: str = os.environ.get("EMAILTRACKER_ACCOUNT", "").strip().lower()

# Secrets: paths, never values.
API_TOKENS_FILE: Optional[Path] = _path("EMAILTRACKER_CLIENTS_FILE", None)
IMAP_PASSWORD_FILE: Optional[Path] = _path("EMAILTRACKER_IMAP_PASSWORD_FILE", None)

# The write path talks to IMAP directly. Host/user are ordinary configuration; the
# password is a file path, read at connection time.
IMAP_HOST: str = os.environ.get("EMAILTRACKER_IMAP_HOST", "").strip()
IMAP_PORT: int = _int("EMAILTRACKER_IMAP_PORT", 993)
IMAP_USER: str = os.environ.get("EMAILTRACKER_IMAP_USER", "").strip()

MBSYNC_CONFIG: Optional[Path] = _path("EMAILTRACKER_MBSYNC_CONFIG", None)
MBSYNC_BIN: str = os.environ.get("EMAILTRACKER_MBSYNC_BIN", "mbsync")
MBSYNC_CHANNEL: str = os.environ.get("EMAILTRACKER_MBSYNC_CHANNEL", "").strip()

SYNC_INTERVAL: int = _int("EMAILTRACKER_SYNC_INTERVAL", 300)
SYNC_TIMEOUT: int = _int("EMAILTRACKER_SYNC_TIMEOUT", 1800)

# How stale the last successful sync may be before /readyz reports 503. Three intervals,
# so one missed run is not an outage but three is.
STALE_AFTER: int = _int("EMAILTRACKER_STALE_AFTER", SYNC_INTERVAL * 3)

# A cold start must not flap: last_success_at is NULL before the first sync completes,
# and NULL has to read as "not ready yet" rather than falling through a comparison as if
# it were recent.
STARTUP_GRACE: int = _int("EMAILTRACKER_STARTUP_GRACE", 120)

# -- classification ----------------------------------------------------------------------
# `sir` is where classification goes, and it is deliberately NOT a dependency. A message
# indexed while the model is down is queued, not lost, and every read endpoint works with
# no inference at all -- the same posture spend-tracker's unit file states for receipts.
CLASSIFY_ENABLED: bool = os.environ.get("EMAILTRACKER_CLASSIFY", "off").strip() == "on"
CLASSIFY_MODEL: str = os.environ.get(
    "EMAILTRACKER_CLASSIFY_MODEL", "nvidia/Qwen3.6-27B-NVFP4"
).strip()
# Minutes, not seconds. A request can wait behind a model swap on a shared GPU.
CLASSIFY_TIMEOUT: float = float(_int("EMAILTRACKER_CLASSIFY_TIMEOUT", 300))
CLASSIFY_INTERVAL: int = _int("EMAILTRACKER_CLASSIFY_INTERVAL", 60)
# One model call at a time by construction -- one thread, one call. Parallelism would only
# queue deeper inside `sir` and can evict a model another service is waiting on.
CLASSIFY_BATCH: int = _int("EMAILTRACKER_CLASSIFY_BATCH", 20)
CLASSIFY_MAX_ATTEMPTS: int = _int("EMAILTRACKER_CLASSIFY_MAX_ATTEMPTS", 6)
CLASSIFY_BACKOFF_MAX: int = _int("EMAILTRACKER_CLASSIFY_BACKOFF_MAX", 900)
# How long a message may sit pending before /v1/status calls the backlog stale.
CLASSIFY_STALE_AFTER: int = _int("EMAILTRACKER_CLASSIFY_STALE_AFTER", 3600)

# -- event delivery ------------------------------------------------------------------------
# Where events may be POSTed. Loopback plus the tailnet's CGNAT range by default; anything
# else has to be named. These are outbound requests from the process holding the IMAP
# credential, so the destination is a security decision, not a convenience.
WEBHOOK_NETWORKS: str = os.environ.get("EMAILTRACKER_WEBHOOK_NETWORKS", "").strip()
WEBHOOK_INTERVAL: int = _int("EMAILTRACKER_WEBHOOK_INTERVAL", 15)
WEBHOOK_BATCH: int = _int("EMAILTRACKER_WEBHOOK_BATCH", 50)
WEBHOOK_BACKOFF_MAX: int = _int("EMAILTRACKER_WEBHOOK_BACKOFF_MAX", 300)

HOST: str = os.environ.get("EMAILTRACKER_HOST", "127.0.0.1")
PORT: int = _int("EMAILTRACKER_PORT", 8088)

INSTANCE_ID: str = os.environ.get("EMAILTRACKER_INSTANCE_ID", "").strip()
TELEMETRY: str = os.environ.get("EMAILTRACKER_TELEMETRY", "off").strip()
REVISION: str = os.environ.get("EMAILTRACKER_REVISION", "").strip()

# The deletion sweep's circuit breaker. A folder losing more than this in one cycle,
# without a matching wave of T flags, is not a human deleting mail one message at a time.
SWEEP_MAX_LOSS_FRACTION: float = 0.10
SWEEP_MAX_LOSS_FILES: int = 100
