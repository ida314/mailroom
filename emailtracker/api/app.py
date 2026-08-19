"""The application: liveness, readiness, auth wiring, and the version routers.

`/healthz` and `/readyz` are deliberately unversioned and unauthenticated. They exist for
systemd and podman healthchecks, not for consumers — an orchestrator probe must not break
when the API version moves, and must not need a credential to run.
"""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator, Optional

from fastapi import FastAPI, Request
from fastapi.exceptions import HTTPException as _HTTPException
from fastapi.responses import JSONResponse

from .. import (__version__, auth, classifier as classifier_mod, config, health,
                imapwrite, publish, store, sync as sync_mod)
from . import v1


def create_app(
    db_path: Optional[Path] = None,
    maildir: Optional[Path] = None,
    clients_file: Optional[Path] = None,
    *,
    run_sync: bool = False,
    sync_interval: Optional[int] = None,
    writer: Optional[imapwrite.ImapWriter] = None,
    allow_writes: bool = True,
    annotations_path: Optional[Path] = None,
    run_classifier: bool = False,
    labeller=None,
    run_dispatcher: bool = False,
    publishers=None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if app.state.syncer is not None:
            app.state.syncer.start(sync_interval)
        if app.state.classifier is not None:
            app.state.classifier.start()
        if app.state.dispatcher is not None:
            app.state.dispatcher.start()
        yield
        if app.state.dispatcher is not None:
            app.state.dispatcher.stop()
        if app.state.classifier is not None:
            app.state.classifier.stop()
        if app.state.syncer is not None:
            app.state.syncer.stop()

    app = FastAPI(
        lifespan=lifespan,
        title="email-tracker",
        version=__version__,
        description="The one service on this box that holds IMAP credentials.",
        docs_url=None,       # no UI
        redoc_url=None,
    )

    app.state.version = __version__
    app.state.started_at = time.monotonic()
    app.state.maildir = maildir if maildir is not None else config.MAILDIR
    app.state.db_path = Path(db_path or config.DB_PATH)
    app.state.annotations_path = Path(
        annotations_path if annotations_path is not None else config.ANNOTATIONS_PATH
    )
    # The writer connection: created once, used by the sync worker and by startup. HTTP
    # handlers never touch it — they get their own per-thread reader.
    app.state.conn = store.connect(app.state.db_path)
    app.state.clients = auth.load(
        clients_file if clients_file is not None else config.API_TOKENS_FILE
    )

    # The syncer holds the writer connection and the Maildir lock. When it is absent the
    # service still serves whatever the index already holds -- and says so, via
    # sync.state, rather than implying the mailbox is current.
    # Its own thread and its own connections. `labeller=None` is a working configuration,
    # not a broken one: the rules still run and the queue reports `rules_only` rather than
    # claiming a model looked and found nothing.
    app.state.classifier = None
    if run_classifier:
        chosen = labeller
        if chosen is None and config.CLASSIFY_ENABLED:
            chosen = classifier_mod.SirLabeller()
        app.state.classifier = classifier_mod.Classifier(
            app.state.db_path, app.state.annotations_path, labeller=chosen,
        )

    # Webhooks are an optimisation on a contract that already works without them: a
    # subscriber that is down, or absent entirely, costs latency and never delivery.
    subscribers = auth.subscribers(app.state.clients)
    app.state.dispatcher = None
    if run_dispatcher and subscribers:
        app.state.dispatcher = publish.Dispatcher(
            app.state.db_path, subscribers, publishers or (),
            annotations_path=app.state.annotations_path,
        )
    if app.state.classifier is not None and app.state.dispatcher is not None:
        app.state.classifier.on_change = app.state.dispatcher.nudge

    app.state.syncer = (
        sync_mod.Syncer(app.state.db_path, app.state.maildir,
                        annotations_path=app.state.annotations_path)
        if run_sync else None
    )

    # Writes need a credential, and an instance without one still serves reads rather
    # than refusing to start. The write endpoints say so explicitly instead of failing
    # in a way that looks like the mailbox rejected the change.
    if writer is not None:
        app.state.writer = writer
    elif not allow_writes:
        app.state.writer = None
    elif config.IMAP_HOST and config.IMAP_USER and config.IMAP_PASSWORD_FILE:
        app.state.writer = imapwrite.ImapWriter(imapwrite.connector(
            config.IMAP_HOST, config.IMAP_PORT, config.IMAP_USER,
            config.IMAP_PASSWORD_FILE,
        ))
    else:
        app.state.writer = None

    app.add_exception_handler(_HTTPException, http_exception_handler)
    app.include_router(v1.router)
    app.include_router(v1.public_router)

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, exc: Exception) -> JSONResponse:
        # Nothing about a message may reach an error payload — not a subject, not an
        # address. The type name is enough to correlate with a span.
        return JSONResponse(
            status_code=500,
            content={"error": {"code": "internal_error",
                               "message": type(exc).__name__, "detail": {}}},
        )

    @app.get("/healthz", include_in_schema=False)
    async def healthz() -> dict:
        """Constant, and it touches nothing.

        Answered before any database work so that an orchestrator poll can never be turned
        into the 500 page, and adds no load at whatever interval the probe runs.
        """
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    async def readyz(request: Request) -> JSONResponse:
        ready, checks = health.readiness(
            store.reader(app.state.db_path),
            app.state.maildir,
            uptime_seconds=time.monotonic() - app.state.started_at,
        )
        body: dict = {"status": "ready" if ready else "not_ready"}
        # The check map names folders and paths, so it is only returned to something that
        # authenticated. An unauthenticated probe still gets the verdict it needs.
        try:
            app.state.clients.authenticate(request.headers.get("authorization"))
            body["checks"] = checks
        except auth.AuthError:
            pass
        return JSONResponse(status_code=200 if ready else 503, content=body)

    return app


def _error_body(detail) -> dict:
    if isinstance(detail, dict) and "code" in detail:
        return {"error": detail}
    return {"error": {"code": "error", "message": str(detail), "detail": {}}}



async def http_exception_handler(request: Request, exc: _HTTPException) -> JSONResponse:
    """Every non-2xx wears the same envelope, so a consumer parses one shape."""
    return JSONResponse(status_code=exc.status_code, content=_error_body(exc.detail))
