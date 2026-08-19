"""Authentication as a dependency."""

from __future__ import annotations

from typing import Callable

from fastapi import HTTPException, Request

from ..auth import AuthError, Client


def require_scope(scope: str) -> Callable[[Request], Client]:
    def dependency(request: Request) -> Client:
        try:
            client = request.app.state.clients.authenticate(
                request.headers.get("authorization")
            )
        except AuthError as exc:
            raise HTTPException(401, {
                "code": "unauthorized", "message": str(exc), "detail": {},
            }) from exc
        if not client.may(scope):
            raise HTTPException(403, {
                "code": "insufficient_scope",
                "message": f"client {client.name!r} does not hold the {scope!r} scope",
                "detail": {"required": scope},
            })
        request.state.client = client
        return client

    return dependency
