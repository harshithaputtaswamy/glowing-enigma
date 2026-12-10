from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send


class MaxBodySizeMiddleware:
    """ASGI middleware enforcing a strict upper bound on HTTP request body size."""

    def __init__(self, app: ASGIApp, *, max_bytes: int) -> None:
        self._app = app
        self._max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        if _header_exceeds_limit(scope, self._max_bytes):
            await _send_413(scope, receive, send)
            return

        body = await _read_bounded_body(receive, self._max_bytes)
        if body is None:
            await _send_413(scope, receive, send)
            return

        replay_receive = _build_replay_receive(body, receive)
        await self._app(scope, replay_receive, send)


def _header_exceeds_limit(scope: Scope, max_bytes: int) -> bool:
    for name, raw_value in scope.get("headers", ()):
        if name.lower() != b"content-length":
            continue
        try:
            return int(raw_value) > max_bytes
        except ValueError:
            return False
    return False


async def _read_bounded_body(receive: Receive, max_bytes: int) -> bytes | None:
    chunks: list[bytes] = []
    total_bytes = 0

    while True:
        message = await receive()
        if message["type"] != "http.request":
            return b"".join(chunks)

        chunk = message.get("body", b"")
        total_bytes += len(chunk)
        if total_bytes > max_bytes:
            return None
        chunks.append(chunk)

        if not message.get("more_body", False):
            return b"".join(chunks)


def _build_replay_receive(body: bytes, original_receive: Receive) -> Receive:
    sent = False

    async def replay_receive() -> Message:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return await original_receive()

    return replay_receive


async def _send_413(scope: Scope, receive: Receive, send: Send) -> None:
    response = JSONResponse(
        status_code=413,
        content={"detail": "Request payload exceeds maximum allowed size"},
    )
    await response(scope, receive, send)
