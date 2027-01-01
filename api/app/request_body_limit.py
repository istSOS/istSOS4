from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send


class RequestBodyLimitMiddleware:
    def __init__(self, app: ASGIApp, max_request_body_bytes: int) -> None:
        if max_request_body_bytes <= 0:
            raise ValueError("max_request_body_bytes must be positive")
        self.app = app
        self.max_request_body_bytes = max_request_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        content_length = next(
            (
                value
                for name, value in scope.get("headers", [])
                if name.lower() == b"content-length"
            ),
            None,
        )
        if content_length is not None:
            try:
                declared_size = int(content_length)
            except ValueError:
                declared_size = 0
            if declared_size > self.max_request_body_bytes:
                await self._respond_too_large(scope, receive, send)
                return

        request_messages: list[Message] = []
        body_size = 0
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                request_messages.append(message)
                break
            if message["type"] != "http.request":
                request_messages.append(message)
                continue

            chunk = message.get("body", b"")
            if body_size + len(chunk) > self.max_request_body_bytes:
                await self._respond_too_large(scope, receive, send)
                return
            body_size += len(chunk)
            request_messages.append(message)
            if not message.get("more_body", False):
                break

        message_index = 0

        async def replay_receive() -> Message:
            nonlocal message_index
            if message_index < len(request_messages):
                message = request_messages[message_index]
                message_index += 1
                return message
            return await receive()

        await self.app(scope, replay_receive, send)

    async def _respond_too_large(
        self, scope: Scope, receive: Receive, send: Send
    ) -> None:
        response = JSONResponse(
            {"detail": "Request body exceeds the configured size limit"},
            status_code=413,
        )
        await response(scope, receive, send)
