import asyncio

import pytest
from app.request_body_limit import RequestBodyLimitMiddleware


def run_request(body_chunks, headers=(), max_request_body_bytes=4):
    messages = [
        {
            "type": "http.request",
            "body": chunk,
            "more_body": index < len(body_chunks) - 1,
        }
        for index, chunk in enumerate(body_chunks)
    ]
    received = 0
    sent = []

    async def receive():
        nonlocal received
        received += 1
        if messages:
            return messages.pop(0)
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    async def app(scope, receive, send):
        body = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            body.extend(message.get("body", b""))
            if not message.get("more_body", False):
                break
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": bytes(body)})

    async def call_middleware():
        middleware = RequestBodyLimitMiddleware(app, max_request_body_bytes)
        scope = {
            "type": "http",
            "method": "POST",
            "path": "/",
            "headers": list(headers),
        }
        await middleware(scope, receive, send)

    asyncio.run(call_middleware())
    return sent, received


def test_rejects_declared_body_larger_than_limit_without_reading_it():
    sent, received = run_request(
        [b"oversized"],
        headers=[(b"content-length", b"9")],
    )

    assert sent[0]["status"] == 413
    assert received == 0


def test_rejects_streamed_body_larger_than_limit():
    sent, _ = run_request([b"abc", b"de"])

    assert sent[0]["status"] == 413


def test_allows_body_at_limit_and_delivers_it_unchanged():
    sent, _ = run_request([b"ab", b"cd"])

    assert sent[0]["status"] == 200
    assert sent[1]["body"] == b"abcd"


@pytest.mark.parametrize("limit", [0, -1])
def test_rejects_non_positive_limits(limit):
    with pytest.raises(ValueError, match="must be positive"):
        RequestBodyLimitMiddleware(lambda *_: None, limit)
