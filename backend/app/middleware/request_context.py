"""Request id + access log middleware (pure ASGI, so WebSockets pass through untouched)."""
import logging
import time
import uuid

from app.core.logging import request_id_var

log = logging.getLogger("app.access")


class RequestContextMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope.get("headers") or [])
        rid = headers.get(b"x-request-id", b"").decode("latin-1")[:64] or uuid.uuid4().hex[:16]
        token = request_id_var.set(rid)
        start = time.perf_counter()
        status = {"code": 500}

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                status["code"] = message["status"]
                message.setdefault("headers", []).append((b"x-request-id", rid.encode("latin-1")))
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            log.info("request", extra={"method": scope.get("method"), "path": scope.get("path"),
                                       "status": status["code"],
                                       "duration_ms": round((time.perf_counter() - start) * 1000, 1)})
            request_id_var.reset(token)
