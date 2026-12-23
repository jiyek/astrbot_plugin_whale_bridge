"""Loopback-only aiohttp HTTP server for astrbot_plugin_whale_bridge."""

from __future__ import annotations

import hmac
import json
import logging
from typing import Callable

from aiohttp import web

from .service import BridgeInputError, WhaleBridgeService
from .settings import LOOPBACK_HOSTS

logger = logging.getLogger("astrbot")


class WhaleBridgeServer:
    MAX_BODY_BYTES = 65536

    def __init__(
        self,
        service: WhaleBridgeService,
        *,
        host: str = "127.0.0.1",
        port: int = 8179,
        get_token: Callable[[], str],
    ):
        if host.strip().lower() not in LOOPBACK_HOSTS:
            raise ValueError("WhaleBridgeServer only binds to loopback addresses")
        self.service = service
        self.host = host.strip()
        self.port = int(port)
        self._get_token = get_token
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None
        self.bound_port: int = self.port

    def _authorized(self, request: web.Request) -> bool:
        expected = self._get_token().strip()
        if not expected:
            return False
        auth_header = request.headers.get("Authorization", "").strip()
        if not auth_header.lower().startswith("bearer "):
            return False
        provided = auth_header[7:].strip()
        if not provided:
            return False
        return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))

    @staticmethod
    def _json_response(status: int, payload: dict) -> web.Response:
        return web.Response(
            status=status,
            text=json.dumps(payload, ensure_ascii=False),
            content_type="application/json",
            charset="utf-8",
            headers={"Cache-Control": "no-store"},
        )

    async def _read_json(self, request: web.Request) -> dict:
        try:
            raw = await request.read()
        except web.HTTPRequestEntityTooLarge as exc:
            raise BridgeInputError("请求体超过 64 KiB 上限") from exc
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BridgeInputError("请求体必须是合法 JSON") from exc
        if not isinstance(data, dict):
            raise BridgeInputError("请求体必须是 JSON 对象")
        return data

    async def _dispatch(self, request: web.Request, action: str) -> web.Response:
        if not self._authorized(request):
            return self._json_response(
                401,
                {"ok": False, "code": "UNAUTHORIZED", "error": "Bearer Token 鉴权失败", "committed": False},
            )
        try:
            if action == "health":
                return self._json_response(200, await self.service.health_info())
            body = await self._read_json(request)
            if action == "test":
                return self._json_response(200, await self.service.handle_test(body))
            if action == "share":
                return self._json_response(200, await self.service.handle_share(body))
            if action == "reply":
                return self._json_response(200, await self.service.handle_reply(body))
            if action == "finish":
                return self._json_response(200, await self.service.handle_finish(body))
            return self._json_response(404, {"ok": False, "error": "Not found", "committed": False})
        except BridgeInputError as exc:
            return self._json_response(
                400,
                {"ok": False, "code": "INVALID_INPUT", "error": str(exc), "committed": False},
            )
        except Exception as exc:
            logger.warning("Whale bridge handler error (%s): %s", action, type(exc).__name__)
            return self._json_response(
                500,
                {
                    "ok": False,
                    "code": "INTERNAL_ERROR",
                    "error": f"桥接服务内部处理未完成（{type(exc).__name__}）",
                    "committed": action != "share",
                },
            )

    async def start(self) -> None:
        if self._runner is not None:
            return
        app = web.Application(client_max_size=self.MAX_BODY_BYTES)
        app.router.add_get("/health", lambda req: self._dispatch(req, "health"))
        app.router.add_post("/whale/test", lambda req: self._dispatch(req, "test"))
        app.router.add_post("/whale/share", lambda req: self._dispatch(req, "share"))
        app.router.add_post("/whale/reply", lambda req: self._dispatch(req, "reply"))
        app.router.add_post("/whale/finish", lambda req: self._dispatch(req, "finish"))

        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        self._runner = runner
        self._site = site
        sockets = getattr(site, "_server", None)
        if sockets and getattr(sockets, "sockets", None):
            self.bound_port = int(sockets.sockets[0].getsockname()[1])
        else:
            self.bound_port = self.port
        logger.info(
            "[whale_bridge] 本机桥接服务已监听 http://%s:%s (Bearer 鉴权已启用)",
            self.host,
            self.bound_port,
        )

    async def stop(self) -> None:
        runner = self._runner
        self._runner = None
        self._site = None
        if runner is not None:
            await runner.cleanup()
