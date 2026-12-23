"""AstrBot Star plugin entry for astrbot_plugin_whale_bridge."""

from __future__ import annotations

import asyncio
import re
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, StarTools
from astrbot.core.star.filter.command import GreedyStr

try:
    from astrbot.api.provider import ProviderRequest
except ImportError:  # pragma: no cover
    ProviderRequest = Any  # type: ignore

try:
    from astrbot.api.agents import TextPart
except ImportError:  # pragma: no cover
    try:
        from astrbot.core.agent.message import TextPart
    except ImportError:  # pragma: no cover
        TextPart = None  # type: ignore

from .server import WhaleBridgeServer
from .service import BV_RE, WhaleBridgeService, clean_external_text
from .settings import BridgeSettings
from .state import BridgeStateStore

WHALE_QUERY_KEYWORDS = (
    "鱼",
    "它",
    "测试",
    "找你",
    "打招呼",
    "分享",
    "推了",
    "聊了",
    "说了",
    "视频",
    "b站",
    "B站",
    "桥",
)
_QQ_UMO_RE = re.compile(r"([^:\s]+):FriendMessage:([1-9][0-9]*)")


def _public_text(text: str, secrets: tuple[str, ...] = ()) -> str:
    if not isinstance(text, str) or not text.strip():
        return ""
    if any(secret and secret in text for secret in secrets if isinstance(secret, str)):
        return ""
    return text.strip()


async def _resolve_private_memory_target(context: Context, lm, umo: str):
    from data.plugins.astrbot_plugin_livingmemory.core.memory_scope import (
        GLOBAL_MEMORY_SCOPE,
        resolve_event_memory_access,
    )

    destination = _QQ_UMO_RE.fullmatch(umo) if isinstance(umo, str) else None
    if not destination:
        return None
    adapter, peer = destination.groups()
    platform = next(
        (
            meta
            for inst in context.platform_manager.platform_insts
            if (meta := inst.meta()).id == adapter
        ),
        None,
    )
    if platform is None or platform.name != "aiocqhttp":
        return None
    initializer = getattr(lm, "initializer", None)
    memory = getattr(initializer, "memory_engine", None)
    if not getattr(initializer, "is_initialized", False) or memory is None:
        return None
    config = lm.config_manager
    event = SimpleNamespace(
        unified_msg_origin=umo, sender_id=peer, platform=platform.name, group_id=""
    )
    access = await resolve_event_memory_access(config, context, event)
    if not access.allowed:
        return None
    scope = (
        access.scope if access.scope and access.scope != GLOBAL_MEMORY_SCOPE else umo
    )
    return memory, config, adapter, scope, access.persona_id


async def _send_onebot_private(platform, peer_id: int, text: str) -> bool | None:
    result = await asyncio.wait_for(
        platform.get_client().send_private_msg(
            user_id=peer_id,
            message=[{"type": "text", "data": {"text": text}}],
        ),
        timeout=30,
    )
    if result is False:
        return False
    if not isinstance(result, dict):
        return None
    status, code = result.get("status", "ok"), result.get("retcode", 0)
    if status == "async" or (code in (1, "1") and status != "failed"):
        return None
    return status == "ok" and code in (0, "0")


class WhaleBridgePlugin(Star):
    """Receive external Bili Whale video shares on 127.0.0.1, converse with active persona, save LivingMemory, and selectively forward to QQ."""

    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.settings = BridgeSettings.from_mapping(config)
        self.store: BridgeStateStore | None = None
        self.service: WhaleBridgeService | None = None
        self.server: WhaleBridgeServer | None = None
        self._active_token: str = ""
        self._token_from_config: bool = False
        self._closed = False

    async def initialize(self) -> None:
        data_dir = StarTools.get_data_dir("astrbot_plugin_whale_bridge")
        self.store = BridgeStateStore(data_dir / "state.json")
        self._active_token, self._token_from_config = self.store.ensure_or_load_token(
            self.settings.auth_token
        )
        self.service = WhaleBridgeService(
            self.settings,
            self.store,
            generate_fn=self._generate,
            send_qq_fn=self._send_qq,
            send_qq_with_reference_fn=self._send_qq,
            resolve_identity_fn=self._resolve_identity,
            recall_memory_fn=self._recall_livingmemory,
            write_memory_fn=self._write_livingmemory,
            livingmemory_status_fn=self._is_livingmemory_ready,
        )
        self.server = WhaleBridgeServer(
            self.service,
            host=self.settings.listen_host,
            port=self.settings.listen_port,
            get_token=lambda: self._active_token,
        )
        self._closed = False
        await self.server.start()
        if not self._token_from_config:
            logger.info(
                "[whale_bridge] 已加载自动生成的持久化鉴权密钥（可在主人 QQ 私聊发送 `/鱼桥 密钥` 查看，或在插件配置填写自定义 auth_token）。"
            )

    async def terminate(self) -> None:
        self._closed = True
        if self.server is not None:
            await self.server.stop()
            self.server = None

    async def _resolve_identity(self, umo: str) -> dict[str, str]:
        """Resolve provider_id, persona_id, persona_prompt, and adapter_id for the bound session."""
        adapter_id = umo.partition(":")[0] if ":" in umo else self.settings.platform_id
        provider_id = self.settings.provider_id
        if not provider_id and umo:
            try:
                provider_id = await self.context.get_current_chat_provider_id(umo)
            except Exception:
                provider_id = ""
        if not provider_id:
            using = self.context.get_using_provider()
            provider_id = using.meta().id if using is not None else ""

        manager = self.context.persona_manager
        persona = None
        persona_id = self.settings.persona_id.strip()
        if persona_id == "[%None]":
            persona_id = ""
        if persona_id:
            persona = manager.get_persona_v3_by_id(persona_id)
        elif umo:
            try:
                conv_mgr = self.context.conversation_manager
                cid = await conv_mgr.get_curr_conversation_id(umo)
                conv = await conv_mgr.get_conversation(umo, cid) if cid else None
                resolved_id, persona, _, _ = await manager.resolve_selected_persona(
                    umo=umo,
                    conversation_persona_id=getattr(conv, "persona_id", None),
                    platform_name="aiocqhttp",
                )
                if resolved_id:
                    persona_id = str(resolved_id)
            except Exception:
                persona = None

        prompt = persona.get("prompt", "") if isinstance(persona, dict) else ""
        return {
            "umo": umo,
            "adapter_id": adapter_id or self.settings.platform_id,
            "provider_id": provider_id,
            "persona_id": persona_id,
            "persona_prompt": prompt,
        }

    async def _generate(self, prompt: str, system_rules: str) -> str:
        if self._closed or self.service is None:
            raise RuntimeError("Bridge plugin is not active")
        umo = self.service.effective_umo()
        ident = await self._resolve_identity(umo)
        if not ident["provider_id"]:
            raise ValueError("No chat provider available in AstrBot")
        full_system = f"{ident['persona_prompt']}\n\n{system_rules}".strip()
        result = await asyncio.wait_for(
            self.context.llm_generate(
                chat_provider_id=ident["provider_id"],
                prompt=prompt,
                system_prompt=full_system,
            ),
            timeout=self.settings.llm_timeout_seconds,
        )
        return result.completion_text

    def _get_livingmemory_plugin(self) -> Any:
        if not self.settings.livingmemory_enabled:
            return None
        try:
            meta = self.context.get_registered_star("astrbot_plugin_livingmemory")
            lm = meta.star_cls if meta and meta.activated else None
            initializer = getattr(lm, "initializer", None)
            memory = getattr(initializer, "memory_engine", None)
            if getattr(initializer, "is_initialized", False) and memory is not None:
                if callable(getattr(memory, "add_memory", None)) and callable(
                    getattr(memory, "search_memories", None)
                ):
                    return lm
                logger.warning("Whale bridge LivingMemory engine API is unavailable")
        except Exception as exc:
            logger.warning(
                "Whale bridge LivingMemory readiness check failed: %s",
                type(exc).__name__,
            )
        return None

    def _is_livingmemory_ready(self) -> bool:
        return (
            not self._closed
            and self.service is not None
            and self._get_livingmemory_plugin() is not None
        )

    async def _recall_livingmemory(self, query: str) -> list[str]:
        service = self.service
        if self._closed or service is None:
            return []
        lm = self._get_livingmemory_plugin()
        if lm is None:
            return []
        try:
            from data.plugins.astrbot_plugin_livingmemory.core.memory_scope import (
                GLOBAL_MEMORY_SCOPE,
                adapter_access,
                parse_value_list,
                resolve_event_memory_access,
            )
            from data.plugins.astrbot_plugin_livingmemory.core.utils.memory_visibility import (
                normalize_disclosed,
                normalize_visibility,
            )

            secrets = (self._active_token, self.settings.auth_token)
            query = _public_text(query, secrets)
            umo = service.effective_umo()
            peer = umo.rpartition(":")[-1]
            if (
                not query
                or not umo
                or (self.settings.owner_qq and peer != self.settings.owner_qq)
            ):
                return []
            target = await _resolve_private_memory_target(self.context, lm, umo)
            if target is None:
                return []
            memory, config, adapter, scope, _ = target
            # The delivery resolver retains recipient scope. Native event policy supplies read-only scopes.
            event = SimpleNamespace(
                unified_msg_origin=umo,
                sender_id=peer,
                platform="aiocqhttp",
                group_id="",
            )
            access = await resolve_event_memory_access(config, self.context, event)
            if (
                not access.allowed
                or self._closed
                or self.service is not service
                or service.effective_umo() != umo
            ):
                return []
            filtering = config.get("filtering_settings", {}) or {}
            extra_scopes = []
            if umo not in parse_value_list(filtering.get("isolated_sessions")):
                extra_scopes = list(access.extra_read_scopes)
                if access.scope == GLOBAL_MEMORY_SCOPE:
                    extra_scopes.append(GLOBAL_MEMORY_SCOPE)
            configured_persona = self.settings.persona_id.strip()
            persona_id = access.recall_persona_id
            if filtering.get(
                "use_persona_filtering", True
            ) and configured_persona not in ("", "[%None]"):
                persona_id = configured_persona

            with adapter_access(config, adapter, write=False):
                results = await memory.search_memories(
                    query=query,
                    k=4,
                    session_id=scope,
                    persona_id=persona_id,
                    extra_scopes=extra_scopes,
                    track_access=False,
                )
            if (
                self._closed
                or self.service is not service
                or service.effective_umo() != umo
            ):
                return []
            snippets = []
            for item in results or []:
                metadata = getattr(item, "metadata", None) or {}
                if normalize_visibility(
                    metadata.get("visibility")
                ) != "public" or not normalize_disclosed(metadata.get("disclosed")):
                    continue
                content = clean_external_text(
                    _public_text(getattr(item, "content", ""), secrets), 300
                )
                if content:
                    snippets.append(content)
            return snippets[:4]
        except Exception as exc:
            logger.warning(
                "Whale bridge LivingMemory recall failed: %s", type(exc).__name__
            )
            return []

    async def _write_livingmemory(self, content: str, *, bvid: str = "") -> bool:
        service = self.service
        if self._closed or service is None:
            return False
        lm = self._get_livingmemory_plugin()
        if lm is None:
            return False
        try:
            from data.plugins.astrbot_plugin_livingmemory.core.memory_scope import (
                adapter_access,
            )

            content = _public_text(
                content, (self._active_token, self.settings.auth_token)
            )
            umo = service.effective_umo()
            if (
                not content
                or not umo
                or (
                    self.settings.owner_qq
                    and umo.rpartition(":")[-1] != self.settings.owner_qq
                )
            ):
                return False
            target = await _resolve_private_memory_target(self.context, lm, umo)
            if (
                target is None
                or self._closed
                or self.service is not service
                or service.effective_umo() != umo
            ):
                return False
            memory, config, adapter, scope, persona_id = target
            configured_persona = self.settings.persona_id.strip()
            if configured_persona not in ("", "[%None]"):
                persona_id = configured_persona
            metadata: dict[str, Any] = {
                "adapter_id": adapter,
                "source": "whale_bridge",
                "visibility": "public",
                "disclosed": True,
            }
            if BV_RE.fullmatch(bvid):
                metadata["bvid"] = bvid
            with adapter_access(config, adapter, write=True):
                await memory.add_memory(
                    content,
                    session_id=scope,
                    persona_id=persona_id,
                    importance=0.62,
                    metadata=metadata,
                    visibility="public",
                    disclosed=True,
                )
            return True
        except Exception as exc:
            logger.warning(
                "Whale bridge LivingMemory write failed: %s", type(exc).__name__
            )
            return False

    async def _send_qq(self, umo: str, text: str, *, reference: str = "") -> bool | None:
        if self._closed or self.store is None:
            return False
        parts = umo.split(":", 2)
        if len(parts) != 3 or parts[1] != "FriendMessage" or not parts[2].isdigit():
            return False
        if self.settings.owner_qq and parts[2] != self.settings.owner_qq:
            return False
        bound = self.store.data.get("target_umo", "")
        if bound and umo != bound:
            return False
        for platform in self.context.platform_manager.platform_insts:
            meta = platform.meta()
            if meta.id == parts[0] and meta.name == "aiocqhttp":
                return await _send_onebot_private(platform, int(parts[2]), text)
        return False

    def _access_error(self, event: AstrMessageEvent, *, binding: bool = False) -> str:
        if event.get_platform_name() != "aiocqhttp" or not event.is_private_chat():
            return "请在 OneBot/NapCat 的本人 QQ 私聊中使用 /鱼桥 指令。"
        if self._closed or self.store is None or self.service is None:
            return "鱼桥插件尚未就绪。"
        sender = str(event.get_sender_id())
        if not sender.isdigit():
            return "无法确认 QQ 私聊身份。"
        if self.settings.owner_qq and sender != self.settings.owner_qq:
            return "只有已配置的目标用户可以使用鱼桥管理指令。"
        bound = self.store.data.get("target_umo", "")
        if bound:
            if bound != event.unified_msg_origin:
                return "鱼桥已绑定其他 QQ 私聊会话。"
            return ""
        if binding:
            if self.settings.owner_qq or event.is_admin():
                return ""
            return "首次绑定需由 AstrBot 管理员执行，或先在插件配置填写 owner_qq。"
        if self.settings.owner_qq and sender == self.settings.owner_qq:
            return ""
        return "请先在本人 QQ 私聊发送 `/鱼桥 绑定`。"

    @filter.command("鱼桥", alias={"whalebridge"})
    async def bridge_command(self, event: AstrMessageEvent, args: GreedyStr):
        """在本人 QQ 私聊中管理外部 B 站伴侣桥接状态与密钥。"""
        parts = str(args).strip().split(maxsplit=1)
        action = parts[0] if parts else "帮助"
        error = self._access_error(event, binding=(action == "绑定"))
        if error:
            yield event.plain_result(error)
            return

        if action == "绑定":
            self.store.data["target_umo"] = event.unified_msg_origin
            self.store.save()
            yield event.plain_result(
                f"已绑定当前 QQ 私聊会话（{event.unified_msg_origin}）。\n"
                "可发送 `/鱼桥 密钥` 获取填入 DSH 养鱼插件的 Bearer Token，或 `/鱼桥 状态` 查看运行情况。"
            )
            return

        if action == "状态":
            info = await self.service.health_info()
            port = self.server.bound_port if self.server else self.settings.listen_port
            reply = (
                f"监听地址：http://{self.settings.listen_host}:{port}\n"
                f"绑定会话：{self.service.effective_umo() or '未绑定'}\n"
                f"当前人设：{info['persona_id']}\n"
                f"LivingMemory：{'已连接' if info['livingmemory_ready'] else '未就绪/本地记录模式'}\n"
                f"主动 QQ 转分享：{'开启' if info['forward_enabled'] else '关闭'}（今日 {info['forwards_today']}/{info['forward_daily_limit']} 条）"
            )
            yield event.plain_result(reply)
            return

        if action == "密钥":
            source_note = "来自插件配置 auth_token" if self._token_from_config else "自动生成并持久化"
            port = self.server.bound_port if self.server else self.settings.listen_port
            yield event.plain_result(
                f"DSH「设置 → B站养鱼」连接参数（请勿转发他人）：\n"
                f"astrbot_base_url: http://{self.settings.listen_host}:{port}\n"
                f"astrbot_token ({source_note}):\n{self._active_token}"
            )
            return

        if action == "重置密钥":
            if self._token_from_config:
                yield event.plain_result("当前密钥由插件配置页 auth_token 固定指定；如需修改请在 AstrBot 插件配置页更新。")
                return
            self._active_token = self.store.rotate_generated_token()
            yield event.plain_result(
                f"已重置桥接 Bearer Token，请同步更新到 DSH「设置 → B站养鱼」：\n{self._active_token}"
            )
            return

        if action == "记录":
            records = self.store.recent_interactions(limit=3)
            if not records:
                yield event.plain_result("还没有收到来自外部伴侣通道的测试招呼或视频分享记录。")
                return
            blocks = []
            for rec in reversed(records):
                v = rec.get("video") or {}
                title_part = (
                    "【后台连通测试招呼】"
                    if rec.get("kind") == "test" or not v.get("bvid")
                    else f"《{v.get('title', '')}》({v.get('bvid', '')})"
                )
                lines = [
                    f"{rec.get('at', '')[:19]} · {title_part}",
                    f"状态：{rec.get('forward_note', '')}",
                ]
                for turn in (rec.get("transcript") or [])[:10]:
                    if isinstance(turn, dict):
                        lines.append(f"  {turn.get('speaker', '')}：{turn.get('text', '')}")
                blocks.append("\n".join(lines))
            yield event.plain_result("最近与外部伴侣的真实后台对话原话：\n\n" + "\n\n".join(blocks))
            return

        yield event.plain_result(
            "/鱼桥 绑定 —— 绑定当前本人 QQ 私聊会话\n"
            "/鱼桥 状态 —— 查看监听端口、人设、LivingMemory 与今日转分享额度\n"
            "/鱼桥 密钥 —— 查看填入 DSH 养鱼设置的桥接地址与 Bearer Token\n"
            "/鱼桥 重置密钥 —— 轮换自动生成的 Bearer Token\n"
            "/鱼桥 记录 —— 查看最近后台桥接的逐句对话原话"
        )

    @filter.on_llm_request()
    async def inject_whale_ground_truth(
        self, event: AstrMessageEvent, req: ProviderRequest
    ) -> None:
        """Inject real whale bridge inbox state into owner QQ chat to prevent hallucinated bridge chats."""
        if self._closed or self.service is None or self.store is None:
            return
        try:
            if event.get_platform_name() != "aiocqhttp" or not event.is_private_chat():
                return
            target_umo = self.service.effective_umo()
            if not target_umo or event.unified_msg_origin != target_umo:
                return

            msg_text = str(getattr(event, "message_str", "") or "").strip()
            mentions_whale = any(kw in msg_text for kw in WHALE_QUERY_KEYWORDS)

            recent = self.store.recent_interactions(limit=2)
            has_fresh_record = False
            if recent:
                try:
                    last_dt = datetime.fromisoformat(str(recent[-1].get("at", "")))
                    has_fresh_record = abs((self.service.now() - last_dt).total_seconds()) <= 43200
                except Exception:
                    has_fresh_record = True

            if not mentions_whale and not has_fresh_record:
                return

            fact_block = self.service.format_ground_truth_block(limit=2)
            extra_parts = getattr(req, "extra_user_content_parts", None)
            if isinstance(extra_parts, list) and TextPart is not None:
                part = TextPart(text=fact_block)
                if hasattr(part, "mark_as_temp"):
                    part = part.mark_as_temp()
                extra_parts.append(part)
            elif hasattr(req, "system_prompt") and isinstance(req.system_prompt, str):
                req.system_prompt = f"{req.system_prompt}\n\n{fact_block}".strip()
        except Exception as exc:
            logger.debug("[whale_bridge] Ground truth injection skipped: %s", type(exc).__name__)
