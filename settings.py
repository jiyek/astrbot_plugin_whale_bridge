"""Validated settings for astrbot_plugin_whale_bridge."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from zoneinfo import ZoneInfo

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})


@dataclass
class BridgeSettings:
    listen_host: str = "127.0.0.1"
    listen_port: int = 8179
    auth_token: str = field(default="", repr=False)
    owner_qq: str = ""
    platform_id: str = "aiocqhttp"
    persona_id: str = ""
    provider_id: str = ""
    livingmemory_enabled: bool = True
    max_turns_per_session: int = 5
    llm_timeout_seconds: int = 60
    timezone: str = "Asia/Shanghai"
    forward_to_owner_enabled: bool = True
    forward_daily_limit: int = 2
    forward_cooldown_minutes: int = 180
    forward_dedup_days: int = 30
    forward_min_score: int = 8
    already_shared_min_score: int = 9

    @classmethod
    def from_mapping(cls, config: Mapping) -> BridgeSettings:
        values = {f.name: config[f.name] for f in fields(cls) if f.name in config}
        result = cls(**values)

        for key in (
            "listen_host",
            "auth_token",
            "owner_qq",
            "platform_id",
            "persona_id",
            "provider_id",
            "timezone",
        ):
            if not isinstance(getattr(result, key), str):
                raise ValueError(f"{key} 必须是字符串")

        result.listen_host = result.listen_host.strip() or "127.0.0.1"
        if result.listen_host.lower() not in LOOPBACK_HOSTS:
            raise ValueError("安全限制：listen_host 仅允许绑定回环地址（127.0.0.1、::1 或 localhost）")

        for key, low, high in (
            ("listen_port", 1024, 65535),
            ("max_turns_per_session", 0, 10),
            ("llm_timeout_seconds", 10, 300),
            ("forward_daily_limit", 0, 10),
            ("forward_cooldown_minutes", 1, 1440),
            ("forward_dedup_days", 1, 90),
            ("forward_min_score", 0, 10),
            ("already_shared_min_score", 0, 10),
        ):
            val = getattr(result, key)
            if isinstance(val, bool) or not isinstance(val, int) or not (low <= val <= high):
                raise ValueError(f"{key} 必须是 {low}～{high} 的整数")

        for key in ("livingmemory_enabled", "forward_to_owner_enabled"):
            if not isinstance(getattr(result, key), bool):
                raise ValueError(f"{key} 必须是布尔值")

        result.owner_qq = result.owner_qq.strip()
        if result.owner_qq and not result.owner_qq.isdigit():
            raise ValueError("owner_qq 必须为纯数字 QQ 号")

        result.platform_id = result.platform_id.strip() or "aiocqhttp"
        result.auth_token = result.auth_token.strip()
        if result.auth_token and (
            len(result.auth_token) < 6
            or len(result.auth_token) > 2048
            or any(ord(c) < 33 or ord(c) > 126 for c in result.auth_token)
        ):
            raise ValueError("auth_token 请设置至少 6 位、不含空白字符的单行 ASCII 密钥（或留空自动生成）")

        ZoneInfo(result.timezone)
        return result
