# astrbot_plugin_whale_bridge · DSH B站伴侣 ↔ AstrBot 桥接插件

本插件运行在本地 AstrBot 中，与 `astrbot_plugin_bili_whale` **完全独立、互不冲突**。
仅在本机回环地址（默认 `127.0.0.1:8179`）开启带 Bearer Token 鉴权的轻量 HTTP 接口，接收 **DeepSeek Harness (DSH)** 插件 `dsh-plugin-bili-whale` 发来的视频分享与多轮对话请求。

## 核心特性

- **安全边界**：强制仅绑定 `127.0.0.1` / `::1` / `localhost`，拒绝暴露到局域网/公网；使用常量时间 `hmac.compare_digest` 校验 Bearer Token；请求体限制 64 KiB；服务端对单次会话追聊轮数与并发加硬锁。
- **人设与长期记忆融合**：自动加载绑定会话（或配置的 `persona_id`）完整人设与当前聊天模型；若本机启用了 `LivingMemory`，回复前自动检索相关记忆，并在交流结束时按精确作用域 `(session_id, persona_id, adapter_id)` 写入事件记忆。
- **克制择优 QQ 转分享**：在收尾阶段结合 `already_shared_to_owner`（目标用户是否已收到 B 站私信）与每日上限、冷却间隔、同 BV 去重账本，仅在评分达标时通过 QQ 私聊转分享给绑定用户。

## 使用说明

1. 在 AstrBot 插件配置页填写 `owner_qq`（或加载后在本人 QQ 私聊发送 `/鱼桥 绑定`），按需选择 `persona_id`（留空则跟随绑定私聊人设）和自定义 `auth_token`（留空则自动生成持久化密钥）。
2. 在本人 QQ 私聊发送 `/鱼桥 密钥` 获取 `astrbot_base_url` 与 `astrbot_token`，填入 DSH **设置 → B站养鱼 → 2. AstrBot 桥接通道** 并保存，点击 **测试桥接连通** 即可验证。
