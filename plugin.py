"""上下文状态摘要持久化插件（context-summary-persist）。

监听 ``maisaka.planner.before_request``：
1. 请求中出现宿主生成的「【上下文状态摘要-内部参考】」时，自动原子落盘保存；
2. MaiBot 重启后请求中尚未出现新摘要时，按配置自动补回上次保存的摘要；
3. 支持在 WebUI 侧栏页面预览所有已保存摘要与历史快照、在线编辑保存，以及一键选中某条摘要直接覆盖当前上下文摘要；
4. 收到 ``/clear`` 指令时自动清空对应会话的持久化缓存，避免旧摘要复活；
5. 所有功能均在 WebUI 配置页提供独立中文开关与说明。
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime
from typing import Any, ClassVar, Dict, List, Literal, Mapping, Optional, Tuple

import time

from maibot_sdk import API, Command, Field, HookHandler, MaiBotPlugin, PluginConfigBase
from maibot_sdk.types import ErrorPolicy, HookMode, HookOrder

from .store import (
    SUMMARY_PREFIX,
    SessionSummaryRecord,
    SummaryStore,
    build_restored_summary_text,
    compute_content_hash,
    format_age_text,
    format_saved_time,
)

_STREAM_CACHE_TTL_SECONDS = 60.0
_STREAM_REFRESH_MIN_INTERVAL_SECONDS = 5.0
_COMMAND_PREFIX_PATTERN = r"^\s*(?:@[^\s@/]+\s*)*"


def _ui_field(
    *,
    default: Any = ...,
    default_factory: Any = None,
    label: str,
    hint: str,
    order: int,
    **kwargs: Any,
) -> Any:
    """构造带中文标题、灰色说明与排序的 WebUI 配置字段（对齐 SnowLuma 风格）。"""

    extra = dict(kwargs.pop("json_schema_extra", None) or {})
    extra.update({"label": label, "hint": hint, "order": order})
    if default_factory is not None:
        return Field(default_factory=default_factory, description=hint, json_schema_extra=extra, **kwargs)
    return Field(default=default, description=hint, json_schema_extra=extra, **kwargs)


# ---------------------------------------------------------------------------
# WebUI 配置模型（全中文标题与说明，每个功能均提供独立开关）
# ---------------------------------------------------------------------------


class BasicSection(PluginConfigBase):
    """基础运行开关配置。"""

    __ui_label__: ClassVar[str] = "基础设置"
    __ui_icon__: ClassVar[str] = "settings"
    __ui_order__: ClassVar[int] = 0

    config_version: str = _ui_field(
        default="1.0.0",
        label="配置版本",
        hint="配置结构版本号，由插件自动维护，通常无需手动修改。",
        order=0,
    )
    enabled: bool = _ui_field(
        default=True,
        label="启用上下文摘要持久化",
        hint="插件总开关。关闭后停止自动保存、重启恢复、覆盖注入、跟随 /clear 清理与管理命令。",
        order=1,
    )


class ScopeSection(PluginConfigBase):
    """决定哪些聊天会话参与摘要保存与恢复。"""

    __ui_label__: ClassVar[str] = "生效范围"
    __ui_icon__: ClassVar[str] = "filter"
    __ui_order__: ClassVar[int] = 10

    enable_private_chat: bool = _ui_field(
        default=True,
        label="私聊启用",
        hint="开启后，对私聊会话自动保存并在重启后恢复上下文状态摘要。",
        order=0,
    )
    enable_group_chat: bool = _ui_field(
        default=False,
        label="群聊启用",
        hint="开启后，对群聊会话同样启用状态摘要保存与恢复（默认关闭，群聊话题切换通常较快）。",
        order=1,
    )
    session_list_mode: Literal["blacklist", "whitelist"] = _ui_field(
        default="blacklist",
        label="会话名单模式",
        hint="blacklist = 名单内的会话不生效；whitelist = 仅名单内的会话生效。",
        order=2,
    )
    session_list: List[str] = _ui_field(
        default_factory=list,
        label="会话 ID 名单",
        hint="配合上方黑白名单模式使用，填写完整 session_id；留空表示不按名单过滤。",
        order=3,
    )


class PersistenceSection(PluginConfigBase):
    """控制摘要自动保存、重启恢复、过期保护与提示格式。"""

    __ui_label__: ClassVar[str] = "保存与恢复"
    __ui_icon__: ClassVar[str] = "database"
    __ui_order__: ClassVar[int] = 20

    enable_auto_save: bool = _ui_field(
        default=True,
        label="启用自动保存",
        hint="开启后，每当宿主生成新的【上下文状态摘要-内部参考】时自动原子落盘。",
        order=0,
    )
    enable_auto_restore: bool = _ui_field(
        default=True,
        label="启用重启自动恢复",
        hint="开启后，重启 MaiBot 导致内存中尚无宿主摘要时，自动补回上次保存的摘要。",
        order=1,
    )
    enable_clear_on_reset: bool = _ui_field(
        default=True,
        label="跟随 /clear 自动清理",
        hint="开启后，收到 /clear 清空上下文指令时同步删除该会话已存摘要，防止旧摘要复活。",
        order=2,
    )
    enable_expiration: bool = _ui_field(
        default=True,
        label="启用过期保护",
        hint="开启后，超过有效期的陈旧摘要将不再自动恢复，避免过时状态污染新对话。",
        order=3,
    )
    expire_hours: float = _ui_field(
        default=48.0,
        label="摘要有效期（小时）",
        hint="仅在开启「启用过期保护」时生效；超过此时长的未更新摘要跳过自动恢复。",
        order=4,
        ge=0.5,
        le=720.0,
    )
    enable_restore_note: bool = _ui_field(
        default=False,
        label="恢复时附带保存时间备注",
        hint="默认关闭（原样恢复）。开启后会在恢复摘要顶部加一句保存时间提示，避免模型把旧状态当成此刻正在发生。",
        order=5,
    )


class BackupSection(PluginConfigBase):
    """保存多份旧版本摘要快照，供预览和一键回滚替换。"""

    __ui_label__: ClassVar[str] = "历史快照"
    __ui_icon__: ClassVar[str] = "history"
    __ui_order__: ClassVar[int] = 30

    enable_history_backup: bool = _ui_field(
        default=True,
        label="启用历史快照备份",
        hint="开启后，新摘要覆盖旧摘要时自动把旧版本存入历史快照列表，可在侧栏页面随时预览或替换回滚。",
        order=0,
    )
    history_max_count: int = _ui_field(
        default=5,
        label="每会话最大历史份数",
        hint="每个会话最多保留多少份历史摘要快照，超出后自动淘汰最早的一份。",
        order=1,
        ge=1,
        le=50,
    )


class CommandSection(PluginConfigBase):
    """控制聊天内管理命令是否启用。"""

    __ui_label__: ClassVar[str] = "管理命令"
    __ui_icon__: ClassVar[str] = "terminal"
    __ui_order__: ClassVar[int] = 40

    enable_command: bool = _ui_field(
        default=True,
        label="启用 /csum 管理命令",
        hint="开启后，操作员可在聊天中使用 /csum status 查看缓存状态、/csum clear 清空当前会话摘要。",
        order=0,
    )


class ContextSummaryPersistConfig(PluginConfigBase):
    """上下文状态摘要持久化配置。"""

    plugin: BasicSection = Field(default_factory=BasicSection)
    scope: ScopeSection = Field(default_factory=ScopeSection)
    persistence: PersistenceSection = Field(default_factory=PersistenceSection)
    backup: BackupSection = Field(default_factory=BackupSection)
    command: CommandSection = Field(default_factory=CommandSection)


# ---------------------------------------------------------------------------
# 纯逻辑辅助函数
# ---------------------------------------------------------------------------


def extract_item_text(item: Mapping[str, Any]) -> str:
    """提取 Prompt Item 的全部文本内容。"""

    parts = item.get("parts")
    if not isinstance(parts, list):
        return ""
    texts: List[str] = []
    for part in parts:
        if isinstance(part, Mapping) and part.get("type") == "text":
            value = part.get("text")
            if isinstance(value, str):
                texts.append(value)
    return "".join(texts)


def find_native_summary_item(items: List[Dict[str, Any]]) -> Optional[Tuple[int, str, str]]:
    """查找请求 items 中已有的【上下文状态摘要-内部参考】条目，返回 (索引, 正文, 时间戳)。"""

    for index, item in enumerate(items):
        if not isinstance(item, Mapping):
            continue
        if item.get("item_type") != "UserMessageItem":
            continue
        text = extract_item_text(item).strip()
        if text.startswith(SUMMARY_PREFIX):
            meta = item.get("meta")
            timestamp = str(meta.get("timestamp") or "") if isinstance(meta, Mapping) else ""
            return index, text, timestamp
    return None


def find_summary_insert_index(items: List[Dict[str, Any]]) -> int:
    """计算恢复摘要应插入的位置（紧跟在前置 SystemMessageItem 之后）。"""

    insert_at = 0
    for index, item in enumerate(items):
        if isinstance(item, Mapping) and item.get("item_type") == "SystemMessageItem":
            insert_at = index + 1
        else:
            break
    return insert_at


def extract_inbound_command_text(message: Mapping[str, Any]) -> str:
    """从入站序列化 SessionMessage 中提取命令文本，兼容群聊前导 @当前机器人。"""

    text = ""
    for key in ("processed_plain_text", "plain_text", "text"):
        value = message.get(key)
        if isinstance(value, str) and value.strip():
            text = value.strip()
            break

    raw_message = message.get("raw_message")
    if not text and isinstance(raw_message, list):
        pieces: List[str] = []
        for segment in raw_message:
            if isinstance(segment, Mapping) and segment.get("type") == "text":
                data = segment.get("data")
                if isinstance(data, str):
                    pieces.append(data)
        text = "".join(pieces).strip()

    if not text or not text.startswith("@") or not isinstance(raw_message, list):
        return text

    account_id = str(message.get("account_id") or "").strip()
    if not account_id:
        return text

    for segment in raw_message:
        if not isinstance(segment, Mapping):
            break
        seg_type = segment.get("type")
        if seg_type == "text":
            seg_data = str(segment.get("data") or "")
            if not seg_data.strip():
                continue
            break
        if seg_type != "at":
            break
        at_data = segment.get("data")
        if not isinstance(at_data, Mapping):
            break
        if str(at_data.get("target_user_id") or "").strip() != account_id:
            break
        name = str(
            at_data.get("target_user_cardname")
            or at_data.get("target_user_nickname")
            or at_data.get("target_user_id")
            or ""
        ).strip()
        prefix = f"@{name}"
        if not name or not text.startswith(prefix):
            break
        remainder = text[len(prefix) :]
        if remainder and not remainder[0].isspace():
            break
        text = remainder.lstrip()
    return text


def session_allowed_by_list(session_id: str, session_list: List[str], mode: str) -> bool:
    """根据黑/白名单过滤会话。"""

    normalized_set = {str(item).strip() for item in (session_list or []) if str(item).strip()}
    if mode == "whitelist":
        return bool(normalized_set) and session_id in normalized_set
    return session_id not in normalized_set


def _make_preview_snippet(content: str, max_chars: int = 120) -> str:
    lines = [line.strip() for line in content.splitlines() if line.strip() and not line.strip().startswith(SUMMARY_PREFIX)]
    joined = " ".join(lines) or content.strip()
    return joined if len(joined) <= max_chars else (joined[:max_chars] + "…")


# ---------------------------------------------------------------------------
# 插件主体
# ---------------------------------------------------------------------------


class ContextSummaryPersistPlugin(MaiBotPlugin):
    """自动保存、重启恢复并支持 WebUI 预览/编辑/替换注入上下文状态摘要的插件。"""

    config_model = ContextSummaryPersistConfig

    def __init__(self) -> None:
        super().__init__()
        self._store: Optional[SummaryStore] = None
        self._stream_cache: Dict[str, Mapping[str, Any]] = {}
        self._stream_cache_ts: float = 0.0
        self._last_refresh_attempt_ts: float = 0.0
        self._restored_logged_hashes: Dict[str, str] = {}
        self._last_native_hashes: Dict[str, str] = {}

    @property
    def store(self) -> SummaryStore:
        if self._store is None:
            self._store = SummaryStore(self.ctx.paths.data_dir)
        return self._store

    # ---------- 生命周期 ----------

    async def on_load(self) -> None:
        self._store = SummaryStore(self.ctx.paths.data_dir)
        cfg = self.config
        self.ctx.logger.info(
            "上下文状态摘要持久化已加载：总开关=%s 私聊=%s 群聊=%s 自动保存=%s 自动恢复=%s "
            "跟随/clear=%s 过期保护=%s(%.1fh) 时间备注=%s 历史备份=%s(%d份) 命令=%s",
            cfg.plugin.enabled,
            cfg.scope.enable_private_chat,
            cfg.scope.enable_group_chat,
            cfg.persistence.enable_auto_save,
            cfg.persistence.enable_auto_restore,
            cfg.persistence.enable_clear_on_reset,
            cfg.persistence.enable_expiration,
            cfg.persistence.expire_hours,
            cfg.persistence.enable_restore_note,
            cfg.backup.enable_history_backup,
            cfg.backup.history_max_count,
            cfg.command.enable_command,
        )

    async def on_unload(self) -> None:
        self._stream_cache.clear()
        self._restored_logged_hashes.clear()
        self._last_native_hashes.clear()
        self.ctx.logger.info("上下文状态摘要持久化已卸载")

    async def on_config_update(self, scope: str, config_data: Dict[str, Any], version: str) -> None:
        del config_data, version
        self.ctx.logger.info("上下文状态摘要持久化：配置已热更新（scope=%s）", scope)

    # ---------- 聊天流与范围判定 ----------

    async def _refresh_stream_cache(self, *, force: bool = False) -> Dict[str, Mapping[str, Any]]:
        now = time.time()
        if not force and self._stream_cache and (now - self._stream_cache_ts) < _STREAM_CACHE_TTL_SECONDS:
            return self._stream_cache
        if not force and (now - self._last_refresh_attempt_ts) < _STREAM_REFRESH_MIN_INTERVAL_SECONDS:
            return self._stream_cache

        self._last_refresh_attempt_ts = now
        try:
            response = await self.ctx.chat.get_all_streams()
        except Exception as exc:  # noqa: BLE001
            self.ctx.logger.warning("上下文状态摘要持久化：查询聊天流列表失败 %s", exc)
            return self._stream_cache

        streams: Any = response.get("streams") if isinstance(response, Mapping) else response
        mapping: Dict[str, Mapping[str, Any]] = {}
        for stream in streams or []:
            if not isinstance(stream, Mapping):
                continue
            sid = str(stream.get("stream_id") or stream.get("session_id") or "").strip()
            if sid:
                mapping[sid] = stream
        self._stream_cache = mapping
        self._stream_cache_ts = now
        return mapping

    async def _get_stream_info(self, session_id: str) -> Optional[Mapping[str, Any]]:
        if not session_id:
            return None
        cache = await self._refresh_stream_cache(force=False)
        found = cache.get(session_id)
        if found is not None:
            return found
        if (time.time() - self._last_refresh_attempt_ts) >= _STREAM_REFRESH_MIN_INTERVAL_SECONDS:
            cache = await self._refresh_stream_cache(force=True)
            return cache.get(session_id)
        return None

    @staticmethod
    def _stream_is_group(stream: Optional[Mapping[str, Any]]) -> Optional[bool]:
        if not stream:
            return None
        return (
            bool(stream.get("is_group_session"))
            or str(stream.get("chat_type") or "").lower() == "group"
            or bool(stream.get("group_id"))
        )

    @staticmethod
    def _stream_display_name(session_id: str, stream: Optional[Mapping[str, Any]]) -> str:
        if not stream:
            return f"会话 {session_id[:12]}"
        group_name = str(stream.get("group_name") or "").strip()
        group_id = str(stream.get("group_id") or "").strip()
        user_nick = str(stream.get("user_nickname") or stream.get("nickname") or "").strip()
        user_id = str(stream.get("user_id") or "").strip()
        if group_name or group_id:
            return f"{group_name} ({group_id})" if (group_name and group_id) else (group_name or f"群 {group_id}")
        if user_nick or user_id:
            return f"{user_nick} ({user_id})" if (user_nick and user_id) else (user_nick or f"用户 {user_id}")
        return f"会话 {session_id[:12]}"

    async def _is_session_enabled(self, session_id: str) -> bool:
        if not session_id:
            return False
        scope = self.config.scope
        if not (scope.enable_private_chat or scope.enable_group_chat):
            return False
        if not session_allowed_by_list(session_id, scope.session_list, scope.session_list_mode):
            return False
        if scope.enable_private_chat and scope.enable_group_chat:
            return True

        stream = await self._get_stream_info(session_id)
        is_group = self._stream_is_group(stream)
        if is_group is None:
            self.ctx.logger.debug("上下文状态摘要持久化：未查到会话 %s 类型，暂跳过处理", session_id[:12])
            return False
        return scope.enable_group_chat if is_group else scope.enable_private_chat

    # ---------- Hooks ----------

    @HookHandler(
        "maisaka.planner.before_request",
        name="persist_or_restore_context_summary",
        description="自动保存宿主新状态摘要；重启缺少摘要或手动覆盖时按配置注入摘要",
        mode=HookMode.BLOCKING,
        order=HookOrder.EARLY,
        error_policy=ErrorPolicy.SKIP,
        timeout_ms=2000,
    )
    async def handle_planner_before_request(
        self,
        items: Optional[List[Dict[str, Any]]] = None,
        item_schema_version: int = 1,
        session_id: str = "",
        hook_name: str = "",
        **kwargs: Any,
    ) -> Dict[str, Any]:
        del hook_name
        cfg = self.config
        if not cfg.plugin.enabled or not session_id or not isinstance(items, list):
            return {"action": "continue"}
        # 宿主 run_sub_agent（如 expression_selector）也会经过 chat_loop_step 并传入 tool_definitions=[]，
        # 且刻意剥离了 ContextSummaryMessage；不能把主规划器摘要误注入到无工具子代理请求中。
        tool_definitions = kwargs.get("tool_definitions")
        if isinstance(tool_definitions, list) and len(tool_definitions) == 0:
            return {"action": "continue"}
        if not await self._is_session_enabled(session_id):
            return {"action": "continue"}

        native = find_native_summary_item(items)
        existing = self.store.load(session_id)

        if native is not None:
            native_index, summary_text, source_ts = native
            native_hash = compute_content_hash(summary_text.strip())
            self._last_native_hashes[session_id] = native_hash

            # 若用户手动选择/编辑并启用了直接覆盖，且宿主仍发送覆盖时的那份原生摘要，则直接替换当前摘要。
            if existing is not None and existing.override_active:
                same_host_summary = bool(existing.override_host_hash) and (existing.override_host_hash == native_hash)
                if same_host_summary:
                    updated_items = deepcopy(items)
                    replacement_item = deepcopy(updated_items[native_index])
                    replacement_item["parts"] = [{"type": "text", "text": existing.content}]
                    meta = dict(replacement_item.get("meta") or {})
                    meta["item_id"] = f"csp-ovr-{existing.content_hash[:16]}"
                    replacement_item["meta"] = meta
                    updated_items[native_index] = replacement_item
                    if self._restored_logged_hashes.get(session_id) != f"ovr:{existing.content_hash}":
                        self._restored_logged_hashes[session_id] = f"ovr:{existing.content_hash}"
                        self.ctx.logger.info(
                            "上下文状态摘要持久化：已用手动选定摘要直接覆盖会话 %s 的当前摘要（长度=%d）",
                            session_id[:12],
                            len(existing.content),
                        )
                    return {
                        "action": "continue",
                        "modified_kwargs": dict(
                            kwargs,
                            items=updated_items,
                            item_schema_version=item_schema_version,
                            session_id=session_id,
                        ),
                    }
                # 宿主产生了不同于覆盖基准的全新摘要：自动解除旧覆盖，回归宿主最新摘要。
                self.ctx.logger.info(
                    "上下文状态摘要持久化：检测到会话 %s 宿主生成了全新压缩摘要，自动结束手动覆盖%s",
                    session_id[:12],
                    "并保存新摘要" if cfg.persistence.enable_auto_save else "",
                )
                if not cfg.persistence.enable_auto_save:
                    self.store.cancel_override(session_id)

            self._restored_logged_hashes.pop(session_id, None)
            if cfg.persistence.enable_auto_save:
                record, changed = self.store.save(
                    session_id,
                    summary_text,
                    source_timestamp=source_ts,
                    keep_history=cfg.backup.enable_history_backup,
                    max_history=cfg.backup.history_max_count,
                )
                if changed:
                    self.ctx.logger.info(
                        "上下文状态摘要持久化：已保存新摘要（session=%s 长度=%d 历史快照=%d）",
                        session_id[:12],
                        len(record.content),
                        len(record.history),
                    )
            return {"action": "continue"}

        # 请求中暂无宿主原生摘要（例如重启后），记录宿主当前无摘要状态。
        self._last_native_hashes[session_id] = ""
        if existing is None:
            return {"action": "continue"}
        if not existing.override_active and not cfg.persistence.enable_auto_restore:
            return {"action": "continue"}
        if not existing.override_active and self.store.is_expired(
            existing,
            enable_expiration=cfg.persistence.enable_expiration,
            expire_hours=cfg.persistence.expire_hours,
        ):
            self.ctx.logger.info(
                "上下文状态摘要持久化：会话 %s 缓存摘要已超过 %.1f 小时有效期，跳过恢复",
                session_id[:12],
                cfg.persistence.expire_hours,
            )
            return {"action": "continue"}

        restored_text = (
            existing.content.strip()
            if existing.override_active
            else build_restored_summary_text(
                existing,
                add_restore_note=cfg.persistence.enable_restore_note,
            )
        )
        restored_timestamp = existing.source_timestamp or datetime.fromtimestamp(existing.saved_at).isoformat()
        restored_item: Dict[str, Any] = {
            "item_type": "UserMessageItem",
            "meta": {
                "item_id": f"csp-{existing.content_hash[:16]}",
                "logical_turn_id": None,
                "timestamp": restored_timestamp,
            },
            "parts": [{"type": "text", "text": restored_text}],
        }

        updated_items = deepcopy(items)
        insert_index = find_summary_insert_index(updated_items)
        updated_items.insert(insert_index, restored_item)
        if self._restored_logged_hashes.get(session_id) != existing.content_hash:
            self._restored_logged_hashes[session_id] = existing.content_hash
            self.ctx.logger.info(
                "上下文状态摘要持久化：已为会话 %s 补回%s摘要（保存于 %s，长度=%d；后续轮次静默复用直至宿主生成新摘要）",
                session_id[:12],
                "手动选定" if existing.override_active else "重启前",
                format_saved_time(existing.saved_at),
                len(existing.content),
            )
        else:
            self.ctx.logger.debug(
                "上下文状态摘要持久化：继续复用会话 %s 持久化摘要（保存于 %s，长度=%d）",
                session_id[:12],
                format_saved_time(existing.saved_at),
                len(existing.content),
            )
        return {
            "action": "continue",
            "modified_kwargs": dict(
                kwargs,
                items=updated_items,
                item_schema_version=item_schema_version,
                session_id=session_id,
            ),
        }

    @HookHandler(
        "chat.receive.after_process",
        name="clear_summary_on_context_reset",
        description="收到 /clear 指令时同步清理对应会话的持久化状态摘要",
        mode=HookMode.OBSERVE,
        order=HookOrder.NORMAL,
        error_policy=ErrorPolicy.SKIP,
        timeout_ms=1000,
    )
    async def handle_inbound_clear_check(
        self,
        message: Optional[Dict[str, Any]] = None,
        hook_name: str = "",
        **kwargs: Any,
    ) -> Dict[str, Any]:
        del hook_name, kwargs
        cfg = self.config
        if not cfg.plugin.enabled or not cfg.persistence.enable_clear_on_reset:
            return {"action": "continue"}
        if not isinstance(message, Mapping) or message.get("is_notify"):
            return {"action": "continue"}
        text = extract_inbound_command_text(message)
        if text != "/clear":
            return {"action": "continue"}
        session_id = str(message.get("session_id") or "").strip()
        if session_id:
            self._restored_logged_hashes.pop(session_id, None)
            self._last_native_hashes.pop(session_id, None)
            if self.store.clear(session_id):
                self.ctx.logger.info(
                    "上下文状态摘要持久化：检测到 /clear 指令，已清空会话 %s 的持久化摘要",
                    session_id[:12],
                )
        return {"action": "continue"}

    # ---------- WebUI 侧栏管理页 API ----------

    async def _build_webui_state(self) -> Dict[str, Any]:
        cfg = self.config
        now = time.time()
        streams = await self._refresh_stream_cache(force=False)
        records = self.store.list_all()
        sessions: List[Dict[str, Any]] = []
        for record in records:
            stream = streams.get(record.session_id)
            is_group = self._stream_is_group(stream)
            expired = self.store.is_expired(
                record,
                enable_expiration=cfg.persistence.enable_expiration,
                expire_hours=cfg.persistence.expire_hours,
                now=now,
            )
            history_list = [
                {
                    "content": item.content,
                    "content_hash": item.content_hash,
                    "saved_at": item.saved_at,
                    "saved_at_text": format_saved_time(item.saved_at),
                    "age_text": format_age_text(now - item.saved_at),
                    "char_count": len(item.content),
                    "preview": _make_preview_snippet(item.content),
                }
                for item in record.history
            ]
            sessions.append(
                {
                    "session_id": record.session_id,
                    "display_name": self._stream_display_name(record.session_id, stream),
                    "chat_type": "group" if is_group is True else ("private" if is_group is False else "unknown"),
                    "content": record.content,
                    "content_hash": record.content_hash,
                    "saved_at": record.saved_at,
                    "saved_at_text": format_saved_time(record.saved_at),
                    "age_text": format_age_text(now - record.saved_at),
                    "char_count": len(record.content),
                    "preview": _make_preview_snippet(record.content),
                    "expired": expired,
                    "override_active": record.override_active,
                    "history": history_list,
                }
            )
        return {
            "plugin_enabled": cfg.plugin.enabled,
            "switches": {
                "enable_auto_save": cfg.persistence.enable_auto_save,
                "enable_auto_restore": cfg.persistence.enable_auto_restore,
                "enable_expiration": cfg.persistence.enable_expiration,
                "expire_hours": cfg.persistence.expire_hours,
                "enable_restore_note": cfg.persistence.enable_restore_note,
                "enable_history_backup": cfg.backup.enable_history_backup,
                "history_max_count": cfg.backup.history_max_count,
            },
            "sessions": sessions,
        }

    @API("summary_state", description="读取所有会话已保存的上下文状态摘要与历史快照")
    async def api_summary_state(self) -> Dict[str, Any]:
        return await self._build_webui_state()

    @API("summary_select", description="选中某条历史快照直接覆盖当前会话的上下文摘要")
    async def api_summary_select(self, session_id: str, content_hash: str) -> Dict[str, Any]:
        sid = session_id.strip()
        target_hash = content_hash.strip()
        if not sid or not target_hash:
            raise ValueError("缺少会话 ID 或目标快照哈希")
        observed_host_hash = self._last_native_hashes[sid] if sid in self._last_native_hashes else None
        updated = self.store.select_history_snapshot(
            sid,
            target_hash,
            host_hash=observed_host_hash,
            keep_history=self.config.backup.enable_history_backup,
            max_history=self.config.backup.history_max_count,
        )
        if updated is None:
            raise ValueError("未找到对应的会话或历史快照")
        self._restored_logged_hashes.pop(sid, None)
        self.ctx.logger.info(
            "上下文状态摘要持久化：WebUI 已选中快照覆盖会话 %s 当前摘要（长度=%d）",
            sid[:12],
            len(updated.content),
        )
        return await self._build_webui_state()

    @API("summary_save_edit", description="保存编辑后的摘要正文并直接覆盖当前会话上下文摘要")
    async def api_summary_save_edit(self, session_id: str, content: str) -> Dict[str, Any]:
        sid = session_id.strip()
        if not sid:
            raise ValueError("缺少会话 ID")
        if not content or not content.strip():
            raise ValueError("摘要内容不能为空")
        observed_host_hash = self._last_native_hashes[sid] if sid in self._last_native_hashes else None
        updated = self.store.apply_override(
            sid,
            content,
            host_hash=observed_host_hash,
            keep_history=self.config.backup.enable_history_backup,
            max_history=self.config.backup.history_max_count,
        )
        self._restored_logged_hashes.pop(sid, None)
        self.ctx.logger.info(
            "上下文状态摘要持久化：WebUI 已保存编辑摘要并覆盖会话 %s 当前摘要（长度=%d）",
            sid[:12],
            len(updated.content),
        )
        return await self._build_webui_state()

    @API("summary_cancel_override", description="取消手动覆盖，恢复跟随宿主自动保存")
    async def api_summary_cancel_override(self, session_id: str) -> Dict[str, Any]:
        sid = session_id.strip()
        if not sid:
            raise ValueError("缺少会话 ID")
        self.store.cancel_override(sid)
        self._restored_logged_hashes.pop(sid, None)
        self.ctx.logger.info("上下文状态摘要持久化：WebUI 已取消会话 %s 的手动覆盖", sid[:12])
        return await self._build_webui_state()

    @API("summary_clear", description="清空指定会话的持久化摘要与历史快照")
    async def api_summary_clear(self, session_id: str) -> Dict[str, Any]:
        sid = session_id.strip()
        if not sid:
            raise ValueError("缺少会话 ID")
        self._restored_logged_hashes.pop(sid, None)
        self._last_native_hashes.pop(sid, None)
        self.store.clear(sid)
        self.ctx.logger.info("上下文状态摘要持久化：WebUI 已清空会话 %s 的持久化摘要", sid[:12])
        return await self._build_webui_state()

    # ---------- 管理命令 ----------

    @Command(
        "csum",
        description="查看或清空当前会话的持久化上下文状态摘要（/csum status | /csum clear）",
        pattern=_COMMAND_PREFIX_PATTERN + r"/csum(?:\s+(?P<action>status|clear|help))?\s*$",
        permission="operator",
    )
    async def handle_csum_command(self, stream_id: str = "", **kwargs: Any) -> Tuple[bool, str, bool]:
        cfg = self.config
        if not cfg.plugin.enabled:
            return False, "上下文状态摘要持久化插件当前未启用。", False
        if not cfg.command.enable_command:
            return False, "管理命令功能已在配置中关闭。", False
        if not stream_id:
            return False, "缺少当前会话 ID，无法执行命令。", True

        groups = kwargs.get("matched_groups")
        action = str(groups.get("action") or "status").strip().lower() if isinstance(groups, Mapping) else "status"

        if action == "help":
            reply = (
                "上下文状态摘要持久化命令：\n"
                "- /csum 或 /csum status：查看当前会话的持久化摘要状态\n"
                "- /csum clear：清空当前会话的持久化摘要与历史快照"
            )
        elif action == "clear":
            self._restored_logged_hashes.pop(stream_id, None)
            self._last_native_hashes.pop(stream_id, None)
            removed = self.store.clear(stream_id)
            reply = (
                "已清空当前会话的持久化上下文状态摘要。"
                if removed
                else "当前会话没有已保存的持久化状态摘要。"
            )
        else:
            record = self.store.load(stream_id)
            reply = self._format_status_report(stream_id, record)

        try:
            await self.ctx.send.text(reply, stream_id)
        except Exception as exc:  # noqa: BLE001
            self.ctx.logger.warning("上下文状态摘要持久化：发送命令回执失败 %s", exc)
        return True, reply, True

    def _format_status_report(self, session_id: str, record: Optional[SessionSummaryRecord]) -> str:
        cfg = self.config
        switches = (
            f"自动保存={'开' if cfg.persistence.enable_auto_save else '关'}｜"
            f"自动恢复={'开' if cfg.persistence.enable_auto_restore else '关'}｜"
            f"跟随/clear={'开' if cfg.persistence.enable_clear_on_reset else '关'}｜"
            f"过期保护={'开(' + str(cfg.persistence.expire_hours) + 'h)' if cfg.persistence.enable_expiration else '关'}｜"
            f"时间备注={'开' if cfg.persistence.enable_restore_note else '关'}｜"
            f"历史快照={'开(' + str(cfg.backup.history_max_count) + '份)' if cfg.backup.enable_history_backup else '关'}"
        )
        if record is None:
            return f"【上下文状态摘要持久化】\n会话：{session_id[:12]}…\n状态：暂无已保存摘要\n开关：{switches}"

        now = time.time()
        expired = self.store.is_expired(
            record,
            enable_expiration=cfg.persistence.enable_expiration,
            expire_hours=cfg.persistence.expire_hours,
            now=now,
        )
        age = format_age_text(now - record.saved_at)
        if record.override_active:
            state_label = "手动覆盖注入中（下一轮直接生效）"
        elif expired:
            state_label = "已过期（重启不会恢复）"
        else:
            state_label = "有效（重启后可自动恢复）"
        return (
            f"【上下文状态摘要持久化】\n"
            f"会话：{session_id[:12]}…\n"
            f"状态：{state_label}\n"
            f"保存时间：{format_saved_time(record.saved_at)}（{age}前）\n"
            f"摘要长度：{len(record.content)} 字｜历史快照：{len(record.history)} 份\n"
            f"开关：{switches}"
        )


def create_plugin() -> ContextSummaryPersistPlugin:
    """MaiBot SDK 插件入口工厂函数。"""

    return ContextSummaryPersistPlugin()
