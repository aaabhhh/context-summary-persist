"""上下文状态摘要持久化插件单元测试（无需宿主依赖即可运行）。"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import asyncio
import importlib.util
import json
import sys
import tempfile
import time
import types


def _load_plugin_modules():
    """在无 maibot_sdk 环境下轻量加载插件模块以便离线测试。"""

    if "maibot_sdk" not in sys.modules:
        sdk = types.ModuleType("maibot_sdk")
        sdk_types = types.ModuleType("maibot_sdk.types")

        def _dec(*args, **kwargs):
            return lambda fn: fn

        sdk.HookHandler = _dec
        sdk.Command = _dec
        sdk.API = _dec
        sdk.MaiBotPlugin = object
        sdk.PluginConfigBase = object
        sdk.Field = lambda **kw: kw.get("default")
        sdk_types.HookMode = SimpleNamespace(BLOCKING="blocking", OBSERVE="observe")
        sdk_types.HookOrder = SimpleNamespace(EARLY="early", NORMAL="normal")
        sdk_types.ErrorPolicy = SimpleNamespace(SKIP="skip", ABORT="abort")
        sys.modules["maibot_sdk"] = sdk
        sys.modules["maibot_sdk.types"] = sdk_types

    pkg_name = "csp_test_pkg"
    plugin_root = Path(__file__).resolve().parents[1]
    if pkg_name not in sys.modules:
        spec = importlib.util.spec_from_loader(pkg_name, loader=None, is_package=True)
        pkg = importlib.util.module_from_spec(spec)
        pkg.__path__ = [str(plugin_root)]
        sys.modules[pkg_name] = pkg

    store_mod = importlib.import_module(f"{pkg_name}.store")
    plugin_mod = importlib.import_module(f"{pkg_name}.plugin")
    return store_mod, plugin_mod


def _make_config(**overrides):
    cfg = SimpleNamespace(
        plugin=SimpleNamespace(config_version="1.0.0", enabled=True),
        scope=SimpleNamespace(
            enable_private_chat=True,
            enable_group_chat=False,
            session_list_mode="blacklist",
            session_list=[],
        ),
        persistence=SimpleNamespace(
            enable_auto_save=True,
            enable_auto_restore=True,
            enable_clear_on_reset=True,
            enable_expiration=True,
            expire_hours=48.0,
            enable_restore_note=False,
        ),
        backup=SimpleNamespace(enable_history_backup=True, history_max_count=3),
        command=SimpleNamespace(enable_command=True),
    )
    for section, values in overrides.items():
        target = getattr(cfg, section)
        for key, value in values.items():
            setattr(target, key, value)
    return cfg


def _make_plugin(plugin_mod, data_dir: Path, streams=None, **cfg_overrides):
    inst = plugin_mod.create_plugin()
    inst.config = _make_config(**cfg_overrides)
    inst.ctx = SimpleNamespace(
        paths=SimpleNamespace(data_dir=data_dir),
        logger=SimpleNamespace(info=Mock(), warning=Mock(), debug=Mock()),
        chat=SimpleNamespace(get_all_streams=AsyncMock(return_value=streams or [])),
        send=SimpleNamespace(text=AsyncMock(return_value=True)),
    )
    return inst


async def _run_all_tests() -> None:
    store_mod, plugin_mod = _load_plugin_modules()
    plugin_root = Path(__file__).resolve().parents[1]

    # 校验 _manifest.json 与 webui.json 结构、能力对齐及 entry 文件存在
    manifest = json.loads((plugin_root / "_manifest.json").read_text(encoding="utf-8"))
    webui_decl = json.loads((plugin_root / "webui.json").read_text(encoding="utf-8"))
    assert manifest["manifest_version"] == 2
    assert webui_decl["schema_version"] == 2
    assert "custom_pages" in webui_decl["required_capabilities"]
    for cap in webui_decl["required_capabilities"]:
        assert cap in manifest["capabilities"]
    assert (plugin_root / webui_decl["pages"][0]["entry"]).is_file()

    with tempfile.TemporaryDirectory() as td:
        data_dir = Path(td)
        streams = [
            {"stream_id": "priv-1", "is_group_session": False, "chat_type": "private", "user_nickname": "测试用户", "user_id": "1001"},
            {"stream_id": "grp-1", "is_group_session": True, "chat_type": "group", "group_id": "999", "group_name": "测试群"},
        ]
        planner_tools = [{"type": "function", "function": {"name": "reply"}}]

        # 1. 自动保存 + 历史快照轮转
        p = _make_plugin(plugin_mod, data_dir, streams=streams)
        await p.on_load()
        base_items = [
            {"item_type": "SystemMessageItem", "meta": {"item_id": "sys-1", "timestamp": "2026-11-27T22:00:00"}, "parts": [{"type": "text", "text": "sys"}]},
            {"item_type": "UserMessageItem", "meta": {"item_id": "sum-1", "timestamp": "2026-11-27T22:05:00"}, "parts": [{"type": "text", "text": "【上下文状态摘要-内部参考】\n当前话题:\n- 第一版"}]},
            {"item_type": "UserMessageItem", "meta": {"item_id": "msg-1", "timestamp": "2026-11-27T22:06:00"}, "parts": [{"type": "text", "text": "你好"}]},
        ]
        r1 = await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert r1 == {"action": "continue"}
        rec1 = p.store.load("priv-1")
        assert rec1 is not None and "第一版" in rec1.content

        base_items[1]["parts"][0]["text"] = "【上下文状态摘要-内部参考】\n当前话题:\n- 第二版"
        await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        rec2 = p.store.load("priv-1")
        assert rec2 is not None and "第二版" in rec2.content and len(rec2.history) == 1

        # 2. WebUI 查询状态 + 选择历史第一版直接覆盖当前宿主摘要（无需重启）
        st = await p.api_summary_state()
        assert len(st["sessions"]) == 1 and st["sessions"][0]["display_name"] == "测试用户 (1001)"
        first_hash = rec2.history[0].content_hash
        st_after_select = await p.api_summary_select("priv-1", first_hash)
        assert st_after_select["sessions"][0]["override_active"] is True
        assert "第一版" in st_after_select["sessions"][0]["content"]

        # 下一轮宿主仍发第二版原生摘要 -> 插件直接替换成用户选定的第一版！
        ovr_res = await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert "第一版" in ovr_res["modified_kwargs"]["items"][1]["parts"][0]["text"]

        # 3. WebUI 在线编辑保存并直接覆盖当前摘要
        st_edit = await p.api_summary_save_edit("priv-1", "当前话题:\n- 手动修正版")
        assert st_edit["sessions"][0]["content"].startswith("【上下文状态摘要-内部参考】\n当前话题:\n- 手动修正版")
        ovr_edit = await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert "手动修正版" in ovr_edit["modified_kwargs"]["items"][1]["parts"][0]["text"]

        # 4. 宿主后续生成全新第三版压缩摘要 -> 自动解除旧覆盖并保存第三版
        base_items[1]["parts"][0]["text"] = "【上下文状态摘要-内部参考】\n当前话题:\n- 第三版"
        r_new = await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert r_new == {"action": "continue"}
        rec3 = p.store.load("priv-1")
        assert rec3 is not None and rec3.override_active is False and "第三版" in rec3.content

        # 5. 模拟重启：items 无摘要 -> 自动恢复；无工具子代理（tool_definitions=[]）绝不注入！
        restart_items = [
            {"item_type": "SystemMessageItem", "meta": {"item_id": "sys-1", "timestamp": "2026-11-27T22:10:00"}, "parts": [{"type": "text", "text": "sys"}]},
            {"item_type": "UserMessageItem", "meta": {"item_id": "msg-2", "timestamp": "2026-11-27T22:11:00"}, "parts": [{"type": "text", "text": "重启后的消息"}]},
        ]
        sub_agent_res = await p.handle_planner_before_request(
            items=restart_items, item_schema_version=1, session_id="priv-1", tool_definitions=[]
        )
        assert sub_agent_res == {"action": "continue"}

        restored = await p.handle_planner_before_request(
            items=restart_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert restored["modified_kwargs"]["items"][1]["parts"][0]["text"] == "【上下文状态摘要-内部参考】\n当前话题:\n- 第三版"

        # 5b. 重启后宿主无摘要时手动编辑覆盖，随后宿主首次生成全新第四版摘要 -> 自动解除覆盖不锁死！
        await p.api_summary_save_edit("priv-1", "【上下文状态摘要-内部参考】\n重启后手工编辑版")
        rec_ovr_post_restart = p.store.load("priv-1")
        assert rec_ovr_post_restart is not None and rec_ovr_post_restart.override_host_hash == ""
        restored_manual = await p.handle_planner_before_request(
            items=restart_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert "重启后手工编辑版" in restored_manual["modified_kwargs"]["items"][1]["parts"][0]["text"]

        base_items[1]["parts"][0]["text"] = "【上下文状态摘要-内部参考】\n当前话题:\n- 第四版"
        r_fourth = await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert r_fourth == {"action": "continue"}
        rec4 = p.store.load("priv-1")
        assert rec4 is not None and rec4.override_active is False and "第四版" in rec4.content

        # 5c. 模拟插件重载（内存 _last_native_hashes 为空，宿主仍有第四版）-> WebUI 编辑后立即覆盖，且新第五版能解除
        p._last_native_hashes.clear()
        await p.api_summary_save_edit("priv-1", "【上下文状态摘要-内部参考】\n重载后编辑版")
        ovr_reloaded = await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert "重载后编辑版" in ovr_reloaded["modified_kwargs"]["items"][1]["parts"][0]["text"]
        base_items[1]["parts"][0]["text"] = "【上下文状态摘要-内部参考】\n当前话题:\n- 第五版"
        await p.handle_planner_before_request(
            items=base_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        rec5 = p.store.load("priv-1")
        assert rec5 is not None and rec5.override_active is False and "第五版" in rec5.content

        # 5d. 开启时间备注开关
        p.config.persistence.enable_restore_note = True
        restored_note = await p.handle_planner_before_request(
            items=restart_items, item_schema_version=1, session_id="priv-1", tool_definitions=planner_tools
        )
        assert restored_note["modified_kwargs"]["items"][1]["parts"][0]["text"].startswith("【上下文状态摘要-内部参考】\n（以下为 ")
        p.config.persistence.enable_restore_note = False

        # 6. 取消覆盖 API + 群聊 @机器人 /clear + 普通 /clear + 忽略通知消息
        await p.api_summary_save_edit("priv-1", "【上下文状态摘要-内部参考】\n临时覆盖")
        st_cancel = await p.api_summary_cancel_override("priv-1")
        assert st_cancel["sessions"][0]["override_active"] is False

        await p.handle_inbound_clear_check(
            message={"session_id": "priv-1", "processed_plain_text": "/clear", "is_notify": True}
        )
        assert p.store.load("priv-1") is not None

        await p.handle_inbound_clear_check(
            message={
                "session_id": "priv-1",
                "account_id": "bot-1",
                "processed_plain_text": "@麦麦 /clear",
                "raw_message": [
                    {"type": "at", "data": {"target_user_id": "bot-1", "target_user_nickname": "麦麦"}},
                    {"type": "text", "data": " /clear"},
                ],
            }
        )
        assert p.store.load("priv-1") is None

        # 7. 过期保护 + 非法 JSON 时间戳防护 + 关闭历史备份不误删旧历史 + /csum 命令
        p.store.save("priv-old", "【上下文状态摘要-内部参考】\n旧摘要", now=time.time() - 72 * 3600)
        assert (
            await p.handle_planner_before_request(
                items=restart_items, item_schema_version=1, session_id="priv-old", tool_definitions=planner_tools
            )
            == {"action": "continue"}
        )
        await p.api_summary_clear("priv-old")
        assert p.store.load("priv-old") is None

        # bool / NaN 时间戳应被安全忽略
        bad_file = p.store._session_file("bad-ts")
        bad_file.parent.mkdir(parents=True, exist_ok=True)
        bad_file.write_text(json.dumps({"session_id": "bad-ts", "content": "【上下文状态摘要-内部参考】\nx", "saved_at": True}), encoding="utf-8")
        assert p.store.load("bad-ts") is None

        # 关闭历史备份时不误删已有历史快照
        p.store.save("priv-hist", "【上下文状态摘要-内部参考】\nH1", keep_history=True, max_history=3)
        p.store.save("priv-hist", "【上下文状态摘要-内部参考】\nH2", keep_history=True, max_history=3)
        p.store.save("priv-hist", "【上下文状态摘要-内部参考】\nH3", keep_history=False, max_history=3)
        rec_hist = p.store.load("priv-hist")
        assert rec_hist is not None and len(rec_hist.history) == 1 and "H1" in rec_hist.history[0].content

        ok, msg, intercept = await p.handle_csum_command(stream_id="priv-1", matched_groups={"action": "status"})
        assert ok and intercept and "暂无已保存摘要" in msg

        p.config.command.enable_command = False
        ok2, _, intercept2 = await p.handle_csum_command(stream_id="priv-1", matched_groups={"action": "status"})
        assert (not ok2) and (not intercept2)

        print("ALL CONTEXT-SUMMARY-PERSIST V2 TESTS PASSED (11 suites)!")


if __name__ == "__main__":
    asyncio.run(_run_all_tests())
