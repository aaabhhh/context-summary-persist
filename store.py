"""上下文状态摘要持久化存储层（纯标准库，支持原子写入、历史快照与手动覆盖替换）。"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

import hashlib
import json
import math
import os
import tempfile
import time


SUMMARY_PREFIX = "【上下文状态摘要-内部参考】"


@dataclass
class SummarySnapshot:
    """单条历史快照记录。"""

    content: str
    content_hash: str
    saved_at: float
    source_timestamp: str = ""


@dataclass
class SessionSummaryRecord:
    """单个会话的摘要持久化记录。"""

    session_id: str
    content: str
    content_hash: str
    saved_at: float
    source_timestamp: str = ""
    history: List[SummarySnapshot] = field(default_factory=list)
    override_active: bool = False
    override_host_hash: str = ""


def compute_content_hash(content: str) -> str:
    """计算摘要正文 SHA-256 哈希，用于去重和生成稳定 item_id。"""

    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def ensure_summary_prefix(content: str) -> str:
    """确保手动编辑后的摘要带有标准前缀，便于模型与后续流程识别。"""

    normalized = content.strip()
    if not normalized:
        return ""
    if normalized.startswith(SUMMARY_PREFIX):
        return normalized
    return f"{SUMMARY_PREFIX}\n{normalized}"


def _is_valid_timestamp(value: Any) -> bool:
    """判断值是否为合法有限数值时间戳（排除 bool/NaN/Inf）。"""

    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def format_saved_time(timestamp: float) -> str:
    """格式化本地保存时间。"""

    try:
        return datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M")
    except (OSError, OverflowError, ValueError):
        return "未知时间"


def format_age_text(age_seconds: float) -> str:
    """将经过秒数格式化为易读中文时长。"""

    total_seconds = max(0, int(age_seconds))
    if total_seconds < 60:
        return f"{total_seconds} 秒"
    minutes = total_seconds // 60
    if minutes < 60:
        return f"{minutes} 分钟"
    hours = minutes // 60
    rem_minutes = minutes % 60
    if hours < 24:
        return f"{hours} 小时 {rem_minutes} 分钟" if rem_minutes else f"{hours} 小时"
    days = hours // 24
    rem_hours = hours % 24
    return f"{days} 天 {rem_hours} 小时" if rem_hours else f"{days} 天"


def build_restored_summary_text(
    record: SessionSummaryRecord,
    *,
    add_restore_note: bool,
) -> str:
    """按配置构造注入回 Planner 的摘要文本。"""

    content = record.content.strip()
    if not add_restore_note:
        return content
    note = f"（以下为 {format_saved_time(record.saved_at)} 重启前保存的状态摘要，请结合当前时间理解）"
    lines = content.splitlines()
    if lines and lines[0].strip().startswith(SUMMARY_PREFIX):
        head = lines[0]
        rest = "\n".join(lines[1:])
        return f"{head}\n{note}\n{rest}" if rest else f"{head}\n{note}"
    return f"{SUMMARY_PREFIX}\n{note}\n{content}"


class SummaryStore:
    """按 session_id 原子读写状态摘要 JSON 文件。"""

    def __init__(self, data_dir: Path) -> None:
        self._base_dir = Path(data_dir) / "summaries"

    def _session_file(self, session_id: str) -> Path:
        digest = hashlib.sha256(session_id.encode("utf-8")).hexdigest()[:32]
        return self._base_dir / f"{digest}.json"

    def _parse_file(self, path: Path, fallback_session_id: str = "") -> Optional[SessionSummaryRecord]:
        if not path.is_file():
            return None
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return None
        if not isinstance(raw, dict):
            return None
        content = raw.get("content")
        if not isinstance(content, str) or not content.strip():
            return None
        saved_at = raw.get("saved_at")
        if not _is_valid_timestamp(saved_at):
            return None
        session_id = str(raw.get("session_id") or fallback_session_id).strip()
        if not session_id:
            return None
        content_hash = str(raw.get("content_hash") or compute_content_hash(content))
        source_timestamp = str(raw.get("source_timestamp") or "")
        history_items: List[SummarySnapshot] = []
        raw_history = raw.get("history")
        if isinstance(raw_history, list):
            for entry in raw_history:
                if not isinstance(entry, dict):
                    continue
                h_content = entry.get("content")
                h_saved_at = entry.get("saved_at")
                if isinstance(h_content, str) and h_content.strip() and _is_valid_timestamp(h_saved_at):
                    history_items.append(
                        SummarySnapshot(
                            content=h_content,
                            content_hash=str(entry.get("content_hash") or compute_content_hash(h_content)),
                            saved_at=float(h_saved_at),
                            source_timestamp=str(entry.get("source_timestamp") or ""),
                        )
                    )
        return SessionSummaryRecord(
            session_id=session_id,
            content=content,
            content_hash=content_hash,
            saved_at=float(saved_at),
            source_timestamp=source_timestamp,
            history=history_items,
            override_active=bool(raw.get("override_active", False)),
            override_host_hash=str(raw.get("override_host_hash") or ""),
        )

    def load(self, session_id: str) -> Optional[SessionSummaryRecord]:
        """读取指定会话的最新摘要记录；文件不存在或损坏时返回 None。"""

        if not session_id:
            return None
        return self._parse_file(self._session_file(session_id), fallback_session_id=session_id)

    def list_all(self) -> List[SessionSummaryRecord]:
        """列出所有已保存的会话摘要记录，按保存时间倒序排列。"""

        if not self._base_dir.is_dir():
            return []
        records: List[SessionSummaryRecord] = []
        for path in self._base_dir.glob("*.json"):
            record = self._parse_file(path)
            if record is not None:
                records.append(record)
        records.sort(key=lambda item: item.saved_at, reverse=True)
        return records

    def save(
        self,
        session_id: str,
        content: str,
        *,
        source_timestamp: str = "",
        keep_history: bool = True,
        max_history: int = 5,
        now: Optional[float] = None,
    ) -> tuple[SessionSummaryRecord, bool]:
        """原子保存宿主新摘要（自动清除旧覆盖标记）；内容一致且无覆盖时不重复写盘。"""

        normalized = content.strip()
        content_hash = compute_content_hash(normalized)
        timestamp = time.time() if now is None else float(now)
        existing = self.load(session_id)
        if existing is not None and existing.content_hash == content_hash and not existing.override_active:
            return existing, False

        history: List[SummarySnapshot] = []
        if existing is not None:
            if keep_history and max_history > 0:
                if existing.content_hash != content_hash:
                    previous_snapshot = SummarySnapshot(
                        content=existing.content,
                        content_hash=existing.content_hash,
                        saved_at=existing.saved_at,
                        source_timestamp=existing.source_timestamp,
                    )
                    history = [
                        previous_snapshot,
                        *[item for item in existing.history if item.content_hash != previous_snapshot.content_hash],
                    ][:max_history]
                else:
                    history = list(existing.history)[:max_history]
            else:
                # 关闭历史备份时仅停止新增快照，避免误删已有的历史版本。
                history = list(existing.history)

        record = SessionSummaryRecord(
            session_id=session_id,
            content=normalized,
            content_hash=content_hash,
            saved_at=timestamp,
            source_timestamp=source_timestamp,
            history=history,
            override_active=False,
            override_host_hash="",
        )
        self._write_atomic(session_id, record)
        return record, True

    def apply_override(
        self,
        session_id: str,
        content: str,
        *,
        host_hash: Optional[str] = None,
        keep_history: bool = True,
        max_history: int = 5,
        now: Optional[float] = None,
    ) -> SessionSummaryRecord:
        """保存用户选定或编辑的摘要，并启用直接覆盖注入。"""

        normalized = ensure_summary_prefix(content)
        if not normalized:
            raise ValueError("摘要内容不能为空")
        content_hash = compute_content_hash(normalized)
        timestamp = time.time() if now is None else float(now)
        existing = self.load(session_id)

        history: List[SummarySnapshot] = []
        if existing is not None:
            if keep_history and max_history > 0 and existing.content_hash != content_hash:
                previous_snapshot = SummarySnapshot(
                    content=existing.content,
                    content_hash=existing.content_hash,
                    saved_at=existing.saved_at,
                    source_timestamp=existing.source_timestamp,
                )
                history = [
                    previous_snapshot,
                    *[
                        item
                        for item in existing.history
                        if item.content_hash not in {previous_snapshot.content_hash, content_hash}
                    ],
                ][:max_history]
            else:
                filtered = [item for item in existing.history if item.content_hash != content_hash]
                history = filtered[:max_history] if (keep_history and max_history > 0) else filtered

        # 确定覆盖基准哈希：
        # 1. 调用方显式观测到宿主当前哈希（含 "" 表示确认宿主当前无摘要）时优先采用；
        # 2. 若插件刚重载尚未观测过该会话，则沿用旧覆盖基准或上次自动保存的宿主摘要哈希。
        if host_hash is not None:
            effective_host_hash = host_hash
        elif existing is not None:
            effective_host_hash = existing.override_host_hash if existing.override_active else existing.content_hash
        else:
            effective_host_hash = ""

        record = SessionSummaryRecord(
            session_id=session_id,
            content=normalized,
            content_hash=content_hash,
            saved_at=timestamp,
            source_timestamp=datetime.fromtimestamp(timestamp).isoformat(),
            history=history,
            override_active=True,
            override_host_hash=effective_host_hash,
        )
        self._write_atomic(session_id, record)
        return record

    def select_history_snapshot(
        self,
        session_id: str,
        target_hash: str,
        *,
        host_hash: Optional[str] = None,
        keep_history: bool = True,
        max_history: int = 5,
        now: Optional[float] = None,
    ) -> Optional[SessionSummaryRecord]:
        """从指定会话的当前摘要或历史快照中选中一条，立即覆盖注入。"""

        existing = self.load(session_id)
        if existing is None:
            return None
        if existing.content_hash == target_hash:
            return self.apply_override(
                session_id,
                existing.content,
                host_hash=host_hash,
                keep_history=keep_history,
                max_history=max_history,
                now=now,
            )
        matched = next((item for item in existing.history if item.content_hash == target_hash), None)
        if matched is None:
            return None
        return self.apply_override(
            session_id,
            matched.content,
            host_hash=host_hash,
            keep_history=keep_history,
            max_history=max_history,
            now=now,
        )

    def cancel_override(self, session_id: str) -> Optional[SessionSummaryRecord]:
        """关闭手动覆盖标记，恢复跟随宿主自动保存。"""

        existing = self.load(session_id)
        if existing is None:
            return None
        if not existing.override_active and not existing.override_host_hash:
            return existing
        existing.override_active = False
        existing.override_host_hash = ""
        self._write_atomic(session_id, existing)
        return existing

    def clear(self, session_id: str) -> bool:
        """删除指定会话的持久化摘要文件，返回是否确实删除了文件。"""

        if not session_id:
            return False
        path = self._session_file(session_id)
        if not path.exists():
            return False
        try:
            path.unlink()
            return True
        except OSError:
            return False

    def is_expired(
        self,
        record: SessionSummaryRecord,
        *,
        enable_expiration: bool,
        expire_hours: float,
        now: Optional[float] = None,
    ) -> bool:
        """判断摘要是否已超过过期阈值。"""

        if not enable_expiration or expire_hours <= 0:
            return False
        current = time.time() if now is None else float(now)
        return (current - record.saved_at) > (expire_hours * 3600.0)

    def _write_atomic(self, session_id: str, record: SessionSummaryRecord) -> None:
        self._base_dir.mkdir(parents=True, exist_ok=True)
        target = self._session_file(session_id)
        payload: Dict[str, Any] = {
            "session_id": record.session_id,
            "content": record.content,
            "content_hash": record.content_hash,
            "saved_at": record.saved_at,
            "source_timestamp": record.source_timestamp,
            "override_active": record.override_active,
            "override_host_hash": record.override_host_hash,
            "history": [asdict(item) for item in record.history],
        }
        serialized = json.dumps(payload, ensure_ascii=False, indent=2)
        tmp_path: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self._base_dir,
                prefix=f".{target.stem}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                tmp_file.write(serialized)
            os.replace(tmp_path, target)
            tmp_path = None
        finally:
            if tmp_path is not None and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
