from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
from collections import defaultdict
import uuid
import time


# ─────────────────────────────────────────────────────────────
#  核心枚举
# ─────────────────────────────────────────────────────────────

class State(Enum):
    PENDING = "待支付"
    PAID = "已支付"
    SHIPPED = "已发货"
    COMPLETED = "已完成"
    CANCELLED = "已取消"
    REFUNDING = "退款中"
    REFUNDED = "已退款"


class Event(Enum):
    PAY = "支付"
    SHIP = "发货"
    CONFIRM = "确认收货"
    CANCEL = "取消"
    APPLY_REFUND = "申请退款"
    COMPLETE_REFUND = "完成退款"


class SideEffectStatus(Enum):
    PENDING = "待执行"
    SUCCESS = "成功"
    FAILED = "失败"
    ROLLED_BACK = "已回滚"
    DEAD_LETTER = "已死信"


class TimelineEventType(Enum):
    TRANSITION = "状态转换"
    RESTORED = "恢复接管"
    START_ATTEMPT = "开始尝试"
    BACKOFF_WAIT = "退避等待"
    SUCCESS_RESULT = "执行成功"
    FAILED_RESULT = "执行失败"
    ROLLED_BACK_RESULT = "已回滚"
    DEAD_LETTER_RESULT = "达到死信"
    RECOVERY_COMPLETED = "恢复完成"


# ─────────────────────────────────────────────────────────────
#  转换规则 & 结果
# ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Transition:
    from_state: State
    event: Event
    to_state: State

    def __str__(self):
        return f"{self.from_state.name} --[{self.event.value}]--> {self.to_state.name}"


@dataclass
class TransitionResult:
    success: bool
    previous_state: State
    new_state: State
    event: Event
    reason: Optional[str] = None
    side_effect_error: Optional[Exception] = None

    @staticmethod
    def ok(prev: State, new: State, evt: Event) -> "TransitionResult":
        return TransitionResult(True, prev, new, evt)

    @staticmethod
    def ok_with_side_effect_error(prev: State, new: State, evt: Event, err: Exception) -> "TransitionResult":
        return TransitionResult(True, prev, new, evt, side_effect_error=err)

    @staticmethod
    def invalid(current: State, evt: Event, reason: str) -> "TransitionResult":
        return TransitionResult(False, current, current, evt, reason=reason)

    @staticmethod
    def conflict(expected: State, actual: State, evt: Event) -> "TransitionResult":
        return TransitionResult(
            False, actual, actual, evt,
            reason=f"状态冲突: 期望 {expected.value}, 实际 {actual.value}"
        )

    @property
    def has_side_effect_issue(self) -> bool:
        return self.side_effect_error is not None

    def __str__(self):
        if self.success:
            s = f"SUCCESS: {self.previous_state.name} -> {self.new_state.name} (via {self.event.value})"
            if self.has_side_effect_issue:
                s += f" [WARNING: 副作用失败: {self.side_effect_error}]"
            return s
        else:
            return f"FAILED: {self.event.value} @ {self.previous_state.name} - {self.reason}"


SideEffectHandler = Callable[[str, State, State, Event, Any], None]


# ─────────────────────────────────────────────────────────────
#  事务日志条目（带尝试时间线）
# ─────────────────────────────────────────────────────────────

@dataclass
class TimelineEvent:
    type: TimelineEventType
    at: datetime
    detail: str = ""
    attempt_no: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": self.type.name,
            "at": self.at.isoformat(),
            "detail": self.detail,
            "attempt_no": self.attempt_no,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TimelineEvent":
        return cls(
            type=TimelineEventType[data["type"]],
            at=datetime.fromisoformat(data["at"]),
            detail=data.get("detail", ""),
            attempt_no=data.get("attempt_no"),
        )


class TransactionLogEntry:
    __slots__ = ("transaction_id", "object_id", "from_state", "to_state", "event",
                 "context", "created_at", "_status", "_retry_count",
                 "completed_at", "last_error", "attempt_timeline",
                 "_timeline_lock")

    def __init__(self, object_id: str, from_s: State, to_s: State, evt: Event,
                 ctx: Any, existing_id: Optional[str] = None,
                 created_at_str: Optional[str] = None):
        self.object_id = object_id
        self.transaction_id = existing_id or str(uuid.uuid4())
        self.from_state = from_s
        self.to_state = to_s
        self.event = evt
        self.context = ctx
        self.created_at = (datetime.fromisoformat(created_at_str)
                           if created_at_str else datetime.now())
        self._status = SideEffectStatus.PENDING
        self._retry_count = 0
        self.completed_at = None
        self.last_error = None
        self.attempt_timeline: List[TimelineEvent] = [
            TimelineEvent(
                type=TimelineEventType.TRANSITION,
                at=self.created_at,
                detail=f"{from_s.name} → {to_s.name} (via {evt.value})"
            )
        ]
        self._timeline_lock = threading.Lock()

    @property
    def status(self) -> SideEffectStatus:
        return self._status

    @property
    def retry_count(self) -> int:
        return self._retry_count

    def add_timeline(self, ev: TimelineEvent):
        with self._timeline_lock:
            self.attempt_timeline.append(ev)

    def mark_success(self):
        self._status = SideEffectStatus.SUCCESS
        self.completed_at = datetime.now()
        self.add_timeline(TimelineEvent(
            type=TimelineEventType.SUCCESS_RESULT,
            at=self.completed_at,
            detail="副作用执行成功"
        ))

    def mark_failed(self, error: str, attempt_no: Optional[int] = None):
        self._status = SideEffectStatus.FAILED
        self.last_error = error
        self._retry_count += 1
        self.add_timeline(TimelineEvent(
            type=TimelineEventType.FAILED_RESULT,
            at=datetime.now(),
            detail=error,
            attempt_no=attempt_no if attempt_no is not None else self._retry_count,
        ))

    def mark_rolled_back(self, reason: str):
        self._status = SideEffectStatus.ROLLED_BACK
        self.last_error = reason
        self.completed_at = datetime.now()
        self.add_timeline(TimelineEvent(
            type=TimelineEventType.ROLLED_BACK_RESULT,
            at=self.completed_at,
            detail=reason,
        ))

    def mark_dead_letter(self, reason: str):
        self._status = SideEffectStatus.DEAD_LETTER
        self.last_error = reason
        self.completed_at = datetime.now()
        self.add_timeline(TimelineEvent(
            type=TimelineEventType.DEAD_LETTER_RESULT,
            at=self.completed_at,
            detail=reason,
        ))

    def reset_for_retry(self):
        self._status = SideEffectStatus.PENDING

    # ─── 序列化 ──────────────────────────────────────────

    def to_dict(self) -> Dict[str, Any]:
        d = {
            "transaction_id": self.transaction_id,
            "object_id": self.object_id,
            "from_state": self.from_state.name,
            "to_state": self.to_state.name,
            "event": self.event.name,
            "created_at": self.created_at.isoformat(),
            "status": self._status.name,
            "retry_count": self._retry_count,
            "last_error": self.last_error,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "attempt_timeline": [e.to_dict() for e in self.attempt_timeline],
        }
        try:
            json.dumps(self.context)
            d["context"] = self.context
        except (TypeError, ValueError):
            d["context"] = str(self.context)
        return d

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TransactionLogEntry":
        entry = cls(
            object_id=data["object_id"],
            from_s=State[data["from_state"]],
            to_s=State[data["to_state"]],
            evt=Event[data["event"]],
            ctx=data.get("context"),
            existing_id=data["transaction_id"],
            created_at_str=data["created_at"],
        )
        entry._status = SideEffectStatus[data["status"]]
        entry._retry_count = data.get("retry_count", 0)
        entry.last_error = data.get("last_error")
        if data.get("completed_at"):
            entry.completed_at = datetime.fromisoformat(data["completed_at"])
        if data.get("attempt_timeline"):
            entry.attempt_timeline = [TimelineEvent.from_dict(t)
                                      for t in data["attempt_timeline"]]
        return entry


# ─────────────────────────────────────────────────────────────
#  恢复调度结果
# ─────────────────────────────────────────────────────────────

@dataclass
class RecoveryResult:
    taken_over: int = 0
    success: int = 0
    failed_after_recovery: int = 0
    dead_letter: int = 0
    still_pending: int = 0
    per_object: Dict[str, Dict[str, int]] = field(default_factory=dict)
    per_event: Dict[str, Dict[str, int]] = field(default_factory=dict)

    def summary(self) -> str:
        lines = [
            "══════════════ 恢复调度统计 ══════════════",
            f"  接管总数:       {self.taken_over}",
            f"  重试成功:       {self.success}",
            f"  达到死信:       {self.dead_letter}",
            f"  本次仍失败:     {self.failed_after_recovery}",
            f"  剩余待执行:     {self.still_pending}",
        ]
        if self.per_object:
            lines.append("\n  按对象拆分:")
            for oid, d in self.per_object.items():
                lines.append(f"    {oid}: 成功={d.get('success',0)} 死信={d.get('dead_letter',0)} "
                             f"失败={d.get('failed',0)}")
        if self.per_event:
            lines.append("\n  按事件拆分:")
            for en, d in self.per_event.items():
                lines.append(f"    {en}: 成功={d.get('success',0)} 死信={d.get('dead_letter',0)} "
                             f"失败={d.get('failed',0)} 调用次数={d.get('calls',0)}")
        lines.append("═════════════════════════════════════════")
        return "\n".join(lines)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "taken_over": self.taken_over,
            "success": self.success,
            "dead_letter": self.dead_letter,
            "failed_after_recovery": self.failed_after_recovery,
            "still_pending": self.still_pending,
            "per_object": dict(self.per_object),
            "per_event": dict(self.per_event),
        }

    def to_json(self, indent: int = 2, ensure_ascii: bool = False) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=ensure_ascii)


# ─────────────────────────────────────────────────────────────
#  事务日志容器（带查询/持久化/时间线）
# ─────────────────────────────────────────────────────────────

@dataclass
class LogQuery:
    object_id: Optional[str] = None
    event: Optional[Event] = None
    statuses: Optional[Set[SideEffectStatus]] = None
    created_after: Optional[datetime] = None
    created_before: Optional[datetime] = None
    only_need_retry: bool = False


class TransactionLog:
    def __init__(self):
        self._logs: Dict[str, TransactionLogEntry] = {}
        self._lock = threading.Lock()

    # ─── 基础操作 ────────────────────────────────────────

    def create_entry(self, object_id: str, from_s: State, to_s: State,
                     evt: Event, ctx: Any) -> TransactionLogEntry:
        entry = TransactionLogEntry(object_id, from_s, to_s, evt, ctx)
        with self._lock:
            self._logs[entry.transaction_id] = entry
        return entry

    def remove_entry(self, tx_id: str) -> bool:
        with self._lock:
            return self._logs.pop(tx_id, None) is not None

    def get(self, tx_id: str) -> Optional[TransactionLogEntry]:
        return self._logs.get(tx_id)

    def all(self) -> List[TransactionLogEntry]:
        with self._lock:
            return list(self._logs.values())

    def count_pending(self) -> int:
        return sum(1 for e in self._logs.values() if e.status == SideEffectStatus.PENDING)

    def count_failed(self) -> int:
        return sum(1 for e in self._logs.values() if e.status == SideEffectStatus.FAILED)

    def count_success(self) -> int:
        return sum(1 for e in self._logs.values() if e.status == SideEffectStatus.SUCCESS)

    def count_rolled_back(self) -> int:
        return sum(1 for e in self._logs.values() if e.status == SideEffectStatus.ROLLED_BACK)

    def count_dead_letter(self) -> int:
        return sum(1 for e in self._logs.values() if e.status == SideEffectStatus.DEAD_LETTER)

    def __len__(self) -> int:
        return len(self._logs)

    # ─── 查询视图 ────────────────────────────────────────

    def query(self, q: LogQuery) -> List[TransactionLogEntry]:
        result = []
        for e in self._logs.values():
            if q.object_id and e.object_id != q.object_id:
                continue
            if q.event and e.event != q.event:
                continue
            if q.statuses and e.status not in q.statuses:
                continue
            if q.only_need_retry and not (
                    e.status in (SideEffectStatus.FAILED, SideEffectStatus.PENDING)):
                continue
            if q.created_after and e.created_at < q.created_after:
                continue
            if q.created_before and e.created_at > q.created_before:
                continue
            result.append(e)
        result.sort(key=lambda x: x.created_at)
        return result

    def render_table(self, entries: Optional[List[TransactionLogEntry]] = None,
                     title: str = "事务日志") -> str:
        if entries is None:
            entries = self.all()
        if not entries:
            return f"【{title}】(空)\n"

        cols = ["时间", "对象ID", "状态转换", "事件", "副作用状态", "重试", "死信", "错误"]
        rows = []
        for e in entries:
            rows.append([
                e.created_at.strftime("%H:%M:%S.%f")[:-3],
                e.object_id,
                f"{e.from_state.name}→{e.to_state.name}",
                e.event.value,
                e.status.value,
                str(e.retry_count),
                "✓" if e.status == SideEffectStatus.DEAD_LETTER else "-",
                e.last_error or "-",
            ])

        widths = [max(len(str(c)) for c in col) for col in zip(cols, *rows)]
        header = " | ".join(c.ljust(w) for c, w in zip(cols, widths))
        sep = "-+-".join("-" * w for w in widths)
        body = "\n".join(
            " | ".join(v.ljust(w) for v, w in zip(row, widths))
            for row in rows
        )
        total = f"共 {len(entries)} 条"
        summary = (f"SUCCESS={self.count_success()} FAILED={self.count_failed()} "
                   f"PENDING={self.count_pending()} ROLLED_BACK={self.count_rolled_back()} "
                   f"DEAD={self.count_dead_letter()}")
        return f"【{title}】{total} | {summary}\n{header}\n{sep}\n{body}\n"

    # ─── 时间线导出 ──────────────────────────────────────

    def render_timeline(self, object_id: Optional[str] = None,
                        entries: Optional[List[TransactionLogEntry]] = None) -> str:
        if entries is None:
            entries = self.all()
        if object_id is not None:
            entries = [e for e in entries if e.object_id == object_id]
        if not entries:
            header = f"【{object_id or '所有对象'} 时间线】(空)\n"
            return header

        entries_sorted = sorted(entries, key=lambda e: e.created_at)
        first_oid = entries_sorted[0].object_id if object_id is None else object_id
        oid_title = object_id or "所有对象"

        lines: List[str] = [
            f"╔══════════════════════════════════════════════════════════╗",
            f"║  {oid_title} 完整时间线 ({len(entries_sorted)} 笔状态转换)",
            f"╚══════════════════════════════════════════════════════════╝",
        ]

        for i, e in enumerate(entries_sorted, 1):
            lines.append(f"\n  ┌─ #{i} 事务={e.transaction_id[:12]}… 事件={e.event.value}")
            lines.append(f"  │  状态: {e.from_state.name} → {e.to_state.name}")
            lines.append(f"  │  终态: {e.status.value}  重试次数: {e.retry_count}")
            if e.last_error:
                lines.append(f"  │  最后错误: {e.last_error[:80]}")
            lines.append(f"  │")
            all_events = sorted(e.attempt_timeline, key=lambda t: t.at)
            for j, t in enumerate(all_events, 1):
                prefix = f"  {('└' if j == len(all_events) else '├')}─"
                ts = t.at.strftime("%H:%M:%S.%f")[:-3]
                attempt_str = f" [attempt#{t.attempt_no}]" if t.attempt_no else ""
                detail = t.detail or "(无细节)"
                lines.append(f"{prefix}[{ts}] {t.type.value}{attempt_str}: {detail[:100]}")

        lines.append("")
        return "\n".join(lines)

    def render_timeline_batch(self, object_ids: List[str]) -> str:
        result = []
        for oid in object_ids:
            result.append(self.render_timeline(oid))
        return "\n".join(result)

    # ─── 运维排障 ────────────────────────────────────────

    def write_timeline_to_file(self, object_ids: List[str], path: str,
                               mode: str = "w") -> str:
        """把一批对象的时间线写盘，返回写入文件路径。"""
        import os
        os.makedirs(os.path.dirname(os.path.abspath(path)) or ".", exist_ok=True)
        text = self.render_timeline_batch(object_ids)
        with open(path, mode, encoding="utf-8") as f:
            f.write(text)
            f.write("\n")
        return path

    def diagnose(self, object_id: str, state_snapshot: Optional[State] = None,
                 available_events: Optional[Set[Event]] = None,
                 recent_log_limit: int = 5) -> Dict[str, Any]:
        """卡单诊断：返回结构化 dict，包含当前状态/可用事件/最近日志/待重试/死信原因。"""
        entries = [e for e in self.all() if e.object_id == object_id]
        entries_sorted = sorted(entries, key=lambda e: e.created_at, reverse=True)
        recent = entries_sorted[:recent_log_limit]

        pending_retry = [e for e in entries
                         if e.status in (SideEffectStatus.PENDING, SideEffectStatus.FAILED)]
        dead_letters = [e for e in entries if e.status == SideEffectStatus.DEAD_LETTER]

        def _entry_summary(e: TransactionLogEntry) -> Dict[str, Any]:
            return {
                "transaction_id": e.transaction_id[:12] + "…" if len(e.transaction_id) > 12 else e.transaction_id,
                "event": e.event.value,
                "transition": f"{e.from_state.value}→{e.to_state.value}",
                "status": e.status.value,
                "retry_count": e.retry_count,
                "created_at": e.created_at.strftime("%H:%M:%S.%f")[:-3],
                "completed_at": (e.completed_at.strftime("%H:%M:%S.%f")[:-3]
                                 if e.completed_at else None),
                "last_error": (e.last_error[:80] if e.last_error else None),
            }

        diagnosis: Dict[str, Any] = {
            "object_id": object_id,
            "current_state": state_snapshot.value if state_snapshot else "(未知)",
            "available_events": sorted([ev.value for ev in (available_events or set())]),
            "log_total": len(entries),
            "pending_or_failed_count": len(pending_retry),
            "dead_letter_count": len(dead_letters),
            "recent_logs": [_entry_summary(e) for e in recent],
        }
        if pending_retry:
            diagnosis["pending_retry_reason"] = {
                e.transaction_id[:12] + "…":
                    f"{e.event.value} {e.status.value} 已重试{e.retry_count}次: "
                    f"{(e.last_error or '尚未执行')[:80]}"
                for e in pending_retry
            }
        if dead_letters:
            diagnosis["dead_letter_reason"] = {
                e.transaction_id[:12] + "…":
                    f"{e.event.value} 已重试{e.retry_count}次: "
                    f"{(e.last_error or '达到次数上限')[:80]}"
                for e in dead_letters
            }
        if not entries:
            diagnosis["warning"] = f"对象 {object_id} 无任何事务日志（可能未创建或从未触发事件）"
        return diagnosis

    def render_diagnosis(self, object_id: str, state_snapshot: Optional[State] = None,
                         available_events: Optional[Set[Event]] = None,
                         recent_log_limit: int = 5) -> str:
        d = self.diagnose(object_id, state_snapshot, available_events, recent_log_limit)
        lines = [
            f"╔══════════════════ 卡单诊断: {d['object_id']} ══════════════════╗",
            f"  当前状态:        {d['current_state']}",
            f"  可用事件:        {', '.join(d['available_events']) if d['available_events'] else '(无)'}",
            f"  日志总数:        {d['log_total']}",
            f"  待处理(P/F):     {d['pending_or_failed_count']}",
            f"  死信(DL):        {d['dead_letter_count']}",
        ]
        if "warning" in d:
            lines.append(f"  ⚠  {d['warning']}")
        if d["recent_logs"]:
            lines.append(f"\n  最近 {len(d['recent_logs'])} 笔日志:")
            for e in d["recent_logs"]:
                lines.append(
                    f"    · [{e['created_at']}] {e['transition']} via {e['event']} "
                    f"→ {e['status']} (重试{e['retry_count']}次)"
                    + (f"  err={e['last_error']}" if e["last_error"] else "")
                )
        if "pending_retry_reason" in d:
            lines.append("\n  待重试条目:")
            for k, v in d["pending_retry_reason"].items():
                lines.append(f"    tx={k}: {v}")
        if "dead_letter_reason" in d:
            lines.append("\n  死信条目:")
            for k, v in d["dead_letter_reason"].items():
                lines.append(f"    tx={k}: {v}")
        lines.append("╚" + "═" * (54 + len(d['object_id'])) + "╝")
        return "\n".join(lines)

    # ─── 持久化 ──────────────────────────────────────────

    def to_json(self) -> str:
        entries = [e.to_dict() for e in self.all()]
        return json.dumps(entries, ensure_ascii=False, indent=2)

    def save_to_file(self, path: str):
        with open(path, "w", encoding="utf-8") as f:
            f.write(self.to_json())

    @classmethod
    def from_json(cls, json_str: str) -> "TransactionLog":
        log = cls()
        data = json.loads(json_str)
        with log._lock:
            for item in data:
                entry = TransactionLogEntry.from_dict(item)
                log._logs[entry.transaction_id] = entry
        return log

    @classmethod
    def load_from_file(cls, path: str) -> "TransactionLog":
        with open(path, "r", encoding="utf-8") as f:
            return cls.from_json(f.read())
