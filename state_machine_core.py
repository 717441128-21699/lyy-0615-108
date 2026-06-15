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
#  事务日志条目
# ─────────────────────────────────────────────────────────────

class TransactionLogEntry:
    __slots__ = ("transaction_id", "object_id", "from_state", "to_state", "event",
                 "context", "created_at", "_status", "_retry_count",
                 "completed_at", "last_error")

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

    @property
    def status(self) -> SideEffectStatus:
        return self._status

    @property
    def retry_count(self) -> int:
        return self._retry_count

    def mark_success(self):
        self._status = SideEffectStatus.SUCCESS
        self.completed_at = datetime.now()

    def mark_failed(self, error: str):
        self._status = SideEffectStatus.FAILED
        self.last_error = error
        self._retry_count += 1

    def mark_rolled_back(self, reason: str):
        self._status = SideEffectStatus.ROLLED_BACK
        self.last_error = reason
        self.completed_at = datetime.now()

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
        return entry


# ─────────────────────────────────────────────────────────────
#  事务日志容器（带查询/持久化）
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

        cols = ["时间", "对象ID", "状态转换", "事件", "副作用状态", "重试", "错误"]
        rows = []
        for e in entries:
            rows.append([
                e.created_at.strftime("%H:%M:%S.%f")[:-3],
                e.object_id,
                f"{e.from_state.name}→{e.to_state.name}",
                e.event.value,
                e.status.value,
                str(e.retry_count),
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
        summary = f"SUCCESS={self.count_success()} FAILED={self.count_failed()} PENDING={self.count_pending()} ROLLED_BACK={self.count_rolled_back()}"
        return f"【{title}】{total} | {summary}\n{header}\n{sep}\n{body}\n"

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
