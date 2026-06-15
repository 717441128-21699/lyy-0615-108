from __future__ import annotations

import threading
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set
from collections import defaultdict
import uuid
import time
from datetime import datetime
from copy import deepcopy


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


class TransactionLogEntry:
    __slots__ = ("transaction_id", "from_state", "to_state", "event", "context",
                 "created_at", "_status", "_retry_count", "completed_at", "last_error")

    def __init__(self, from_s: State, to_s: State, evt: Event, ctx: Any):
        self.transaction_id = str(uuid.uuid4())
        self.from_state = from_s
        self.to_state = to_s
        self.event = evt
        self.context = ctx
        self.created_at = datetime.now()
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


class TransactionLog:
    def __init__(self):
        self._logs: Dict[str, TransactionLogEntry] = {}
        self._lock = threading.Lock()

    def create_entry(self, from_s: State, to_s: State, evt: Event, ctx: Any) -> TransactionLogEntry:
        entry = TransactionLogEntry(from_s, to_s, evt, ctx)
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
