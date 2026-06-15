from __future__ import annotations

import json
import math
import os
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple
from collections import defaultdict

from state_machine_core import (
    State, Event, Transition, TransitionResult,
    SideEffectHandler, TransactionLog, TransactionLogEntry, SideEffectStatus,
    LogQuery,
)


# ─────────────────────────────────────────────────────────────
#  重试策略配置
# ─────────────────────────────────────────────────────────────

@dataclass
class RetryPolicy:
    max_retries: int = 5
    base_backoff_ms: float = 50.0
    max_backoff_ms: float = 5000.0
    exponential: bool = True
    jitter: bool = True

    def backoff_for(self, attempt: int) -> float:
        if self.exponential:
            delay = min(self.max_backoff_ms, self.base_backoff_ms * (2 ** max(0, attempt - 1)))
        else:
            delay = self.base_backoff_ms
        if self.jitter:
            import random
            delay *= 0.5 + random.random()
        return delay / 1000.0


# ─────────────────────────────────────────────────────────────
#  基类
# ─────────────────────────────────────────────────────────────

class StateMachine:
    def __init__(self, object_id: str, initial_state: State, transitions: List[Transition]):
        self.object_id = object_id
        self._initial_state = initial_state
        self._transition_map: Dict[Event, List[Transition]] = defaultdict(list)
        for t in transitions:
            self._transition_map[t.event].append(t)
        self._side_effects: Dict[Event, SideEffectHandler] = {}
        self.transaction_log = TransactionLog()
        self._idempotent_done: Set[str] = set()
        self._idempotent_lock = threading.Lock()

    @property
    def current_state(self) -> State:
        raise NotImplementedError

    def find_transition(self, from_s: State, evt: Event) -> Optional[Transition]:
        candidates = self._transition_map.get(evt, [])
        for t in candidates:
            if t.from_state == from_s:
                return t
        return None

    def can_fire(self, evt: Event) -> bool:
        return self.find_transition(self.current_state, evt) is not None

    def available_events(self) -> Set[Event]:
        s = self.current_state
        result = set()
        for evt, trans in self._transition_map.items():
            for t in trans:
                if t.from_state == s:
                    result.add(evt)
                    break
        return result

    def register_side_effect(self, evt: Event, handler: SideEffectHandler):
        self._side_effects[evt] = handler

    def fire_event(self, evt: Event, context: Any = None) -> TransitionResult:
        raise NotImplementedError

    # ─── 增强版重试（退避 + 幂等保护） ─────────────────────────

    def _exec_side_effect_with_idempotency(self, handler: SideEffectHandler,
                                           entry: TransactionLogEntry) -> Optional[Exception]:
        with self._idempotent_lock:
            if entry.status == SideEffectStatus.SUCCESS:
                return None
            if entry.transaction_id in self._idempotent_done:
                entry.mark_success()
                return None
        try:
            handler(
                entry.transaction_id,
                entry.from_state,
                entry.to_state,
                entry.event,
                entry.context,
            )
            with self._idempotent_lock:
                self._idempotent_done.add(entry.transaction_id)
            entry.mark_success()
            return None
        except Exception as e:
            entry.mark_failed(str(e))
            return e

    def retry_failed_side_effects(self, max_retries: Optional[int] = None,
                                  policy: Optional[RetryPolicy] = None) -> int:
        p = policy or RetryPolicy(max_retries=max_retries or 5)
        max_ret = p.max_retries
        round_idx = 0
        success_count = 0
        while round_idx < max_ret:
            round_idx += 1
            any_retried = False
            to_process = [e for e in self.transaction_log.all()
                          if e.status == SideEffectStatus.FAILED and e.retry_count < max_ret]
            for entry in to_process:
                handler = self._side_effects.get(entry.event)
                if handler is None:
                    continue
                any_retried = True
                if round_idx > 1:
                    time.sleep(p.backoff_for(entry.retry_count))
                entry.reset_for_retry()
                err = self._exec_side_effect_with_idempotency(handler, entry)
                if err is None:
                    success_count += 1
            if not any_retried:
                break
        return success_count


# ─────────────────────────────────────────────────────────────
#  CAS 无锁版本
# ─────────────────────────────────────────────────────────────

class CasStateMachine(StateMachine):
    @dataclass(frozen=True)
    class _Snapshot:
        state: State
        recent_log_ids: Tuple[str, ...]

    MAX_RECENT_LOGS = 100

    def __init__(self, object_id: str, initial_state: State, transitions: List[Transition]):
        super().__init__(object_id, initial_state, transitions)
        self._cas_lock = threading.Lock()
        self._snapshot = CasStateMachine._Snapshot(initial_state, ())

    @property
    def current_state(self) -> State:
        return self._snapshot.state

    def fire_event(self, evt: Event, context: Any = None) -> TransitionResult:
        MAX_ATTEMPTS = 10
        for attempt in range(MAX_ATTEMPTS):
            snap = self._snapshot
            current = snap.state

            transition = self.find_transition(current, evt)
            if transition is None:
                return TransitionResult.invalid(
                    current, evt,
                    f"没有合法的转换路径: 当前状态 {current.value} 不接受事件 {evt.value}"
                )

            log_entry = self.transaction_log.create_entry(
                self.object_id, transition.from_state, transition.to_state, evt, context)

            new_log_ids = list(snap.recent_log_ids)
            if len(new_log_ids) >= CasStateMachine.MAX_RECENT_LOGS:
                new_log_ids = new_log_ids[-(CasStateMachine.MAX_RECENT_LOGS - 1):]
            new_log_ids.append(log_entry.transaction_id)
            new_snap = CasStateMachine._Snapshot(transition.to_state, tuple(new_log_ids))

            if self._compare_and_set(snap, new_snap):
                handler = self._side_effects.get(evt)
                side_effect_err: Optional[Exception] = None
                if handler is not None:
                    side_effect_err = self._exec_side_effect_with_idempotency(handler, log_entry)
                else:
                    log_entry.mark_success()

                if side_effect_err is not None:
                    return TransitionResult.ok_with_side_effect_error(
                        transition.from_state, transition.to_state, evt, side_effect_err)
                return TransitionResult.ok(transition.from_state, transition.to_state, evt)
            else:
                self.transaction_log.remove_entry(log_entry.transaction_id)

        final = self.current_state
        return TransitionResult.conflict(final, final, evt)

    def _compare_and_set(self, expected: _Snapshot, desired: _Snapshot) -> bool:
        with self._cas_lock:
            if self._snapshot is expected:
                self._snapshot = desired
                return True
            return False


# ─────────────────────────────────────────────────────────────
#  Lock 有锁版本
# ─────────────────────────────────────────────────────────────

class LockStateMachine(StateMachine):
    class Mode:
        STRICT = "strict"
        RELAXED = "relaxed"

    def __init__(self, object_id: str, initial_state: State, transitions: List[Transition],
                 mode: str = Mode.RELAXED):
        super().__init__(object_id, initial_state, transitions)
        self._lock = threading.RLock()
        self._state = initial_state
        self._mode = mode

    @property
    def current_state(self) -> State:
        return self._state

    def can_fire(self, evt: Event) -> bool:
        with self._lock:
            return super().can_fire(evt)

    def available_events(self) -> Set[Event]:
        with self._lock:
            return super().available_events()

    def fire_event(self, evt: Event, context: Any = None) -> TransitionResult:
        previous: Optional[State] = None
        target_state: Optional[State] = None
        log_entry: Optional[TransactionLogEntry] = None
        handler: Optional[SideEffectHandler] = None

        with self._lock:
            current = self._state
            transition = self.find_transition(current, evt)
            if transition is None:
                return TransitionResult.invalid(
                    current, evt,
                    f"没有合法的转换路径: 当前状态 {current.value} 不接受事件 {evt.value}"
                )

            previous = current
            target_state = transition.to_state
            log_entry = self.transaction_log.create_entry(
                self.object_id, transition.from_state, target_state, evt, context)
            handler = self._side_effects.get(evt)

            if self._mode == LockStateMachine.Mode.STRICT:
                if handler is not None:
                    err = self._exec_side_effect_with_idempotency(handler, log_entry)
                    if err is not None:
                        self._state = previous
                        log_entry.mark_rolled_back(f"副作用失败，状态已回滚: {err}")
                        return TransitionResult.invalid(
                            previous, evt, f"副作用执行失败，状态已回滚: {err}")
                else:
                    log_entry.mark_success()
                self._state = target_state
                return TransitionResult.ok(previous, target_state, evt)
            else:
                self._state = target_state

        assert previous is not None and target_state is not None and log_entry is not None

        if handler is not None:
            side_effect_err = self._exec_side_effect_with_idempotency(handler, log_entry)
            if side_effect_err is not None:
                return TransitionResult.ok_with_side_effect_error(
                    previous, target_state, evt, side_effect_err)
        else:
            log_entry.mark_success()

        return TransitionResult.ok(previous, target_state, evt)


# ─────────────────────────────────────────────────────────────
#  StateMachineManager（多对象管理 + 持久化/恢复）
# ─────────────────────────────────────────────────────────────

class StateMachineManager:
    def __init__(self, transitions: List[Transition],
                 factory=None, lock_mode: Optional[str] = None):
        self._transitions = transitions
        self._factory = factory
        self._lock_mode = lock_mode
        self._machines: Dict[str, StateMachine] = {}
        self._global_log = TransactionLog()
        self._side_effect_registry: Dict[Event, SideEffectHandler] = {}
        self._manager_lock = threading.Lock()

    def register_side_effect(self, evt: Event, handler: SideEffectHandler):
        self._side_effect_registry[evt] = handler
        for sm in self._machines.values():
            sm.register_side_effect(evt, handler)

    def get_or_create(self, object_id: str,
                      initial_state: State = State.PENDING) -> StateMachine:
        with self._manager_lock:
            if object_id in self._machines:
                return self._machines[object_id]
            if self._factory:
                sm = self._factory(object_id, initial_state, self._transitions)
            elif self._lock_mode == LockStateMachine.Mode.STRICT:
                sm = LockStateMachine(object_id, initial_state, self._transitions,
                                      mode=LockStateMachine.Mode.STRICT)
            elif self._lock_mode == LockStateMachine.Mode.RELAXED:
                sm = LockStateMachine(object_id, initial_state, self._transitions,
                                      mode=LockStateMachine.Mode.RELAXED)
            else:
                sm = CasStateMachine(object_id, initial_state, self._transitions)
            for evt, h in self._side_effect_registry.items():
                sm.register_side_effect(evt, h)
            self._machines[object_id] = sm
            return sm

    def get(self, object_id: str) -> Optional[StateMachine]:
        return self._machines.get(object_id)

    def all_machines(self) -> List[StateMachine]:
        return list(self._machines.values())

    # ─── 合并日志视图 ──────────────────────────────────────

    def build_unified_log(self) -> TransactionLog:
        merged = TransactionLog()
        for sm in self._machines.values():
            for entry in sm.transaction_log.all():
                merged._logs[entry.transaction_id] = entry
        return merged

    def query(self, q: LogQuery) -> List[TransactionLogEntry]:
        return self.build_unified_log().query(q)

    def render_logs(self, q: Optional[LogQuery] = None,
                    title: str = "全局事务日志") -> str:
        log = self.build_unified_log()
        entries = log.query(q) if q else None
        return log.render_table(entries, title=title)

    # ─── 持久化 / 恢复 ─────────────────────────────────────

    def persist(self, dir_path: str):
        os.makedirs(dir_path, exist_ok=True)
        machines_data = []
        all_entries: List[Dict[str, Any]] = []
        for oid, sm in self._machines.items():
            machines_data.append({
                "object_id": oid,
                "current_state": sm.current_state.name,
                "mode": (sm._mode if isinstance(sm, LockStateMachine) else "CAS"),
            })
            for entry in sm.transaction_log.all():
                all_entries.append(entry.to_dict())
            for tid in sm._idempotent_done:
                pass
        done_ids = set()
        for sm in self._machines.values():
            done_ids.update(sm._idempotent_done)
        snapshot = {
            "machines": machines_data,
            "entries": all_entries,
            "idempotent_done": sorted(done_ids),
            "persisted_at": datetime.now().isoformat(),
        }
        path = os.path.join(dir_path, "state_machines.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(snapshot, f, ensure_ascii=False, indent=2)
        return path

    @classmethod
    def restore(cls, dir_path: str, transitions: List[Transition],
                side_effect_registry: Optional[Dict[Event, SideEffectHandler]] = None,
                max_retries_on_restore: int = 5) -> "StateMachineManager":
        path = os.path.join(dir_path, "state_machines.json")
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        mgr = cls(transitions)
        if side_effect_registry:
            for evt, h in side_effect_registry.items():
                mgr.register_side_effect(evt, h)

        entries_by_oid: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for e in data.get("entries", []):
            entries_by_oid[e["object_id"]].append(e)

        for m in data.get("machines", []):
            oid = m["object_id"]
            state = State[m["current_state"]]
            mode = m.get("mode", "CAS")
            if mode == LockStateMachine.Mode.STRICT:
                sm = LockStateMachine(oid, state, transitions, mode=LockStateMachine.Mode.STRICT)
            elif mode == LockStateMachine.Mode.RELAXED:
                sm = LockStateMachine(oid, state, transitions, mode=LockStateMachine.Mode.RELAXED)
            else:
                sm = CasStateMachine(oid, state, transitions)
            if side_effect_registry:
                for evt, h in side_effect_registry.items():
                    sm.register_side_effect(evt, h)
            for ed in entries_by_oid.get(oid, []):
                restored = TransactionLogEntry.from_dict(ed)
                sm.transaction_log._logs[restored.transaction_id] = restored
                if restored.status == SideEffectStatus.SUCCESS:
                    sm._idempotent_done.add(restored.transaction_id)
            for tid in data.get("idempotent_done", []):
                tid_oid = None
                for ed in entries_by_oid.get(oid, []):
                    if ed["transaction_id"] == tid:
                        tid_oid = oid
                        break
                if tid_oid == oid:
                    sm._idempotent_done.add(tid)
            mgr._machines[oid] = sm

        if max_retries_on_restore > 0:
            for sm in mgr._machines.values():
                sm.retry_failed_side_effects(max_retries=max_retries_on_restore)

        return mgr
