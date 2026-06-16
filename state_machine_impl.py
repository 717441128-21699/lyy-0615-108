from __future__ import annotations

import json
import math
import os
import threading
import time
import random
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple
from collections import defaultdict

from state_machine_core import (
    State, Event, Transition, TransitionResult,
    SideEffectHandler, TransactionLog, TransactionLogEntry, SideEffectStatus,
    LogQuery, TimelineEvent, TimelineEventType, RecoveryResult,
)


# ─────────────────────────────────────────────────────────────
#  重试策略配置（支持 per-event 独立配置）
# ─────────────────────────────────────────────────────────────

@dataclass
class RetryPolicy:
    max_retries: int = 5
    base_backoff_ms: float = 50.0
    max_backoff_ms: float = 5000.0
    exponential: bool = True
    jitter: bool = True

    def backoff_for(self, attempt: int) -> float:
        if attempt <= 0:
            return 0.0
        if self.exponential:
            delay = min(self.max_backoff_ms,
                        self.base_backoff_ms * (2 ** max(0, attempt - 1)))
        else:
            delay = self.base_backoff_ms
        if self.jitter:
            delay *= (0.5 + random.random())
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
        self._event_retry_policies: Dict[Event, RetryPolicy] = {}
        self._default_policy = RetryPolicy()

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

    def set_retry_policy(self, evt: Event, policy: RetryPolicy):
        self._event_retry_policies[evt] = policy

    def set_default_retry_policy(self, policy: RetryPolicy):
        self._default_policy = policy

    def _get_policy(self, evt: Event,
                    per_event: Optional[Dict[Event, RetryPolicy]] = None,
                    default: Optional[RetryPolicy] = None) -> RetryPolicy:
        if per_event and evt in per_event:
            return per_event[evt]
        if default is not None:
            return default
        if evt in self._event_retry_policies:
            return self._event_retry_policies[evt]
        return self._default_policy

    def fire_event(self, evt: Event, context: Any = None) -> TransitionResult:
        raise NotImplementedError

    # ─── 增强版副作用执行（带幂等 + 时间线写入） ───────

    def _exec_side_effect_with_idempotency(self, handler: SideEffectHandler,
                                           entry: TransactionLogEntry,
                                           attempt_no: Optional[int] = None) -> Optional[Exception]:
        with self._idempotent_lock:
            if entry.status == SideEffectStatus.SUCCESS:
                return None
            if entry.transaction_id in self._idempotent_done:
                entry.mark_success()
                return None

        entry.add_timeline(TimelineEvent(
            type=TimelineEventType.START_ATTEMPT,
            at=datetime.now(),
            detail=f"调用副作用处理函数: {entry.event.value}",
            attempt_no=attempt_no,
        ))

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
            entry.mark_failed(str(e), attempt_no=attempt_no)
            return e

    # ─── 增强版重试（per-event 策略 + PENDING/FAILED 双处理 + 死信 + 时间线）

    def retry_failed_side_effects(
            self,
            max_retries: Optional[int] = None,
            policy: Optional[RetryPolicy] = None,
            per_event_policies: Optional[Dict[Event, RetryPolicy]] = None,
            default_policy: Optional[RetryPolicy] = None,
            mark_dead_letter_when_exceed: bool = True,
            handle_pending_too: bool = True,
            verbose: bool = False,
    ) -> RecoveryResult:
        """执行失败/待执行副作用的重试调度。

        返回 RecoveryResult，包含：接管数、成功数、死信数、仍失败数、按对象/事件拆分。
        """
        if policy is not None:
            default_policy = default_policy or policy
        if max_retries is not None and default_policy is None:
            default_policy = RetryPolicy(max_retries=max_retries)
        if default_policy is None:
            default_policy = self._default_policy

        result = RecoveryResult()
        per_oid: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        per_evt: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))

        target_statuses = {SideEffectStatus.FAILED}
        if handle_pending_too:
            target_statuses.add(SideEffectStatus.PENDING)

        # 第一步：收集需要处理的条目（接管队列）
        takeover_candidates: List[TransactionLogEntry] = []
        for e in self.transaction_log.all():
            if e.status in target_statuses:
                policy_for_e = self._get_policy(e.event, per_event_policies, default_policy)
                # 若已达到最大重试次数，不再接管
                #   retry_count = 已经失败的尝试次数；max_retries = 允许的额外重试次数
                #   因此总尝试上限 = 1 + max_retries，对应 retry_count = max_retries + 1 时拦截
                if mark_dead_letter_when_exceed and e.retry_count > policy_for_e.max_retries:
                    if e.status != SideEffectStatus.DEAD_LETTER:
                        e.mark_dead_letter(
                            f"重试次数已达上限({policy_for_e.max_retries})，转至死信"
                        )
                        result.dead_letter += 1
                        per_oid[e.object_id]["dead_letter"] += 1
                        per_evt[e.event.value]["dead_letter"] += 1
                    continue
                takeover_candidates.append(e)

        result.taken_over = len(takeover_candidates)
        for e in takeover_candidates:
            per_evt[e.event.value]["calls"] = per_evt[e.event.value].get("calls", 0)

        # 若接管队列为空，直接返回（已有死信已统计）
        if not takeover_candidates:
            result.per_object = {k: dict(v) for k, v in per_oid.items()}
            result.per_event = {k: dict(v) for k, v in per_evt.items()}
            return result

        # 对每个条目标记 RESTORED 时间线
        for e in takeover_candidates:
            e.add_timeline(TimelineEvent(
                type=TimelineEventType.RESTORED,
                at=datetime.now(),
                detail=f"恢复调度接管: 状态={e.status.value} 已重试={e.retry_count}"
            ))

        # 主循环：全局按策略允许的最大尝试总轮次驱动
        #   每轮尝试 = 一个 attempt(1+max_retries 总共)；PENDING(未执行过)需要首次 + N 重试，
        #   所以总轮次 = 最大 max_retries + 1（初始轮）
        max_rounds = (max(
            self._get_policy(e.event, per_event_policies, default_policy).max_retries
            for e in takeover_candidates
        ) + 1)

        for round_idx in range(1, max_rounds + 1):
            still_active: List[TransactionLogEntry] = []

            for entry in self.transaction_log.all():
                if entry.status == SideEffectStatus.SUCCESS:
                    continue
                if entry.status in (SideEffectStatus.ROLLED_BACK, SideEffectStatus.DEAD_LETTER):
                    continue
                if handle_pending_too:
                    to_process = entry.status in (SideEffectStatus.FAILED, SideEffectStatus.PENDING)
                else:
                    to_process = entry.status == SideEffectStatus.FAILED
                if not to_process:
                    continue

                p = self._get_policy(entry.event, per_event_policies, default_policy)

                # 如果已达到 max_retries（总尝试 = 1 + max_retries），且仍然是失败/待执行，转死信
                if mark_dead_letter_when_exceed and entry.retry_count > p.max_retries:
                    if entry.status != SideEffectStatus.DEAD_LETTER:
                        reason = (f"{entry.event.value} 重试次数 {entry.retry_count} >= {p.max_retries}，"
                                  f"最后错误: {entry.last_error}")
                        entry.mark_dead_letter(reason)
                        result.dead_letter += 1
                        per_oid[entry.object_id]["dead_letter"] += 1
                        per_evt[entry.event.value]["dead_letter"] += 1
                        if verbose:
                            print(f"    [死信] {entry.object_id} {entry.event.value}: {reason}")
                    continue

                handler = self._side_effects.get(entry.event)
                if handler is None:
                    continue

                # 退避等待（第一轮接管前的初始执行不等待）
                need_backoff = (
                    (entry.status == SideEffectStatus.FAILED)
                    and entry.retry_count > 0
                )
                if need_backoff:
                    backoff_sec = p.backoff_for(entry.retry_count)
                    entry.add_timeline(TimelineEvent(
                        type=TimelineEventType.BACKOFF_WAIT,
                        at=datetime.now(),
                        detail=f"退避等待 {backoff_sec * 1000:.1f} ms (策略: "
                               f"{'指数' if p.exponential else '线性'})",
                        attempt_no=entry.retry_count + 1,
                    ))
                    if backoff_sec > 0:
                        time.sleep(backoff_sec)

                if entry.status == SideEffectStatus.FAILED:
                    entry.reset_for_retry()

                attempt = entry.retry_count + 1
                per_evt[entry.event.value]["calls"] = per_evt[entry.event.value].get("calls", 0) + 1

                err = self._exec_side_effect_with_idempotency(handler, entry, attempt_no=attempt)
                if err is None:
                    result.success += 1
                    per_oid[entry.object_id]["success"] += 1
                    per_evt[entry.event.value]["success"] += 1
                    if verbose:
                        print(f"    [成功] {entry.object_id} {entry.event.value} "
                              f"attempt#{attempt}")
                else:
                    still_active.append(entry)

            if not still_active:
                break

        # 循环结束后再次扫尾：仍然 FAILED/PENDING 的，若达到上限转死信
        for entry in self.transaction_log.all():
            p = self._get_policy(entry.event, per_event_policies, default_policy)
            if entry.status == SideEffectStatus.FAILED:
                result.failed_after_recovery += 1
                per_oid[entry.object_id]["failed"] += 1
                per_evt[entry.event.value]["failed"] += 1
                if mark_dead_letter_when_exceed and entry.retry_count > p.max_retries:
                    if entry.status != SideEffectStatus.DEAD_LETTER:
                        reason = (f"最终重试仍失败: {entry.last_error}")
                        entry.mark_dead_letter(reason)
                        result.dead_letter += 1
                        result.failed_after_recovery -= 1
                        # 同步子字典：failed -> dead_letter 迁移
                        per_oid[entry.object_id]["dead_letter"] += 1
                        per_oid[entry.object_id]["failed"] -= 1
                        per_evt[entry.event.value]["dead_letter"] += 1
                        per_evt[entry.event.value]["failed"] -= 1
            elif entry.status == SideEffectStatus.PENDING:
                result.still_pending += 1

        result.per_object = {k: dict(v) for k, v in per_oid.items()}
        result.per_event = {k: dict(v) for k, v in per_evt.items()}
        return result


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
                    side_effect_err = self._exec_side_effect_with_idempotency(
                        handler, log_entry, attempt_no=1)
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
                    err = self._exec_side_effect_with_idempotency(
                        handler, log_entry, attempt_no=1)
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
            side_effect_err = self._exec_side_effect_with_idempotency(
                handler, log_entry, attempt_no=1)
            if side_effect_err is not None:
                return TransitionResult.ok_with_side_effect_error(
                    previous, target_state, evt, side_effect_err)
        else:
            log_entry.mark_success()

        return TransitionResult.ok(previous, target_state, evt)


# ─────────────────────────────────────────────────────────────
#  StateMachineManager（多对象管理 + 持久化/恢复/恢复调度）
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
        self._event_policies_registry: Dict[Event, RetryPolicy] = {}
        self._manager_lock = threading.Lock()

    def register_side_effect(self, evt: Event, handler: SideEffectHandler):
        self._side_effect_registry[evt] = handler
        for sm in self._machines.values():
            sm.register_side_effect(evt, handler)

    def set_retry_policy(self, evt: Event, policy: RetryPolicy):
        self._event_policies_registry[evt] = policy
        for sm in self._machines.values():
            sm.set_retry_policy(evt, policy)

    def set_default_retry_policy(self, policy: RetryPolicy):
        for sm in self._machines.values():
            sm.set_default_retry_policy(policy)

    def _get_registered_policies(self) -> Dict[Event, RetryPolicy]:
        return dict(self._event_policies_registry)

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
            for evt, p in self._event_policies_registry.items():
                sm.set_retry_policy(evt, p)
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

    def render_timeline(self, object_id: Optional[str] = None) -> str:
        return self.build_unified_log().render_timeline(object_id)

    def render_timeline_batch(self, object_ids: List[str]) -> str:
        return self.build_unified_log().render_timeline_batch(object_ids)

    # ─── 运维入口：时间线写盘 / 报告导出 / 单对象诊断 ────────

    def write_timeline_to_file(self, object_ids: List[str], path: str,
                               mode: str = "w") -> str:
        return self.build_unified_log().write_timeline_to_file(object_ids, path, mode)

    def diagnose(self, object_id: str, recent_log_limit: int = 5) -> Dict[str, Any]:
        sm = self.get(object_id)
        state = sm.current_state if sm else None
        avail = sm.available_events() if sm else set()
        return self.build_unified_log().diagnose(object_id, state, avail, recent_log_limit)

    def render_diagnosis(self, object_id: str, recent_log_limit: int = 5) -> str:
        sm = self.get(object_id)
        state = sm.current_state if sm else None
        avail = sm.available_events() if sm else set()
        return self.build_unified_log().render_diagnosis(object_id, state, avail, recent_log_limit)

    def write_recovery_report(self, result: RecoveryResult, path: str,
                              extra: Optional[Dict[str, Any]] = None) -> str:
        payload: Dict[str, Any] = {
            "generated_at": datetime.now().isoformat(),
            "summary": result.to_dict(),
        }
        if extra:
            payload["extra"] = dict(extra)
        import os
        os.makedirs(os.path.dirname(os.path.abspath(path)) or ".", exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        return path

    # ─── 全局恢复调度 ──────────────────────────────────────

    def run_recovery(
            self,
            per_event_policies: Optional[Dict[Event, RetryPolicy]] = None,
            default_policy: Optional[RetryPolicy] = None,
            mark_dead_letter: bool = True,
            handle_pending: bool = True,
            verbose: bool = False,
    ) -> RecoveryResult:
        """对所有机器执行恢复调度，合并结果为一个 RecoveryResult。"""
        merged = RecoveryResult()
        per_oid: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        per_evt: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))

        for sm in self._machines.values():
            sub = sm.retry_failed_side_effects(
                per_event_policies=per_event_policies,
                default_policy=default_policy,
                mark_dead_letter_when_exceed=mark_dead_letter,
                handle_pending_too=handle_pending,
                verbose=verbose,
            )
            merged.taken_over += sub.taken_over
            merged.success += sub.success
            merged.failed_after_recovery += sub.failed_after_recovery
            merged.dead_letter += sub.dead_letter
            merged.still_pending += sub.still_pending
            for k, v in sub.per_object.items():
                for kk, vv in v.items():
                    per_oid[k][kk] = per_oid[k].get(kk, 0) + vv
            for k, v in sub.per_event.items():
                for kk, vv in v.items():
                    per_evt[k][kk] = per_evt[k].get(kk, 0) + vv

        merged.per_object = {k: dict(v) for k, v in per_oid.items()}
        merged.per_event = {k: dict(v) for k, v in per_evt.items()}
        return merged

    # ─── 持久化 / 恢复 ─────────────────────────────────────

    def persist(self, dir_path: str) -> str:
        os.makedirs(dir_path, exist_ok=True)
        machines_data = []
        all_entries: List[Dict[str, Any]] = []
        done_ids: Set[str] = set()

        for oid, sm in self._machines.items():
            mode_val = (sm._mode if isinstance(sm, LockStateMachine) else "CAS")
            machines_data.append({
                "object_id": oid,
                "current_state": sm.current_state.name,
                "mode": mode_val,
            })
            for entry in sm.transaction_log.all():
                all_entries.append(entry.to_dict())
            done_ids.update(sm._idempotent_done)

        snapshot = {
            "machines": machines_data,
            "entries": all_entries,
            "idempotent_done": sorted(done_ids),
            "event_policies": {
                e.name: {
                    "max_retries": p.max_retries,
                    "base_backoff_ms": p.base_backoff_ms,
                    "max_backoff_ms": p.max_backoff_ms,
                    "exponential": p.exponential,
                    "jitter": p.jitter,
                }
                for e, p in self._event_policies_registry.items()
            },
            "persisted_at": datetime.now().isoformat(),
        }
        path = os.path.join(dir_path, "state_machines.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(snapshot, f, ensure_ascii=False, indent=2)
        return path

    @classmethod
    def restore(
            cls,
            dir_path: str,
            transitions: List[Transition],
            side_effect_registry: Optional[Dict[Event, SideEffectHandler]] = None,
            auto_run_recovery: bool = False,
            recovery_per_event_policies: Optional[Dict[Event, RetryPolicy]] = None,
            recovery_default_policy: Optional[RetryPolicy] = None,
            mark_dead_letter: bool = True,
            verbose: bool = False,
    ) -> "Tuple[StateMachineManager, Optional[RecoveryResult]]":
        path = os.path.join(dir_path, "state_machines.json")
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        mgr = cls(transitions)

        # 恢复 per-event 策略
        for ename, pd in data.get("event_policies", {}).items():
            e = Event[ename]
            p = RetryPolicy(
                max_retries=pd.get("max_retries", 5),
                base_backoff_ms=pd.get("base_backoff_ms", 50.0),
                max_backoff_ms=pd.get("max_backoff_ms", 5000.0),
                exponential=pd.get("exponential", True),
                jitter=pd.get("jitter", True),
            )
            mgr.set_retry_policy(e, p)

        if side_effect_registry:
            for evt, h in side_effect_registry.items():
                mgr.register_side_effect(evt, h)

        entries_by_oid: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for e in data.get("entries", []):
            entries_by_oid[e["object_id"]].append(e)

        all_tid_to_oid: Dict[str, str] = {}
        for oid, eds in entries_by_oid.items():
            for ed in eds:
                all_tid_to_oid[ed["transaction_id"]] = oid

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
            for evt, p in mgr._event_policies_registry.items():
                sm.set_retry_policy(evt, p)

            restored_tids: Set[str] = set()
            for ed in entries_by_oid.get(oid, []):
                restored = TransactionLogEntry.from_dict(ed)
                sm.transaction_log._logs[restored.transaction_id] = restored
                restored_tids.add(restored.transaction_id)
                if restored.status == SideEffectStatus.SUCCESS:
                    sm._idempotent_done.add(restored.transaction_id)

            for tid in data.get("idempotent_done", []):
                if all_tid_to_oid.get(tid) == oid and tid not in sm._idempotent_done:
                    sm._idempotent_done.add(tid)

            mgr._machines[oid] = sm

        recovery_result = None
        if auto_run_recovery:
            recovery_result = mgr.run_recovery(
                per_event_policies=recovery_per_event_policies,
                default_policy=recovery_default_policy,
                mark_dead_letter=mark_dead_letter,
                handle_pending=True,
                verbose=verbose,
            )

        return mgr, recovery_result
