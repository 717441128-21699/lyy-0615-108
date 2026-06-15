from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set, Tuple
from collections import defaultdict

from state_machine_core import (
    State, Event, Transition, TransitionResult,
    SideEffectHandler, TransactionLog, TransactionLogEntry, SideEffectStatus
)


class StateMachine:
    def __init__(self, object_id: str, initial_state: State, transitions: List[Transition]):
        self.object_id = object_id
        self._initial_state = initial_state
        self._transition_map: Dict[Event, List[Transition]] = defaultdict(list)
        for t in transitions:
            self._transition_map[t.event].append(t)
        self._side_effects: Dict[Event, SideEffectHandler] = {}
        self.transaction_log = TransactionLog()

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

    def retry_failed_side_effects(self, max_retries: int):
        for _ in range(max_retries):
            any_retried = False
            for entry in self.transaction_log.all():
                if entry.status == SideEffectStatus.FAILED and entry.retry_count < max_retries:
                    handler = self._side_effects.get(entry.event)
                    if handler is not None:
                        try:
                            entry.reset_for_retry()
                            handler(
                                entry.transaction_id,
                                entry.from_state,
                                entry.to_state,
                                entry.event,
                                entry.context
                            )
                            entry.mark_success()
                        except Exception as e:
                            entry.mark_failed(str(e))
                        any_retried = True
            if not any_retried:
                break


class CasStateMachine(StateMachine):
    """
    基于 CAS 模式的无锁状态机。

    关键设计:
    1. 日志条目仅在 CAS 成功后才真正保留; CAS 失败时立即删除孤儿日志
    2. 副作用在 CAS 成功后执行，日志状态准确反映: PENDING → SUCCESS / FAILED
    3. 没有副作用时，CAS 成功后直接标记 SUCCESS
    """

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
                transition.from_state, transition.to_state, evt, context)

            new_log_ids = list(snap.recent_log_ids)
            if len(new_log_ids) >= CasStateMachine.MAX_RECENT_LOGS:
                new_log_ids = new_log_ids[-(CasStateMachine.MAX_RECENT_LOGS - 1):]
            new_log_ids.append(log_entry.transaction_id)
            new_snap = CasStateMachine._Snapshot(transition.to_state, tuple(new_log_ids))

            if self._compare_and_set(snap, new_snap):
                handler = self._side_effects.get(evt)
                side_effect_err = None
                if handler is not None:
                    try:
                        handler(
                            log_entry.transaction_id,
                            transition.from_state,
                            transition.to_state,
                            evt,
                            context
                        )
                        log_entry.mark_success()
                    except Exception as e:
                        log_entry.mark_failed(str(e))
                        side_effect_err = e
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


class LockStateMachine(StateMachine):
    """
    基于 ReentrantLock 的有锁状态机。

    STRICT 模式:
      - 锁内执行副作用 → 失败则回滚状态 + 标记日志为 ROLLED_BACK
      - 日志绝不会留在 PENDING 状态

    RELAXED 模式:
      - 锁内仅做状态变更 + 创建日志(PENDING)
      - 锁外执行副作用 → 成功标 SUCCESS / 失败标 FAILED
      - 日志状态准确反映: PENDING → SUCCESS / FAILED
    """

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
        with self._lock:
            current = self._state
            transition = self.find_transition(current, evt)
            if transition is None:
                return TransitionResult.invalid(
                    current, evt,
                    f"没有合法的转换路径: 当前状态 {current.value} 不接受事件 {evt.value}"
                )

            log_entry = self.transaction_log.create_entry(
                transition.from_state, transition.to_state, evt, context)

            previous = self._state
            self._state = transition.to_state

            handler = self._side_effects.get(evt)

            if self._mode == LockStateMachine.Mode.STRICT:
                if handler is not None:
                    try:
                        handler(
                            log_entry.transaction_id,
                            transition.from_state,
                            transition.to_state,
                            evt,
                            context
                        )
                        log_entry.mark_success()
                    except Exception as e:
                        self._state = previous
                        log_entry.mark_rolled_back(f"副作用失败，状态已回滚: {e}")
                        return TransitionResult.invalid(
                            previous, evt, f"副作用执行失败，状态已回滚: {e}")
                else:
                    log_entry.mark_success()
                return TransitionResult.ok(previous, transition.to_state, evt)

            else:
                pass

        if self._mode == LockStateMachine.Mode.RELAXED and handler is not None:
            side_effect_err = None
            try:
                handler(
                    log_entry.transaction_id,
                    transition.from_state,
                    transition.to_state,
                    evt,
                    context
                )
                log_entry.mark_success()
            except Exception as e:
                log_entry.mark_failed(str(e))
                side_effect_err = e

            if side_effect_err is not None:
                return TransitionResult.ok_with_side_effect_error(
                    previous, transition.to_state, evt, side_effect_err)

        if self._mode == LockStateMachine.Mode.RELAXED and handler is None:
            log_entry.mark_success()

        return TransitionResult.ok(previous, transition.to_state, evt)
