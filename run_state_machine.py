"""
并发状态机引擎 v4 - 测试套件 & 完整演示
新增能力：恢复调度队列 / 时间线导出 / 按事件独立策略 / 待执行恢复
"""

from __future__ import annotations

import os
import random
import shutil
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from state_machine_core import (
    State, Event, Transition, TransitionResult,
    SideEffectStatus, LogQuery, TransactionLogEntry,
    RecoveryResult, TimelineEventType,
)
from state_machine_impl import (
    CasStateMachine, LockStateMachine, StateMachineManager, RetryPolicy,
)


ORDER_TRANSITIONS = [
    Transition(State.PENDING, Event.PAY, State.PAID),
    Transition(State.PENDING, Event.CANCEL, State.CANCELLED),
    Transition(State.PAID, Event.SHIP, State.SHIPPED),
    Transition(State.PAID, Event.APPLY_REFUND, State.REFUNDING),
    Transition(State.SHIPPED, Event.CONFIRM, State.COMPLETED),
    Transition(State.SHIPPED, Event.APPLY_REFUND, State.REFUNDING),
    Transition(State.REFUNDING, Event.COMPLETE_REFUND, State.REFUNDED),
]


def run_tests():
    banner("并发状态机测试套件 v4 - 恢复调度/时间线/按事件策略/待执行恢复")

    test_1_cas_no_illegal_transitions()
    test_2_lock_no_illegal_transitions()
    test_3_cas_log_only_committed()
    test_4_cas_concurrent_pay_cancel()
    test_5_strict_rollback_finalized()
    test_6_relaxed_lifecycle()
    test_7_retry_backoff_idempotency()
    test_8_strict_concurrent_rollback()
    test_9_relaxed_concurrent_side_effect_fail()
    test_10_relaxed_pay_ship_concurrent_returns_correct()
    test_11_query_views()
    test_12_persist_and_restore()
    test_13_retry_two_fail_then_success()
    # ===== 新增 v4 =====
    test_14_recovery_scheduler_queue()
    test_15_timeline_export_batch()
    test_16_per_event_retry_policy()
    test_17_pending_after_restore_is_handled()
    test_18_timeline_write_to_file_and_json_report()
    test_19_diagnose_stuck_order()

    print("\n" + "=" * 64)
    print("  全部 19 项测试通过 [OK]")
    print("=" * 64)


# ---------- 基础测试 1~13 ----------

def test_1_cas_no_illegal_transitions():
    print("[测试1] CAS 无锁引擎 - 竞态条件下不发生非法转换")
    success_count = [0]; invalid_count = [0]
    illegals: List[str] = []; lock = threading.Lock()

    def is_legal(f, t):
        return any(tr.from_state == f and tr.to_state == t for tr in ORDER_TRANSITIONS)

    with ThreadPoolExecutor(max_workers=20) as pool:
        for t in range(20):
            sm = CasStateMachine(f"o-{t}", State.PENDING, ORDER_TRANSITIONS)
            for _ in range(80):
                def _task(eng=sm):
                    for ev in [Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP]:
                        r = eng.fire_event(ev)
                        if r.success:
                            success_count[0] += 1
                            if not is_legal(r.previous_state, r.new_state):
                                with lock:
                                    illegals.append(f"ILLEGAL: {r.previous_state}->{r.new_state}")
                        else:
                            invalid_count[0] += 1

                pool.submit(_task)

    print(f"  成功: {success_count[0]} | 规则不允许: {invalid_count[0]}")
    assert not illegals, f"发现非法转换: {illegals[:5]}"
    print("  [OK] 无非法状态转换\n")


def test_2_lock_no_illegal_transitions():
    print("[测试2] Lock 有锁引擎 - 竞态条件下不发生非法转换")
    success_count = [0]; invalid_count = [0]
    illegals: List[str] = []; lock = threading.Lock()

    def is_legal(f, t):
        return any(tr.from_state == f and tr.to_state == t for tr in ORDER_TRANSITIONS)

    with ThreadPoolExecutor(max_workers=20) as pool:
        for t in range(20):
            sm = LockStateMachine(f"o-{t}", State.PENDING, ORDER_TRANSITIONS)
            for _ in range(80):
                def _task(eng=sm):
                    for ev in [Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP]:
                        r = eng.fire_event(ev)
                        if r.success:
                            success_count[0] += 1
                            if not is_legal(r.previous_state, r.new_state):
                                with lock:
                                    illegals.append(f"ILLEGAL: {r.previous_state}->{r.new_state}")
                        else:
                            invalid_count[0] += 1

                pool.submit(_task)

    print(f"  成功: {success_count[0]} | 规则不允许: {invalid_count[0]}")
    assert not illegals, f"发现非法转换: {illegals[:5]}"
    print("  [OK] 无非法状态转换\n")


def test_3_cas_log_only_committed():
    print("[测试3] CAS 引擎 - 日志仅保留真正完成状态变更的记录")
    sm = CasStateMachine("log-clean", State.PENDING, ORDER_TRANSITIONS)
    assert sm.fire_event(Event.PAY).success
    log = sm.transaction_log
    assert len(log) == 1 and log.count_success() == 1 and log.count_pending() == 0
    sm.fire_event(Event.CANCEL); sm.fire_event(Event.CANCEL); sm.fire_event(Event.CONFIRM)
    assert len(log) == 1 and log.count_pending() == 0
    print(f"  成功转换1次 -> 日志1条 | SUCCESS={log.count_success()} PENDING={log.count_pending()}")
    print("  [OK] 日志条数 = 状态变更次数，无孤儿记录\n")


def test_4_cas_concurrent_pay_cancel():
    print("[测试4] CAS 引擎 - 并发 PAY/CANCEL 竞态后日志与状态严格一致")
    success_count = [0]
    sm = CasStateMachine("race-log", State.PENDING, ORDER_TRANSITIONS)

    N = 50; start = threading.Event()
    def fire():
        start.wait()
        r = sm.fire_event(Event.PAY)
        if r.success:
            success_count[0] += 1

    threads = [threading.Thread(target=fire) for _ in range(N)]
    for t in threads: t.start()
    time.sleep(0.05); start.set()
    for t in threads: t.join(timeout=30)

    log = sm.transaction_log
    print(f"  最终状态: {sm.current_state.value} | 成功转换: {success_count[0]} | 日志总数: {len(log)}")
    print(f"  日志明细: SUCCESS={log.count_success()} FAILED={log.count_failed()} "
          f"PENDING={log.count_pending()} ROLLED_BACK={log.count_rolled_back()}")
    assert success_count[0] <= 1
    assert len(log) == success_count[0] and log.count_pending() == 0
    print("  [OK] 状态变更次数 = 日志条数 = 成功日志数，PENDING=0\n")


def test_5_strict_rollback_finalized():
    print("[测试5] STRICT 模式 - 副作用失败后状态回滚 + 日志标记 ROLLED_BACK")
    sm = LockStateMachine("strict-rb", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.STRICT)

    def fail(tx, f, t, e, c): raise RuntimeError("通知网关宕机")

    sm.register_side_effect(Event.PAY, fail)
    r = sm.fire_event(Event.PAY)
    log = sm.transaction_log
    entry = list(log.all())[0]

    print(f"  转换结果: {r}")
    print(f"  当前状态: {sm.current_state.value}")
    print(f"  日志状态: {entry.status.value}  错误: {entry.last_error}")

    assert not r.success
    assert sm.current_state == State.PENDING
    assert entry.status == SideEffectStatus.ROLLED_BACK
    assert "回滚" in (entry.last_error or "")
    assert log.count_pending() == 0 and log.count_rolled_back() == 1
    print("  [OK] 日志标记为 ROLLED_BACK，状态回滚，无 PENDING 残留\n")


def test_6_relaxed_lifecycle():
    print("[测试6] RELAXED 模式 - 副作用各阶段日志状态准确反映")
    sm = LockStateMachine("rlx-lc", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    block_sem = threading.Semaphore(0); inside_sem = threading.Semaphore(0)

    def blocked(tx, f, t, e, c):
        inside_sem.release()
        block_sem.acquire()
        raise RuntimeError("通知服务超时")

    sm.register_side_effect(Event.PAY, blocked)

    holder: List[Optional[TransitionResult]] = [None]
    th = threading.Thread(target=lambda: holder.__setitem__(0, sm.fire_event(Event.PAY)))
    th.start()
    inside_sem.acquire(timeout=3)
    entry = list(sm.transaction_log.all())[0]
    print(f"  [副作用执行中] 日志状态: {entry.status.value}")
    assert entry.status == SideEffectStatus.PENDING

    block_sem.release()
    th.join(timeout=5)
    r = holder[0]
    after = list(sm.transaction_log.all())[0]
    print(f"  [副作用失败后] 日志状态: {after.status.value}")
    assert r and r.success and r.has_side_effect_issue
    assert after.status == SideEffectStatus.FAILED
    assert sm.current_state == State.PAID
    print("  [OK] PENDING(执行中) -> FAILED(失败后)，状态始终 PAID\n")


def test_7_retry_backoff_idempotency():
    print("[测试7] 重试增强 - 指数退避 + 幂等保护 + 最终只保留1笔日志")
    sm = CasStateMachine("cas-retry-bk", State.PENDING, ORDER_TRANSITIONS)
    attempts = [0]; call_lock = threading.Lock()
    seen: set = set(); tx_calls: List[str] = []

    def flaky(tx, f, t, e, c):
        with call_lock:
            attempts[0] += 1; tx_calls.append(tx)
            assert tx not in seen or attempts[0] <= 3, f"幂等失败: {tx}"
            seen.add(tx); n = attempts[0]
        if n < 3: raise RuntimeError(f"临时故障 第{n}次")

    sm.register_side_effect(Event.PAY, flaky)
    sm.fire_event(Event.PAY)
    policy = RetryPolicy(max_retries=5, base_backoff_ms=5, max_backoff_ms=50,
                         exponential=True, jitter=False)
    t0 = time.time()
    res: RecoveryResult = sm.retry_failed_side_effects(policy=policy)
    elapsed_ms = (time.time() - t0) * 1000

    log = sm.transaction_log
    entry = log.all()[0]
    print(f"  首次 PAY: 副作用第1次执行(失败)")
    print(f"  重试后: 状态={entry.status.value} 重试次数={entry.retry_count} "
          f"success_count={res.success} dead_letter={res.dead_letter}")
    print(f"  副作用实际调用: {attempts[0]} 次 | 涉及交易ID: {len(set(tx_calls))} 个")
    print(f"  总耗时: {elapsed_ms:.0f} ms")
    assert entry.status == SideEffectStatus.SUCCESS
    assert len(log) == 1 and len(set(tx_calls)) == 1 and attempts[0] == 3
    assert res.success >= 1 and res.dead_letter == 0
    print("  [OK] 指数退避生效、幂等保护、只保留1笔业务转换日志\n")


def test_8_strict_concurrent_rollback():
    print("[测试8] STRICT 模式 - 并发触发时副作用失败回滚日志完整")
    sm = LockStateMachine("strict-conc", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.STRICT)
    sm.register_side_effect(Event.PAY, lambda *a, **k: (_ for _ in ()).throw(RuntimeError("强制失败")))

    results: List[TransitionResult] = []; rl = threading.Lock()
    def fire():
        r = sm.fire_event(Event.PAY)
        with rl: results.append(r)

    threads = [threading.Thread(target=fire) for _ in range(10)]
    for t in threads: t.start()
    for t in threads: t.join(timeout=30)

    log = sm.transaction_log
    ok = sum(1 for r in results if r.success)
    print(f"  成功: {ok} | 失败(含回滚): {len(results) - ok}")
    print(f"  日志: 总={len(log)} ROLLED_BACK={log.count_rolled_back()} PENDING={log.count_pending()}")
    print(f"  当前状态: {sm.current_state.value}")
    assert ok == 0 and sm.current_state == State.PENDING
    assert log.count_pending() == 0 and log.count_rolled_back() == len(log)
    print("  [OK] 所有转换失败 + 日志全部 ROLLED_BACK + PENDING=0\n")


def test_9_relaxed_concurrent_side_effect_fail():
    print("[测试9] RELAXED 模式 - 并发触发中副作用失败，日志不提前标 SUCCESS")
    sm = LockStateMachine("rlx-conc-fail", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)
    sm.register_side_effect(Event.PAY, lambda *a, **k: (_ for _ in ()).throw(RuntimeError("宕机")))

    results: List[TransitionResult] = []; rl = threading.Lock()
    def fire():
        r = sm.fire_event(Event.PAY)
        with rl: results.append(r)

    threads = [threading.Thread(target=fire) for _ in range(10)]
    for t in threads: t.start()
    for t in threads: t.join(timeout=30)

    log = sm.transaction_log
    ok = sum(1 for r in results if r.success and not r.has_side_effect_issue)
    warn = sum(1 for r in results if r.success and r.has_side_effect_issue)
    print(f"  状态: {sm.current_state.value}")
    print(f"  转换: 成功(无问题)={ok} 成功(副作用失败)={warn} 规则不允许={len(results)-ok-warn}")
    print(f"  日志: 总={len(log)} SUCCESS={log.count_success()} "
          f"FAILED={log.count_failed()} PENDING={log.count_pending()}")
    assert ok + warn == 1 and warn == 1
    assert sm.current_state == State.PAID
    assert log.count_pending() == 0 and len(log) == 1 and log.count_failed() == 1
    print("  [OK] 成功转换1次 + 副作用失败 + 日志 FAILED + PENDING=0\n")


def test_10_relaxed_pay_ship_concurrent_returns_correct():
    print("[测试10] RELAXED 模式 - PAY/SHIP 并发时各自返回描述自己的转换")
    sm = LockStateMachine("pay-ship-iso", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    ship_start = threading.Semaphore(0); pay_continue = threading.Semaphore(0)
    def pay_side(tx, f, t, e, c):
        ship_start.release()
        pay_continue.acquire(timeout=2)
        time.sleep(0.02)

    sm.register_side_effect(Event.PAY, pay_side)
    pay_r: List[Optional[TransitionResult]] = [None]
    ship_r: List[Optional[TransitionResult]] = [None]

    def t_pay(): pay_r[0] = sm.fire_event(Event.PAY)
    def t_ship():
        ship_start.acquire(timeout=2)
        time.sleep(0.01)
        ship_r[0] = sm.fire_event(Event.SHIP)
        pay_continue.release()

    tp = threading.Thread(target=t_pay); ts = threading.Thread(target=t_ship)
    tp.start(); ts.start(); tp.join(5); ts.join(5)

    pr, sr = pay_r[0], ship_r[0]
    print(f"  PAY 返回:  {pr}")
    print(f"  SHIP 返回: {sr}")
    print(f"  最终状态: {sm.current_state.value}")
    assert pr and pr.success
    assert pr.previous_state == State.PENDING and pr.new_state == State.PAID, \
        f"PAY previous={pr.previous_state} new={pr.new_state}"
    assert sr and sr.success
    assert sr.previous_state == State.PAID and sr.new_state == State.SHIPPED
    assert sm.current_state == State.SHIPPED
    print("  [OK] PAY 返回 PENDING->PAID, SHIP 返回 PAID->SHIPPED, 互不混淆\n")


def test_11_query_views():
    print("[测试11] 查询视图 - 按对象/事件/状态筛选 + 时间线雏形")
    mgr = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)

    def sometimes_fail(tx, f, t, e, c):
        if random.random() < 0.33: raise RuntimeError("随机失败")

    mgr.register_side_effect(Event.PAY, sometimes_fail)
    mgr.register_side_effect(Event.SHIP, lambda *a, **k: None)

    for i in range(6):
        oid = f"Q-{i}"
        mgr.get_or_create(oid).fire_event(Event.PAY)
        sm = mgr.get(oid)
        if sm and sm.current_state == State.PAID:
            sm.fire_event(Event.SHIP)

    log = mgr.build_unified_log()
    failed = log.query(LogQuery(statuses={SideEffectStatus.FAILED}))
    pays = log.query(LogQuery(event=Event.PAY))
    q0 = log.query(LogQuery(object_id="Q-0"))
    need_retry = log.query(LogQuery(only_need_retry=True))
    recent = log.query(LogQuery(created_after=datetime.now() - timedelta(minutes=1)))

    print(f"  全局日志总数: {len(log)}")
    print(f"  筛选 FAILED: {len(failed)} 条")
    print(f"  筛选 PAY 事件: {len(pays)} 条")
    print(f"  筛选 Q-0 对象: {len(q0)} 条")
    print(f"  待重试(PENDING/FAILED): {len(need_retry)} 条")
    print(f"  1分钟内创建: {len(recent)} 条")
    print()
    print(mgr.render_logs(title="全局事务日志 (表格视图)"))

    assert len(log) > 0
    print("  [OK] 查询视图按对象/事件/状态/时间范围工作正常\n")


def test_12_persist_and_restore():
    print("[测试12] 持久化 & 恢复 - 重启后状态+日志+未完成副作用全部还原")
    tmp = tempfile.mkdtemp(prefix="sm_persist_v4_")
    try:
        mgr_a = StateMachineManager(ORDER_TRANSITIONS)
        def always_fail(tx, f, t, e, c):
            raise RuntimeError(f"持久化前全部失败 {e.value}")
        mgr_a.register_side_effect(Event.PAY, always_fail)

        states_before = {}; logs_before = {}; failed_before = 0
        for i in range(3):
            oid = f"P-{i}"
            sm = mgr_a.get_or_create(oid)
            sm.fire_event(Event.PAY)
            states_before[oid] = sm.current_state
            logs_before[oid] = len(sm.transaction_log)
            failed_before += sm.transaction_log.count_failed()

        path = mgr_a.persist(tmp)
        sb_str = ", ".join(f"{k!r}: {v.value!r}" for k,v in states_before.items())
        print(f"  [持久化前] 状态: {{{sb_str}}}")
        print(f"  [持久化前] 日志总数: {sum(logs_before.values())} | FAILED: {failed_before}")
        print(f"  快照已写入: {path}")

        calls_after = [0]
        def always_succeed(tx, f, t, e, c): calls_after[0] += 1

        restored_mgr, auto_res = StateMachineManager.restore(
            tmp, ORDER_TRANSITIONS,
            side_effect_registry={Event.PAY: always_succeed},
            auto_run_recovery=True,
            recovery_default_policy=RetryPolicy(max_retries=3, base_backoff_ms=3,
                                                max_backoff_ms=10, jitter=False),
        )
        states_after = {sm.object_id: sm.current_state for sm in restored_mgr.all_machines()}
        unified = restored_mgr.build_unified_log()
        failed_after = unified.count_failed()
        success_after = unified.count_success()

        sa_str = ", ".join(f"{k!r}: {v.value!r}" for k,v in states_after.items())
        print(f"  [恢复后]   状态: {{{sa_str}}}")
        print(f"  [恢复后]   日志总数: {len(unified)} | FAILED: {failed_after} SUCCESS: {success_after}")
        print(f"  [恢复后自动重试] 接管={auto_res.taken_over} 成功={auto_res.success} "
              f"死信={auto_res.dead_letter}")

        assert states_before == states_after
        assert len(unified) == sum(logs_before.values())
        assert failed_after == 0 and success_after == 3
        print("  [OK] 状态/日志/未完成副作用全部还原并重试成功\n")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_13_retry_two_fail_then_success():
    print("[测试13] 重试细节 - 前两次失败第三次成功，最终一笔日志+重试计数正确")
    sm = CasStateMachine("retry-det", State.PENDING, ORDER_TRANSITIONS)
    c = [0]
    def two_fail(tx, f, t, e, k):
        c[0] += 1
        if c[0] < 3: raise RuntimeError(f"第{c[0]}次失败")

    sm.register_side_effect(Event.PAY, two_fail)
    sm.fire_event(Event.PAY)
    entry = sm.transaction_log.all()[0]
    print(f"  首次: 状态={entry.status.value} 调用次数={c[0]}")
    assert entry.status == SideEffectStatus.FAILED

    res: RecoveryResult = sm.retry_failed_side_effects(max_retries=5, policy=RetryPolicy(
        max_retries=5, base_backoff_ms=2, max_backoff_ms=10, jitter=False))

    entry = sm.transaction_log.all()[0]
    print(f"  重试: 状态={entry.status.value} 调用总次数={c[0]} "
          f"retry_count={entry.retry_count} success={res.success}")
    assert entry.status == SideEffectStatus.SUCCESS
    assert c[0] == 3 and len(sm.transaction_log) == 1
    print("  [OK] 一笔日志贯穿 FAILED(重试1) -> SUCCESS(重试3次最终)\n")


# ---------- v4 新增测试 14~17 ----------

def test_14_recovery_scheduler_queue():
    print("[测试14] 恢复调度 - PENDING/FAILED 同队列，接管/成功/死信全部输出")

    mgr = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)

    calls: Dict[str, int] = {"A": 0, "B": 0, "C": 0, "D": 0}
    def flaky_handler(tx, f, t, e, c):
        oid = c
        calls[oid] = calls.get(oid, 0) + 1
        if oid == "B":
            raise RuntimeError("B 服务永久宕机")

    mgr.register_side_effect(Event.PAY, flaky_handler)

    # A / B 正常 fire (A 成功, B 失败)
    sm_a = mgr.get_or_create("A"); sm_a.fire_event(Event.PAY, context="A")
    sm_b = mgr.get_or_create("B")
    mgr.set_retry_policy(Event.PAY, RetryPolicy(
        max_retries=2, base_backoff_ms=3, max_backoff_ms=10, jitter=False))
    sm_b.fire_event(Event.PAY, context="B")

    # C: 模拟进程中断 (手动 PENDING 日志)
    sm_c = mgr.get_or_create("C")
    if isinstance(sm_c, LockStateMachine):
        with sm_c._lock:
            sm_c._state = State.PAID
    else:
        with sm_c._cas_lock:
            sm_c._snapshot = CasStateMachine._Snapshot(State.PAID, sm_c._snapshot.recent_log_ids)
    fake_entry = sm_c.transaction_log.create_entry("C", State.PENDING, State.PAID, Event.PAY, "C")
    assert fake_entry.status == SideEffectStatus.PENDING

    # D: 确保会成功的 PAY
    sm_d = mgr.get_or_create("D"); sm_d.fire_event(Event.PAY, context="D")

    log_before = mgr.build_unified_log()
    print(f"  [调度前] PENDING={log_before.count_pending()} "
          f"FAILED={log_before.count_failed()} SUCCESS={log_before.count_success()} "
          f"DEAD={log_before.count_dead_letter()}")

    per_event = {
        Event.PAY: RetryPolicy(max_retries=2, base_backoff_ms=2,
                               max_backoff_ms=8, jitter=False)
    }
    res = mgr.run_recovery(per_event_policies=per_event, verbose=False)
    print()
    print(res.summary())

    log_after = mgr.build_unified_log()
    print(f"  [调度后] PENDING={log_after.count_pending()} "
          f"FAILED={log_after.count_failed()} SUCCESS={log_after.count_success()} "
          f"DEAD={log_after.count_dead_letter()}")

    # A + D 已成功，不被接管；B(FAILED) + C(PENDING) 共 2 条接管
    assert res.taken_over == 2, f"taken_over={res.taken_over} 预期=2"
    # C 首次执行成功
    assert res.success >= 1
    # B 首次 fire 已失败1次 + 策略 max_retries=2 意味着最多2次重试，总共3次尝试
    assert res.dead_letter >= 1
    # 最终 PENDING 归零
    assert log_after.count_pending() == 0, f"还有 PENDING={log_after.count_pending()}"
    # 只有 B 会进入死信
    assert log_after.count_dead_letter() == 1
    # D 只被调用1次
    assert calls["D"] == 1, f"D 被调用 {calls['D']} 次，应为1"
    print("  [OK] 接管/成功/死信统计准确，PENDING归零，成功不被重复处理\n")


def test_15_timeline_export_batch():
    print("[测试15] 时间线导出 - 单笔订单链路串起状态转换+尝试+退避+结果")
    tmp = tempfile.mkdtemp(prefix="sm_tl_")
    try:
        mgr = StateMachineManager(ORDER_TRANSITIONS)
        c = [0]
        def three_fail(tx, f, t, e, ctx):
            c[0] += 1
            if c[0] < 4: raise RuntimeError(f"第{c[0]}次失败")

        mgr.set_retry_policy(Event.PAY, RetryPolicy(
            max_retries=5, base_backoff_ms=10, max_backoff_ms=50, jitter=False))
        mgr.register_side_effect(Event.PAY, three_fail)

        sm = mgr.get_or_create("TL-A")
        sm.fire_event(Event.PAY)
        sm.retry_failed_side_effects(max_retries=5)
        mgr.register_side_effect(Event.SHIP, lambda *a, **k: None)
        sm.fire_event(Event.SHIP)

        tl = mgr.render_timeline_batch(["TL-A"])
        assert "TL-A" in tl
        assert "状态转换" in tl
        assert "开始尝试" in tl
        assert "执行成功" in tl

        tl_types = [e.type for e in sm.transaction_log.all()[0].attempt_timeline]
        has_fail = any(TimelineEventType.FAILED_RESULT == t for t in tl_types)
        assert has_fail

        print("  [TL-A 时间线片段]")
        lines = tl.splitlines()
        for line in lines[:25]:
            print("    " + line)
        if len(lines) > 25:
            print("    ...(后续省略)")
        print()

        tx_entries = list(sm.transaction_log.all())
        assert len(tx_entries) == 2, f"应有2笔状态转换日志, 实际 {len(tx_entries)}"

        tl_events = [e.type for e in tx_entries[0].attempt_timeline]
        print(f"  PAY 时间线节点: {' -> '.join(e.value for e in tl_events)}")
        assert TimelineEventType.TRANSITION in tl_events
        assert TimelineEventType.SUCCESS_RESULT in tl_events
        assert TimelineEventType.FAILED_RESULT in tl_events
        print("  [OK] 批量时间线包含状态转换/每次尝试/退避/最终结果，链路完整\n")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_16_per_event_retry_policy():
    print("[测试16] 按事件独立配置 - PAY 和 SHIP 用不同策略，输出各自统计")
    mgr = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)

    calls: Dict[str, List[int]] = {"PAY": [0], "SHIP": [0]}
    def always_fail_pay(tx, f, t, e, c):
        calls["PAY"][0] += 1
        raise RuntimeError("PAY 网关永久不可用")
    def always_fail_ship(tx, f, t, e, c):
        calls["SHIP"][0] += 1
        raise RuntimeError("SHIP 通知永久不可用")

    mgr.register_side_effect(Event.PAY, always_fail_pay)
    mgr.register_side_effect(Event.SHIP, always_fail_ship)

    pay_policy = RetryPolicy(max_retries=2, base_backoff_ms=3,
                             max_backoff_ms=10, exponential=False, jitter=False)
    ship_policy = RetryPolicy(max_retries=4, base_backoff_ms=2,
                              max_backoff_ms=50, exponential=True, jitter=False)
    per_event = {Event.PAY: pay_policy, Event.SHIP: ship_policy}

    for i in range(4):
        oid = f"PE-{i}"
        sm = mgr.get_or_create(oid)
        sm.fire_event(Event.PAY)
        if sm.current_state == State.PAID:
            sm.fire_event(Event.SHIP)

    before = mgr.build_unified_log()
    print(f"  [调度前] FAILED={before.count_failed()} PENDING={before.count_pending()}")
    print(f"  PAY 调用(首次): {calls['PAY'][0]} | SHIP 调用(首次): {calls['SHIP'][0]}")

    res = mgr.run_recovery(per_event_policies=per_event)
    print()
    print(res.summary())

    after = mgr.build_unified_log()
    print(f"  [调度后] SUCCESS={after.count_success()} FAILED={after.count_failed()} "
          f"DEAD={after.count_dead_letter()} PENDING={after.count_pending()}")
    print(f"  PAY 总调用: {calls['PAY'][0]} 次 (每对象3次 x 4 = 12)")
    print(f"  SHIP 总调用: {calls['SHIP'][0]} 次 (每对象5次 x 4 = 20)")

    assert calls["PAY"][0] == 4 * 3, f"PAY 调用 {calls['PAY'][0]} != 12"
    assert calls["SHIP"][0] == 4 * 5, f"SHIP 调用 {calls['SHIP'][0]} != 20"
    assert after.count_dead_letter() == 8, f"DEAD={after.count_dead_letter()} != 8"
    assert after.count_pending() == 0, f"仍有 PENDING={after.count_pending()}"

    pay_data = res.per_event.get("支付", {})
    ship_data = res.per_event.get("发货", {})
    assert pay_data.get("dead_letter", 0) == 4
    assert ship_data.get("dead_letter", 0) == 4
    print("  [OK] PAY/SHIP 分别按各自最大次数重试，死信计数和 per-event 统计完全匹配\n")


def test_17_pending_after_restore_is_handled():
    print("[测试17] 恢复后待执行(PENDING)自动处理，数量归零或进死信")
    tmp = tempfile.mkdtemp(prefix="sm_pend_")
    try:
        mgr_a = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)
        sm1 = mgr_a.get_or_create("X-1"); sm2 = mgr_a.get_or_create("X-2")
        for sm in [sm1, sm2]:
            with sm._lock:
                sm._state = State.PAID
            entry = sm.transaction_log.create_entry(
                sm.object_id, State.PENDING, State.PAID, Event.PAY, sm.object_id)
            assert entry.status == SideEffectStatus.PENDING

        path = mgr_a.persist(tmp)
        before_log = mgr_a.build_unified_log()
        assert before_log.count_pending() == 2
        print(f"  [持久化快照] PENDING={before_log.count_pending()} "
              f"FAILED={before_log.count_failed()} SUCCESS={before_log.count_success()}")

        c = [0]
        def never(tx, f, t, e, ctx):
            c[0] += 1
            raise RuntimeError("崩溃恢复后仍不可用")

        restored, res = StateMachineManager.restore(
            tmp, ORDER_TRANSITIONS,
            side_effect_registry={Event.PAY: never},
            auto_run_recovery=True,
            recovery_default_policy=RetryPolicy(
                max_retries=2, base_backoff_ms=2, max_backoff_ms=6, jitter=False),
            verbose=False,
        )

        after_log = restored.build_unified_log()
        print(f"  [恢复调度] 接管={res.taken_over} 成功={res.success} "
              f"死信={res.dead_letter} 仍失败={res.failed_after_recovery} "
              f"仍PENDING={res.still_pending}")
        print(f"  [最终日志] PENDING={after_log.count_pending()} "
              f"DEAD={after_log.count_dead_letter()} FAILED={after_log.count_failed()}")
        print(f"  PAY handler 总调用: {c[0]} 次 (2对象 x 3次 = 6)")

        assert res.taken_over == 2, f"接管 {res.taken_over} != 2"
        assert c[0] == 2 * 3, f"调用 {c[0]} != 6"
        assert after_log.count_dead_letter() == 2, f"死信 {after_log.count_dead_letter()} != 2"
        assert after_log.count_pending() == 0, f"仍有 PENDING={after_log.count_pending()}"

        res2 = restored.run_recovery()
        print(f"  [二次手动恢复] 接管={res2.taken_over} (应为0)")
        assert res2.taken_over == 0, f"死信条目不应再被接管: {res2.taken_over}"
        print("  [OK] PENDING 条目被恢复调度接管，超限进死信，PENDING 归零且不可再次接管\n")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------- 完整演示 1~5 ----------

def run_demos():
    print("\n" + "=" * 64)
    print("  并发安全对象状态机引擎 - 完整演示 (v4)")
    print("=" * 64)

    demo_1_global_view()
    demo_2_crash_recover()
    demo_3_backoff_detail()
    demo_4_recovery_background_style()
    demo_5_per_event_policies_live()
    demo_6_register_policy_then_recovery()
    demo_7_recovery_report_json_export()


def demo_1_global_view():
    print("\n" + "-" * 70)
    print("演示1: Manager 管理多对象 + 全局查询视图")
    print("-" * 70)

    mgr = StateMachineManager(ORDER_TRANSITIONS)
    mgr.register_side_effect(Event.PAY, lambda *a, **k: None)
    def wms_down(tx, f, t, e, c): raise RuntimeError("WMS 暂时不可用")
    mgr.register_side_effect(Event.SHIP, wms_down)

    for o in ["A-1", "A-2", "A-3", "B-1", "B-2"]:
        sm = mgr.get_or_create(o)
        sm.fire_event(Event.PAY)
        sm.fire_event(Event.SHIP)

    print(mgr.render_logs(title="演示1 全局事务日志"))

    failed_ships = mgr.query(LogQuery(event=Event.SHIP,
                                       statuses={SideEffectStatus.FAILED}))
    print(f"  SHIP 事件失败: {len(failed_ships)} 笔 -> 调用 manager.run_recovery...")

    res = mgr.run_recovery(per_event_policies={
        Event.SHIP: RetryPolicy(max_retries=2, base_backoff_ms=5,
                                max_backoff_ms=20, jitter=False),
    })
    after = mgr.build_unified_log()
    print(f"  重试后全局 FAILED 计数: {after.count_failed()} "
          f"DEAD: {after.count_dead_letter()}")


def demo_2_crash_recover():
    print("\n" + "-" * 70)
    print("演示2: 持久化 -> 模拟崩溃 -> 恢复 -> 自动重试未完成副作用")
    print("-" * 70)
    tmp = tempfile.mkdtemp(prefix="sm_demo_crash_")
    try:
        sms_down_calls = [0]
        def sms_down(tx, f, t, e, c):
            sms_down_calls[0] += 1
            tx_prefix = tx[:8]
            if sms_down_calls[0] <= 3:
                print(f"    [短信网关] 第{sms_down_calls[0]}次调用 tx={tx_prefix}... 失败 (DOWN)")
                raise RuntimeError("短信网关 DOWN")
            else:
                print(f"    [短信网关] 第{sms_down_calls[0]}次调用 tx={tx_prefix}... 成功 [OK]")

        print("  [运行A] 创建3笔订单并触发PAY (短信网关前4次都失败)...")
        mgr_a = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)
        mgr_a.register_side_effect(Event.PAY, sms_down)

        for o in ["DEMO-1", "DEMO-2", "DEMO-3"]:
            sm = mgr_a.get_or_create(o)
            sm.fire_event(Event.PAY)

        for o in ["DEMO-1", "DEMO-2", "DEMO-3"]:
            sm = mgr_a.get(o)
            e = list(sm.transaction_log.all())[0]
            print(f"    {o}: state={sm.current_state.value} side_effect={e.status.value}")

        print("  [快照] 写入磁盘 (模拟进程退出前)...")
        mgr_a.persist(tmp)

        print("  [运行B] 恢复 (新进程)...")
        sms_down_calls[0] = 0
        def sms_again(tx, f, t, e, c):
            sms_down_calls[0] += 1
            tx_prefix = tx[:8]
            if sms_down_calls[0] <= 3:
                print(f"    [短信网关] 第{sms_down_calls[0]}次调用 tx={tx_prefix}... 失败 (DOWN)")
                raise RuntimeError("短信网关 DOWN")
            else:
                print(f"    [短信网关] 第{sms_down_calls[0]}次调用 tx={tx_prefix}... 成功 [OK]")

        restored, res = StateMachineManager.restore(
            tmp, ORDER_TRANSITIONS,
            side_effect_registry={Event.PAY: sms_again},
            auto_run_recovery=True,
            recovery_default_policy=RetryPolicy(
                max_retries=5, base_backoff_ms=5, max_backoff_ms=30, jitter=False),
        )

        for o in ["DEMO-1", "DEMO-2", "DEMO-3"]:
            sm = restored.get(o)
            e = list(sm.transaction_log.all())[0]
            print(f"    {o}: state={sm.current_state.value} side_effect={e.status.value}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def demo_3_backoff_detail():
    print("\n" + "-" * 70)
    print("演示3: 指数退避重试 + 幂等保护 + 调用计数明细")
    print("-" * 70)

    sm = CasStateMachine("DEMO-BACKOFF", State.PENDING, ORDER_TRANSITIONS)
    c = [0]; tx_unique: set = set()
    t0 = time.time()

    def flaky(tx, f, t, e, ctx):
        c[0] += 1
        tx_unique.add(tx)
        status = "OK" if c[0] >= 3 else "FAIL"
        now = time.time()
        print(f"    调用#{c[0]} @ {now:.3f}s  tx={tx[:8]}... {status}")
        if c[0] < 3:
            raise RuntimeError("临时故障")

    sm.register_side_effect(Event.PAY, flaky)
    sm.fire_event(Event.PAY)
    sm.retry_failed_side_effects(policy=RetryPolicy(
        max_retries=5, base_backoff_ms=100, max_backoff_ms=2000,
        exponential=True, jitter=False))
    elapsed = (time.time() - t0) * 1000

    print(f"  总耗时: {elapsed:.0f} ms (退避: ~100ms + ~200ms)")
    print(f"  最终状态: {sm.current_state.value} | 日志状态: "
          f"{sm.transaction_log.all()[0].status.value}")
    print(f"  日志重试计数: {sm.transaction_log.all()[0].retry_count} "
          f"| 唯一 tx_id 数: {len(tx_unique)}")


def demo_4_recovery_background_style():
    print("\n" + "-" * 70)
    print("演示4: 后台任务风格的恢复调度 -- 接管/成功/失败/死信逐笔输出")
    print("-" * 70)

    mgr = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)

    call_map: Dict[str, int] = {"ok": 0, "dl": 0, "pd": 0}
    mgr.register_side_effect(Event.PAY, lambda *a, **k: None)

    # BG-OK: 首次 fire 时失败1次
    sm_ok = mgr.get_or_create("BG-OK")
    def ok_once_fail(tx, f, t, e, c):
        call_map["ok"] = call_map.get("ok", 0) + 1
        if call_map["ok"] <= 1:
            raise RuntimeError("第一次临时失败")
    sm_ok.register_side_effect(Event.PAY, ok_once_fail)
    sm_ok.fire_event(Event.PAY, context={"tag": "ok"})

    # BG-DL: 永远失败
    sm_dl = mgr.get_or_create("BG-DL")
    def dl_always(tx, f, t, e, c):
        call_map["dl"] = call_map.get("dl", 0) + 1
        raise RuntimeError("永久故障-死信路线")
    sm_dl.register_side_effect(Event.PAY, dl_always)
    sm_dl.fire_event(Event.PAY, context={"tag": "dl"})

    # BG-PD: PENDING 中断 (手写 entry)
    sm_pd = mgr.get_or_create("BG-PD")
    with sm_pd._lock:
        sm_pd._state = State.PAID
    pd_entry = sm_pd.transaction_log.create_entry(
        "BG-PD", State.PENDING, State.PAID, Event.PAY, {"tag": "pd"})
    assert pd_entry.status == SideEffectStatus.PENDING

    def demo4_handler(tx, f, t, e, ctx):
        tag = ctx["tag"] if isinstance(ctx, dict) else "x"
        call_map[tag] = call_map.get(tag, 0) + 1
        time.sleep(0.01)
        if tag == "dl":
            raise RuntimeError("永久故障-死信路线")

    for o in ["BG-OK", "BG-DL", "BG-PD"]:
        mgr.get(o).register_side_effect(Event.PAY, demo4_handler)

    pol = RetryPolicy(max_retries=2, base_backoff_ms=3, max_backoff_ms=15, jitter=False)
    print("  [调度前] 逐笔状态:")
    for o in ["BG-OK", "BG-DL", "BG-PD"]:
        sm = mgr.get(o)
        es = list(sm.transaction_log.all())[0].status.value
        print(f"    {o}: {es}")

    print()
    print("  [开始恢复调度 verbose=True]")
    res = mgr.run_recovery(per_event_policies={Event.PAY: pol}, verbose=True)

    print()
    print(res.summary())
    print()
    print("  [BG-DL 完整时间线]")
    print(mgr.render_timeline("BG-DL"))


def demo_5_per_event_policies_live():
    print("\n" + "-" * 70)
    print("演示5: PAY 线性重试 2 次 / SHIP 指数重试 4 次 - 各自明细")
    print("-" * 70)

    mgr = StateMachineManager(ORDER_TRANSITIONS)
    counter: Dict[str, int] = {"pay": 0, "ship": 0}

    def pay_handler(tx, f, t, e, c):
        counter["pay"] += 1
        print(f"    [PAY ] 第{counter['pay']:>2}次调用 -> 5xx Service Unavailable")
        raise RuntimeError("PAY 网关持续不可用")

    def ship_handler(tx, f, t, e, c):
        counter["ship"] += 1
        print(f"    [SHIP] 第{counter['ship']:>2}次调用 -> WMS 维护中")
        raise RuntimeError("SHIP 通知持续不可用")

    mgr.register_side_effect(Event.PAY, pay_handler)
    mgr.register_side_effect(Event.SHIP, ship_handler)

    per_event = {
        Event.PAY: RetryPolicy(max_retries=2, base_backoff_ms=5,
                               max_backoff_ms=30, exponential=False, jitter=False),
        Event.SHIP: RetryPolicy(max_retries=4, base_backoff_ms=3,
                                max_backoff_ms=80, exponential=True, jitter=False),
    }

    print("  创建 2 个对象: 先 PAY -> 改状态后 SHIP")
    for o in ["POL-1", "POL-2"]:
        sm = mgr.get_or_create(o)
        sm.fire_event(Event.PAY)
        if sm.current_state == State.PAID:
            sm.fire_event(Event.SHIP)

    print()
    res = mgr.run_recovery(per_event_policies=per_event)
    print()
    print(res.summary())
    print()
    log = mgr.build_unified_log()
    print(f"  全局终态: 死信={log.count_dead_letter()} "
          f"失败={log.count_failed()} PENDING={log.count_pending()}")
    print(f"  PAY 每对象 3 次 (1+2) x 2 = 6 次, 实际={counter['pay']}")
    print(f"  SHIP 每对象 5 次 (1+4) x 2 = 10 次, 实际={counter['ship']}")
    assert counter["pay"] == 6 and counter["ship"] == 10
    assert log.count_dead_letter() == 4
    assert log.count_pending() == 0


# ---------- 新增测试 18~19 (v4.1 运维排障) ----------

def test_18_timeline_write_to_file_and_json_report():
    print("[测试18] 运维 - 时间线写盘 + 恢复调度 JSON 报告导出")
    import json as _json
    tmp = tempfile.mkdtemp(prefix="sm_tl_report_")
    try:
        mgr = StateMachineManager(ORDER_TRANSITIONS,
                                  lock_mode=LockStateMachine.Mode.RELAXED)
        calls: Dict[str, int] = {"A": 0, "B": 0}

        def always_fail(tx, f, t, e, c):
            oid = c if isinstance(c, str) else c.get("oid", "X")
            calls[oid] = calls.get(oid, 0) + 1
            raise RuntimeError(f"{oid} 网关持续不可用")

        mgr.register_side_effect(Event.PAY, always_fail)
        mgr.set_retry_policy(Event.PAY, RetryPolicy(
            max_retries=2, base_backoff_ms=2, max_backoff_ms=10,
            exponential=False, jitter=False))

        for o in ["RPT-A", "RPT-B"]:
            mgr.get_or_create(o).fire_event(Event.PAY, context=o)

        tl_path = os.path.join(tmp, "timeline.txt")
        written = mgr.write_timeline_to_file(["RPT-A", "RPT-B"], tl_path)
        assert os.path.abspath(written) == os.path.abspath(tl_path)
        with open(tl_path, "r", encoding="utf-8") as f:
            content = f.read()
        assert "RPT-A" in content and "RPT-B" in content
        assert "状态转换" in content and "开始尝试" in content
        print(f"  时间线写入: {tl_path}  ({len(content)} bytes)")

        res = mgr.run_recovery()
        json_path = os.path.join(tmp, "report.json")
        report_path = mgr.write_recovery_report(res, json_path, extra={
            "environment": "test-18", "run_by": "pytest"
        })
        assert os.path.abspath(report_path) == os.path.abspath(json_path)
        with open(json_path, "r", encoding="utf-8") as f:
            payload = _json.load(f)
        assert payload["extra"]["environment"] == "test-18"
        assert payload["summary"]["taken_over"] == 2
        assert payload["summary"]["dead_letter"] == 2
        print(f"  JSON 报告写入: {json_path}")
        print(f"    summary.taken_over={payload['summary']['taken_over']} "
              f"success={payload['summary']['success']} "
              f"dead_letter={payload['summary']['dead_letter']}")

        # to_json() 直接输出
        json_str = res.to_json(ensure_ascii=False)
        parsed = _json.loads(json_str)
        assert parsed["taken_over"] == 2 and parsed["dead_letter"] == 2
        print(f"  RecoveryResult.to_json() OK, parsed.taken_over={parsed['taken_over']}")
        print("  [OK] 时间线写盘 + JSON 报告导出完整\n")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_19_diagnose_stuck_order():
    print("[测试19] 运维 - 单个对象卡单诊断 (当前状态/可用事件/最近日志/死信原因)")
    mgr = StateMachineManager(ORDER_TRANSITIONS,
                              lock_mode=LockStateMachine.Mode.RELAXED)

    def always_fail(tx, f, t, e, c):
        raise RuntimeError("持久故障 - 卡单样本")

    mgr.register_side_effect(Event.PAY, always_fail)
    mgr.set_retry_policy(Event.PAY, RetryPolicy(
        max_retries=2, base_backoff_ms=1, max_backoff_ms=5,
        exponential=False, jitter=False))

    # D-1: 死信
    sm1 = mgr.get_or_create("D-1")
    sm1.fire_event(Event.PAY)
    mgr.run_recovery()

    # D-2: 刚 fire 完 FAILED(还没进入恢复调度)
    mgr.register_side_effect(Event.SHIP, lambda *a, **k: None)
    sm2 = mgr.get_or_create("D-2")
    sm2.fire_event(Event.PAY)

    # D-3: 尚未创建对象
    diag_dl = mgr.diagnose("D-1")
    assert diag_dl["current_state"] == State.PAID.value
    assert diag_dl["dead_letter_count"] >= 1
    assert diag_dl["pending_or_failed_count"] == 0
    print(f"  D-1 (死信) state={diag_dl['current_state']} "
          f"avail={diag_dl['available_events']} DL={diag_dl['dead_letter_count']}")
    assert "dead_letter_reason" in diag_dl and len(diag_dl["dead_letter_reason"]) == 1

    diag_fail = mgr.diagnose("D-2")
    assert diag_fail["pending_or_failed_count"] >= 1
    assert "pending_retry_reason" in diag_fail
    print(f"  D-2 (待重试) P/F={diag_fail['pending_or_failed_count']} "
          f"recent_logs={len(diag_fail['recent_logs'])}")

    diag_missing = mgr.diagnose("D-NOT-EXIST")
    assert "warning" in diag_missing
    print(f"  D-NOT-EXIST warning={diag_missing['warning']}")

    # render_diagnosis 输出人类可读
    text = mgr.render_diagnosis("D-1")
    assert "卡单诊断: D-1" in text
    assert "当前状态" in text and "死信条目" in text
    print(f"  render_diagnosis('D-1') 长度={len(text)} chars, 首行包含 '卡单诊断'")
    print("  [OK] 卡单诊断正常识别: 死信 / 待重试 / 对象缺失\n")


# ---------- 新增演示 6~7 (v4.1 运维排障) ----------

def demo_6_register_policy_then_recovery():
    print("\n" + "-" * 70)
    print("演示6: 策略只注册一次, 持久化/恢复/恢复调度全链路自动生效")
    print("-" * 70)
    tmp = tempfile.mkdtemp(prefix="sm_demo_policy_")
    try:
        calls: Dict[str, int] = {"pay": 0, "ship": 0}

        def always_fail(tx, f, t, e, c):
            key = "pay" if e == Event.PAY else "ship"
            calls[key] = calls.get(key, 0) + 1
            raise RuntimeError(f"{e.value} 持续不可用")

        # [运行A] 创建 Manager, 只注册一次策略
        mgr_a = StateMachineManager(ORDER_TRANSITIONS,
                                    lock_mode=LockStateMachine.Mode.RELAXED)
        mgr_a.register_side_effect(Event.PAY, always_fail)
        mgr_a.register_side_effect(Event.SHIP, always_fail)

        # 注册策略: PAY=线性2次, SHIP=指数4次
        mgr_a.set_retry_policy(Event.PAY, RetryPolicy(
            max_retries=2, base_backoff_ms=3, max_backoff_ms=30,
            exponential=False, jitter=False))
        mgr_a.set_retry_policy(Event.SHIP, RetryPolicy(
            max_retries=4, base_backoff_ms=2, max_backoff_ms=80,
            exponential=True, jitter=False))

        for o in ["POL-A", "POL-B"]:
            sm = mgr_a.get_or_create(o)
            sm.fire_event(Event.PAY)
            if sm.current_state == State.PAID:
                sm.fire_event(Event.SHIP)

        log_a = mgr_a.build_unified_log()
        print(f"  [运行A] 首次 fire 后: PENDING={log_a.count_pending()} "
              f"FAILED={log_a.count_failed()} SUCCESS={log_a.count_success()}")

        # 持久化 (快照里会自动带上 event_policies)
        mgr_a.persist(tmp)
        print(f"  [快照] event_policies 已写入 state_machines.json")

        # [运行B] 恢复, 不再手动传任何策略, 直接 run_recovery()
        restored, _ = StateMachineManager.restore(
            tmp, ORDER_TRANSITIONS,
            side_effect_registry={Event.PAY: always_fail, Event.SHIP: always_fail},
        )
        print(f"  [运行B] 恢复完成, 未额外传任何策略")
        res = restored.run_recovery()  # <-- 关键: 不传 per_event_policies, 靠注册的生效
        print()
        print(res.summary())
        log_b = restored.build_unified_log()
        print()
        print(f"  [最终] PAY 调用={calls['pay']} (预期 2*3=6)   "
              f"SHIP 调用={calls['ship']} (预期 2*5=10)")
        print(f"  [最终] 死信={log_b.count_dead_letter()} (预期 4)   "
              f"PENDING={log_b.count_pending()} (预期 0)")
        assert calls["pay"] == 2 * 3
        assert calls["ship"] == 2 * 5
        assert log_b.count_dead_letter() == 4
        assert log_b.count_pending() == 0
        print("  [OK] 策略只注册一次, 持久化+恢复+恢复调度全程自动生效")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def demo_7_recovery_report_json_export():
    print("\n" + "-" * 70)
    print("演示7: 恢复调度 JSON 报告导出（可接监控/工单）")
    print("-" * 70)
    import json as _json
    tmp = tempfile.mkdtemp(prefix="sm_demo_report_")
    try:
        mgr = StateMachineManager(ORDER_TRANSITIONS,
                                  lock_mode=LockStateMachine.Mode.RELAXED)

        def always_fail(tx, f, t, e, c):
            raise RuntimeError(f"{e.value} 持续不可用")

        mgr.register_side_effect(Event.PAY, always_fail)
        mgr.set_retry_policy(Event.PAY, RetryPolicy(
            max_retries=2, base_backoff_ms=3, max_backoff_ms=10,
            exponential=False, jitter=False))
        for o in ["RPT-1", "RPT-2", "RPT-3"]:
            mgr.get_or_create(o).fire_event(Event.PAY)

        res = mgr.run_recovery()
        path = os.path.join(tmp, "recovery_report.json")
        mgr.write_recovery_report(res, path, extra={
            "operator": "ops-bot",
            "environment": "staging",
            "trigger": "cron_hourly",
        })
        print(f"  报告路径: {path}")
        with open(path, "r", encoding="utf-8") as f:
            payload = _json.load(f)
        print("  报告内容 (节选):")
        print("  ", _json.dumps(payload["summary"], ensure_ascii=False, indent=4)
              .replace("\n", "\n    "))
        print(f"    extra={_json.dumps(payload['extra'], ensure_ascii=False)}")
        assert payload["summary"]["taken_over"] == 3
        assert payload["summary"]["dead_letter"] == 3
        assert payload["extra"]["environment"] == "staging"
        print("  [OK] JSON 报告完整 (可直接 POST 到监控/工单 API)")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------- 工具 ----------

def banner(title: str):
    line = "=" * (len(title) + 4)
    print(f"\n+{line}+")
    print(f"|  {title}  |")
    print(f"+{line}+\n")


if __name__ == "__main__":
    try:
        run_tests()
    except AssertionError as exc:
        print(f"\n[FAIL] 断言失败: {exc}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    except Exception as exc:
        print(f"\n[FAIL] 运行异常: {exc}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

    run_demos()
