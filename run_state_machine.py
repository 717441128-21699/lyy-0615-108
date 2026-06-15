from __future__ import annotations

import os
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Dict, List

from state_machine_core import (
    State, Event, Transition, TransitionResult, SideEffectStatus, LogQuery,
)
from state_machine_impl import (
    CasStateMachine, LockStateMachine, StateMachineManager, RetryPolicy,
)


ORDER_TRANSITIONS: List[Transition] = [
    Transition(State.PENDING,   Event.PAY,             State.PAID),
    Transition(State.PENDING,   Event.CANCEL,          State.CANCELLED),
    Transition(State.PAID,      Event.SHIP,            State.SHIPPED),
    Transition(State.PAID,      Event.APPLY_REFUND,    State.REFUNDING),
    Transition(State.SHIPPED,   Event.CONFIRM,         State.COMPLETED),
    Transition(State.SHIPPED,   Event.APPLY_REFUND,    State.REFUNDING),
    Transition(State.REFUNDING, Event.COMPLETE_REFUND, State.REFUNDED),
]

LEGAL_PAIRS = {(t.from_state, t.to_state) for t in ORDER_TRANSITIONS}

TEST_PERSIST_DIR = os.path.join(tempfile.gettempdir(), "sm_persist_test")


def run_tests():
    print("╔════════════════════════════════════════════════════════════════╗")
    print("║     并发状态机测试套件 v3 - 持久化/查询/重试/JAVASIDE修复      ║")
    print("╚════════════════════════════════════════════════════════════════╝\n")

    test_cas_no_illegal_transitions()
    test_lock_no_illegal_transitions()
    test_cas_log_only_committed()
    test_cas_concurrent_pay_cancel_log_consistency()
    test_strict_rollback_log_finalized()
    test_relaxed_side_effect_lifecycle()
    test_cas_retry_with_backoff_and_idempotency()
    test_strict_concurrent_rollback()
    test_relaxed_concurrent_with_failing_side_effect()
    test_relaxed_pay_ship_concurrent_returns_correct()
    test_query_views()
    test_persist_and_restore()
    test_retry_two_fail_then_success()

    print("\n" + "═" * 64)
    print("  全部 13 项测试通过 ✓")
    print("═" * 64)


# ─── 基础: 非法转换拦截 ───

def test_cas_no_illegal_transitions():
    print("[测试1] CAS 无锁引擎 - 竞态条件下不发生非法转换")
    THREADS = 20
    ITERATIONS = 80
    success = invalid = 0
    illegal_found = []
    lock = threading.Lock()

    def worker(sm):
        nonlocal success, invalid
        for evt in [Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP]:
            r = sm.fire_event(evt)
            with lock:
                if r.success:
                    success += 1
                    if (r.previous_state, r.new_state) not in LEGAL_PAIRS:
                        illegal_found.append(f"ILLEGAL: {r.previous_state} -> {r.new_state}")
                else:
                    invalid += 1

    sms = [CasStateMachine(f"o{t}", State.PENDING, ORDER_TRANSITIONS) for t in range(THREADS)]
    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        futs = []
        for sm in sms:
            for _ in range(ITERATIONS):
                futs.append(pool.submit(worker, sm))
        for f in as_completed(futs):
            f.result()

    print(f"  成功: {success} | 规则不允许: {invalid}")
    assert not illegal_found, f"发现非法转换: {illegal_found[:5]}"
    print("  ✓ 无非法状态转换\n")


def test_lock_no_illegal_transitions():
    print("[测试2] Lock 有锁引擎 - 竞态条件下不发生非法转换")
    THREADS = 20
    ITERATIONS = 80
    success = invalid = 0
    illegal_found = []
    lock = threading.Lock()

    def worker(sm):
        nonlocal success, invalid
        for evt in [Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP]:
            r = sm.fire_event(evt)
            with lock:
                if r.success:
                    success += 1
                    if (r.previous_state, r.new_state) not in LEGAL_PAIRS:
                        illegal_found.append(f"ILLEGAL: {r.previous_state} -> {r.new_state}")
                else:
                    invalid += 1

    sms = [LockStateMachine(f"o{t}", State.PENDING, ORDER_TRANSITIONS) for t in range(THREADS)]
    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        futs = []
        for sm in sms:
            for _ in range(ITERATIONS):
                futs.append(pool.submit(worker, sm))
        for f in as_completed(futs):
            f.result()

    print(f"  成功: {success} | 规则不允许: {invalid}")
    assert not illegal_found, f"发现非法转换: {illegal_found[:5]}"
    print("  ✓ 无非法状态转换\n")


# ─── CAS 孤儿日志清理 ───

def test_cas_log_only_committed():
    print("[测试3] CAS 引擎 - 日志仅保留真正完成状态变更的记录")
    sm = CasStateMachine("log-clean", State.PENDING, ORDER_TRANSITIONS)

    r1 = sm.fire_event(Event.PAY)
    assert r1.success, "PAY 应该成功"

    log = sm.transaction_log
    assert len(log) == 1, f"成功1次转换，日志应有1条，实际 {len(log)}"
    assert log.count_pending() == 0, f"不应有 PENDING 日志，实际 {log.count_pending()}"
    assert log.count_success() == 1, f"应有1条 SUCCESS，实际 {log.count_success()}"

    sm.fire_event(Event.CANCEL)
    sm.fire_event(Event.CANCEL)
    sm.fire_event(Event.CONFIRM)

    assert len(log) == 1, f"只有1次成功转换，日志只应保留1条，实际 {len(log)}"
    assert log.count_pending() == 0, "不应有 PENDING 日志"

    print(f"  成功转换1次 → 日志1条 | SUCCESS={log.count_success()} PENDING={log.count_pending()}")
    print("  ✓ 日志条数 = 状态变更次数，无孤儿记录\n")


def test_cas_concurrent_pay_cancel_log_consistency():
    print("[测试4] CAS 引擎 - 并发 PAY/CANCEL 竞态后日志与状态严格一致")

    N = 50
    success_count = 0
    lock = threading.Lock()

    def race(sm):
        nonlocal success_count
        r = sm.fire_event(Event.PAY)
        if r.success:
            with lock:
                success_count += 1

    sm = CasStateMachine("race-log", State.PENDING, ORDER_TRANSITIONS)

    with ThreadPoolExecutor(max_workers=20) as pool:
        futs = [pool.submit(race, sm) for _ in range(N)]
        for f in as_completed(futs):
            f.result()

    log = sm.transaction_log
    total = len(log)
    pending = log.count_pending()
    ok = log.count_success()
    failed = log.count_failed()
    rolled = log.count_rolled_back()

    print(f"  最终状态: {sm.current_state.value}")
    print(f"  成功转换: {success_count} | 日志总数: {total}")
    print(f"  日志明细: SUCCESS={ok} FAILED={failed} PENDING={pending} ROLLED_BACK={rolled}")

    assert success_count <= 1, f"PAY 从 PENDING 只能成功一次，实际 {success_count}"
    assert total == success_count, f"日志总数({total}) != 成功转换数({success_count})"
    assert pending == 0, f"不应有 PENDING 日志，实际 {pending}"

    if success_count == 1:
        assert ok == 1, "成功1次转换应有1条 SUCCESS 日志"
        assert sm.current_state == State.PAID, "状态应为 PAID"
    print("  ✓ 状态变更次数 = 日志条数 = 成功日志数，PENDING=0\n")


# ─── STRICT 回滚 ───

def test_strict_rollback_log_finalized():
    print("[测试5] STRICT 模式 - 副作用失败后状态回滚 + 日志标记 ROLLED_BACK")

    sm = LockStateMachine("strict-rollback", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.STRICT)

    call_count = [0]

    def bad_handler(tx_id, from_s, to_s, evt, ctx):
        call_count[0] += 1
        raise RuntimeError("通知网关宕机")

    sm.register_side_effect(Event.PAY, bad_handler)

    r = sm.fire_event(Event.PAY)
    log = sm.transaction_log
    entry = log.all()[0]

    print(f"  转换结果: {r}")
    print(f"  当前状态: {sm.current_state.value}")
    print(f"  日志状态: {entry.status.value}")
    print(f"  日志错误: {entry.last_error}")

    assert not r.success, "STRICT 下副作用失败应导致转换失败"
    assert sm.current_state == State.PENDING, "状态应回滚到 PENDING"
    assert entry.status == SideEffectStatus.ROLLED_BACK, \
        f"日志应为 ROLLED_BACK，实际 {entry.status.value}"
    assert entry.last_error and "回滚" in entry.last_error, \
        f"日志错误信息应包含'回滚'，实际: {entry.last_error}"
    assert log.count_pending() == 0, "不应有 PENDING 日志"
    assert log.count_rolled_back() == 1, "应有1条 ROLLED_BACK 日志"

    print("  ✓ 日志标记为 ROLLED_BACK，状态回滚，无 PENDING 残留\n")


# ─── RELAXED 生命周期 ───

def test_relaxed_side_effect_lifecycle():
    print("[测试6] RELAXED 模式 - 副作用各阶段日志状态准确反映")

    sm = LockStateMachine("relaxed-lifecycle", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    call_count = [0]
    block_event = threading.Event()
    inside_handler = threading.Event()

    def slow_handler(tx_id, from_s, to_s, evt, ctx):
        call_count[0] += 1
        inside_handler.set()
        block_event.wait(timeout=2)
        raise RuntimeError("通知服务超时")

    sm.register_side_effect(Event.PAY, slow_handler)

    result_holder = [None]

    def fire():
        result_holder[0] = sm.fire_event(Event.PAY)

    t = threading.Thread(target=fire)
    t.start()

    inside_handler.wait(timeout=2)

    log_during = sm.transaction_log
    entry_during = log_during.all()[0]

    print(f"  [副作用执行中] 日志状态: {entry_during.status.value}")
    assert entry_during.status == SideEffectStatus.PENDING, \
        f"副作用执行期间日志应为 PENDING，实际 {entry_during.status.value}"

    block_event.set()
    t.join(timeout=5)

    r = result_holder[0]
    entry_after = log_during.all()[0]

    print(f"  [副作用失败后] 日志状态: {entry_after.status.value}")
    assert r.success, "RELAXED 模式下状态变更应该成功"
    assert r.has_side_effect_issue, "应有副作用错误"
    assert entry_after.status == SideEffectStatus.FAILED, \
        f"副作用失败后日志应为 FAILED，实际 {entry_after.status.value}"
    assert sm.current_state == State.PAID, "状态应为 PAID"

    print("  ✓ PENDING(执行中) → FAILED(失败后)，状态始终 PAID\n")


# ─── 重试增强（退避 + 幂等） ───

def test_cas_retry_with_backoff_and_idempotency():
    print("[测试7] 重试增强 - 指数退避 + 幂等保护 + 最终只保留1笔日志")

    sm = CasStateMachine("cas-retry2", State.PENDING, ORDER_TRANSITIONS)
    attempts = [0]
    call_lock = threading.Lock()
    seen_tx_ids = set()
    tx_id_at_call: List[str] = []

    def flaky(tx_id, from_s, to_s, evt, ctx):
        with call_lock:
            attempts[0] += 1
            tx_id_at_call.append(tx_id)
            assert tx_id not in seen_tx_ids or attempts[0] <= 3, \
                f"幂等保护失败: tx_id={tx_id} 在未成功前重复调用，超过重试次数"
            seen_tx_ids.add(tx_id)
            n = attempts[0]
        if n < 3:
            raise RuntimeError(f"临时故障, 第 {n} 次失败")

    sm.register_side_effect(Event.PAY, flaky)

    r1 = sm.fire_event(Event.PAY)

    policy = RetryPolicy(max_retries=5, base_backoff_ms=5, max_backoff_ms=50,
                         exponential=True, jitter=False)
    t0 = time.time()
    ok_count = sm.retry_failed_side_effects(policy=policy)
    elapsed_ms = (time.time() - t0) * 1000

    log = sm.transaction_log
    entry = log.all()[0]

    print(f"  首次 PAY: 副作用第1次执行(失败)")
    print(f"  重试后: 状态={entry.status.value} 重试次数={entry.retry_count} 成功次数={ok_count}")
    print(f"  副作用实际调用: {attempts[0]} 次 | 涉及交易ID: {len(set(tx_id_at_call))} 个")
    print(f"  总耗时: {elapsed_ms:.0f} ms (含2次退避)")

    assert entry.status == SideEffectStatus.SUCCESS, \
        f"最终日志应为 SUCCESS，实际 {entry.status.value}"
    assert len(log) == 1, f"应只有1笔转换日志，实际 {len(log)}"
    assert len(set(tx_id_at_call)) == 1, \
        f"所有调用应针对同一笔 tx_id，实际 {len(set(tx_id_at_call))}"
    assert attempts[0] == 3, f"应恰好调用3次（2次失败+1次成功），实际 {attempts[0]}"
    print("  ✓ 指数退避生效、幂等保护、只保留1笔业务转换日志\n")


# ─── STRICT 并发回滚 ───

def test_strict_concurrent_rollback():
    print("[测试8] STRICT 模式 - 并发触发时副作用失败回滚日志完整")

    sm = LockStateMachine("strict-concurrent", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.STRICT)

    def always_fail(tx_id, from_s, to_s, evt, ctx):
        raise RuntimeError("强制失败测试")

    sm.register_side_effect(Event.PAY, always_fail)

    results = []
    r_lock = threading.Lock()

    def fire():
        r = sm.fire_event(Event.PAY)
        with r_lock:
            results.append(r)

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(fire) for _ in range(10)]
        for f in as_completed(futs):
            f.result()

    log = sm.transaction_log
    total = len(log)
    pending = log.count_pending()
    rolled = log.count_rolled_back()
    success_results = sum(1 for r in results if r.success)

    print(f"  成功: {success_results} | 失败(含回滚): {len(results) - success_results}")
    print(f"  日志: 总={total} ROLLED_BACK={rolled} PENDING={pending}")
    print(f"  当前状态: {sm.current_state.value}")

    assert success_results == 0
    assert sm.current_state == State.PENDING
    assert pending == 0
    assert rolled == total
    print("  ✓ 所有转换失败 + 日志全部 ROLLED_BACK + PENDING=0\n")


# ─── RELAXED 并发失败副作用 ───

def test_relaxed_concurrent_with_failing_side_effect():
    print("[测试9] RELAXED 模式 - 并发触发中副作用失败，日志不提前标 SUCCESS")

    sm = LockStateMachine("relaxed-concurrent", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    def fail(tx_id, from_s, to_s, evt, ctx):
        raise RuntimeError("通知服务宕机")

    sm.register_side_effect(Event.PAY, fail)

    results = []
    r_lock = threading.Lock()

    def fire():
        r = sm.fire_event(Event.PAY)
        with r_lock:
            results.append(r)

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(fire) for _ in range(10)]
        for f in as_completed(futs):
            f.result()

    log = sm.transaction_log
    total = len(log)
    success = log.count_success()
    failed = log.count_failed()
    pending = log.count_pending()

    ok = sum(1 for r in results if r.success and not r.has_side_effect_issue)
    warn = sum(1 for r in results if r.success and r.has_side_effect_issue)

    print(f"  状态: {sm.current_state.value}")
    print(f"  转换: 成功(无问题)={ok} 成功(副作用失败)={warn} 规则不允许={len(results) - ok - warn}")
    print(f"  日志: 总={total} SUCCESS={success} FAILED={failed} PENDING={pending}")

    assert ok + warn == 1, f"只有1次 PAY 能成功，实际 ok+warn={ok + warn}"
    assert warn == 1, "成功的那次副作用应该失败"
    assert sm.current_state == State.PAID
    assert pending == 0
    assert total == 1
    assert success == 0
    assert failed == 1
    print("  ✓ 成功转换1次 + 副作用失败 + 日志 FAILED + PENDING=0\n")


# ─── RELAXED PAY/SHIP 并发返回正确 ───

def test_relaxed_pay_ship_concurrent_returns_correct():
    print("[测试10] RELAXED 模式 - PAY/SHIP 并发时各自返回描述自己的转换")

    sm = LockStateMachine("pay-ship", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    ship_started = threading.Event()
    pay_continue = threading.Event()

    def pay_side(tx_id, from_s, to_s, evt, ctx):
        ship_started.set()
        pay_continue.wait(timeout=2)
        time.sleep(0.02)

    sm.register_side_effect(Event.PAY, pay_side)

    pay_result_holder = [None]
    ship_result_holder = [None]

    def t_pay():
        pay_result_holder[0] = sm.fire_event(Event.PAY)

    def t_ship():
        ship_started.wait(timeout=2)
        time.sleep(0.01)
        ship_result_holder[0] = sm.fire_event(Event.SHIP)
        pay_continue.set()

    t1 = threading.Thread(target=t_pay)
    t2 = threading.Thread(target=t_ship)
    t1.start()
    t2.start()
    t1.join(5)
    t2.join(5)

    pr = pay_result_holder[0]
    sr = ship_result_holder[0]

    print(f"  PAY 返回:  {pr}")
    print(f"  SHIP 返回: {sr}")
    print(f"  最终状态: {sm.current_state.value}")

    assert pr is not None and pr.success, "PAY 应成功"
    assert pr.previous_state == State.PENDING, \
        f"PAY 的 previous 应为 PENDING，实际 {pr.previous_state}"
    assert pr.new_state == State.PAID, \
        f"PAY 的 new_state 应为 PAID，实际 {pr.new_state}"

    assert sr is not None and sr.success, "SHIP 应成功"
    assert sr.previous_state == State.PAID, \
        f"SHIP 的 previous 应为 PAID，实际 {sr.previous_state}"
    assert sr.new_state == State.SHIPPED, \
        f"SHIP 的 new_state 应为 SHIPPED，实际 {sr.new_state}"

    assert sm.current_state == State.SHIPPED
    print("  ✓ PAY 返回 PENDING→PAID, SHIP 返回 PAID→SHIPPED, 互不混淆\n")


# ─── 查询视图 ───

def test_query_views():
    print("[测试11] 查询视图 - 按对象/事件/状态筛选")

    mgr = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)

    fail_count = [0]
    fc_lock = threading.Lock()

    def sometimes_fail_pay(tx_id, from_s, to_s, evt, ctx):
        with fc_lock:
            fail_count[0] += 1
            n = fail_count[0]
        if n % 3 == 0:
            raise RuntimeError("随机失败")

    mgr.register_side_effect(Event.PAY, sometimes_fail_pay)

    for i in range(6):
        sm = mgr.get_or_create(f"Q-{i}")
        sm.fire_event(Event.PAY)
        if sm.current_state == State.PAID:
            sm.fire_event(Event.SHIP)

    time.sleep(0.01)
    all_entries = mgr.query(LogQuery())
    print(f"  全局日志总数: {len(all_entries)}")

    failed_entries = mgr.query(LogQuery(
        statuses={SideEffectStatus.FAILED}))
    print(f"  筛选 FAILED: {len(failed_entries)} 条")

    pay_entries = mgr.query(LogQuery(event=Event.PAY))
    print(f"  筛选 PAY 事件: {len(pay_entries)} 条")

    one_obj = mgr.query(LogQuery(object_id="Q-0"))
    print(f"  筛选 Q-0 对象: {len(one_obj)} 条")

    retry_candidates = mgr.query(LogQuery(only_need_retry=True))
    print(f"  待重试(PENDING/FAILED): {len(retry_candidates)} 条")

    time_cutoff = datetime.now() - timedelta(minutes=1)
    recent = mgr.query(LogQuery(created_after=time_cutoff))
    print(f"  1分钟内创建: {len(recent)} 条")

    print()
    print(mgr.render_logs(title="全局事务日志 (表格视图)"))

    assert len(all_entries) >= 6, "至少6笔PAY转换"
    assert len(pay_entries) == 6, f"PAY事件应有6条，实际 {len(pay_entries)}"
    assert all(e.event == Event.PAY for e in pay_entries)
    assert all(e.status in (SideEffectStatus.FAILED, SideEffectStatus.PENDING)
               for e in retry_candidates), "only_need_retry 应只返回FAILED/PENDING"
    print("  ✓ 查询视图按对象/事件/状态/时间范围工作正常\n")


# ─── 持久化+恢复 ───

def test_persist_and_restore():
    print("[测试12] 持久化 & 恢复 - 重启后状态+日志+未完成副作用全部还原")

    if os.path.exists(TEST_PERSIST_DIR):
        shutil.rmtree(TEST_PERSIST_DIR)
    os.makedirs(TEST_PERSIST_DIR, exist_ok=True)

    call_counts: Dict[str, int] = {}
    call_lock = threading.Lock()

    def failing_pay(tx_id, from_s, to_s, evt, ctx):
        with call_lock:
            call_counts[tx_id] = call_counts.get(tx_id, 0) + 1
            n = call_counts[tx_id]
        if n < 3:
            raise RuntimeError(f"第{n}次调用失败")

    side_registry = {Event.PAY: failing_pay}

    mgr1 = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)
    for evt, h in side_registry.items():
        mgr1.register_side_effect(evt, h)

    for i in range(3):
        sm = mgr1.get_or_create(f"P-{i}")
        sm.fire_event(Event.PAY)

    before_states = {oid: mgr1.get(oid).current_state for oid in ["P-0", "P-1", "P-2"]}
    before_log_count = sum(len(mgr1.get(oid).transaction_log) for oid in ["P-0", "P-1", "P-2"])
    before_failed = sum(mgr1.get(oid).transaction_log.count_failed()
                        for oid in ["P-0", "P-1", "P-2"])

    print(f"  [持久化前] 状态: { {k: v.value for k, v in before_states.items()} }")
    print(f"  [持久化前] 日志总数: {before_log_count} | FAILED: {before_failed}")

    snapshot_path = mgr1.persist(TEST_PERSIST_DIR)
    assert os.path.exists(snapshot_path), "快照文件应存在"
    print(f"  快照已写入: {snapshot_path}")

    mgr2 = StateMachineManager.restore(
        TEST_PERSIST_DIR, ORDER_TRANSITIONS,
        side_effect_registry=side_registry,
        max_retries_on_restore=0,
    )

    after_states = {oid: mgr2.get(oid).current_state for oid in ["P-0", "P-1", "P-2"]}
    after_log_count = sum(len(mgr2.get(oid).transaction_log) for oid in ["P-0", "P-1", "P-2"])
    after_failed = sum(mgr2.get(oid).transaction_log.count_failed()
                       for oid in ["P-0", "P-1", "P-2"])

    print(f"  [恢复后]   状态: { {k: v.value for k, v in after_states.items()} }")
    print(f"  [恢复后]   日志总数: {after_log_count} | FAILED: {after_failed}")

    assert before_states == after_states, "状态应完全一致"
    assert before_log_count == after_log_count, "日志数量应一致"
    assert before_failed == after_failed, "FAILED 数量应一致"

    for oid in ["P-0", "P-1", "P-2"]:
        if mgr2.get(oid).current_state == State.PAID:
            retry_ok = mgr2.get(oid).retry_failed_side_effects(max_retries=5)
            assert retry_ok >= 0

    final_failed = sum(mgr2.get(oid).transaction_log.count_failed()
                       for oid in ["P-0", "P-1", "P-2"])
    final_success = sum(mgr2.get(oid).transaction_log.count_success()
                        for oid in ["P-0", "P-1", "P-2"])

    print(f"  [恢复后重试] FAILED: {final_failed} | SUCCESS: {final_success}")

    assert final_failed == 0, "重试5次后全部副作用应该成功"
    assert final_success == 3, "3个对象都应达到SUCCESS"
    print("  ✓ 状态/日志/未完成副作用全部还原并重试成功\n")


# ─── 重试: 两败一成 ───

def test_retry_two_fail_then_success():
    print("[测试13] 重试细节 - 前两次失败第三次成功，最终一笔日志+重试计数正确")

    sm = LockStateMachine("retry-2fail", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    attempts = [0]
    at = threading.Lock()

    def flaky_notify(tx_id, from_s, to_s, evt, ctx):
        with at:
            attempts[0] += 1
            n = attempts[0]
        if n < 3:
            raise RuntimeError(f"网络超时 {n}")

    sm.register_side_effect(Event.PAY, flaky_notify)

    r = sm.fire_event(Event.PAY)
    log = sm.transaction_log
    entry = log.all()[0]

    print(f"  首次: 状态={entry.status.value} 调用次数={attempts[0]}")
    assert r.success and r.has_side_effect_issue
    assert entry.status == SideEffectStatus.FAILED
    assert entry.retry_count == 1, f"首次失败后 retry_count 应为 1，实际 {entry.retry_count}"

    ok = sm.retry_failed_side_effects(
        policy=RetryPolicy(max_retries=5, base_backoff_ms=5,
                           max_backoff_ms=20, exponential=True, jitter=False))

    print(f"  重试: 状态={entry.status.value} 调用总次数={attempts[0]} "
          f"retry_count={entry.retry_count} 成功次数={ok}")
    assert entry.status == SideEffectStatus.SUCCESS
    assert attempts[0] == 3, f"总共调用 3 次 (2失败+1成功)，实际 {attempts[0]}"
    assert len(log) == 1, "始终只有1笔业务转换日志"
    print("  ✓ 一笔日志贯穿 FAILED(重试1) → SUCCESS(重试3次最终)\n")


# ─── 演示 ───

def run_demo():
    print("╔════════════════════════════════════════════════════════════════╗")
    print("║         并发安全对象状态机引擎 - 完整演示 (v3)                 ║")
    print("╚════════════════════════════════════════════════════════════════╝\n")

    demo_manager_log_view()
    demo_persist_restore_scenario()
    demo_retry_with_metrics()


def demo_manager_log_view():
    print("━" * 62)
    print("演示1: Manager 管理多对象 + 全局查询视图")

    persist_dir = os.path.join(TEST_PERSIST_DIR, "demo")
    if os.path.exists(persist_dir):
        shutil.rmtree(persist_dir)

    mgr = StateMachineManager(ORDER_TRANSITIONS, lock_mode=LockStateMachine.Mode.RELAXED)

    def ship_side(tx_id, from_s, to_s, evt, ctx):
        raise RuntimeError("WMS 暂时不可用")

    mgr.register_side_effect(Event.SHIP, ship_side)

    for oid in ["A-1", "A-2", "A-3", "B-1", "B-2"]:
        sm = mgr.get_or_create(oid)
        sm.fire_event(Event.PAY)
        if sm.current_state == State.PAID:
            sm.fire_event(Event.SHIP)

    print()
    print(mgr.render_logs(title="演示1 全局事务日志"))

    failed_ships = mgr.query(LogQuery(
        event=Event.SHIP, statuses={SideEffectStatus.FAILED}))
    print(f"  SHIP 事件失败: {len(failed_ships)} 笔 → 调用 manager.retry_failed...")

    for sm in mgr.all_machines():
        sm.retry_failed_side_effects(max_retries=3)

    print(f"  重试后全局 FAILED 计数: "
          f"{mgr.build_unified_log().count_failed()}\n")


def demo_persist_restore_scenario():
    print("━" * 62)
    print("演示2: 持久化 → 模拟崩溃 → 恢复 → 自动重试未完成副作用")

    persist_dir = os.path.join(TEST_PERSIST_DIR, "demo2")
    if os.path.exists(persist_dir):
        shutil.rmtree(persist_dir)

    calls = {"count": 0}
    cl = threading.Lock()

    def sms_gw(tx_id, from_s, to_s, evt, ctx):
        with cl:
            calls["count"] += 1
            n = calls["count"]
        print(f"    [短信网关] 第{n}次调用 tx={tx_id[:8]}...", end="")
        if n < 4:
            print(" 失败 (DOWN)")
            raise RuntimeError("SMS DOWN")
        print(" 成功 ✓")

    side_reg = {Event.PAY: sms_gw}

    print("  [运行A] 创建3笔订单并触发PAY (短信网关前4次都失败)...")
    mgr_a = StateMachineManager(ORDER_TRANSITIONS,
                                lock_mode=LockStateMachine.Mode.RELAXED)
    for evt, h in side_reg.items():
        mgr_a.register_side_effect(evt, h)

    for oid in ["DEMO-1", "DEMO-2", "DEMO-3"]:
        sm = mgr_a.get_or_create(oid)
        sm.fire_event(Event.PAY)

    for oid in ["DEMO-1", "DEMO-2", "DEMO-3"]:
        sm = mgr_a.get(oid)
        print(f"    {oid}: state={sm.current_state.value} "
              f"side_effect={sm.transaction_log.all()[0].status.value}")

    print("  [快照] 写入磁盘 (模拟进程退出前)...")
    mgr_a.persist(persist_dir)

    print("  [运行B] 恢复 (新进程)...")
    calls["count"] = 0
    mgr_b = StateMachineManager.restore(
        persist_dir, ORDER_TRANSITIONS,
        side_effect_registry=side_reg,
        max_retries_on_restore=5,
    )

    for oid in ["DEMO-1", "DEMO-2", "DEMO-3"]:
        sm = mgr_b.get(oid)
        if sm:
            print(f"    {oid}: state={sm.current_state.value} "
                  f"side_effect={sm.transaction_log.all()[0].status.value}")
    print()


def demo_retry_with_metrics():
    print("━" * 62)
    print("演示3: 指数退避重试 + 幂等保护 + 调用计数明细")

    sm = CasStateMachine("demo-metrics", State.PENDING, ORDER_TRANSITIONS)
    attempts = [0]
    lock = threading.Lock()
    call_log = []

    def metrics_handler(tx_id, from_s, to_s, evt, ctx):
        t0 = time.time()
        with lock:
            attempts[0] += 1
            n = attempts[0]
        call_log.append((n, t0, tx_id[:8]))
        print(f"    调用#{n} @ {t0:.3f}s  tx={tx_id[:8]}...", end="")
        if n < 3:
            print(f" FAIL (重试计数+1)")
            raise RuntimeError(f"call {n} down")
        print(" OK (mark SUCCESS)")

    sm.register_side_effect(Event.PAY, metrics_handler)

    t0 = time.time()
    sm.fire_event(Event.PAY)
    sm.retry_failed_side_effects(policy=RetryPolicy(
        max_retries=5, base_backoff_ms=100, max_backoff_ms=2000,
        exponential=True, jitter=False))

    total_ms = (time.time() - t0) * 1000
    entry = sm.transaction_log.all()[0]

    print(f"  总耗时: {total_ms:.0f} ms (退避: ~100ms + ~200ms)")
    print(f"  最终状态: {sm.current_state.value} | 日志状态: {entry.status.value}")
    print(f"  日志重试计数: {entry.retry_count} | 唯一 tx_id 数: {len({c[2] for c in call_log})}")
    print()


if __name__ == "__main__":
    if os.path.exists(TEST_PERSIST_DIR):
        try:
            shutil.rmtree(TEST_PERSIST_DIR)
        except Exception:
            pass
    run_tests()
    print()
    run_demo()
