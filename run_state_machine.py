from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List

from state_machine_core import State, Event, Transition, TransitionResult, SideEffectStatus
from state_machine_impl import CasStateMachine, LockStateMachine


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


def run_tests():
    print("╔══════════════════════════════════════════════════════════════╗")
    print("║       并发状态机测试套件 v2 - 日志与状态严格一致性验证        ║")
    print("╚══════════════════════════════════════════════════════════════╝\n")

    test_cas_no_illegal_transitions()
    test_lock_no_illegal_transitions()
    test_cas_log_only_committed()
    test_cas_concurrent_pay_cancel_log_consistency()
    test_strict_rollback_log_finalized()
    test_relaxed_side_effect_lifecycle()
    test_cas_retry_failed_side_effects()
    test_strict_concurrent_rollback()
    test_relaxed_concurrent_with_failing_side_effect()

    print("\n" + "═" * 62)
    print("  全部 9 项测试通过 ✓")
    print("═" * 62)


# ─── 基础: 非法转换拦截 ───

def test_cas_no_illegal_transitions():
    print("[测试1] CAS 无锁引擎 - 竞态条件下不发生非法转换")
    THREADS = 20
    ITERATIONS = 80
    success = invalid = conflict = 0
    illegal_found = []
    lock = threading.Lock()

    def worker(sm):
        nonlocal success, invalid, conflict
        for evt in [Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP]:
            r = sm.fire_event(evt)
            with lock:
                if r.success:
                    success += 1
                    if (r.previous_state, r.new_state) not in LEGAL_PAIRS:
                        illegal_found.append(f"ILLEGAL: {r.previous_state} -> {r.new_state}")
                else:
                    if r.reason and "冲突" in r.reason:
                        conflict += 1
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

    print(f"  成功: {success} | 规则不允许: {invalid} | CAS冲突: {conflict}")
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


# ─── 核心修复验证: CAS 孤儿日志清理 ───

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
    assert log.count_pending() == 0, "不应有 PENDING 日志（非法转换不创建日志）"

    print(f"  成功转换1次 → 日志1条 | SUCCESS={log.count_success()} PENDING={log.count_pending()}")
    print("  ✓ 日志条数 = 状态变更次数，无孤儿记录\n")


# ─── 核心修复验证: CAS 并发竞态日志一致性 ───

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
    else:
        assert total == 0, "无成功转换则不应有日志"

    print("  ✓ 状态变更次数 = 日志条数 = 成功日志数，PENDING=0\n")


# ─── 核心修复验证: STRICT 回滚后日志收尾 ───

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


# ─── 核心修复验证: RELAXED 副作用生命周期 ───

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
    print(f"  转换结果: {r}")
    assert r.success, "RELAXED 模式下状态变更应该成功"
    assert r.has_side_effect_issue, "应有副作用错误"
    assert entry_after.status == SideEffectStatus.FAILED, \
        f"副作用失败后日志应为 FAILED，实际 {entry_after.status.value}"
    assert sm.current_state == State.PAID, "状态应为 PAID"

    print("  日志重试...")
    sm.retry_failed_side_effects(2)
    entry_retry = log_during.all()[0]
    print(f"  [重试仍然失败] 日志状态: {entry_retry.status.value} 重试次数: {entry_retry.retry_count}")
    assert entry_retry.status == SideEffectStatus.FAILED, \
        f"重试仍失败应保持 FAILED，实际 {entry_retry.status.value}"

    print("  ✓ PENDING(执行中) → FAILED(失败) → FAILED(重试仍失败)，状态始终 PAID\n")


# ─── 核心修复验证: CAS 失败副作用重试成功 ───

def test_cas_retry_failed_side_effects():
    print("[测试7] CAS 引擎 - 副作用失败后重试成功，日志准确反映")

    sm = CasStateMachine("cas-retry", State.PENDING, ORDER_TRANSITIONS)
    attempts = [0]
    lock = threading.Lock()

    def flaky_handler(tx_id, from_s, to_s, evt, ctx):
        with lock:
            attempts[0] += 1
            n = attempts[0]
        if n < 3:
            raise RuntimeError(f"临时故障, 第 {n} 次失败")

    sm.register_side_effect(Event.PAY, flaky_handler)

    r1 = sm.fire_event(Event.PAY)
    log = sm.transaction_log
    entry = log.all()[0]

    print(f"  首次结果: {r1}")
    print(f"  日志状态: {entry.status.value} (重试次数: {entry.retry_count})")

    assert r1.success, "状态变更应成功"
    assert r1.has_side_effect_issue, "首次副作用应失败"
    assert entry.status == SideEffectStatus.FAILED, "日志应为 FAILED"
    assert len(log) == 1, "只有1条日志"
    assert log.count_pending() == 0, "不应有 PENDING 日志"

    sm.retry_failed_side_effects(5)
    entry_after = log.all()[0]

    print(f"  重试后: {entry_after.status.value} (重试次数: {entry_after.retry_count})")

    assert entry_after.status == SideEffectStatus.SUCCESS, \
        f"重试成功后日志应为 SUCCESS，实际 {entry_after.status.value}"
    assert log.count_pending() == 0, "重试成功后不应有 PENDING"
    assert log.count_success() == 1, "应有1条 SUCCESS"
    print("  ✓ FAILED → 重试 → SUCCESS，PENDING 始终为 0\n")


# ─── STRICT 并发回滚日志验证 ───

def test_strict_concurrent_rollback():
    print("[测试8] STRICT 模式 - 并发触发时副作用失败回滚日志完整")

    sm = LockStateMachine("strict-concurrent", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.STRICT)

    fail_count = [0]
    lock = threading.Lock()

    def sometimes_fail(tx_id, from_s, to_s, evt, ctx):
        with lock:
            fail_count[0] += 1
        raise RuntimeError("强制失败测试")

    sm.register_side_effect(Event.PAY, sometimes_fail)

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

    success_results = [r for r in results if r.success]
    fail_results = [r for r in results if not r.success]

    print(f"  成功: {len(success_results)} | 失败(含回滚): {len(fail_results)}")
    print(f"  日志: 总={total} ROLLED_BACK={rolled} PENDING={pending}")
    print(f"  当前状态: {sm.current_state.value}")

    assert len(success_results) == 0, "所有 PAY 都应因副作用失败而回滚"
    assert sm.current_state == State.PENDING, "状态应保持 PENDING"
    assert pending == 0, f"不应有 PENDING 日志，实际 {pending}"
    assert rolled == total, f"所有日志应为 ROLLED_BACK，实际 ROLLED_BACK={rolled} 总={total}"

    print("  ✓ 所有转换失败 + 日志全部 ROLLED_BACK + PENDING=0\n")


# ─── RELAXED 并发 + 失败副作用 ───

def test_relaxed_concurrent_with_failing_side_effect():
    print("[测试9] RELAXED 模式 - 并发触发中副作用失败，日志不提前标 SUCCESS")

    sm = LockStateMachine("relaxed-concurrent", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    call_count = [0]
    lock = threading.Lock()

    def fail_handler(tx_id, from_s, to_s, evt, ctx):
        with lock:
            call_count[0] += 1
        raise RuntimeError("通知服务宕机")

    sm.register_side_effect(Event.PAY, fail_handler)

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

    ok_results = [r for r in results if r.success and not r.has_side_effect_issue]
    warn_results = [r for r in results if r.success and r.has_side_effect_issue]
    fail_results = [r for r in results if not r.success]

    print(f"  状态: {sm.current_state.value}")
    print(f"  转换结果: 成功(无副作用问题)={len(ok_results)} 成功(副作用失败)={len(warn_results)} 规则不允许={len(fail_results)}")
    print(f"  日志: 总={total} SUCCESS={success} FAILED={failed} PENDING={pending}")

    assert len(ok_results) + len(warn_results) == 1, "只有1次 PAY 能成功"
    assert len(warn_results) == 1, "成功的那次副作用应该失败"
    assert sm.current_state == State.PAID, "状态应为 PAID"
    assert pending == 0, f"不应有 PENDING 日志，实际 {pending}"
    assert total == 1, f"只有1次成功转换，日志应1条，实际 {total}"
    assert success == 0, "副作用全部失败，不应有 SUCCESS 日志"
    assert failed == 1, "应有1条 FAILED 日志"

    print("  ✓ 成功转换1次 + 副作用失败 + 日志 FAILED + PENDING=0\n")


# ─── 演示 ───

def run_demo():
    print("╔══════════════════════════════════════════════════════════════╗")
    print("║          并发安全对象状态机引擎 - 完整演示 (v2)               ║")
    print("╚══════════════════════════════════════════════════════════════╝\n")

    print("【订单状态流转图】")
    print("  PENDING ──PAY──▶ PAID ──SHIP──▶ SHIPPED ──CONFIRM──▶ COMPLETED")
    print("     │               │                │")
    print("   CANCEL         APPLY_REFUND     APPLY_REFUND")
    print("     │               │                │")
    print("     ▼               ▼                ▼")
    print("  CANCELLED      REFUNDING ◀─────────┘")
    print("                      │")
    print("                 COMPLETE_REFUND")
    print("                      │")
    print("                      ▼")
    print("                   REFUNDED\n")

    demo_basic_flow()
    demo_strict_rollback()
    demo_relaxed_lifecycle()
    demo_cas_concurrent_race()


def fire(sm, evt):
    r = sm.fire_event(evt)
    mark = "✓" if r.success else "✗"
    print(f"  {mark} {evt.value:<10} → {r}")


def demo_basic_flow():
    print("━" * 60)
    print("演示1: 正常状态流转 + 日志追踪")

    sm = CasStateMachine("ORD-001", State.PENDING, ORDER_TRANSITIONS)

    def pay_side(tx_id, from_s, to_s, evt, ctx):
        print(f"    [副作用 tx={tx_id[:8]}] 扣减库存 | {from_s.name}→{to_s.name}")

    def ship_side(tx_id, from_s, to_s, evt, ctx):
        print(f"    [副作用 tx={tx_id[:8]}] 通知物流揽收 | {from_s.name}→{to_s.name}")

    sm.register_side_effect(Event.PAY, pay_side)
    sm.register_side_effect(Event.SHIP, ship_side)

    fire(sm, Event.PAY)
    fire(sm, Event.SHIP)
    fire(sm, Event.CONFIRM)

    log = sm.transaction_log
    print(f"  最终状态: {sm.current_state.value}")
    print(f"  日志: 总={len(log)} SUCCESS={log.count_success()} PENDING={log.count_pending()}")
    print()


def demo_strict_rollback():
    print("━" * 60)
    print("演示2: STRICT 模式 - 副作用失败 → 状态回滚 + 日志 ROLLED_BACK")

    sm = LockStateMachine("ORD-002", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.STRICT)

    def bad_notify(tx_id, from_s, to_s, evt, ctx):
        raise RuntimeError("短信网关宕机")

    sm.register_side_effect(Event.PAY, bad_notify)

    r = sm.fire_event(Event.PAY)
    log = sm.transaction_log
    entry = log.all()[0]

    print(f"  转换结果: {r}")
    print(f"  当前状态: {sm.current_state.value}")
    print(f"  日志状态: {entry.status.value} | 错误: {entry.last_error}")
    print(f"  PENDING={log.count_pending()} ROLLED_BACK={log.count_rolled_back()}")
    print()


def demo_relaxed_lifecycle():
    print("━" * 60)
    print("演示3: RELAXED 模式 - 副作用生命周期: PENDING → FAILED → 重试成功")

    sm = LockStateMachine("ORD-003", State.PENDING, ORDER_TRANSITIONS,
                          mode=LockStateMachine.Mode.RELAXED)

    attempt = [0]
    lock = threading.Lock()

    def flaky(tx_id, from_s, to_s, evt, ctx):
        with lock:
            attempt[0] += 1
            n = attempt[0]
        print(f"    [通知] 第 {n} 次调用...", end="")
        if n < 3:
            print(" 失败! (超时)")
            raise RuntimeError("SMS timeout")
        print(" 成功 ✓")

    sm.register_side_effect(Event.PAY, flaky)

    r = sm.fire_event(Event.PAY)
    entry = sm.transaction_log.all()[0]
    print(f"  转换结果: {r}")
    print(f"  状态: {sm.current_state.value} | 日志: {entry.status.value}")

    sm.retry_failed_side_effects(5)
    print(f"  重试后: {entry.status.value} (共重试 {entry.retry_count} 次)")
    print()


def demo_cas_concurrent_race():
    print("━" * 60)
    print("演示4: CAS 并发竞态 - PAY vs CANCEL, 日志仅保留胜出方")

    sm = CasStateMachine("ORD-004", State.PENDING, ORDER_TRANSITIONS)
    barrier = threading.Barrier(2)
    results = [None, None]

    def t_pay():
        barrier.wait()
        results[0] = sm.fire_event(Event.PAY)

    def t_cancel():
        barrier.wait()
        results[1] = sm.fire_event(Event.CANCEL)

    t1 = threading.Thread(target=t_pay)
    t2 = threading.Thread(target=t_cancel)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    log = sm.transaction_log
    success_count = sum(1 for r in results if r.success)

    print(f"  [线程A-PAY]    {results[0]}")
    print(f"  [线程B-CANCEL] {results[1]}")
    print(f"  最终状态: {sm.current_state.value}")
    print(f"  日志: 总={len(log)} PENDING={log.count_pending()}")
    print(f"  成功转换数: {success_count} (必须=1)")
    print()


if __name__ == "__main__":
    run_tests()
    print()
    run_demo()
