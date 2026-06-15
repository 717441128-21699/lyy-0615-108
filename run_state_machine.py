from __future__ import annotations

import threading
import time
import random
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
    print("========== 并发状态机测试套件 (Python 版) ==========\n")

    test_cas_no_illegal_transitions()
    test_lock_no_illegal_transitions()
    test_cas_side_effect_consistency()
    test_lock_strict_rollback()
    test_cas_retry_failed_side_effects()
    test_benchmark_cas_vs_lock()

    print("\n========== 所有测试通过 ==========")


def test_cas_no_illegal_transitions():
    print("[测试1] CAS 无锁引擎 - 竞态条件下不发生非法转换")

    THREADS = 20
    ITERATIONS = 80
    success = 0
    invalid = 0
    conflict = 0
    illegal_found = []
    lock = threading.Lock()

    def worker(sm):
        nonlocal success, invalid, conflict
        events = [Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP]
        for evt in events:
            r = sm.fire_event(evt)
            with lock:
                if r.success:
                    success += 1
                    pair = (r.previous_state, r.new_state)
                    if pair not in LEGAL_PAIRS:
                        illegal_found.append(f"ILLEGAL: {r.previous_state.name} -> {r.new_state.name}")
                else:
                    if r.reason and ("冲突" in r.reason or "conflict" in r.reason.lower()):
                        conflict += 1
                    else:
                        invalid += 1

    sms = [CasStateMachine(f"order-{t}", State.PENDING, ORDER_TRANSITIONS) for t in range(THREADS)]

    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        futures = []
        for sm in sms:
            for _ in range(ITERATIONS):
                futures.append(pool.submit(worker, sm))
        for f in as_completed(futures):
            f.result()

    print(f"  成功转换: {success} | 规则不允许: {invalid} | CAS冲突重试: {conflict}")
    assert not illegal_found, f"发现非法转换: {illegal_found[:5]}"
    print("  ✓ 无非法状态转换发生\n")


def test_lock_no_illegal_transitions():
    print("[测试2] Lock 有锁引擎 - 竞态条件下不发生非法转换")

    THREADS = 20
    ITERATIONS = 80
    success = 0
    invalid = 0
    illegal_found = []
    lock = threading.Lock()

    def worker(sm):
        nonlocal success, invalid
        events = [Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP]
        for evt in events:
            r = sm.fire_event(evt)
            with lock:
                if r.success:
                    success += 1
                    pair = (r.previous_state, r.new_state)
                    if pair not in LEGAL_PAIRS:
                        illegal_found.append(f"ILLEGAL: {r.previous_state.name} -> {r.new_state.name}")
                else:
                    invalid += 1

    sms = [LockStateMachine(f"order-{t}", State.PENDING, ORDER_TRANSITIONS) for t in range(THREADS)]

    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        futures = []
        for sm in sms:
            for _ in range(ITERATIONS):
                futures.append(pool.submit(worker, sm))
        for f in as_completed(futures):
            f.result()

    print(f"  成功转换: {success} | 规则不允许: {invalid}")
    assert not illegal_found, f"发现非法转换: {illegal_found[:5]}"
    print("  ✓ 无非法状态转换发生\n")


def test_cas_side_effect_consistency():
    print("[测试3] CAS 引擎 - 状态变更与事务日志一致性")

    sm = CasStateMachine("order-consistency", State.PENDING, ORDER_TRANSITIONS)
    side_effect_called = 0
    side_effect_lock = threading.Lock()

    def pay_side_effect(tx_id, from_s, to_s, evt, ctx):
        nonlocal side_effect_called
        with side_effect_lock:
            side_effect_called += 1
            n = side_effect_called
        if n % 5 == 0:
            raise RuntimeError("模拟支付通知失败")
        time.sleep(0.001)

    sm.register_side_effect(Event.PAY, pay_side_effect)

    N = 80
    with ThreadPoolExecutor(max_workers=15) as pool:
        futures = [pool.submit(sm.fire_event, Event.PAY) for _ in range(N)]
        for f in as_completed(futures):
            f.result()

    log = sm.transaction_log
    total = len(log)
    ok_count = log.count_success()
    fail_count = log.count_failed()
    pending = log.count_pending()

    print(f"  最终状态: {sm.current_state.value} | 日志总数: {total} | 成功: {ok_count} | 失败: {fail_count} | 待处理: {pending}")
    assert total > 0, "应该有事务日志记录"
    assert pending == 0, "不应有 PENDING 状态的日志"
    if sm.current_state == State.PAID:
        assert total == 1, f"状态变更成功1次，但日志有 {total} 条！不一致"
        print("  ✓ 状态变更次数 = 事务日志条目数（一致性保证）")
    print(f"  副作用共调用: {side_effect_called} 次，全部记录在日志中\n")


def test_lock_strict_rollback():
    print("[测试4] Lock STRICT 模式 - 副作用失败自动回滚状态")

    sm = LockStateMachine(
        "order-rollback", State.PENDING, ORDER_TRANSITIONS,
        mode=LockStateMachine.Mode.STRICT)

    call_count = [0]

    def bad_handler(tx_id, from_s, to_s, evt, ctx):
        call_count[0] += 1
        raise RuntimeError("通知网关宕机")

    sm.register_side_effect(Event.PAY, bad_handler)

    r = sm.fire_event(Event.PAY)
    print(f"  转换结果: {r}")
    print(f"  当前状态: {sm.current_state.value}")

    assert not r.success, "STRICT 模式下副作用失败应该导致转换失败"
    assert sm.current_state == State.PENDING, "状态应该回滚到 PENDING"
    assert call_count[0] == 1, f"副作用应该恰好调用1次，实际 {call_count[0]}"
    print("  ✓ STRICT 模式: 副作用失败 → 状态自动回滚\n")


def test_cas_retry_failed_side_effects():
    print("[测试5] CAS 引擎 - 失败副作用重试机制")

    sm = CasStateMachine("order-retry", State.PENDING, ORDER_TRANSITIONS)
    attempts = [0]
    attempts_lock = threading.Lock()

    def flaky_handler(tx_id, from_s, to_s, evt, ctx):
        with attempts_lock:
            attempts[0] += 1
            n = attempts[0]
        if n < 3:
            raise RuntimeError(f"临时故障, 第 {n} 次失败")

    sm.register_side_effect(Event.PAY, flaky_handler)

    r1 = sm.fire_event(Event.PAY)
    print(f"  首次结果: {r1}")
    assert sm.current_state == State.PAID, "状态已改变"
    assert r1.has_side_effect_issue, "首次副作用应该失败"

    sm.retry_failed_side_effects(5)

    log = sm.transaction_log
    entry = log.all()[0]
    print(f"  最终副作用状态: {entry.status.value} (重试次数: {entry.retry_count})")
    assert entry.status == SideEffectStatus.SUCCESS, "重试后副作用应该成功"
    print("  ✓ 失败的副作用被成功重试\n")


def test_benchmark_cas_vs_lock():
    print("[测试6] CAS vs Lock 性能对比 (高并发, 少量冲突)")

    THREADS = 40
    PER_THREAD = 200

    def cas_task():
        sm = CasStateMachine("bench-cas", State.PENDING, ORDER_TRANSITIONS)
        for _ in range(PER_THREAD):
            sm.fire_event(Event.CANCEL)

    def lock_task():
        sm = LockStateMachine("bench-lock", State.PENDING, ORDER_TRANSITIONS)
        for _ in range(PER_THREAD):
            sm.fire_event(Event.CANCEL)

    def run_parallel(fn):
        with ThreadPoolExecutor(max_workers=THREADS) as pool:
            start = time.perf_counter()
            futures = [pool.submit(fn) for _ in range(THREADS)]
            for f in as_completed(futures):
                f.result()
            return (time.perf_counter() - start) * 1000

    cas_t = run_parallel(cas_task)
    lock_t = run_parallel(lock_task)

    print(f"  CAS  无锁: {cas_t:.0f} ms")
    print(f"  Lock 有锁: {lock_t:.0f} ms")
    if lock_t > cas_t:
        print(f"  CAS 比 Lock 快 {lock_t/cas_t:.1f} 倍 (低竞争场景 CAS 更优)")
    else:
        print(f"  Lock 比 CAS 快 {cas_t/lock_t:.1f} 倍 (高竞争 Lock 更稳)")
    print()


def run_demo():
    print("╔══════════════════════════════════════════════════════════╗")
    print("║        并发安全对象状态机引擎 - 完整演示 (Python版)        ║")
    print("╚══════════════════════════════════════════════════════════╝\n")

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
    demo_illegal_transition()
    demo_concurrent_race()
    demo_side_effect_with_retry()


def fire(sm, evt):
    r = sm.fire_event(evt)
    mark = "✓" if r.success else "✗"
    print(f"  {mark} {evt.value:<10} → {r}")


def demo_basic_flow():
    print("━" * 55)
    print("演示1: 正常状态流转")

    sm = CasStateMachine("ORD-001", State.PENDING, ORDER_TRANSITIONS)
    stock_deducted = [0]

    def pay_side(tx_id, from_s, to_s, evt, ctx):
        stock_deducted[0] += 1
        print(f"    [副作用 tx={tx_id[:8]}] 扣减库存 | {from_s.name}→{to_s.name}")

    def ship_side(tx_id, from_s, to_s, evt, ctx):
        print(f"    [副作用 tx={tx_id[:8]}] 通知物流揽收 | {from_s.name}→{to_s.name}")

    sm.register_side_effect(Event.PAY, pay_side)
    sm.register_side_effect(Event.SHIP, ship_side)

    fire(sm, Event.PAY)
    fire(sm, Event.SHIP)
    fire(sm, Event.CONFIRM)

    print(f"  最终状态: {sm.current_state.value}, 库存扣减次数: {stock_deducted[0]} (应为 1)\n")


def demo_illegal_transition():
    print("━" * 55)
    print("演示2: 非法转换拦截")

    sm = CasStateMachine("ORD-002", State.CANCELLED, ORDER_TRANSITIONS)
    print("  当前状态: CANCELLED (已取消)")

    fire(sm, Event.PAY)
    fire(sm, Event.SHIP)

    avail = ", ".join(e.value for e in sm.available_events()) or "无"
    print(f"  可用事件: {avail}\n")


def demo_concurrent_race():
    print("━" * 55)
    print("演示3: 并发竞态 - PAY vs CANCEL 同时触发, 仅一个成功")

    sm = CasStateMachine("ORD-003", State.PENDING, ORDER_TRANSITIONS)
    barrier = threading.Barrier(2)
    results = [None, None]

    def t_pay():
        barrier.wait()
        results[0] = sm.fire_event(Event.PAY)
        print(f"  [线程A-PAY]    {results[0]}")

    def t_cancel():
        barrier.wait()
        results[1] = sm.fire_event(Event.CANCEL)
        print(f"  [线程B-CANCEL] {results[1]}")

    t1 = threading.Thread(target=t_pay)
    t2 = threading.Thread(target=t_cancel)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    success_count = sum(1 for r in results if r.success)
    ok = "✓ 正确" if success_count == 1 else "✗ 错误"
    print(f"  最终状态: {sm.current_state.value}, 成功转换数: {success_count} (必须=1) {ok}\n")


def demo_side_effect_with_retry():
    print("━" * 55)
    print("演示4: 副作用失败与重试")

    sm = CasStateMachine("ORD-004", State.PENDING, ORDER_TRANSITIONS)
    attempt = [0]
    lock = threading.Lock()

    def flaky_notify(tx_id, from_s, to_s, evt, ctx):
        with lock:
            attempt[0] += 1
            n = attempt[0]
        print(f"    [通知服务] 第 {n} 次调用...", end="")
        if n < 3:
            print(" 失败! (网络超时)")
            raise RuntimeError("SMS gateway timeout")
        print(" 成功 ✓")

    sm.register_side_effect(Event.PAY, flaky_notify)

    r = sm.fire_event(Event.PAY)
    print(f"  转换结果: {r}")
    print(f"  状态仍然变更为: {sm.current_state.value} (状态先提交, 副作用通过重试保证最终一致)")

    entry = sm.transaction_log.all()[0]
    print(f"  事务日志状态: {entry.status.value} (重试次数: {entry.retry_count})")

    sm.retry_failed_side_effects(5)
    print(f"  重试后状态: {entry.status.value}\n")


if __name__ == "__main__":
    run_tests()
    print()
    run_demo()
