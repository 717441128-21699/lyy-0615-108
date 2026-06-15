import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ConcurrentStateMachineTest {

    private static final List<Transition> ORDER_TRANSITIONS = Arrays.asList(
            new Transition(State.PENDING, Event.PAY, State.PAID),
            new Transition(State.PENDING, Event.CANCEL, State.CANCELLED),
            new Transition(State.PAID, Event.SHIP, State.SHIPPED),
            new Transition(State.PAID, Event.APPLY_REFUND, State.REFUNDING),
            new Transition(State.SHIPPED, Event.CONFIRM, State.COMPLETED),
            new Transition(State.SHIPPED, Event.APPLY_REFUND, State.REFUNDING),
            new Transition(State.REFUNDING, Event.COMPLETE_REFUND, State.REFUNDED)
    );

    public static void main(String[] args) throws Exception {
        System.out.println("========== 并发状态机测试套件 v2 (Java) ==========\n");

        testCasNoIllegalTransitions();
        testLockNoIllegalTransitions();
        testCasLogOnlyCommitted();
        testCasConcurrentPayCancelLogConsistency();
        testStrictRollbackLogFinalized();
        testRelaxedSideEffectLifecycle();
        testCasRetryFailedSideEffects();
        testStrictConcurrentRollback();
        testRelaxedConcurrentWithFailingSideEffect();
        testRelaxedPayShipConcurrentReturnsCorrect();

        System.out.println("\n========== 全部 10 项测试通过 ==========");
    }

    private static void testCasNoIllegalTransitions() throws Exception {
        System.out.println("[测试1] CAS 无锁引擎 - 竞态条件下不发生非法转换");

        final int THREADS = 20;
        final int ITERATIONS = 80;
        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger invalidCount = new AtomicInteger();
        List<String> illegalTransitions = new ArrayList<>();
        Object lock = new Object();

        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        for (int t = 0; t < THREADS; t++) {
            final CasStateMachine sm = new CasStateMachine(
                    "order-" + t, State.PENDING, ORDER_TRANSITIONS);
            for (int i = 0; i < ITERATIONS; i++) {
                pool.submit(() -> {
                    Event[] events = {Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP};
                    for (Event event : events) {
                        TransitionResult result = sm.fireEvent(event);
                        if (result.isSuccess()) {
                            successCount.incrementAndGet();
                            if (!isLegal(result.getPreviousState(), result.getNewState())) {
                                synchronized (lock) {
                                    illegalTransitions.add("ILLEGAL: " + result.getPreviousState()
                                            + " -> " + result.getNewState());
                                }
                            }
                        } else {
                            invalidCount.incrementAndGet();
                        }
                    }
                });
            }
        }

        pool.shutdown();
        pool.awaitTermination(60, TimeUnit.SECONDS);

        System.out.printf("  成功转换: %d | 规则不允许: %d%n",
                successCount.get(), invalidCount.get());
        assert illegalTransitions.isEmpty() : "发现非法状态转换! " + illegalTransitions;
        System.out.println("  ✓ 无非法状态转换发生\n");
    }

    private static void testLockNoIllegalTransitions() throws Exception {
        System.out.println("[测试2] Lock 有锁引擎 - 竞态条件下不发生非法转换");

        final int THREADS = 20;
        final int ITERATIONS = 80;
        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger invalidCount = new AtomicInteger();
        List<String> illegalTransitions = new ArrayList<>();
        Object lock = new Object();

        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        for (int t = 0; t < THREADS; t++) {
            final LockStateMachine sm = new LockStateMachine(
                    "order-" + t, State.PENDING, ORDER_TRANSITIONS);
            for (int i = 0; i < ITERATIONS; i++) {
                pool.submit(() -> {
                    Event[] events = {Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP};
                    for (Event event : events) {
                        TransitionResult result = sm.fireEvent(event);
                        if (result.isSuccess()) {
                            successCount.incrementAndGet();
                            if (!isLegal(result.getPreviousState(), result.getNewState())) {
                                synchronized (lock) {
                                    illegalTransitions.add("ILLEGAL: " + result.getPreviousState()
                                            + " -> " + result.getNewState());
                                }
                            }
                        } else {
                            invalidCount.incrementAndGet();
                        }
                    }
                });
            }
        }

        pool.shutdown();
        pool.awaitTermination(60, TimeUnit.SECONDS);

        System.out.printf("  成功转换: %d | 规则不允许: %d%n",
                successCount.get(), invalidCount.get());
        assert illegalTransitions.isEmpty() : "发现非法状态转换! " + illegalTransitions;
        System.out.println("  ✓ 无非法状态转换发生\n");
    }

    private static void testCasLogOnlyCommitted() {
        System.out.println("[测试3] CAS 引擎 - 日志仅保留真正完成状态变更的记录");

        CasStateMachine sm = new CasStateMachine("log-clean", State.PENDING, ORDER_TRANSITIONS);
        TransitionResult r1 = sm.fireEvent(Event.PAY);
        assert r1.isSuccess() : "PAY 应该成功";

        TransactionLog log = sm.getTransactionLog();
        assert log.size() == 1 : "成功1次转换，日志应有1条";
        assert log.countPending() == 0 : "不应有 PENDING 日志";
        assert log.countSuccess() == 1 : "应有1条 SUCCESS";

        sm.fireEvent(Event.CANCEL);
        sm.fireEvent(Event.CANCEL);
        sm.fireEvent(Event.CONFIRM);

        assert log.size() == 1 : "只有1次成功转换，日志只应保留1条";
        assert log.countPending() == 0 : "不应有 PENDING 日志";

        System.out.printf("  成功转换1次 → 日志1条 | SUCCESS=%d PENDING=%d%n",
                log.countSuccess(), log.countPending());
        System.out.println("  ✓ 日志条数 = 状态变更次数，无孤儿记录\n");
    }

    private static void testCasConcurrentPayCancelLogConsistency() throws Exception {
        System.out.println("[测试4] CAS 引擎 - 并发 PAY 竞态后日志与状态严格一致");

        final int N = 50;
        AtomicInteger successCount = new AtomicInteger();
        CasStateMachine sm = new CasStateMachine("race-log", State.PENDING, ORDER_TRANSITIONS);

        ExecutorService pool = Executors.newFixedThreadPool(20);
        CountDownLatch latch = new CountDownLatch(N);
        for (int i = 0; i < N; i++) {
            pool.submit(() -> {
                try {
                    TransitionResult r = sm.fireEvent(Event.PAY);
                    if (r.isSuccess()) successCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await(30, TimeUnit.SECONDS);
        pool.shutdownNow();

        TransactionLog log = sm.getTransactionLog();
        int total = log.size();
        long pending = log.countPending();
        long ok = log.countSuccess();

        System.out.printf("  最终状态: %s | 成功转换: %d | 日志总数: %d%n",
                sm.getCurrentState(), successCount.get(), total);
        System.out.printf("  日志明细: SUCCESS=%d PENDING=%d ROLLED_BACK=%d%n",
                ok, pending, log.countRolledBack());

        assert successCount.get() <= 1 : "PAY 从 PENDING 只能成功一次";
        assert total == successCount.get() : "日志总数 != 成功转换数";
        assert pending == 0 : "不应有 PENDING 日志";
        System.out.println("  ✓ 状态变更次数 = 日志条数 = 成功日志数，PENDING=0\n");
    }

    private static void testStrictRollbackLogFinalized() {
        System.out.println("[测试5] STRICT 模式 - 副作用失败后状态回滚 + 日志标记 ROLLED_BACK");

        LockStateMachine sm = new LockStateMachine("strict-rollback", State.PENDING,
                ORDER_TRANSITIONS, LockStateMachine.ConsistencyMode.STRICT);

        AtomicInteger callCount = new AtomicInteger();
        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            callCount.incrementAndGet();
            throw new RuntimeException("通知网关宕机");
        });

        TransitionResult result = sm.fireEvent(Event.PAY);
        TransactionLog log = sm.getTransactionLog();
        TransactionLog.Entry entry = log.getAllLogs().values().iterator().next();

        System.out.println("  转换结果: " + result);
        System.out.println("  当前状态: " + sm.getCurrentState());
        System.out.println("  日志状态: " + entry.getSideEffectStatus());
        System.out.println("  日志错误: " + entry.getLastError());

        assert !result.isSuccess() : "STRICT 下副作用失败应导致转换失败";
        assert sm.getCurrentState() == State.PENDING : "状态应回滚到 PENDING";
        assert entry.getSideEffectStatus() == TransactionLog.SideEffectStatus.ROLLED_BACK :
                "日志应为 ROLLED_BACK";
        assert entry.getLastError() != null && entry.getLastError().contains("回滚") :
                "日志错误信息应包含'回滚'";
        assert log.countPending() == 0 : "不应有 PENDING 日志";
        assert log.countRolledBack() == 1 : "应有1条 ROLLED_BACK 日志";
        System.out.println("  ✓ 日志标记为 ROLLED_BACK，状态回滚，无 PENDING 残留\n");
    }

    private static void testRelaxedSideEffectLifecycle() throws Exception {
        System.out.println("[测试6] RELAXED 模式 - 副作用各阶段日志状态准确反映");

        LockStateMachine sm = new LockStateMachine("relaxed-lifecycle", State.PENDING,
                ORDER_TRANSITIONS, LockStateMachine.ConsistencyMode.RELAXED);

        AtomicInteger callCount = new AtomicInteger();
        Semaphore blockSem = new Semaphore(0);
        Semaphore insideSem = new Semaphore(0);

        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            callCount.incrementAndGet();
            insideSem.release();
            blockSem.acquire();
            throw new RuntimeException("通知服务超时");
        });

        TransitionResult[] holder = new TransitionResult[1];
        Thread t = new Thread(() -> holder[0] = sm.fireEvent(Event.PAY));
        t.start();

        insideSem.acquire();
        TransactionLog log = sm.getTransactionLog();
        TransactionLog.Entry during = log.getAllLogs().values().iterator().next();

        System.out.println("  [副作用执行中] 日志状态: " + during.getSideEffectStatus());
        assert during.getSideEffectStatus() == TransactionLog.SideEffectStatus.PENDING :
                "副作用执行期间日志应为 PENDING";

        blockSem.release();
        t.join(5000);

        TransitionResult r = holder[0];
        TransactionLog.Entry after = log.getAllLogs().values().iterator().next();
        System.out.println("  [副作用失败后] 日志状态: " + after.getSideEffectStatus());

        assert r.isSuccess() : "RELAXED 模式下状态变更应该成功";
        assert r.hasSideEffectIssue() : "应有副作用错误";
        assert after.getSideEffectStatus() == TransactionLog.SideEffectStatus.FAILED :
                "副作用失败后日志应为 FAILED";
        assert sm.getCurrentState() == State.PAID : "状态应为 PAID";
        System.out.println("  ✓ PENDING(执行中) → FAILED(失败后)，状态始终 PAID\n");
    }

    private static void testCasRetryFailedSideEffects() {
        System.out.println("[测试7] CAS 引擎 - 副作用失败后重试成功，日志准确反映");

        CasStateMachine sm = new CasStateMachine("cas-retry", State.PENDING, ORDER_TRANSITIONS);
        AtomicInteger attempts = new AtomicInteger();

        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            int n = attempts.incrementAndGet();
            if (n < 3) throw new RuntimeException("临时故障, 第 " + n + " 次失败");
        });

        TransitionResult r1 = sm.fireEvent(Event.PAY);
        TransactionLog log = sm.getTransactionLog();
        TransactionLog.Entry entry = log.getAllLogs().values().iterator().next();

        System.out.printf("  首次: 状态=%s 重试次数=%d%n",
                entry.getSideEffectStatus(), entry.getRetryCount());
        assert r1.isSuccess() : "状态变更应成功";
        assert r1.hasSideEffectIssue() : "首次副作用应失败";
        assert entry.getSideEffectStatus() == TransactionLog.SideEffectStatus.FAILED :
                "日志应为 FAILED";
        assert log.countPending() == 0 : "不应有 PENDING 日志";

        sm.retryFailedSideEffects(5);
        entry = log.getAllLogs().values().iterator().next();

        System.out.printf("  重试后: 状态=%s 重试次数=%d%n",
                entry.getSideEffectStatus(), entry.getRetryCount());
        assert entry.getSideEffectStatus() == TransactionLog.SideEffectStatus.SUCCESS :
                "重试成功后日志应为 SUCCESS";
        assert log.countSuccess() == 1 : "应有1条 SUCCESS";
        System.out.println("  ✓ FAILED → 重试 → SUCCESS，PENDING 始终为 0\n");
    }

    private static void testStrictConcurrentRollback() throws Exception {
        System.out.println("[测试8] STRICT 模式 - 并发触发时副作用失败回滚日志完整");

        LockStateMachine sm = new LockStateMachine("strict-concurrent", State.PENDING,
                ORDER_TRANSITIONS, LockStateMachine.ConsistencyMode.STRICT);

        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            throw new RuntimeException("强制失败测试");
        });

        List<TransitionResult> results = new ArrayList<>();
        Object rLock = new Object();

        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch latch = new CountDownLatch(10);
        for (int i = 0; i < 10; i++) {
            pool.submit(() -> {
                try {
                    TransitionResult r = sm.fireEvent(Event.PAY);
                    synchronized (rLock) { results.add(r); }
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await(30, TimeUnit.SECONDS);
        pool.shutdownNow();

        TransactionLog log = sm.getTransactionLog();
        int total = log.size();
        long pending = log.countPending();
        long rolled = log.countRolledBack();
        long successResults = results.stream().filter(TransitionResult::isSuccess).count();

        System.out.printf("  成功: %d | 失败(含回滚): %d%n",
                successResults, results.size() - successResults);
        System.out.printf("  日志: 总=%d ROLLED_BACK=%d PENDING=%d%n", total, rolled, pending);
        System.out.println("  当前状态: " + sm.getCurrentState());

        assert successResults == 0 : "所有 PAY 都应因副作用失败而回滚";
        assert sm.getCurrentState() == State.PENDING : "状态应保持 PENDING";
        assert pending == 0 : "不应有 PENDING 日志";
        assert rolled == total : "所有日志应为 ROLLED_BACK";
        System.out.println("  ✓ 所有转换失败 + 日志全部 ROLLED_BACK + PENDING=0\n");
    }

    private static void testRelaxedConcurrentWithFailingSideEffect() throws Exception {
        System.out.println("[测试9] RELAXED 模式 - 并发触发中副作用失败，日志不提前标 SUCCESS");

        LockStateMachine sm = new LockStateMachine("relaxed-concurrent", State.PENDING,
                ORDER_TRANSITIONS, LockStateMachine.ConsistencyMode.RELAXED);

        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            throw new RuntimeException("通知服务宕机");
        });

        List<TransitionResult> results = new ArrayList<>();
        Object rLock = new Object();

        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch latch = new CountDownLatch(10);
        for (int i = 0; i < 10; i++) {
            pool.submit(() -> {
                try {
                    TransitionResult r = sm.fireEvent(Event.PAY);
                    synchronized (rLock) { results.add(r); }
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await(30, TimeUnit.SECONDS);
        pool.shutdownNow();

        TransactionLog log = sm.getTransactionLog();
        int total = log.size();
        long success = log.countSuccess();
        long failed = log.countFailed();
        long pending = log.countPending();

        long ok = results.stream().filter(r -> r.isSuccess() && !r.hasSideEffectIssue()).count();
        long warn = results.stream().filter(r -> r.isSuccess() && r.hasSideEffectIssue()).count();

        System.out.println("  状态: " + sm.getCurrentState());
        System.out.printf("  转换: 成功(无问题)=%d 成功(副作用失败)=%d 规则不允许=%d%n",
                ok, warn, results.size() - ok - warn);
        System.out.printf("  日志: 总=%d SUCCESS=%d FAILED=%d PENDING=%d%n",
                total, success, failed, pending);

        assert ok + warn == 1 : "只有1次 PAY 能成功";
        assert warn == 1 : "成功的那次副作用应该失败";
        assert sm.getCurrentState() == State.PAID : "状态应为 PAID";
        assert pending == 0 : "不应有 PENDING 日志";
        assert total == 1 : "只有1次成功转换，日志应1条";
        assert failed == 1 : "应有1条 FAILED 日志";
        System.out.println("  ✓ 成功转换1次 + 副作用失败 + 日志 FAILED + PENDING=0\n");
    }

    private static void testRelaxedPayShipConcurrentReturnsCorrect() throws Exception {
        System.out.println("[测试10] RELAXED 模式 - PAY/SHIP 并发时各自返回描述自己的转换");

        LockStateMachine sm = new LockStateMachine("pay-ship", State.PENDING,
                ORDER_TRANSITIONS, LockStateMachine.ConsistencyMode.RELAXED);

        Semaphore shipStartSem = new Semaphore(0);
        Semaphore payContinueSem = new Semaphore(0);

        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            shipStartSem.release();
            payContinueSem.tryAcquire(2, TimeUnit.SECONDS);
            Thread.sleep(20);
        });

        TransitionResult[] payHolder = new TransitionResult[1];
        TransitionResult[] shipHolder = new TransitionResult[1];

        Thread tPay = new Thread(() -> payHolder[0] = sm.fireEvent(Event.PAY));
        Thread tShip = new Thread(() -> {
            try {
                shipStartSem.tryAcquire(2, TimeUnit.SECONDS);
                Thread.sleep(10);
                shipHolder[0] = sm.fireEvent(Event.SHIP);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                payContinueSem.release();
            }
        });

        tPay.start();
        tShip.start();
        tPay.join(5000);
        tShip.join(5000);

        TransitionResult pr = payHolder[0];
        TransitionResult sr = shipHolder[0];

        System.out.println("  PAY 返回:  " + pr);
        System.out.println("  SHIP 返回: " + sr);
        System.out.println("  最终状态: " + sm.getCurrentState());

        assert pr != null && pr.isSuccess() : "PAY 应成功";
        assert pr.getPreviousState() == State.PENDING :
                "PAY 的 previous 应为 PENDING, 实际 " + pr.getPreviousState();
        assert pr.getNewState() == State.PAID :
                "PAY 的 new_state 应为 PAID, 实际 " + pr.getNewState();

        assert sr != null && sr.isSuccess() : "SHIP 应成功";
        assert sr.getPreviousState() == State.PAID :
                "SHIP 的 previous 应为 PAID, 实际 " + sr.getPreviousState();
        assert sr.getNewState() == State.SHIPPED :
                "SHIP 的 new_state 应为 SHIPPED, 实际 " + sr.getNewState();

        assert sm.getCurrentState() == State.SHIPPED;
        System.out.println("  ✓ PAY 返回 PENDING→PAID, SHIP 返回 PAID→SHIPPED, 互不混淆\n");
    }

    private static boolean isLegal(State from, State to) {
        for (Transition t : ORDER_TRANSITIONS) {
            if (t.getFrom() == from && t.getTo() == to) {
                return true;
            }
        }
        return false;
    }
}
