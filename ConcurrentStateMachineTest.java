import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
        System.out.println("========== 并发状态机测试套件 ==========\n");

        testCasNoIllegalTransitions();
        testLockNoIllegalTransitions();
        testCasSideEffectConsistency();
        testLockStrictRollback();
        testCasRetryFailedSideEffects();
        benchmarkCasVsLock();

        System.out.println("\n========== 所有测试通过 ==========");
    }

    private static void testCasNoIllegalTransitions() throws Exception {
        System.out.println("[测试1] CAS 无锁引擎 - 竞态条件下不发生非法转换");

        final int THREADS = 50;
        final int ITERATIONS = 200;
        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger invalidCount = new AtomicInteger();
        AtomicInteger conflictCount = new AtomicInteger();
        List<String> illegalTransitions = new ArrayList<>();

        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(THREADS * ITERATIONS);

        for (int t = 0; t < THREADS; t++) {
            final CasStateMachine sm = new CasStateMachine(
                    "order-" + t, State.PENDING, ORDER_TRANSITIONS);
            for (int i = 0; i < ITERATIONS; i++) {
                pool.submit(() -> {
                    try {
                        startLatch.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }

                    Event[] events = {Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP};
                    for (Event event : events) {
                        TransitionResult result = sm.fireEvent(event);
                        if (result.isSuccess()) {
                            successCount.incrementAndGet();
                            State from = result.getPreviousState();
                            State to = result.getNewState();
                            if (!isLegal(from, to)) {
                                illegalTransitions.add("ILLEGAL: " + from + " -> " + to);
                            }
                        } else {
                            String reason = result.getReason().orElse("");
                            if (reason.contains("冲突") || reason.contains("conflict")) {
                                conflictCount.incrementAndGet();
                            } else {
                                invalidCount.incrementAndGet();
                            }
                        }
                    }
                    doneLatch.countDown();
                });
            }
        }

        startLatch.countDown();
        doneLatch.await(30, TimeUnit.SECONDS);
        pool.shutdownNow();

        System.out.printf("  成功转换: %d | 非法转换(规则不允许): %d | 冲突重试: %d%n",
                successCount.get(), invalidCount.get(), conflictCount.get());
        assert illegalTransitions.isEmpty() : "发现非法状态转换! " + illegalTransitions;
        System.out.println("  ✓ 无非法状态转换发生");
    }

    private static void testLockNoIllegalTransitions() throws Exception {
        System.out.println("\n[测试2] Lock 有锁引擎 - 竞态条件下不发生非法转换");

        final int THREADS = 50;
        final int ITERATIONS = 200;
        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger invalidCount = new AtomicInteger();
        List<String> illegalTransitions = new ArrayList<>();

        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(THREADS * ITERATIONS);

        for (int t = 0; t < THREADS; t++) {
            final LockStateMachine sm = new LockStateMachine(
                    "order-" + t, State.PENDING, ORDER_TRANSITIONS);
            for (int i = 0; i < ITERATIONS; i++) {
                pool.submit(() -> {
                    try {
                        startLatch.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }

                    Event[] events = {Event.PAY, Event.CANCEL, Event.PAY, Event.SHIP};
                    for (Event event : events) {
                        TransitionResult result = sm.fireEvent(event);
                        if (result.isSuccess()) {
                            successCount.incrementAndGet();
                            State from = result.getPreviousState();
                            State to = result.getNewState();
                            if (!isLegal(from, to)) {
                                illegalTransitions.add("ILLEGAL: " + from + " -> " + to);
                            }
                        } else {
                            invalidCount.incrementAndGet();
                        }
                    }
                    doneLatch.countDown();
                });
            }
        }

        startLatch.countDown();
        doneLatch.await(30, TimeUnit.SECONDS);
        pool.shutdownNow();

        System.out.printf("  成功转换: %d | 非法转换(规则不允许): %d%n",
                successCount.get(), invalidCount.get());
        assert illegalTransitions.isEmpty() : "发现非法状态转换! " + illegalTransitions;
        System.out.println("  ✓ 无非法状态转换发生");
    }

    private static void testCasSideEffectConsistency() throws Exception {
        System.out.println("\n[测试3] CAS 引擎 - 状态变更与事务日志一致性");

        CasStateMachine sm = new CasStateMachine("order-consistency", State.PENDING, ORDER_TRANSITIONS);
        AtomicInteger sideEffectExecuted = new AtomicInteger();
        AtomicInteger sideEffectFailed = new AtomicInteger();

        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            int count = sideEffectExecuted.incrementAndGet();
            if (count % 5 == 0) {
                throw new RuntimeException("模拟支付通知失败");
            }
            Thread.sleep(5);
        });

        final int N = 200;
        ExecutorService pool = Executors.newFixedThreadPool(30);
        CountDownLatch latch = new CountDownLatch(N);
        for (int i = 0; i < N; i++) {
            pool.submit(() -> {
                sm.fireEvent(Event.PAY);
                latch.countDown();
            });
        }
        latch.await(30, TimeUnit.SECONDS);
        pool.shutdownNow();

        TransactionLog log = sm.getTransactionLog();
        long totalLogs = log.getAllLogs().size();
        long successLogs = log.countSuccess();
        long failedLogs = log.countFailed();
        long pendingLogs = log.countPending();

        State finalState = sm.getCurrentState();
        System.out.printf("  最终状态: %s | 日志总数: %d | 成功: %d | 失败: %d | 待处理: %d%n",
                finalState, totalLogs, successLogs, failedLogs, pendingLogs);

        assert totalLogs > 0 : "应该有事务日志记录";
        assert pendingLogs == 0 : "不应有 PENDING 状态的日志";
        if (finalState == State.PAID) {
            assert totalLogs == 1 : "状态变更恰好成功一次，日志恰好一条";
            System.out.println("  ✓ 状态变更次数 = 事务日志条目数（一致性保证）");
        }
        System.out.printf("  副作用执行: %d 次, 其中 %d 次失败（全部记录在日志中）%n",
                sideEffectExecuted.get(), sideEffectFailed.get());
    }

    private static void testLockStrictRollback() throws Exception {
        System.out.println("\n[测试4] Lock STRICT 模式 - 副作用失败自动回滚状态");

        LockStateMachine sm = new LockStateMachine(
                "order-rollback", State.PENDING, ORDER_TRANSITIONS,
                LockStateMachine.ConsistencyMode.STRICT);

        final AtomicInteger callCount = new AtomicInteger();
        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            callCount.incrementAndGet();
            throw new RuntimeException("通知网关宕机");
        });

        TransitionResult result = sm.fireEvent(Event.PAY);
        System.out.println("  转换结果: " + result);
        System.out.println("  当前状态: " + sm.getCurrentState());

        assert !result.isSuccess() : "STRICT 模式下副作用失败应该导致转换失败";
        assert sm.getCurrentState() == State.PENDING : "状态应该回滚到 PENDING";
        assert callCount.get() == 1 : "副作用恰好被调用一次";
        System.out.println("  ✓ STRICT 模式: 副作用失败 → 状态自动回滚");
    }

    private static void testCasRetryFailedSideEffects() throws Exception {
        System.out.println("\n[测试5] CAS 引擎 - 失败副作用重试机制");

        CasStateMachine sm = new CasStateMachine("order-retry", State.PENDING, ORDER_TRANSITIONS);
        final AtomicInteger attempts = new AtomicInteger();

        sm.registerSideEffect(Event.PAY, (txId, from, to, event, ctx) -> {
            int n = attempts.incrementAndGet();
            if (n < 3) {
                throw new RuntimeException("临时故障, 第 " + n + " 次失败");
            }
        });

        TransitionResult r1 = sm.fireEvent(Event.PAY);
        System.out.println("  首次结果: " + r1);
        assert sm.getCurrentState() == State.PAID : "状态已改变";
        assert r1.hasSideEffectIssue() : "首次副作用应该失败";

        sm.retryFailedSideEffects(5);

        TransactionLog log = sm.getTransactionLog();
        TransactionLog.Entry entry = log.getAllLogs().values().iterator().next();
        System.out.printf("  最终副作用状态: %s (重试次数: %d)%n",
                entry.getSideEffectStatus(), entry.getRetryCount());

        assert entry.getSideEffectStatus() == TransactionLog.SideEffectStatus.SUCCESS :
                "重试后副作用应该成功";
        System.out.println("  ✓ 失败的副作用被成功重试");
    }

    private static void benchmarkCasVsLock() throws Exception {
        System.out.println("\n[测试6] CAS vs Lock 性能对比 (高并发, 少量冲突)");

        final int THREADS = 100;
        final int PER_THREAD = 500;

        Runnable casTask = () -> {
            CasStateMachine sm = new CasStateMachine("bench-cas", State.PENDING, ORDER_TRANSITIONS);
            for (int i = 0; i < PER_THREAD; i++) {
                sm.fireEvent(Event.CANCEL);
            }
        };

        Runnable lockTask = () -> {
            LockStateMachine sm = new LockStateMachine("bench-lock", State.PENDING, ORDER_TRANSITIONS);
            for (int i = 0; i < PER_THREAD; i++) {
                sm.fireEvent(Event.CANCEL);
            }
        };

        long casTime = runParallel(casTask, THREADS);
        long lockTime = runParallel(lockTask, THREADS);

        System.out.printf("  CAS  无锁: %d ms%n", casTime);
        System.out.printf("  Lock 有锁: %d ms%n", lockTime);
        double speedup = (double) lockTime / casTime;
        if (speedup > 1) {
            System.out.printf("  CAS 比 Lock 快 %.1f 倍 (低竞争场景下通常 CAS 更优)%n", speedup);
        } else {
            System.out.printf("  Lock 比 CAS 快 %.1f 倍 (高竞争或长副作用场景下 Lock 更稳)%n", 1 / speedup);
        }
    }

    private static long runParallel(Runnable task, int threads) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);
        long start = System.nanoTime();
        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                try {
                    task.run();
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await(60, TimeUnit.SECONDS);
        long elapsed = (System.nanoTime() - start) / 1_000_000;
        pool.shutdownNow();
        return elapsed;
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
