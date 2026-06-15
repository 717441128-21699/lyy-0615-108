import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class StateMachineDemo {

    private static final List<Transition> ORDER_TRANSITIONS = Arrays.asList(
            new Transition(State.PENDING,     Event.PAY,           State.PAID),
            new Transition(State.PENDING,     Event.CANCEL,        State.CANCELLED),
            new Transition(State.PAID,        Event.SHIP,          State.SHIPPED),
            new Transition(State.PAID,        Event.APPLY_REFUND,  State.REFUNDING),
            new Transition(State.SHIPPED,     Event.CONFIRM,       State.COMPLETED),
            new Transition(State.SHIPPED,     Event.APPLY_REFUND,  State.REFUNDING),
            new Transition(State.REFUNDING,   Event.COMPLETE_REFUND, State.REFUNDED)
    );

    public static void main(String[] args) throws Exception {
        System.out.println("╔══════════════════════════════════════════════════════════╗");
        System.out.println("║        并发安全对象状态机引擎 - 完整演示                   ║");
        System.out.println("╚══════════════════════════════════════════════════════════╝\n");

        printTransitionDiagram();

        demoBasicFlow();
        demoIllegalTransition();
        demoConcurrentRace();
        demoSideEffectWithRetry();
    }

    private static void printTransitionDiagram() {
        System.out.println("【订单状态流转图】");
        System.out.println("  PENDING ──PAY──▶ PAID ──SHIP──▶ SHIPPED ──CONFIRM──▶ COMPLETED");
        System.out.println("     │               │                │");
        System.out.println("   CANCEL         APPLY_REFUND     APPLY_REFUND");
        System.out.println("     │               │                │");
        System.out.println("     ▼               ▼                ▼");
        System.out.println("  CANCELLED      REFUNDING ◀─────────┘");
        System.out.println("                      │");
        System.out.println("                 COMPLETE_REFUND");
        System.out.println("                      │");
        System.out.println("                      ▼");
        System.out.println("                   REFUNDED\n");
    }

    private static void demoBasicFlow() {
        System.out.println("━━━━━━━━━━━━━━━━━━━ 演示1: 正常状态流转 ━━━━━━━━━━━━━━━━━━━");

        StateMachine sm = new CasStateMachine("ORD-001", State.PENDING, ORDER_TRANSITIONS);

        AtomicInteger stockDeducted = new AtomicInteger();
        sm.registerSideEffect(Event.PAY, (txId, from, to, e, ctx) -> {
            stockDeducted.incrementAndGet();
            System.out.printf("    [副作用 tx=%s] 扣减库存 | %s→%s%n",
                    txId.substring(0, 8), from, to);
        });
        sm.registerSideEffect(Event.SHIP, (txId, from, to, e, ctx) -> {
            System.out.printf("    [副作用 tx=%s] 通知物流揽收 | %s→%s%n",
                    txId.substring(0, 8), from, to);
        });

        fireAndPrint(sm, Event.PAY);
        fireAndPrint(sm, Event.SHIP);
        fireAndPrint(sm, Event.CONFIRM);

        System.out.printf("  最终状态: %s, 库存扣减次数: %d (应该 = 1)%n%n",
                sm.getCurrentState(), stockDeducted.get());
    }

    private static void demoIllegalTransition() {
        System.out.println("━━━━━━━━━━━━━━━━━━━ 演示2: 非法转换拦截 ━━━━━━━━━━━━━━━━━━━");

        StateMachine sm = new CasStateMachine("ORD-002", State.CANCELLED, ORDER_TRANSITIONS);
        System.out.println("  当前状态: CANCELLED (已取消)");

        fireAndPrint(sm, Event.PAY);
        fireAndPrint(sm, Event.SHIP);

        System.out.printf("  可用事件: %s%n%n", sm.getAvailableEvents());
    }

    private static void demoConcurrentRace() throws Exception {
        System.out.println("━━━━━━━━━━━━━━━━━━━ 演示3: 并发竞态 ━━━━━━━━━━━━━━━━━━━━━━━");
        System.out.println("  两个线程同时触发 PAY 和 CANCEL, 只有一个能成功");

        StateMachine sm = new CasStateMachine("ORD-003", State.PENDING, ORDER_TRANSITIONS);

        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        final TransitionResult[] results = new TransitionResult[2];

        pool.submit(() -> {
            try {
                startLatch.await();
                results[0] = sm.fireEvent(Event.PAY);
                System.out.printf("  [线程A-PAY]      %s%n", results[0]);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                doneLatch.countDown();
            }
        });

        pool.submit(() -> {
            try {
                startLatch.await();
                results[1] = sm.fireEvent(Event.CANCEL);
                System.out.printf("  [线程B-CANCEL]   %s%n", results[1]);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                doneLatch.countDown();
            }
        });

        startLatch.countDown();
        doneLatch.await(5, TimeUnit.SECONDS);
        pool.shutdownNow();

        long successCount = java.util.Arrays.stream(results)
                .filter(TransitionResult::isSuccess).count();

        System.out.printf("  最终状态: %s, 成功转换数: %d (必须 = 1) %s%n%n",
                sm.getCurrentState(), successCount,
                successCount == 1 ? "✓ 正确" : "✗ 错误!");
    }

    private static void demoSideEffectWithRetry() {
        System.out.println("━━━━━━━━━━━━━━━━━━━ 演示4: 副作用失败与重试 ━━━━━━━━━━━━━━━━━");

        CasStateMachine sm = new CasStateMachine("ORD-004", State.PENDING, ORDER_TRANSITIONS);
        final AtomicInteger attempt = new AtomicInteger();

        sm.registerSideEffect(Event.PAY, (txId, from, to, e, ctx) -> {
            int n = attempt.incrementAndGet();
            System.out.printf("    [通知服务] 第 %d 次调用...", n);
            if (n < 3) {
                System.out.println(" 失败! (网络超时)");
                throw new RuntimeException("SMS gateway timeout");
            }
            System.out.println(" 成功 ✓");
        });

        TransitionResult r = sm.fireEvent(Event.PAY);
        System.out.println("  转换结果: " + r);
        System.out.println("  状态仍然变更为: " + sm.getCurrentState()
                + " (状态先提交, 副作用通过重试保证最终一致)");

        TransactionLog log = sm.getTransactionLog();
        TransactionLog.Entry entry = log.getAllLogs().values().iterator().next();
        System.out.printf("  事务日志状态: %s (重试次数: %d)%n",
                entry.getSideEffectStatus(), entry.getRetryCount());

        sm.retryFailedSideEffects(5);
        System.out.printf("  重试后状态: %s%n%n", entry.getSideEffectStatus());
    }

    private static void fireAndPrint(StateMachine sm, Event event) {
        TransitionResult result = sm.fireEvent(event);
        String prefix = result.isSuccess() ? "  ✓" : "  ✗";
        System.out.printf("%s %-12s → %s%n", prefix, event.getDescription(), result);
    }
}
