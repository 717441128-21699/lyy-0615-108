import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * v4 状态机接口 -- 对齐 Python:
 *   - 增加 per-event policy 注册接口
 *   - retryFailedSideEffects 升级: 返回 RecoveryResult，支持按事件策略
 *   - 保留旧签名(int maxRetries) 做兼容
 */
public interface StateMachine {

    String getObjectId();

    State getCurrentState();

    TransitionResult fireEvent(Event event, Object context);

    default TransitionResult fireEvent(Event event) {
        return fireEvent(event, null);
    }

    boolean canFire(Event event);

    Set<Event> getAvailableEvents();

    Optional<Transition> findTransition(State from, Event event);

    void registerSideEffect(Event event, SideEffectHandler handler);

    TransactionLog getTransactionLog();

    // ========= 旧 API 兼容 =========
    default void retryFailedSideEffects(int maxRetries) {
        RetryPolicy defaultPolicy = new RetryPolicy(maxRetries);
        retryFailedSideEffects(defaultPolicy, null, true, true);
    }

    // ========= v4 完整 API =========
    /** 给特定事件单独配置重试策略 */
    void setRetryPolicy(Event event, RetryPolicy policy);

    /** 设置全局默认重试策略 */
    void setDefaultRetryPolicy(RetryPolicy policy);

    /**
     * 完整的恢复调度 -- 对齐 Python StateMachine.retry_failed_side_effects():
     *   - 接管 PENDING + FAILED (由 handlePendingToo 控制)
     *   - 超过策略上限转 DEAD_LETTER
     *   - 每轮按条目单独 backoff
     *   - 输出 RecoveryResult (含 per-object / per-event 拆分)
     */
    RecoveryResult retryFailedSideEffects(RetryPolicy defaultPolicy,
                                          Map<Event, RetryPolicy> perEventPolicies,
                                          boolean markDeadLetterWhenExceed,
                                          boolean handlePendingToo);

    default RecoveryResult retryFailedSideEffects(RetryPolicy defaultPolicy) {
        return retryFailedSideEffects(defaultPolicy, null, true, true);
    }

    static Map<Event, List<Transition>> buildTransitionMap(List<Transition> transitions) {
        return transitions.stream()
                .collect(java.util.stream.Collectors.groupingBy(
                        Transition::getEvent,
                        java.util.stream.Collectors.toList()
                ));
    }
}
