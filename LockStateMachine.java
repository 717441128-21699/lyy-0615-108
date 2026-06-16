import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/**
 * 有锁版状态机 -- v4 对齐 Python:
 *   - STRICT / RELAXED 两种模式保持原有语义
 *   - per-event 独立 RetryPolicy 三级路由
 *   - 副作用执行前后写 START_ATTEMPT / 终态时间线
 *   - 恢复调度：PENDING+FAILED 统一队列、超限标 DEAD_LETTER
 */
public class LockStateMachine implements StateMachine {

    public enum ConsistencyMode { STRICT, RELAXED }

    private final String objectId;
    private volatile State currentState;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<Event, List<Transition>> transitionMap;
    private final Map<Event, SideEffectHandler> sideEffectHandlers = new ConcurrentHashMap<>();
    private final TransactionLog transactionLog = new TransactionLog();
    private final ConsistencyMode consistencyMode;

    // ========== v4 新增 ==========
    /** 幂等去重集合 (transactionId) */
    private final Set<String> idempotentDone = ConcurrentHashMap.newKeySet();
    /** 事件级策略注册 (per-event override) */
    private final Map<Event, RetryPolicy> eventRetryPolicies = new EnumMap<>(Event.class);
    /** 默认策略 (兜底) */
    private volatile RetryPolicy defaultPolicy = new RetryPolicy(3);

    public LockStateMachine(String objectId, State initialState, List<Transition> transitions) {
        this(objectId, initialState, transitions, ConsistencyMode.RELAXED);
    }

    public LockStateMachine(String objectId, State initialState, List<Transition> transitions,
                            ConsistencyMode mode) {
        this.objectId = objectId;
        this.currentState = initialState;
        this.transitionMap = StateMachine.buildTransitionMap(transitions);
        this.consistencyMode = mode;
    }

    @Override public String getObjectId() { return objectId; }
    @Override public State getCurrentState() { return currentState; }
    @Override public TransactionLog getTransactionLog() { return transactionLog; }

    public ConsistencyMode getConsistencyMode() { return consistencyMode; }
    public Set<String> getIdempotentDone() { return idempotentDone; }

    @Override
    public Optional<Transition> findTransition(State from, Event event) {
        List<Transition> candidates = transitionMap.get(event);
        if (candidates == null) return Optional.empty();
        return candidates.stream().filter(t -> t.getFrom() == from).findFirst();
    }

    @Override
    public boolean canFire(Event event) {
        lock.lock();
        try { return findTransition(currentState, event).isPresent(); }
        finally { lock.unlock(); }
    }

    @Override
    public Set<Event> getAvailableEvents() {
        lock.lock();
        try {
            return transitionMap.keySet().stream()
                    .filter(e -> findTransition(currentState, e).isPresent())
                    .collect(Collectors.toSet());
        } finally { lock.unlock(); }
    }

    @Override public void registerSideEffect(Event event, SideEffectHandler handler) {
        sideEffectHandlers.put(event, handler);
    }

    // ========== v4 per-event policy ==========
    @Override public void setRetryPolicy(Event event, RetryPolicy policy) {
        if (event != null && policy != null) eventRetryPolicies.put(event, policy);
    }
    @Override public void setDefaultRetryPolicy(RetryPolicy policy) {
        if (policy != null) this.defaultPolicy = policy;
    }

    /** 三级优先级: 显式传参覆盖 > 事件注册 > 默认 */
    private RetryPolicy resolvePolicy(Event event,
                                      Map<Event, RetryPolicy> override,
                                      RetryPolicy fallback) {
        if (override != null && override.containsKey(event)) return override.get(event);
        RetryPolicy registered = eventRetryPolicies.get(event);
        if (registered != null) return registered;
        if (fallback != null) return fallback;
        return defaultPolicy;
    }

    // ========== 核心 fire_event ==========
    @Override
    public TransitionResult fireEvent(Event event, Object context) {
        State previous = null;
        State targetState = null;
        TransactionLog.Entry logEntry = null;
        SideEffectHandler handler = null;

        lock.lock();
        try {
            Optional<Transition> transitionOpt = findTransition(currentState, event);
            if (transitionOpt.isEmpty()) {
                return TransitionResult.invalid(currentState, event,
                        String.format("没有合法的转换路径: 当前状态 %s 不接受事件 %s",
                                currentState.getDescription(), event.getDescription()));
            }

            Transition transition = transitionOpt.get();
            previous = currentState;
            targetState = transition.getTo();
            logEntry = transactionLog.createEntry(objectId, transition.getFrom(), targetState, event, context);
            handler = sideEffectHandlers.get(event);

            if (consistencyMode == ConsistencyMode.STRICT) {
                if (handler != null) {
                    // v4: 写 START_ATTEMPT 时间线
                    logEntry.addTimeline(new TimelineEvent(
                            TimelineEventType.START_ATTEMPT, Instant.now(),
                            "调用副作用处理函数(STRICT锁内): " + event.getDescription(), 1));
                    try {
                        executeWithIdempotency(handler, logEntry, 1,
                                transition.getFrom(), targetState, event, context);
                    } catch (Exception e) {
                        currentState = previous;
                        logEntry.markRolledBack("副作用失败，状态已回滚: " + e.getMessage());
                        return TransitionResult.invalid(previous, event,
                                "副作用执行失败，状态已回滚: " + e.getMessage());
                    }
                } else {
                    logEntry.markSuccess();
                }
                currentState = targetState;
                return TransitionResult.success(previous, targetState, event);
            } else {
                // RELAXED: 锁内只改状态 + 写日志
                currentState = targetState;
            }
        } finally {
            lock.unlock();
        }

        if (previous == null || targetState == null || logEntry == null) {
            throw new IllegalStateException("锁内未正确初始化 previous/target/logEntry");
        }

        // RELAXED: 锁外执行副作用
        if (handler != null) {
            Throwable sideEffectError = null;
            try {
                // v4: START_ATTEMPT 时间线
                logEntry.addTimeline(new TimelineEvent(
                        TimelineEventType.START_ATTEMPT, Instant.now(),
                        "调用副作用处理函数(RELAXED锁外): " + event.getDescription(), 1));
                executeWithIdempotency(handler, logEntry, 1,
                        previous, targetState, event, context);
            } catch (Exception e) {
                sideEffectError = e;
            }
            if (sideEffectError != null) {
                return TransitionResult.successWithSideEffectError(
                        previous, targetState, event, sideEffectError);
            }
        } else {
            logEntry.markSuccess();
        }
        return TransitionResult.success(previous, targetState, event);
    }

    /** v4: 幂等执行副作用。不在去重集合里才真调用；调用结果同步更新 logEntry 终态 */
    private void executeWithIdempotency(SideEffectHandler handler,
                                        TransactionLog.Entry entry,
                                        int attemptNo,
                                        State from, State to, Event event, Object context) throws Exception {
        String txId = entry.getTransactionId();
        // 幂等: 已完成过的就直接标成功，不重调
        if (idempotentDone.contains(txId)) {
            if (entry.getSideEffectStatus() != TransactionLog.SideEffectStatus.SUCCESS) {
                entry.markSuccess();
            }
            return;
        }
        try {
            handler.execute(txId, from, to, event, context);
            entry.markSuccess();
            idempotentDone.add(txId);
        } catch (Exception e) {
            entry.markFailed(e.getMessage(), attemptNo);
            throw e;
        }
    }

    // ========== v4 恢复调度 (Recovery Scheduler) ==========
    @Override
    public RecoveryResult retryFailedSideEffects(RetryPolicy defaultPolicy,
                                                 Map<Event, RetryPolicy> perEventPolicies,
                                                 boolean markDeadLetterWhenExceed,
                                                 boolean handlePendingToo) {
        RecoveryResult result = new RecoveryResult();
        Map<String, Map<String, Integer>> perOid = new HashMap<>();
        Map<String, Map<String, Integer>> perEvt = new HashMap<>();

        Set<TransactionLog.SideEffectStatus> targets = new HashSet<>();
        targets.add(TransactionLog.SideEffectStatus.FAILED);
        if (handlePendingToo) targets.add(TransactionLog.SideEffectStatus.PENDING);

        // ---- 第一遍：收集 takeover_candidates，提前过滤已超限的 ----
        List<TransactionLog.Entry> takeover = new ArrayList<>();
        for (TransactionLog.Entry e : transactionLog.getAllLogs().values()) {
            if (!targets.contains(e.getSideEffectStatus())) continue;
            RetryPolicy p = resolvePolicy(e.getEvent(), perEventPolicies, defaultPolicy);
            if (markDeadLetterWhenExceed && e.getRetryCount() > p.getMaxRetries()) {
                if (e.getSideEffectStatus() != TransactionLog.SideEffectStatus.DEAD_LETTER) {
                    e.markDeadLetter(
                            "恢复调度入口即超限(" + p.getMaxRetries() + ")，转至死信");
                    result.deadLetter++;
                    bump(perOid, e.getObjectId(), "dead_letter", 1);
                    bump(perEvt, e.getEvent().getDescription(), "dead_letter", 1);
                }
                continue;
            }
            takeover.add(e);
        }
        result.takenOver = takeover.size();
        for (TransactionLog.Entry e : takeover) {
            bump(perEvt, e.getEvent().getDescription(), "calls", 0); // ensure key
        }
        if (takeover.isEmpty()) {
            result.perObject.putAll(perOid);
            result.perEvent.putAll(perEvt);
            return result;
        }

        // ---- 对每个接管条目标 RESTORED 节点 ----
        for (TransactionLog.Entry e : takeover) {
            e.addTimeline(new TimelineEvent(
                    TimelineEventType.RESTORED, Instant.now(),
                    String.format("恢复调度接管: 状态=%s 已重试=%d",
                            e.getSideEffectStatus().getDescription(), e.getRetryCount())));
        }

        // ---- 主循环：max_rounds = max_retries + 1 (给 PENDING 首轮) ----
        int maxRounds = takeover.stream()
                .mapToInt(e -> resolvePolicy(e.getEvent(), perEventPolicies, defaultPolicy).getMaxRetries())
                .max().orElse(0) + 1;

        for (int round = 1; round <= maxRounds; round++) {
            boolean anyActive = false;
            for (TransactionLog.Entry entry : transactionLog.getAllLogs().values()) {
                TransactionLog.SideEffectStatus status = entry.getSideEffectStatus();
                if (status == TransactionLog.SideEffectStatus.SUCCESS
                        || status == TransactionLog.SideEffectStatus.ROLLED_BACK
                        || status == TransactionLog.SideEffectStatus.DEAD_LETTER) continue;
                if (!targets.contains(status)) continue;

                RetryPolicy pol = resolvePolicy(entry.getEvent(), perEventPolicies, defaultPolicy);

                // 超限转死信
                if (markDeadLetterWhenExceed && entry.getRetryCount() > pol.getMaxRetries()) {
                    if (entry.getSideEffectStatus() != TransactionLog.SideEffectStatus.DEAD_LETTER) {
                        String reason = String.format(
                                "%s 重试次数 %d > %d，最后错误: %s",
                                entry.getEvent().getDescription(),
                                entry.getRetryCount(), pol.getMaxRetries(),
                                entry.getLastError());
                        entry.markDeadLetter(reason);
                        result.deadLetter++;
                        bump(perOid, entry.getObjectId(), "dead_letter", 1);
                        bump(perEvt, entry.getEvent().getDescription(), "dead_letter", 1);
                    }
                    continue;
                }

                SideEffectHandler handler = sideEffectHandlers.get(entry.getEvent());
                if (handler == null) continue;

                // ---- 退避等待 (仅 FAILED 且已有过失败) ----
                boolean needBackoff = (status == TransactionLog.SideEffectStatus.FAILED)
                        && entry.getRetryCount() > 0;
                int attempt = entry.getRetryCount() + 1;
                if (needBackoff) {
                    long waitMs = pol.backoffForAttempt(attempt);
                    entry.addTimeline(new TimelineEvent(
                            TimelineEventType.BACKOFF_WAIT, Instant.now(),
                            String.format("退避等待 %d ms (策略: %s)",
                                    waitMs, pol.isExponential() ? "指数" : "线性"),
                            attempt));
                    if (waitMs > 0) {
                        try { Thread.sleep(waitMs); }
                        catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
                    }
                }

                // ---- FAILED -> PENDING 准备本轮 ----
                if (status == TransactionLog.SideEffectStatus.FAILED) entry.resetForRetry();

                // ---- START_ATTEMPT 节点 + 调用 ----
                entry.addTimeline(new TimelineEvent(
                        TimelineEventType.START_ATTEMPT, Instant.now(),
                        "调用副作用处理函数: " + entry.getEvent().getDescription(), attempt));
                bump(perEvt, entry.getEvent().getDescription(), "calls", 1);

                Throwable err = null;
                try {
                    executeWithIdempotency(handler, entry, attempt,
                            entry.getFromState(), entry.getToState(),
                            entry.getEvent(), entry.getContext());
                } catch (Exception ex) {
                    err = ex;
                }

                if (err == null) {
                    result.success++;
                    bump(perOid, entry.getObjectId(), "success", 1);
                    bump(perEvt, entry.getEvent().getDescription(), "success", 1);
                } else {
                    anyActive = true;
                }
            }
            if (!anyActive) break;
        }

        // ---- 扫尾：仍 FAILED/PENDING 的计数 & 超限转死信 ----
        for (TransactionLog.Entry entry : transactionLog.getAllLogs().values()) {
            RetryPolicy pol = resolvePolicy(entry.getEvent(), perEventPolicies, defaultPolicy);
            if (entry.getSideEffectStatus() == TransactionLog.SideEffectStatus.FAILED) {
                result.failedAfterRecovery++;
                bump(perOid, entry.getObjectId(), "failed", 1);
                bump(perEvt, entry.getEvent().getDescription(), "failed", 1);
                if (markDeadLetterWhenExceed && entry.getRetryCount() > pol.getMaxRetries()) {
                    if (entry.getSideEffectStatus() != TransactionLog.SideEffectStatus.DEAD_LETTER) {
                        entry.markDeadLetter("最终重试仍失败: " + entry.getLastError());
                        result.deadLetter++;
                        result.failedAfterRecovery--;
                        bump(perOid, entry.getObjectId(), "dead_letter", 1);
                        bump(perOid, entry.getObjectId(), "failed", -1);
                        bump(perEvt, entry.getEvent().getDescription(), "dead_letter", 1);
                        bump(perEvt, entry.getEvent().getDescription(), "failed", -1);
                    }
                }
            } else if (entry.getSideEffectStatus() == TransactionLog.SideEffectStatus.PENDING) {
                result.stillPending++;
            }
        }
        result.perObject.putAll(perOid);
        result.perEvent.putAll(perEvt);
        return result;
    }

    private static void bump(Map<String, Map<String, Integer>> root, String key,
                             String sub, int delta) {
        root.computeIfAbsent(key, k -> new HashMap<>());
        root.get(key).merge(sub, delta, Integer::sum);
    }
}
