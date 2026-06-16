import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * CAS 复合快照无锁版状态机 -- v4 对齐 Python:
 *   - Snapshot(state + recent_log_ids) CAS 原子替换
 *   - CAS 失败则清理孤儿 PENDING 日志
 *   - v4 增加: per-event policy / attemptTimeline / 恢复调度三元统一队列
 */
public class CasStateMachine implements StateMachine {

    private static final class Snapshot {
        final State state;
        final List<String> recentLogIds;

        Snapshot(State state, List<String> recentLogIds) {
            this.state = state;
            this.recentLogIds = Collections.unmodifiableList(new ArrayList<>(recentLogIds));
        }
    }

    private static final int MAX_RECENT_LOGS = 100;

    private final String objectId;
    private final AtomicReference<Snapshot> snapshotRef;
    private final Map<Event, List<Transition>> transitionMap;
    private final Map<Event, SideEffectHandler> sideEffectHandlers = new ConcurrentHashMap<>();
    private final TransactionLog transactionLog = new TransactionLog();

    // CAS fallback 粗粒度锁（防止 CAS 风暴时无限制自旋）
    final Object casFallbackLock = new Object();

    // ========== v4 新增 ==========
    private final Set<String> idempotentDone = ConcurrentHashMap.newKeySet();
    private final Map<Event, RetryPolicy> eventRetryPolicies = new EnumMap<>(Event.class);
    private volatile RetryPolicy defaultPolicy = new RetryPolicy(3);

    public CasStateMachine(String objectId, State initialState, List<Transition> transitions) {
        this.objectId = objectId;
        this.snapshotRef = new AtomicReference<>(new Snapshot(initialState, Collections.emptyList()));
        this.transitionMap = StateMachine.buildTransitionMap(transitions);
    }

    @Override public String getObjectId() { return objectId; }
    @Override public State getCurrentState() { return snapshotRef.get().state; }
    @Override public TransactionLog getTransactionLog() { return transactionLog; }

    public Set<String> getIdempotentDone() { return idempotentDone; }

    @Override
    public Optional<Transition> findTransition(State from, Event event) {
        List<Transition> candidates = transitionMap.get(event);
        if (candidates == null) return Optional.empty();
        return candidates.stream().filter(t -> t.getFrom() == from).findFirst();
    }

    @Override
    public boolean canFire(Event event) {
        return findTransition(snapshotRef.get().state, event).isPresent();
    }

    @Override
    public Set<Event> getAvailableEvents() {
        State cur = snapshotRef.get().state;
        return transitionMap.keySet().stream()
                .filter(e -> findTransition(cur, e).isPresent())
                .collect(Collectors.toSet());
    }

    @Override public void registerSideEffect(Event event, SideEffectHandler handler) {
        sideEffectHandlers.put(event, handler);
    }

    @Override public void setRetryPolicy(Event event, RetryPolicy policy) {
        if (event != null && policy != null) eventRetryPolicies.put(event, policy);
    }
    @Override public void setDefaultRetryPolicy(RetryPolicy policy) {
        if (policy != null) this.defaultPolicy = policy;
    }

    private RetryPolicy resolvePolicy(Event event,
                                      Map<Event, RetryPolicy> override,
                                      RetryPolicy fallback) {
        if (override != null && override.containsKey(event)) return override.get(event);
        RetryPolicy registered = eventRetryPolicies.get(event);
        if (registered != null) return registered;
        return fallback != null ? fallback : defaultPolicy;
    }

    // ========== 核心 fire_event (CAS) ==========
    @Override
    public TransitionResult fireEvent(Event event, Object context) {
        Snapshot prev = snapshotRef.get();
        Optional<Transition> trOpt = findTransition(prev.state, event);
        if (trOpt.isEmpty()) {
            return TransitionResult.invalid(prev.state, event,
                    String.format("没有合法的转换路径: 当前状态 %s 不接受事件 %s",
                            prev.state.getDescription(), event.getDescription()));
        }
        Transition transition = trOpt.get();
        State target = transition.getTo();

        TransactionLog.Entry entry = transactionLog.createEntry(
                objectId, transition.getFrom(), target, event, context);
        String txId = entry.getTransactionId();

        // 构建新快照 (append log_id to recent_log_ids)
        List<String> newRecent = new ArrayList<>(prev.recentLogIds);
        newRecent.add(txId);
        if (newRecent.size() > MAX_RECENT_LOGS) {
            newRecent = newRecent.subList(newRecent.size() - MAX_RECENT_LOGS, newRecent.size());
        }
        Snapshot next = new Snapshot(target, newRecent);

        // CAS 复合快照
        if (!snapshotRef.compareAndSet(prev, next)) {
            // CAS 失败 -> 清理孤儿 PENDING 日志
            transactionLog.removeEntry(txId);
            // 粗粒度 fallback (简单再试一次)
            synchronized (casFallbackLock) {
                Snapshot cur = snapshotRef.get();
                Optional<Transition> tr2 = findTransition(cur.state, event);
                if (tr2.isEmpty()) {
                    return TransitionResult.invalid(cur.state, event,
                            String.format("CAS 重试后仍不合法: 当前状态 %s 不接受事件 %s",
                                    cur.state.getDescription(), event.getDescription()));
                }
                TransactionLog.Entry entry2 = transactionLog.createEntry(
                        objectId, tr2.get().getFrom(), tr2.get().getTo(), event, context);
                List<String> newRecent2 = new ArrayList<>(cur.recentLogIds);
                newRecent2.add(entry2.getTransactionId());
                Snapshot next2 = new Snapshot(tr2.get().getTo(), newRecent2);
                snapshotRef.set(next2);
                return runSideEffect(entry2, tr2.get().getFrom(), tr2.get().getTo(), event, context);
            }
        }

        return runSideEffect(entry, transition.getFrom(), target, event, context);
    }

    /** CAS 成功后锁外执行副作用 (RELAXED 风格 -- CAS 本身就是无锁强一致的状态变更) */
    private TransitionResult runSideEffect(TransactionLog.Entry entry,
                                           State from, State to, Event event, Object context) {
        SideEffectHandler handler = sideEffectHandlers.get(event);
        if (handler == null) {
            entry.markSuccess();
            return TransitionResult.success(from, to, event);
        }
        entry.addTimeline(new TimelineEvent(
                TimelineEventType.START_ATTEMPT, Instant.now(),
                "调用副作用处理函数(CAS后): " + event.getDescription(), 1));
        Throwable err = null;
        try {
            executeWithIdempotency(handler, entry, 1, from, to, event, context);
        } catch (Exception e) { err = e; }
        if (err != null) {
            return TransitionResult.successWithSideEffectError(from, to, event, err);
        }
        return TransitionResult.success(from, to, event);
    }

    private void executeWithIdempotency(SideEffectHandler handler,
                                        TransactionLog.Entry entry,
                                        int attemptNo,
                                        State from, State to, Event event, Object context) throws Exception {
        String txId = entry.getTransactionId();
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

    // ========== v4 恢复调度 (与 LockStateMachine 逻辑完全一致) ==========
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

        List<TransactionLog.Entry> takeover = new ArrayList<>();
        for (TransactionLog.Entry e : transactionLog.getAllLogs().values()) {
            if (!targets.contains(e.getSideEffectStatus())) continue;
            RetryPolicy p = resolvePolicy(e.getEvent(), perEventPolicies, defaultPolicy);
            if (markDeadLetterWhenExceed && e.getRetryCount() > p.getMaxRetries()) {
                if (e.getSideEffectStatus() != TransactionLog.SideEffectStatus.DEAD_LETTER) {
                    e.markDeadLetter("恢复调度入口即超限(" + p.getMaxRetries() + ")，转至死信");
                    result.deadLetter++;
                    bump(perOid, e.getObjectId(), "dead_letter", 1);
                    bump(perEvt, e.getEvent().getDescription(), "dead_letter", 1);
                }
                continue;
            }
            takeover.add(e);
        }
        result.takenOver = takeover.size();
        for (TransactionLog.Entry e : takeover) bump(perEvt, e.getEvent().getDescription(), "calls", 0);
        if (takeover.isEmpty()) {
            result.perObject.putAll(perOid);
            result.perEvent.putAll(perEvt);
            return result;
        }

        for (TransactionLog.Entry e : takeover) {
            e.addTimeline(new TimelineEvent(
                    TimelineEventType.RESTORED, Instant.now(),
                    String.format("恢复调度接管: 状态=%s 已重试=%d",
                            e.getSideEffectStatus().getDescription(), e.getRetryCount())));
        }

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
                if (markDeadLetterWhenExceed && entry.getRetryCount() > pol.getMaxRetries()) {
                    if (entry.getSideEffectStatus() != TransactionLog.SideEffectStatus.DEAD_LETTER) {
                        String reason = String.format("%s 重试次数 %d > %d，最后错误: %s",
                                entry.getEvent().getDescription(), entry.getRetryCount(),
                                pol.getMaxRetries(), entry.getLastError());
                        entry.markDeadLetter(reason);
                        result.deadLetter++;
                        bump(perOid, entry.getObjectId(), "dead_letter", 1);
                        bump(perEvt, entry.getEvent().getDescription(), "dead_letter", 1);
                    }
                    continue;
                }

                SideEffectHandler handler = sideEffectHandlers.get(entry.getEvent());
                if (handler == null) continue;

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
                if (status == TransactionLog.SideEffectStatus.FAILED) entry.resetForRetry();

                entry.addTimeline(new TimelineEvent(
                        TimelineEventType.START_ATTEMPT, Instant.now(),
                        "调用副作用处理函数: " + entry.getEvent().getDescription(), attempt));
                bump(perEvt, entry.getEvent().getDescription(), "calls", 1);

                Throwable err = null;
                try {
                    executeWithIdempotency(handler, entry, attempt,
                            entry.getFromState(), entry.getToState(),
                            entry.getEvent(), entry.getContext());
                } catch (Exception ex) { err = ex; }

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
