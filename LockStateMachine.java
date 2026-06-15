import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

public class LockStateMachine implements StateMachine {

    public enum ConsistencyMode {
        STRICT,
        RELAXED
    }

    private final String objectId;
    private volatile State currentState;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<Event, List<Transition>> transitionMap;
    private final Map<Event, SideEffectHandler> sideEffectHandlers = new ConcurrentHashMap<>();
    private final TransactionLog transactionLog = new TransactionLog();
    private final ConsistencyMode consistencyMode;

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

    @Override
    public String getObjectId() {
        return objectId;
    }

    @Override
    public State getCurrentState() {
        return currentState;
    }

    @Override
    public Optional<Transition> findTransition(State from, Event event) {
        List<Transition> candidates = transitionMap.get(event);
        if (candidates == null) {
            return Optional.empty();
        }
        return candidates.stream()
                .filter(t -> t.getFrom() == from)
                .findFirst();
    }

    @Override
    public boolean canFire(Event event) {
        lock.lock();
        try {
            return findTransition(currentState, event).isPresent();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Set<Event> getAvailableEvents() {
        lock.lock();
        try {
            return transitionMap.keySet().stream()
                    .filter(e -> findTransition(currentState, e).isPresent())
                    .collect(Collectors.toSet());
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void registerSideEffect(Event event, SideEffectHandler handler) {
        sideEffectHandlers.put(event, handler);
    }

    @Override
    public TransactionLog getTransactionLog() {
        return transactionLog;
    }

    @Override
    public TransitionResult fireEvent(Event event, Object context) {
        lock.lock();
        try {
            Optional<Transition> transitionOpt = findTransition(currentState, event);
            if (transitionOpt.isEmpty()) {
                return TransitionResult.invalid(
                        currentState, event,
                        String.format("没有合法的转换路径: 当前状态 %s 不接受事件 %s",
                                currentState.getDescription(), event.getDescription())
                );
            }

            Transition transition = transitionOpt.get();
            TransactionLog.Entry logEntry = transactionLog.createEntry(
                    transition.getFrom(), transition.getTo(), event, context);

            State previous = currentState;
            currentState = transition.getTo();

            Throwable sideEffectError = null;
            SideEffectHandler handler = sideEffectHandlers.get(event);

            if (consistencyMode == ConsistencyMode.STRICT && handler != null) {
                try {
                    handler.execute(
                            logEntry.getTransactionId(),
                            transition.getFrom(),
                            transition.getTo(),
                            event,
                            context
                    );
                    logEntry.markSuccess();
                } catch (Exception e) {
                    currentState = previous;
                    return TransitionResult.invalid(
                            previous, event,
                            "副作用执行失败，状态已回滚: " + e.getMessage()
                    );
                }
                return TransitionResult.success(previous, transition.getTo(), event);
            } else {
                logEntry.markSuccess();
            }

            if (consistencyMode == ConsistencyMode.RELAXED && handler != null) {
                try {
                    handler.execute(
                            logEntry.getTransactionId(),
                            transition.getFrom(),
                            transition.getTo(),
                            event,
                            context
                    );
                    logEntry.markSuccess();
                } catch (Exception e) {
                    logEntry.markFailed(e.getMessage());
                    sideEffectError = e;
                }
            }

            if (sideEffectError != null) {
                return TransitionResult.successWithSideEffectError(
                        previous, transition.getTo(), event, sideEffectError);
            }
            return TransitionResult.success(previous, transition.getTo(), event);

        } finally {
            lock.unlock();
        }
    }

    @Override
    public void retryFailedSideEffects(int maxRetries) {
        for (TransactionLog.Entry entry : transactionLog.getAllLogs().values()) {
            if (entry.getSideEffectStatus() == TransactionLog.SideEffectStatus.FAILED
                    && entry.getRetryCount() < maxRetries) {
                SideEffectHandler handler = sideEffectHandlers.get(entry.getEvent());
                if (handler != null) {
                    try {
                        entry.resetForRetry();
                        handler.execute(
                                entry.getTransactionId(),
                                entry.getFromState(),
                                entry.getToState(),
                                entry.getEvent(),
                                entry.getContext()
                        );
                        entry.markSuccess();
                    } catch (Exception e) {
                        entry.markFailed(e.getMessage());
                    }
                }
            }
        }
    }
}
