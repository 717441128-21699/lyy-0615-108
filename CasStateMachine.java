import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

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

    public CasStateMachine(String objectId, State initialState, List<Transition> transitions) {
        this.objectId = objectId;
        this.snapshotRef = new AtomicReference<>(new Snapshot(initialState, Collections.emptyList()));
        this.transitionMap = StateMachine.buildTransitionMap(transitions);
    }

    @Override
    public String getObjectId() {
        return objectId;
    }

    @Override
    public State getCurrentState() {
        return snapshotRef.get().state;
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
        State current = getCurrentState();
        return findTransition(current, event).isPresent();
    }

    @Override
    public Set<Event> getAvailableEvents() {
        State current = getCurrentState();
        return transitionMap.keySet().stream()
                .filter(e -> findTransition(current, e).isPresent())
                .collect(Collectors.toSet());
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
        int attempts = 0;
        final int MAX_ATTEMPTS = 10;

        while (attempts < MAX_ATTEMPTS) {
            attempts++;
            Snapshot currentSnapshot = snapshotRef.get();
            State currentState = currentSnapshot.state;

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
                    objectId, transition.getFrom(), transition.getTo(), event, context);

            List<String> newLogIds = new ArrayList<>(currentSnapshot.recentLogIds);
            if (newLogIds.size() >= MAX_RECENT_LOGS) {
                newLogIds = newLogIds.subList(newLogIds.size() - MAX_RECENT_LOGS + 1, newLogIds.size());
            }
            newLogIds.add(logEntry.getTransactionId());
            Snapshot newSnapshot = new Snapshot(transition.getTo(), newLogIds);

            if (snapshotRef.compareAndSet(currentSnapshot, newSnapshot)) {
                Throwable sideEffectError = null;
                SideEffectHandler handler = sideEffectHandlers.get(event);
                if (handler != null) {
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
                } else {
                    logEntry.markSuccess();
                }

                if (sideEffectError != null) {
                    return TransitionResult.successWithSideEffectError(
                            transition.getFrom(), transition.getTo(), event, sideEffectError);
                }
                return TransitionResult.success(transition.getFrom(), transition.getTo(), event);
            } else {
                transactionLog.removeEntry(logEntry.getTransactionId());
            }
        }

        Snapshot finalSnapshot = snapshotRef.get();
        return TransitionResult.conflict(
                finalSnapshot.state,
                finalSnapshot.state,
                event
        );
    }

    @Override
    public void retryFailedSideEffects(int maxRetries) {
        for (int round = 0; round < maxRetries; round++) {
            boolean anyRetried = false;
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
                        anyRetried = true;
                    }
                }
            }
            if (!anyRetried) break;
        }
    }
}
