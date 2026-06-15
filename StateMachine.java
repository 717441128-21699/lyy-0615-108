import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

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

    void retryFailedSideEffects(int maxRetries);

    static Map<Event, List<Transition>> buildTransitionMap(List<Transition> transitions) {
        return transitions.stream()
                .collect(java.util.stream.Collectors.groupingBy(
                        Transition::getEvent,
                        java.util.stream.Collectors.toList()
                ));
    }
}
